"""Statically render a restricted subset of PySpark expressions."""

import ast
import re
from urllib.parse import unquote, urlsplit

from backend.app.schemas.ir import IRSymbol
from backend.app.schemas.migration import MappingStatus
from backend.app.schemas.source import SourceExpression


class MappingError(ValueError):
    def __init__(self, message: str, status: MappingStatus = MappingStatus.REVIEW):
        super().__init__(message)
        self.status = status


SECRET_PATTERN = re.compile(
    r"(?i)\b(?:dapi[a-f0-9]{16,}|AKIA[A-Z0-9]{16}|gh[pousr]_[a-z0-9]{20,}|"
    r"xox[baprs]-[a-z0-9-]{12,}|sk-(?:proj-)?[a-z0-9_-]{20,}|eyJ[a-z0-9_-]{8,}\.[a-z0-9_-]{8,}\.[a-z0-9_-]{8,})\b|"
    r"-----BEGIN (?:[A-Z ]+ )?PRIVATE KEY-----|\bBearer\s+[a-z0-9._~-]{8,}|"
    r"\b(?:password|passwd|access_token|api[_-]?key|client_secret|secret_key|sas_token)\s*[:=]\s*['\"]?[^'\s\",;]+"
)
FUNCTIONS = {
    "abs", "array", "asc", "avg", "bround", "ceil", "coalesce", "col", "concat",
    "concat_ws", "count", "countDistinct", "date_add", "date_sub", "desc", "floor",
    "greatest", "ifnull", "isnan", "isnull", "least", "length", "lit", "lower", "ltrim",
    "max", "mean", "min", "nanvl", "regexp_replace", "round", "rtrim", "split",
    "struct", "substring", "sum", "to_date", "to_timestamp", "trim", "upper", "when",
}
COLUMN_METHODS = {
    "alias", "asc", "asc_nulls_first", "asc_nulls_last", "between", "cast", "contains",
    "desc", "desc_nulls_first", "desc_nulls_last", "endswith", "eqNullSafe", "getField",
    "isNotNull", "isNull", "isin", "like", "otherwise", "rlike", "startswith",
}
SAFE_SQL = re.compile(r"(?i)\b(?:reflect|java_method|secret|current_user|system)\s*\(|;|--|/\*")
IDENTIFIER = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]*$")
SENSITIVE_FIELD = re.compile(r"(?i)secret|token|password|passwd|credential|(?:api|access|private)[_-]?key")


def check_sensitive(text: str) -> None:
    if SECRET_PATTERN.search(unquote(text)):
        raise MappingError("Credential-like content was excluded from generated artifacts.")
    if "{{" in text or "{%" in text:
        raise MappingError("Templated source values require explicit target bindings.")


def literal(text: str):
    try:
        return ast.literal_eval(text.strip())
    except (SyntaxError, ValueError, TypeError, RecursionError) as exc:
        raise MappingError("A static literal is required for this mapping.") from exc


class ExpressionRenderer:
    def __init__(self, symbols: dict[str, IRSymbol], values: dict[str, str], datasets: set[str]):
        self.symbols = symbols
        self.values = values
        self.datasets = datasets

    def parse(self, text: str) -> ast.expr:
        try:
            # An AST source span can omit the outer grouping around a multiline call.
            return ast.parse(f"(\n{text.strip()}\n)", mode="eval").body
        except (SyntaxError, ValueError, RecursionError) as exc:
            raise MappingError("The source expression is outside the supported Python subset.") from exc

    def _import(self, node: ast.AST) -> str:
        if isinstance(node, ast.Name):
            item = self.symbols.get(node.id)
            return item.value if item and item.kind == "import" else ""
        if isinstance(node, ast.Attribute):
            module = self._import(node.value)
            return f"{module}.{node.attr}" if module else ""
        return ""

    def render(self, text: str) -> str:
        return ast.unparse(self.node(self.parse(text)))

    def arguments(self, arguments: SourceExpression) -> list[str]:
        if arguments.unpacked:
            raise MappingError("Expanded keyword arguments require manual binding.")
        positional = [self.render(item) for item in arguments.positional]
        if not all(IDENTIFIER.fullmatch(key) for key in arguments.keywords):
            raise MappingError("An unsupported keyword argument was found.")
        return positional + [f"{key}={self.render(text)}" for key, text in arguments.keywords.items()]

    def node(self, node: ast.expr) -> ast.expr:
        if isinstance(node, ast.Constant) and type(node.value) in (str, int, float, bool, type(None)):
            if isinstance(node.value, str):
                check_sensitive(node.value)
            return node
        if isinstance(node, ast.Name):
            symbol = self.symbols.get(node.id)
            if symbol and symbol.kind == "value" and symbol.value in self.values:
                return ast.Name(id=self.values[symbol.value], ctx=ast.Load())
            if symbol and symbol.kind == "literal":
                return ExpressionRenderer({}, {}, set()).node(self.parse(symbol.value))
            raise MappingError("An unresolved source symbol requires manual binding.")
        if isinstance(node, (ast.List, ast.Tuple)):
            node.elts = [self.node(item) for item in node.elts]
            return node
        if isinstance(node, ast.Dict) and all(key is not None for key in node.keys):
            node.keys = [self.node(key) for key in node.keys]
            node.values = [self.node(value) for value in node.values]
            if any(
                isinstance(key, ast.Constant) and isinstance(key.value, str) and SENSITIVE_FIELD.search(key.value)
                for key in node.keys
            ):
                raise MappingError("Credential-bearing options are outside the supported subset.")
            return node
        if isinstance(node, ast.BinOp) and isinstance(node.op, (
            ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow, ast.BitAnd, ast.BitOr, ast.BitXor,
        )):
            node.left, node.right = self.node(node.left), self.node(node.right)
            return node
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub, ast.Invert)):
            node.operand = self.node(node.operand)
            return node
        if isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], (
            ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE,
        )):
            node.left, node.comparators = self.node(node.left), [self.node(node.comparators[0])]
            return node
        if isinstance(node, ast.Attribute) and IDENTIFIER.fullmatch(node.attr) and isinstance(node.value, ast.Name):
            symbol = self.symbols.get(node.value.id)
            if symbol and symbol.kind == "value" and symbol.value in self.datasets:
                node.value = self.node(node.value)
                return node
        if isinstance(node, ast.Subscript) and isinstance(node.slice, ast.Constant) and type(node.slice.value) in (str, int):
            node.value, node.slice = self.node(node.value), self.node(node.slice)
            return node
        if isinstance(node, ast.Call):
            return self.call(node)
        raise MappingError("An expression uses syntax outside the supported PySpark subset.")

    def call(self, call: ast.Call) -> ast.Call:
        name = self._import(call.func).removeprefix("pyspark.sql.functions.")
        identity = self._import(call.func)
        if identity.startswith("pyspark.sql.functions.") and name in FUNCTIONS:
            call.func = ast.Attribute(value=ast.Name(id="F", ctx=ast.Load()), attr=name, ctx=ast.Load())
        elif isinstance(call.func, ast.Attribute) and call.func.attr in COLUMN_METHODS:
            original = call.func.value
            if isinstance(original, ast.Name):
                binding = self.symbols.get(original.id)
                if not binding or binding.kind != "value" or binding.value in self.datasets:
                    raise MappingError("Could not establish a column receiver for the expression.")
            elif not isinstance(original, (ast.Call, ast.Attribute, ast.Subscript, ast.BinOp, ast.Compare)):
                raise MappingError("Could not establish a column receiver for the expression.")
            call.func.value = self.node(original)
        else:
            raise MappingError("A callable in the source expression is outside the supported PySpark subset.")
        if any(isinstance(arg, ast.Starred) for arg in call.args) or any(item.arg is None for item in call.keywords):
            raise MappingError("Expanded call arguments require manual binding.")
        call.args = [self.node(arg) for arg in call.args]
        for item in call.keywords:
            item.value = self.node(item.value)
        return call


def validate_paths(value) -> list[str]:
    paths = [value] if isinstance(value, str) else value
    if not isinstance(paths, list) or not paths or not all(isinstance(path, str) and path for path in paths):
        raise MappingError("Dataset locations must be a static path or a list of paths.")
    for path in paths:
        check_sensitive(path)
        try:
            uri = urlsplit(unquote(path))
        except ValueError as exc:
            raise MappingError("The dataset location is not a valid storage path.") from exc
        azure = uri.scheme == "abfss" and re.fullmatch(r"[\w-]+@[\w-]+\.dfs\.core\.windows\.net", uri.netloc)
        if uri.query or uri.fragment or (uri.username and not azure) or uri.scheme not in {"", "s3", "abfss", "gs", "dbfs", "file"}:
            raise MappingError("Only credential-free supported storage paths may be generated.")
    return paths
