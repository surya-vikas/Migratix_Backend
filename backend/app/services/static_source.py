import ast
from dataclasses import dataclass
from typing import Any

from backend.app.schemas.source import SourceExpression, SourceReference

MAX_FILE_BYTES = 256 * 1024
MAX_AST_NODES = 12_000
MAX_AST_DEPTH = 75
UNKNOWN = object()


class SourceError(ValueError):
    """A file cannot be inspected as bounded UTF-8 Python source."""


@dataclass(frozen=True)
class Source:
    name: str
    tree: ast.Module
    lines: tuple[bytes, ...]

    @classmethod
    def read(cls, name: str, content: bytes) -> "Source":
        if not content.strip() or len(content) > MAX_FILE_BYTES:
            raise SourceError(f"{name}: provide a non-empty Python file up to 256 KiB.")
        try:
            text = content.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n")
            tree = ast.parse(text, filename=name)
        except (UnicodeDecodeError, ValueError, RecursionError) as exc:
            raise SourceError(f"{name}: expected valid UTF-8 Python source.") from exc
        except SyntaxError as exc:
            location = f" on line {exc.lineno}" if exc.lineno else ""
            raise SourceError(f"{name}: invalid Python syntax{location}.") from exc

        pending = [(tree, 0)]
        count = 0
        while pending:
            node, depth = pending.pop()
            count += 1
            if count > MAX_AST_NODES or depth > MAX_AST_DEPTH:
                raise SourceError(f"{name}: Python syntax exceeds the static analysis complexity limit.")
            pending.extend((child, depth + 1) for child in ast.iter_child_nodes(node))
        return cls(name, tree, tuple(line.encode("utf-8") for line in text.split("\n")))

    def reference(self, node: ast.AST) -> SourceReference:
        return SourceReference(
            file=self.name, line=getattr(node, "lineno", None),
            column=getattr(node, "col_offset", None), end_line=getattr(node, "end_lineno", None),
            end_column=getattr(node, "end_col_offset", None),
        )

    def segment(self, node: ast.AST) -> str:
        first, last = node.lineno - 1, node.end_lineno - 1
        if first == last:
            return self.lines[first][node.col_offset:node.end_col_offset].decode("utf-8")
        return b"\n".join((
            self.lines[first][node.col_offset:],
            *self.lines[first + 1:last],
            self.lines[last][:node.end_col_offset],
        )).decode("utf-8")


def expression(node: ast.AST | None) -> str | None:
    return ast.unparse(node) if node is not None else None


def argument(call: ast.Call, name: str, position: int | None = None) -> ast.expr | None:
    for item in call.keywords:
        if item.arg == name:
            return item.value
    return call.args[position] if position is not None and len(call.args) > position else None


def parameters(call: ast.Call, source: Source | None = None) -> SourceExpression:
    render = source.segment if source else ast.unparse
    return SourceExpression(
        positional=[render(item) for item in call.args],
        keywords={item.arg: render(item.value) for item in call.keywords if item.arg},
        unpacked=[render(item.value) for item in call.keywords if item.arg is None],
    )


def literal(node: ast.AST | None, names: dict[str, Any]) -> Any:
    if isinstance(node, ast.Constant) and isinstance(node.value, (str, int, float, bool, type(None))):
        return node.value
    if isinstance(node, ast.Name):
        return names.get(node.id, UNKNOWN)
    if isinstance(node, (ast.List, ast.Tuple)):
        values = [literal(item, names) for item in node.elts]
        return values if all(value is not UNKNOWN for value in values) else UNKNOWN
    if isinstance(node, ast.Dict) and all(isinstance(key, ast.Constant) and isinstance(key.value, str) for key in node.keys):
        values = {key.value: literal(item, names) for key, item in zip(node.keys, node.values)}
        return values if all(value is not UNKNOWN for value in values.values()) else UNKNOWN
    return UNKNOWN


def qualified(node: ast.AST | None, names: dict[str, str]) -> str:
    if isinstance(node, ast.Name):
        return names.get(node.id, node.id)
    if isinstance(node, ast.Attribute):
        parent = qualified(node.value, names)
        return f"{parent}.{node.attr}" if parent else ""
    return ""


def add_import(node: ast.Import | ast.ImportFrom, names: dict[str, str]) -> None:
    for item in node.names:
        if isinstance(node, ast.ImportFrom):
            prefix = "." * node.level + (node.module or "")
            names[item.asname or item.name] = f"{prefix}.{item.name}" if node.module else f"{prefix}{item.name}"
        else:
            names[item.asname or item.name.split(".")[0]] = item.name if item.asname else item.name.split(".")[0]
