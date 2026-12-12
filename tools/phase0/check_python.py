import ast
import sqlite3

from pydantic import BaseModel


class CheckRow(BaseModel):
    count: int


def test_python_ast_pydantic_and_sqlite() -> None:
    expression = ast.parse("1 + 1", mode="eval")
    assert isinstance(expression.body, ast.BinOp)
    row = CheckRow(count="2")
    with sqlite3.connect(":memory:") as connection:
        connection.execute("CREATE TABLE smoke (count INTEGER NOT NULL)")
        connection.execute("INSERT INTO smoke VALUES (?)", (row.count,))
        assert connection.execute("SELECT count FROM smoke").fetchone() == (2,)


if __name__ == "__main__":
    test_python_ast_pydantic_and_sqlite()
    print(f"Python, AST, Pydantic, and SQLite {sqlite3.sqlite_version} checks passed")
