import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def connect(path: Path) -> Iterator[sqlite3.Connection]:
    database = sqlite3.connect(path, timeout=5)
    database.row_factory = sqlite3.Row
    try:
        with database:
            yield database
    finally:
        database.close()
