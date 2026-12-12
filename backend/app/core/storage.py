from pathlib import Path


class StoragePathError(OSError):
    pass


def workspace_path(root: Path, *parts: str) -> Path:
    """Resolve a workspace-managed path without accepting links below its root."""
    path = root
    for part in parts:
        if not part or part in {".", ".."} or any(character in part for character in "/\\:\0"):
            raise StoragePathError("Invalid workspace path component.")
        path = path / part
        if path.is_symlink() or path.is_junction() or path.resolve() != path:
            raise StoragePathError("A linked workspace path was rejected.")
    return path


def read_bounded(path: Path, limit: int) -> bytes:
    if not path.is_file():
        raise FileNotFoundError("The workspace file is missing or is not a regular file.")
    with path.open("rb") as file:
        content = file.read(limit + 1)
    if len(content) > limit:
        raise StoragePathError("A workspace file exceeded its size limit.")
    return content
