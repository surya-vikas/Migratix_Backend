import os
from pathlib import Path

from pydantic import BaseModel, Field
from backend.app.core.storage import workspace_path

PROJECT_ROOT = Path(__file__).resolve().parents[3]


class Settings(BaseModel):
    name: str = "Autonomous ETL Migration"
    version: str = "0.11.0"
    environment: str = "development"
    data_dir: Path = PROJECT_ROOT / "data"
    examples_dir: Path = PROJECT_ROOT / "examples" / "source_pipelines"
    orchestration_retry_limit: int = Field(default=1, ge=0, le=3)
    cors_origins: tuple[str, ...] = (
        "http://localhost:5173",
        "http://127.0.0.1:5173",
    )

    @classmethod
    def from_environment(cls) -> "Settings":
        values = {}
        for name in ("environment", "data_dir", "examples_dir", "cors_origins", "orchestration_retry_limit"):
            value = os.getenv(f"ETL_{name.upper()}")
            if value is not None:
                values[name] = (
                    tuple(origin.strip() for origin in value.split(",") if origin.strip())
                    if name == "cors_origins"
                    else value
                )
        return cls.model_validate(values)

    @property
    def database_path(self) -> Path:
        return self.data_dir / "metadata.sqlite3"

    def prepare_storage(self) -> None:
        root = self.data_dir.resolve()
        for name in ("uploads", "generated", "datasets", "reports"):
            workspace_path(root, name).mkdir(parents=True, exist_ok=True, mode=0o700)
        workspace_path(root, "metadata.sqlite3")
