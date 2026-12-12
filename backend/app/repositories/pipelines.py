import json
from datetime import datetime
from pathlib import Path

from backend.app.repositories.database import connect
from backend.app.schemas.pipeline import PipelineRecord


def pipeline_record(row) -> PipelineRecord:
    return PipelineRecord(
        id=row["id"], filename=row["filename"], scripts=json.loads(row["scripts_json"]),
        created_at=row["created_at"], parsed_at=row["parsed_at"],
    )


class PipelineRepository:
    def __init__(self, database_path: Path) -> None:
        self.database_path = database_path

    def initialize(self) -> None:
        with connect(self.database_path) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS source_pipelines (
                    id TEXT PRIMARY KEY,
                    filename TEXT NOT NULL,
                    scripts_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    parsed_at TEXT,
                    analysis_json TEXT
                );
                CREATE INDEX IF NOT EXISTS source_pipelines_created
                ON source_pipelines (created_at DESC, id DESC);
                """)

    def add(self, record: PipelineRecord) -> None:
        with connect(self.database_path) as db:
            db.execute(
                "INSERT INTO source_pipelines (id, filename, scripts_json, created_at) VALUES (?, ?, ?, ?)",
                (record.id, record.filename, json.dumps(record.scripts), record.created_at.isoformat()),
            )

    def list(self) -> list[PipelineRecord]:
        with connect(self.database_path) as db:
            rows = db.execute("""
                SELECT id, filename, scripts_json, created_at, parsed_at
                FROM source_pipelines ORDER BY created_at DESC, id DESC LIMIT 30
                """).fetchall()
        return [pipeline_record(row) for row in rows]

    def count(self) -> int:
        with connect(self.database_path) as db:
            return db.execute("SELECT COUNT(*) FROM source_pipelines").fetchone()[0]

    def get(self, pipeline_id: str) -> tuple[PipelineRecord, str | None] | None:
        with connect(self.database_path) as db:
            row = db.execute("SELECT * FROM source_pipelines WHERE id = ?", (pipeline_id,)).fetchone()
        return (pipeline_record(row), row["analysis_json"]) if row else None

    def save_analysis(self, pipeline_id: str, analysis_json: str, parsed_at: datetime) -> None:
        with connect(self.database_path) as db:
            db.execute(
                "UPDATE source_pipelines SET analysis_json = ?, parsed_at = ? WHERE id = ?",
                (analysis_json, parsed_at.isoformat(), pipeline_id),
            )
