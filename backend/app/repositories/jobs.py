from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID

from backend.app.models.job import JobStatus, MigrationJob
from backend.app.repositories.database import connect
from backend.app.schemas.migration import MigrationResult, MigrationSummary

BLOCKING_MAPPINGS = """(
    json_extract(results.summary_json, '$.migrated_tasks') < json_extract(results.summary_json, '$.total_tasks')
    OR json_extract(results.summary_json, '$.dependencies_preserved') = 0
)"""


class JobRepository:
    def __init__(self, database_path: Path) -> None:
        self.database_path = database_path

    def initialize(self) -> None:
        with connect(self.database_path) as database:
            database.executescript("""
                CREATE TABLE IF NOT EXISTS migration_jobs (
                    id TEXT PRIMARY KEY,
                    pipeline_name TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS migration_jobs_created
                ON migration_jobs (created_at DESC, id DESC);
                CREATE TABLE IF NOT EXISTS migration_generation (
                    job_id TEXT PRIMARY KEY REFERENCES migration_jobs (id),
                    pipeline_id TEXT NOT NULL,
                    summary_json TEXT,
                    error TEXT
                );
                """)

    def check(self) -> None:
        # Read the application table so a missing schema fails readiness.
        with connect(self.database_path) as database:
            database.execute("SELECT id FROM migration_jobs LIMIT 1").fetchone()

    def count(self) -> int:
        with connect(self.database_path) as database:
            return database.execute("SELECT COUNT(*) FROM migration_jobs").fetchone()[0]

    def outcome_counts(self) -> tuple[int, int, int]:
        self.expire_interrupted()
        with connect(self.database_path) as database:
            row = database.execute(f"""
                SELECT COUNT(*) AS total,
                       COUNT(CASE WHEN jobs.status = 'succeeded'
                                  AND results.summary_json IS NOT NULL AND NOT {BLOCKING_MAPPINGS}
                             THEN 1 END) AS succeeded,
                       COUNT(CASE WHEN jobs.status = 'failed' THEN 1 END) AS failed
                FROM migration_jobs AS jobs
                LEFT JOIN migration_generation AS results ON jobs.id = results.job_id
                """).fetchone()
            return row["total"], row["succeeded"], row["failed"]

    def generated_job_ids(self) -> set[str]:
        with connect(self.database_path) as database:
            return {row["job_id"] for row in database.execute("SELECT job_id FROM migration_generation")}

    def start_generation(self, job_id: UUID, pipeline_id: UUID, pipeline_name: str, created_at: datetime) -> None:
        with connect(self.database_path) as database:
            database.execute(
                "INSERT INTO migration_jobs (id, pipeline_name, status, created_at) VALUES (?, ?, 'running', ?)",
                (str(job_id), pipeline_name, created_at.isoformat()),
            )
            database.execute(
                "INSERT INTO migration_generation (job_id, pipeline_id) VALUES (?, ?)",
                (str(job_id), str(pipeline_id)),
            )

    def finish_generation(
        self, job_id: UUID, *, summary: MigrationSummary | None = None, error: str | None = None,
    ) -> bool:
        with connect(self.database_path) as database:
            status = JobStatus.SUCCEEDED if summary is not None else JobStatus.FAILED
            updated = database.execute(
                "UPDATE migration_jobs SET status = ? WHERE id = ? AND status = 'running'",
                (status, str(job_id)),
            )
            if updated.rowcount != 1:
                return False
            database.execute(
                "UPDATE migration_generation SET summary_json = ?, error = ? WHERE job_id = ?",
                (summary.model_dump_json() if summary else None, error, str(job_id)),
            )
            return True

    def expire_interrupted(self) -> None:
        cutoff = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()
        eligible = """status = 'running' AND created_at < ?
                      AND id IN (SELECT job_id FROM migration_generation)"""
        with connect(self.database_path) as database:
            if not database.execute("SELECT 1 FROM migration_jobs WHERE " + eligible + " LIMIT 1", (cutoff,)).fetchone():
                return
            rows = database.execute(
                "UPDATE migration_jobs SET status = 'failed' WHERE " + eligible + " RETURNING id", (cutoff,),
            ).fetchall()
            database.executemany(
                "UPDATE migration_generation SET error = ? WHERE job_id = ?",
                [("Migration generation was interrupted.", row["id"]) for row in rows],
            )

    def generation(self, job_id: UUID) -> MigrationResult | None:
        self.expire_interrupted()
        with connect(self.database_path) as database:
            row = database.execute("""
                SELECT jobs.id, jobs.pipeline_name, jobs.status, jobs.created_at,
                       results.pipeline_id, results.error, results.summary_json
                FROM migration_jobs AS jobs
                INNER JOIN migration_generation AS results ON jobs.id = results.job_id
                WHERE jobs.id = ?
                """, (str(job_id),)).fetchone()
        if row is None:
            return None
        return MigrationResult(
            id=row["id"], pipeline_id=row["pipeline_id"], pipeline_name=row["pipeline_name"],
            status=row["status"], created_at=row["created_at"], error=row["error"],
            summary=MigrationSummary.model_validate_json(row["summary_json"]) if row["summary_json"] else None,
        )

    def list(
        self, *, limit: int, offset: int, status: JobStatus | None
    ) -> tuple[list[MigrationJob], int]:
        self.expire_interrupted()
        where = " WHERE jobs.status = ?" if status is not None else ""
        parameters = (status.value,) if status is not None else ()
        with connect(self.database_path) as database:
            database.execute("BEGIN")
            total = database.execute(
                "SELECT COUNT(*) FROM migration_jobs AS jobs" + where, parameters
            ).fetchone()[0]
            rows = database.execute(
                f"""SELECT jobs.id, jobs.pipeline_name, jobs.status, jobs.created_at,
                           COALESCE({BLOCKING_MAPPINGS}, 0) AS requires_review
                    FROM migration_jobs AS jobs
                    LEFT JOIN migration_generation AS results ON jobs.id = results.job_id"""
                + where + " ORDER BY jobs.created_at DESC, jobs.id DESC LIMIT ? OFFSET ?",
                (*parameters, limit, offset),
            ).fetchall()
        return [
            MigrationJob(
                id=row["id"],
                pipeline_name=row["pipeline_name"],
                status=JobStatus(row["status"]),
                created_at=datetime.fromisoformat(row["created_at"]),
                requires_review=bool(row["requires_review"]),
            )
            for row in rows
        ], total
