from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID

from backend.app.repositories.database import connect
from backend.app.schemas.orchestration import Activation, ActiveMigration, OrchestrationRun, OrchestrationSummary, RunStatus


def now() -> datetime:
    return datetime.now(timezone.utc)


class OrchestrationNotFound(LookupError):
    pass


class OrchestrationConflict(ValueError):
    pass


class OrchestrationRepository:
    def __init__(self, database_path: Path) -> None:
        self.database_path = database_path
        with connect(database_path) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS orchestration_runs (
                    id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    body TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS orchestration_created
                ON orchestration_runs (created_at DESC, id DESC);
                CREATE TABLE IF NOT EXISTS active_workflows (
                    pipeline_key TEXT PRIMARY KEY,
                    body TEXT NOT NULL
                );
                """)

    @staticmethod
    def _read(db, run_id: UUID) -> OrchestrationRun:
        row = db.execute("SELECT body FROM orchestration_runs WHERE id = ?", (str(run_id),)).fetchone()
        if not row:
            raise OrchestrationNotFound("Orchestration run was not found.")
        return OrchestrationRun.model_validate_json(row["body"])

    @staticmethod
    def _save(db, run: OrchestrationRun, expected: RunStatus | None = None) -> None:
        run.updated_at = now()
        query = "UPDATE orchestration_runs SET updated_at = ?, status = ?, body = ? WHERE id = ?"
        values = (run.updated_at.isoformat(), run.status, run.model_dump_json(), str(run.id))
        if expected is not None:
            query += " AND status = ?"
            values = (*values, expected)
        if db.execute(query, values).rowcount != 1:
            raise OrchestrationConflict("The orchestration is no longer in the expected state.")

    @staticmethod
    def _active(db, pipeline_key: str) -> ActiveMigration | None:
        row = db.execute("SELECT body FROM active_workflows WHERE pipeline_key = ?", (pipeline_key,)).fetchone()
        return ActiveMigration.model_validate_json(row["body"]) if row else None

    def create(self, run: OrchestrationRun) -> None:
        with connect(self.database_path) as db:
            db.execute(
                "INSERT INTO orchestration_runs VALUES (?, ?, ?, ?, ?)",
                (str(run.id), run.created_at.isoformat(), run.updated_at.isoformat(), run.status, run.model_dump_json()),
            )

    def get(self, run_id: UUID) -> OrchestrationRun:
        with connect(self.database_path) as db:
            return self._read(db, run_id)

    def for_migration(self, migration_id: UUID) -> OrchestrationRun | None:
        with connect(self.database_path) as db:
            row = db.execute("""
                SELECT runs.body FROM orchestration_runs AS runs, json_each(runs.body, '$.attempts') AS attempt
                WHERE json_extract(attempt.value, '$.migration_id') = ?
                ORDER BY runs.created_at DESC, runs.id DESC LIMIT 1
                """, (str(migration_id),)).fetchone()
        return OrchestrationRun.model_validate_json(row["body"]) if row else None

    def list(self) -> list[OrchestrationSummary]:
        with connect(self.database_path) as db:
            rows = db.execute("SELECT body FROM orchestration_runs ORDER BY created_at DESC, id DESC LIMIT 30").fetchall()
        return [OrchestrationSummary.model_validate_json(row["body"]) for row in rows]

    def save(self, run: OrchestrationRun) -> None:
        with connect(self.database_path) as db:
            self._save(db, run, RunStatus.RUNNING)

    def claim(self, run_id: UUID) -> OrchestrationRun:
        with connect(self.database_path) as db:
            db.execute("BEGIN IMMEDIATE")
            run = self._read(db, run_id)
            run.status = RunStatus.RUNNING
            self._save(db, run, RunStatus.QUEUED)
            return run

    def active(self, pipeline_key: str) -> ActiveMigration | None:
        with connect(self.database_path) as db:
            return self._active(db, pipeline_key)

    def expire_interrupted(self) -> None:
        cutoff = now() - timedelta(minutes=30)
        with connect(self.database_path) as db:
            where = " WHERE status IN ('queued','running') AND updated_at < ?"
            if not db.execute("SELECT 1 FROM orchestration_runs" + where + " LIMIT 1", (cutoff.isoformat(),)).fetchone():
                return
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                "SELECT body FROM orchestration_runs" + where,
                (cutoff.isoformat(),),
            ).fetchall()
            for row in rows:
                run = OrchestrationRun.model_validate_json(row["body"])
                run.status = RunStatus.FAILED
                run.message = "The orchestration stopped reporting progress before completion."
                for stage in run.stages:
                    if stage.status == "running":
                        stage.status, stage.finished_at = "failed", now()
                if run.attempts and run.attempts[-1].status in {"generating", "verifying"}:
                    run.attempts[-1].status = "execution_failed"
                self._save(db, run)

    def finish_verified(
        self, run: OrchestrationRun, migration_id: UUID, report_id: UUID, prior: ActiveMigration | None = None,
    ) -> None:
        with connect(self.database_path) as db:
            db.execute("BEGIN IMMEDIATE")
            if self._read(db, run.id).status != RunStatus.RUNNING:
                raise OrchestrationConflict("The orchestration is no longer running.")
            if prior:
                db.execute("INSERT OR IGNORE INTO active_workflows VALUES (?, ?)", (prior.pipeline_key, prior.model_dump_json()))
            current = self._active(db, run.pipeline_key)
            if current:
                run.status = RunStatus.AWAITING_APPROVAL
                run.activation = Activation(decision="pending", candidate_id=migration_id, previous_id=current.migration_id)
                run.message = "The candidate passed verification. Replacing the active migration requires approval."
            else:
                active = ActiveMigration(
                    pipeline_key=run.pipeline_key, migration_id=migration_id,
                    verification_id=report_id, run_id=run.id, updated_at=now(),
                )
                db.execute("INSERT INTO active_workflows VALUES (?, ?)", (run.pipeline_key, active.model_dump_json()))
                run.status = RunStatus.SUCCEEDED
                run.activation = Activation(decision="initial", candidate_id=migration_id, decided_at=now())
                run.message = "The candidate passed verification and became the active local migration."
            self._save(db, run, RunStatus.RUNNING)

    def approve(self, run_id: UUID, expected: UUID) -> OrchestrationRun:
        stale = False
        with connect(self.database_path) as db:
            db.execute("BEGIN IMMEDIATE")
            run = self._read(db, run_id)
            approval = run.activation
            if approval and approval.decision == "approved" and approval.previous_id == expected:
                return run
            if run.status != RunStatus.AWAITING_APPROVAL or not approval:
                raise OrchestrationConflict("The run has no verified replacement awaiting approval.")
            current = self._active(db, run.pipeline_key)
            if current is None:
                raise OrchestrationConflict("The active migration is unavailable.")
            if current.migration_id != expected or approval.previous_id != expected:
                approval.previous_id = current.migration_id
                self._save(db, run)
                stale = True
            else:
                attempt = run.attempts[-1]
                if attempt.status != "equivalent" or attempt.migration_id != approval.candidate_id or not attempt.verification_id:
                    raise OrchestrationConflict("The candidate has no successful verification record.")
                active = ActiveMigration(
                    pipeline_key=run.pipeline_key, migration_id=attempt.migration_id,
                    verification_id=attempt.verification_id, run_id=run.id, updated_at=now(),
                )
                db.execute("UPDATE active_workflows SET body = ? WHERE pipeline_key = ?", (active.model_dump_json(), run.pipeline_key))
                approval.decision, approval.decided_at = "approved", now()
                run.status = RunStatus.SUCCEEDED
                run.message = "The verified candidate replaced the active migration after approval. The previous artifacts were kept."
                self._save(db, run)
        if stale:
            raise OrchestrationConflict("The active migration changed. Review the updated candidate before approving again.")
        return run
