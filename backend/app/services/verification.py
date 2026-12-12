import os
import shutil
import signal
import subprocess
import sys
from io import BytesIO
from datetime import datetime, timezone
from logging import getLogger
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from uuid import UUID, uuid4
from zipfile import BadZipFile, ZipFile

from backend.app.core.storage import read_bounded, workspace_path
from backend.app.schemas.verification import Fault, Rules, VerificationReport, VerificationRequest, VerificationStatus, VerificationSummary
from backend.app.services.migrations import ArtifactsUnavailable, MigrationNotFound, MigrationService
from backend.app.verification.fixtures import DAG, SCRIPT, FixtureUnavailable, build_fixture, registered_source

PROJECT_ROOT = Path(__file__).resolve().parents[3]
RUN_TIMEOUT_SECONDS = 240
MAX_REPORT_BYTES = 8 * 1024 * 1024
MAX_REGISTERED_BUNDLE_BYTES = 1024 * 1024
WORKER_BOOTSTRAP = (
    "import runpy, sys; sys.path.insert(0, sys.argv.pop(1)); "
    "runpy.run_module('backend.app.verification.worker', run_name='__main__')"
)
logger = getLogger("etl")


class VerificationNotFound(LookupError):
    pass


class VerificationBusy(RuntimeError):
    pass


class VerificationUnavailable(ValueError):
    pass


class VerificationService:
    def __init__(self, reports: Path, migrations: MigrationService) -> None:
        self.root = workspace_path(reports, "verifications")
        self.root.mkdir(exist_ok=True, mode=0o700)
        self.migrations = migrations
        self.slot = Lock()

    def list(self) -> list[VerificationSummary]:
        return sorted(self._summaries(), key=lambda item: (item.created_at, item.id), reverse=True)[:30]

    def _summaries(self):
        try:
            directories = list(workspace_path(self.root.parent, self.root.name).iterdir())
        except OSError as exc:
            raise VerificationUnavailable("Verification history is unavailable.") from exc
        skipped = 0
        for directory in directories:
            try:
                report_id = UUID(directory.name)
                record = VerificationSummary.model_validate_json(self._read(report_id))
                if record.id != report_id:
                    raise ValueError("Inconsistent report identity.")
                yield record
            except (VerificationNotFound, VerificationUnavailable, ValueError):
                skipped += 1
        if skipped:
            logger.warning("verification_history_records_skipped", extra={"fields": {"count": skipped}})

    def latest_by_migration(self) -> dict[UUID, VerificationSummary]:
        results: dict[UUID, VerificationSummary] = {}
        for record in self._summaries():
            candidate_id = record.migration_id
            if candidate_id is None:
                continue
            current = results.get(candidate_id)
            if current is None or (record.created_at, record.id) > (current.created_at, current.id):
                results[candidate_id] = record
        return results

    def _read(self, report_id: UUID) -> bytes:
        try:
            return read_bounded(workspace_path(self.root, str(report_id), "report.json"), MAX_REPORT_BYTES)
        except FileNotFoundError as exc:
            raise VerificationNotFound("Verification report was not found.") from exc
        except OSError as exc:
            raise VerificationUnavailable("The stored verification report is unavailable.") from exc

    def get(self, report_id: UUID) -> VerificationReport:
        content = self._read(report_id)
        try:
            report = VerificationReport.model_validate_json(content)
            if report.id != report_id:
                raise ValueError("Inconsistent report identity.")
            return report
        except ValueError as exc:
            raise VerificationUnavailable("The stored verification report is invalid.") from exc

    def run(self, request: VerificationRequest, *, registered_candidate_id: UUID | None = None) -> VerificationReport:
        if not self.slot.acquire(blocking=False):
            raise VerificationBusy("A local Spark verification is in progress.")
        try:
            try:
                report = self._verify(request, registered_candidate_id)
            except OSError as exc:
                raise VerificationUnavailable("The local verification runtime could not be prepared.") from exc
            report.candidate_migration_job_id = registered_candidate_id or request.migration_job_id
            directory = workspace_path(self.root, str(report.id))
            content = (report.model_dump_json(indent=2) + "\n").encode("utf-8")
            if len(content) > MAX_REPORT_BYTES:
                raise VerificationUnavailable("The verification report exceeds the supported size.")
            try:
                directory.mkdir(mode=0o700)
            except OSError as exc:
                raise VerificationUnavailable("The verification report location could not be created.") from exc
            pending = directory / "report.pending"
            try:
                with pending.open("xb") as file:
                    file.write(content)
                pending.replace(directory / "report.json")
            except OSError as exc:
                shutil.rmtree(directory, ignore_errors=True)
                raise VerificationUnavailable("The verification report could not be saved.") from exc
            return report
        finally:
            self.slot.release()

    def _verify(self, request: VerificationRequest, registered_candidate_id: UUID | None) -> VerificationReport:
        report_id, created_at = uuid4(), datetime.now(timezone.utc)
        candidate_id = registered_candidate_id or request.migration_job_id

        def failed(status: VerificationStatus, message: str) -> VerificationReport:
            return VerificationReport(
                id=report_id, created_at=created_at, request=request, rules=Rules(strategy=request.strategy),
                status=status, message=message,
            )

        if candidate_id:
            try:
                self.check_saved_candidate(candidate_id, request.fault)
            except (MigrationNotFound, ArtifactsUnavailable, FixtureUnavailable, ValueError, OSError):
                return failed(
                    VerificationStatus.INCONCLUSIVE,
                    "The saved source or artifacts did not match the registered regional sales workflow. No candidate was executed.",
                )

        if os.name != "posix":
            return failed(VerificationStatus.INCONCLUSIVE, "Local verification requires the approved Ubuntu or POSIX test runtime.")

        with TemporaryDirectory(prefix="etl-verify-worker-", dir="/tmp") as scratch:
            staging = Path(scratch)
            output = staging / "report.json"
            for directory in ("temp", "home", "spark"):
                (staging / directory).mkdir(mode=0o700)
            env = {
                "PATH": os.pathsep.join((str(Path(sys.executable).parent), "/usr/bin", "/bin")),
                "HOME": str(staging / "home"),
                "TMPDIR": str(staging / "temp"),
                "SPARK_LOCAL_DIRS": str(staging / "spark"),
                "SPARK_LOCAL_IP": "127.0.0.1",
                "PYSPARK_PYTHON": sys.executable,
                "TZ": "UTC",
                "LANG": "C.UTF-8",
                "JAVA_TOOL_OPTIONS": f"-Duser.home={staging / 'home'} -Djava.io.tmpdir={staging / 'temp'}",
                "PYSPARK_SUBMIT_ARGS": (
                    "--master local[1] --driver-memory 512m "
                    "--conf spark.driver.bindAddress=127.0.0.1 --conf spark.driver.host=127.0.0.1 pyspark-shell"
                ),
            }
            if java_home := os.environ.get("JAVA_HOME"):
                env["JAVA_HOME"] = java_home
            try:
                with subprocess.Popen(
                    [
                        sys.executable, "-I", "-c", WORKER_BOOTSTRAP, str(PROJECT_ROOT), str(report_id),
                        request.model_dump_json(), created_at.isoformat(), str(output), str(candidate_id or ""),
                    ],
                    cwd=scratch, env=env, stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    start_new_session=True,
                ) as worker:
                    try:
                        result = worker.wait(timeout=RUN_TIMEOUT_SECONDS)
                    except subprocess.TimeoutExpired:
                        return failed(VerificationStatus.EXECUTION_FAILED, "The local Spark run exceeded its time limit.")
                    finally:
                        try:
                            os.killpg(worker.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                if result != 0:
                    return failed(VerificationStatus.EXECUTION_FAILED, "The local Spark worker could not complete.")
                report = VerificationReport.model_validate_json(read_bounded(output, MAX_REPORT_BYTES))
                if report.id != report_id or report.request != request or report.created_at != created_at:
                    raise ValueError("Invalid worker report identity.")
                if report.cases and report.status != VerificationStatus.EXECUTION_FAILED:
                    report.verified_migration_job_id = candidate_id
                return report
            except (OSError, ValueError):
                return failed(VerificationStatus.EXECUTION_FAILED, "The local Spark verification report could not be produced.")

    def check_saved_candidate(self, job_id: UUID, fault: Fault | None = None) -> None:
        migration = self.migrations.get(job_id)
        if not self.migrations.pipelines.matches_source(
            str(migration.pipeline_id), (DAG, registered_source(DAG)), (SCRIPT, registered_source(SCRIPT)),
        ):
            raise FixtureUnavailable("The saved source differs from the registered fixture.")
        package, _ = build_fixture(job_id, fault)
        expected_files = {
            "job.json": package.configuration.model_dump_json(indent=2, exclude_none=True) + "\n",
            **package.scripts,
        }
        for name, content in expected_files.items():
            expected = content.encode("utf-8")
            if self.migrations.artifact_bytes(job_id, name, limit=len(expected)) != expected:
                raise FixtureUnavailable("A saved executable artifact differs from the registered fixture.")
        try:
            content = self.migrations.artifact_bytes(job_id, "bundle.zip", limit=MAX_REGISTERED_BUNDLE_BYTES)
            with ZipFile(BytesIO(content)) as bundle:
                if sorted(bundle.namelist()) != sorted([*expected_files, "summary.json"]):
                    raise FixtureUnavailable("The downloadable bundle contains unexpected files.")
                for name, content in expected_files.items():
                    expected = content.encode("utf-8")
                    member = bundle.getinfo(name)
                    if member.file_size != len(expected) or bundle.read(member) != expected:
                        raise FixtureUnavailable("A downloadable executable artifact differs from the registered fixture.")
        except (BadZipFile, RuntimeError, NotImplementedError) as exc:
            raise FixtureUnavailable("The downloadable bundle could not be checked.") from exc
