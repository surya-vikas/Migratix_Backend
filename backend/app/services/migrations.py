import logging
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4
from zipfile import ZIP_DEFLATED, ZipFile
from pydantic import ValidationError

from backend.app.core.storage import StoragePathError, read_bounded, workspace_path
from backend.app.repositories.jobs import JobRepository
from backend.app.schemas.ir import WorkflowIR
from backend.app.schemas.migration import DatabricksJob, MigrationResult
from backend.app.services.databricks_generator import generate_databricks
from backend.app.services.pipelines import PipelineService
from backend.app.services.target_expressions import MappingError, SECRET_PATTERN, check_sensitive

logger = logging.getLogger("etl.migrations")
ARTIFACT_NAME = re.compile(r"(?:job\.json|summary\.json|bundle\.zip|tasks/[A-Za-z0-9_-]{1,100}\.py)\Z")
MAX_ARTIFACT_BYTES = 16 * 1024 * 1024


class MigrationNotFound(LookupError):
    pass


class ArtifactsUnavailable(LookupError):
    pass


class MigrationService:
    def __init__(self, jobs: JobRepository, pipelines: PipelineService, generated_dir: Path) -> None:
        self.jobs = jobs
        self.pipelines = pipelines
        self.root = workspace_path(generated_dir, "migrations")
        self.root.mkdir(exist_ok=True, mode=0o700)

    def start(self, pipeline_id: UUID) -> MigrationResult:
        ir = self.pipelines.workflow_ir(str(pipeline_id))
        return self.generate(pipeline_id, ir)

    def generate(
        self, pipeline_id: UUID, ir: WorkflowIR,
    ) -> MigrationResult:
        check_sensitive(ir.pipeline.id)
        job_id = uuid4()
        self.jobs.start_generation(job_id, pipeline_id, ir.pipeline.id, datetime.now(timezone.utc))
        reserved = False
        try:
            directory = workspace_path(self.root, str(job_id))
            package = generate_databricks(ir, job_id)
            files = {
                "job.json": package.configuration.model_dump_json(indent=2, exclude_none=True) + "\n",
                "summary.json": package.summary.model_dump_json(indent=2, exclude_none=True) + "\n",
                **package.scripts,
            }
            if any(SECRET_PATTERN.search(content) for content in files.values()):
                raise MappingError("Credential-like content was excluded from generated artifacts.")
            if sum(len(content.encode("utf-8")) for content in files.values()) > MAX_ARTIFACT_BYTES:
                raise MappingError("Generated files exceeded the package size limit.")
            directory.mkdir(exist_ok=False, mode=0o700)
            reserved = True
            (directory / "tasks").mkdir()
            for name, content in files.items():
                if not ARTIFACT_NAME.fullmatch(name):
                    raise MappingError("A generated artifact name was rejected.")
                with workspace_path(directory, *name.split("/")).open("x", encoding="utf-8", newline="\n") as stream:
                    stream.write(content)
            with ZipFile(directory / "bundle.zip", "x", compression=ZIP_DEFLATED) as archive:
                for name, content in files.items():
                    archive.writestr(name, content)
            if not self.jobs.finish_generation(job_id, summary=package.summary):
                shutil.rmtree(directory, ignore_errors=True)
        except Exception as exc:
            if reserved:
                shutil.rmtree(directory, ignore_errors=True)
            failure = str(exc) if isinstance(exc, MappingError) else "Could not generate the artifact bundle."
            logger.error("migration_generation_failed", extra={"fields": {"error_type": type(exc).__name__}})
            self.jobs.finish_generation(job_id, error=failure)
        return self.get(job_id)

    def get(self, job_id: UUID) -> MigrationResult:
        result = self.jobs.generation(job_id)
        if result is None:
            raise MigrationNotFound("Migration job was not found.")
        return result

    def artifact(self, job_id: UUID, filename: str) -> Path:
        result = self.get(job_id)
        if not ARTIFACT_NAME.fullmatch(filename) or not result.summary or filename not in result.summary.generated_files:
            raise ArtifactsUnavailable("Generated artifacts are unavailable for this job.")
        try:
            artifact = workspace_path(self.root, str(job_id), *filename.split("/"))
        except StoragePathError as exc:
            raise ArtifactsUnavailable("The generated artifact path is invalid.") from exc
        if not artifact.is_file():
            raise ArtifactsUnavailable("The generated artifact is missing.")
        return artifact

    def artifact_bytes(self, job_id: UUID, filename: str, limit: int = MAX_ARTIFACT_BYTES) -> bytes:
        try:
            return read_bounded(self.artifact(job_id, filename), limit)
        except OSError as exc:
            raise ArtifactsUnavailable("The generated artifact could not be read within the size limit.") from exc

    def configuration(self, job_id: UUID) -> DatabricksJob:
        try:
            return DatabricksJob.model_validate_json(self.artifact_bytes(job_id, "job.json"))
        except ValidationError as exc:
            raise ArtifactsUnavailable("The saved migration configuration is invalid.") from exc
