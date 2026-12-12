from pydantic import TypeAdapter

from backend.app.core.config import Settings
from backend.app.core.storage import read_bounded, workspace_path
from backend.app.repositories.jobs import JobRepository
from backend.app.repositories.orchestrations import OrchestrationRepository
from backend.app.schemas.workspace import ExamplePipeline, ProjectStatus
from backend.app.services.pipelines import PipelineService
from backend.app.services.migrations import MigrationService
from backend.app.services.verification import VerificationService
from backend.app.services.orchestration import OrchestrationService
from backend.app.services.reporting import ReportingService


class Workspace:
    def __init__(self, settings: Settings) -> None:
        settings = settings.model_copy(update={"data_dir": settings.data_dir.resolve()})
        self.settings = settings
        settings.prepare_storage()
        self.jobs = JobRepository(settings.database_path)
        self.jobs.initialize()
        self.jobs.expire_interrupted()
        self.pipelines = PipelineService(settings.database_path, settings.data_dir / "uploads")
        self.migrations = MigrationService(self.jobs, self.pipelines, settings.data_dir / "generated")
        self.verification = VerificationService(settings.data_dir / "reports", self.migrations)
        orchestration_repository = OrchestrationRepository(settings.database_path)
        self.orchestration = OrchestrationService(
            orchestration_repository, self.pipelines, self.migrations,
            self.verification, settings.orchestration_retry_limit,
        )
        self.reporting = ReportingService(
            self.jobs, self.pipelines, self.migrations, self.verification, orchestration_repository,
        )
        catalog = workspace_path(settings.examples_dir.resolve(), "catalog.json")
        self.examples = TypeAdapter(list[ExamplePipeline]).validate_json(read_bounded(catalog, 1024 * 1024))

    def status(self) -> ProjectStatus:
        return ProjectStatus(
            name=self.settings.name,
            version=self.settings.version,
            environment=self.settings.environment,
            example_count=len(self.examples),
            migration_job_count=self.jobs.count(),
        )
