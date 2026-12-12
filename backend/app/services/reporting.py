from collections import Counter
from uuid import UUID

from backend.app.models.job import JobStatus, MigrationJob
from backend.app.repositories.jobs import JobRepository
from backend.app.repositories.orchestrations import OrchestrationRepository
from backend.app.schemas.migration import MappingStatus
from backend.app.schemas.orchestration import Suggestion
from backend.app.schemas.reporting import ArtifactReference, ExecutionEvidence, MigrationReport, ReportPipeline
from backend.app.schemas.verification import VerificationStatus, VerificationSummary
from backend.app.schemas.workspace import DashboardOverview, JobResponse, SOURCE_PLATFORM, TARGET_PLATFORM
from backend.app.services.migrations import ArtifactsUnavailable, MigrationService
from backend.app.services.pipelines import PipelineNotFound, PipelineService
from backend.app.services.verification import VerificationService
from backend.app.services.verification_recommendations import confidence, recommendations

REPORT_LIMITATIONS = [
    "Equivalence applies to the controlled inputs recorded in the verification evidence.",
    "Local execution is limited to the registered regional sales source and recognized generated candidates.",
    "Execution evidence comes from local PySpark. Databricks runtime behavior requires its own validation.",
]


class ReportingService:
    def __init__(
        self, jobs: JobRepository, pipelines: PipelineService, migrations: MigrationService,
        verification: VerificationService, orchestrations: OrchestrationRepository,
    ) -> None:
        self.jobs = jobs
        self.pipelines = pipelines
        self.migrations = migrations
        self.verification = verification
        self.orchestrations = orchestrations

    @staticmethod
    def job_rows(jobs: list[MigrationJob], evidence: dict[UUID, VerificationSummary]) -> list[JobResponse]:
        linked = {str(key): item for key, item in evidence.items()}
        return [
            JobResponse.model_validate(job).model_copy(update={
                "verification_id": str(linked[job.id].id),
                "verification_status": linked[job.id].status,
            }) if job.id in linked else JobResponse.model_validate(job)
            for job in jobs
        ]

    def overview(self) -> DashboardOverview:
        total, succeeded, failed = self.jobs.outcome_counts()
        jobs, _ = self.jobs.list(limit=5, offset=0, status=None)
        known = self.jobs.generated_job_ids()
        evidence = self.verification.latest_by_migration()
        recorded = Counter(report.status for key, report in evidence.items() if str(key) in known)
        counted = recorded.total()
        return DashboardOverview(
            total_pipelines=self.pipelines.repository.count(),
            total_migration_jobs=total,
            successful_migrations=succeeded,
            failed_migrations=failed,
            verification_counts={status: recorded[status] for status in VerificationStatus},
            verification_success_rate=round(100 * recorded[VerificationStatus.EQUIVALENT] / counted, 2) if counted else None,
            recent_jobs=self.job_rows(jobs, evidence),
        )

    def migration_report(self, job_id: UUID) -> MigrationReport:
        migration = self.migrations.get(job_id)
        report = MigrationReport(
            migration=migration, source_platform=SOURCE_PLATFORM, target_platform=TARGET_PLATFORM,
            limitations=REPORT_LIMITATIONS, errors=[migration.error] if migration.error else [],
        )
        try:
            detail = self.pipelines.get(str(migration.pipeline_id))
            analysis = detail.analysis
            report.pipeline = ReportPipeline(
                **detail.model_dump(exclude={"analysis"}),
                dag_id=analysis.dag.id if analysis else None,
                schedule=analysis.dag.schedule if analysis else None,
                task_count=len(analysis.tasks) if analysis else None,
            )
            if analysis:
                report.source_diagnostics = analysis.warnings
        except PipelineNotFound:
            report.errors.append("Source metadata for this migration is unavailable.")

        run = self.orchestrations.for_migration(job_id)
        attempt = next(item for item in run.attempts if item.migration_id == job_id) if run else None
        if run and attempt:
            report.orchestration_id, report.orchestration_attempt = run.id, attempt.number
            report.stages = [stage for stage in run.stages if stage.attempt in (None, attempt.number)]
            if run.activation and run.activation.candidate_id == job_id:
                report.activation = run.activation
            if attempt.message and attempt.status in {"execution_failed", "blocked", "inconclusive"}:
                report.errors.append(attempt.message)

        evidence = self.verification.latest_by_migration().get(job_id)
        if evidence:
            report.verification = self.verification.get(evidence.id)
            verification = report.verification
            if verification.status == VerificationStatus.EXECUTION_FAILED:
                execution_status = "failed"
            elif not verification.cases:
                execution_status = "inconclusive"
            else:
                execution_status = "completed"
            report.execution = ExecutionEvidence(
                status=execution_status, engine=verification.engine, runtime_version=verification.spark_version,
                recorded_cases=len(verification.cases),
                duration_seconds=round(sum(case.duration_seconds for case in verification.cases), 3)
                if verification.cases else None,
            )
            if report.verification.message and report.verification.status != VerificationStatus.EQUIVALENT:
                report.errors.append(report.verification.message)
            report.errors.extend(case.message for case in report.verification.cases if case.message)
            if attempt and attempt.verification_id == evidence.id:
                report.recommendations = attempt.suggestions
            else:
                report.recommendations = recommendations(report.verification)
        elif attempt:
            report.recommendations = attempt.suggestions

        summary = migration.summary
        if summary and migration.status == JobStatus.SUCCEEDED:
            root = f"/api/v1/migration-jobs/{job_id}"
            available = set()
            for filename in summary.generated_files:
                try:
                    self.migrations.artifact(job_id, filename)
                except ArtifactsUnavailable:
                    report.errors.append(f"Generated artifact is unavailable: {filename}")
                else:
                    available.add(filename)
            for filename in summary.generated_files:
                if filename not in available:
                    continue
                if filename == "job.json":
                    report.artifacts.append(ArtifactReference(filename=filename, download_url=f"{root}/configuration"))
                elif filename == "bundle.zip":
                    report.artifacts.append(ArtifactReference(filename=filename, download_url=f"{root}/artifacts"))
                elif "bundle.zip" in available:
                    report.artifacts.append(ArtifactReference(filename=filename, download_url=f"{root}/artifacts", archive_member=filename))
            verification = report.verification
            eligible = bool(
                verification and verification.verified_migration_job_id == job_id
                and verification.request.fault is None and verification.cases
                and all(case.status == VerificationStatus.EQUIVALENT for case in verification.cases)
            )
            report.confidence = confidence(summary, verification.status if verification else None, eligible=eligible)
            if any(status in {MappingStatus.REVIEW, MappingStatus.UNSUPPORTED} for status in summary.task_statuses.values()):
                if not any(item.code == "review_static_mappings" for item in report.recommendations):
                    report.recommendations = [*report.recommendations, Suggestion(
                        code="review_static_mappings", title="Resolve blocking task mappings",
                        action="Review the unsupported operations and resolve the affected tasks before running the candidate.",
                    )]
        report.errors = list(dict.fromkeys(report.errors))
        return report
