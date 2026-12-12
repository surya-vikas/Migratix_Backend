from contextlib import contextmanager
from datetime import datetime
from logging import getLogger
from threading import Lock
from uuid import UUID, uuid4

from backend.app.repositories.orchestrations import OrchestrationConflict, OrchestrationRepository, now
from backend.app.schemas.ir import WorkflowIR
from backend.app.schemas.migration import JobStatus
from backend.app.schemas.orchestration import ActiveMigration, Attempt, OrchestrationRun, RunStatus, Stage, StartOrchestration, Suggestion
from backend.app.schemas.verification import Fault, VerificationRequest, VerificationStatus
from backend.app.services.ir_conversion import IRConversionError
from backend.app.services.migrations import ArtifactsUnavailable, MigrationNotFound, MigrationService
from backend.app.services.pipelines import PipelineService
from backend.app.services.verification import VerificationBusy, VerificationNotFound, VerificationService, VerificationUnavailable
from backend.app.services.verification_recommendations import confidence, recommendations
from backend.app.verification.fixtures import DAG, SCRIPT, FixtureUnavailable, fixture_ir, registered_source

REGISTERED_PIPELINE = "regional_sales"
logger = getLogger("etl")


class OrchestrationService:
    def __init__(
        self, repository: OrchestrationRepository, pipelines: PipelineService,
        migrations: MigrationService, verification: VerificationService, default_retries: int,
    ) -> None:
        self.repository = repository
        self.pipelines = pipelines
        self.migrations = migrations
        self.verification = verification
        self.default_retries = default_retries
        self.slot = Lock()
        self.repository.expire_interrupted()

    def enqueue(self, request: StartOrchestration) -> OrchestrationRun:
        if request.pipeline_id:
            self.pipelines.get(str(request.pipeline_id))
        if not self.slot.acquire(blocking=False):
            raise OrchestrationConflict("Another local orchestration is already in progress.")
        try:
            stamp = now()
            run = OrchestrationRun(
                id=uuid4(), created_at=stamp, updated_at=stamp, request=request,
                retry_limit=self.default_retries if request.retry_limit is None else request.retry_limit,
                pipeline_id=request.pipeline_id,
            )
            self.repository.create(run)
            return run
        except Exception:
            self.slot.release()
            raise

    @contextmanager
    def stage(self, run: OrchestrationRun, name: str, attempt: int | None = None):
        step = Stage(name=name, status="running", attempt=attempt, started_at=now())
        run.stages.append(step)
        self.repository.save(run)
        try:
            yield step
        except Exception:
            if step.status == "running":
                step.status = "failed"
            raise
        else:
            if step.status == "running":
                step.status = "complete"
        finally:
            step.finished_at = now()
            self.repository.save(run)

    def process(self, run_id: UUID) -> None:
        try:
            run = self.repository.claim(run_id)
            try:
                self._process(run)
            except OrchestrationConflict:
                return
            except (IRConversionError, FixtureUnavailable):
                run.status = RunStatus.NEEDS_REVIEW
                run.message = "The source or intermediate representation could not be validated. Inspect the source analysis."
            except VerificationBusy:
                run.status = RunStatus.INCONCLUSIVE
                run.message = "The local Spark worker was occupied. The candidate was retained without an equivalence decision."
            except Exception as exc:
                logger.error("orchestration_stage_failed", extra={"fields": {
                    "run_id": str(run.id), "error_type": type(exc).__name__,
                }})
                run.status = RunStatus.FAILED
                run.message = "An orchestration stage failed. Completed artifacts and attempt records were retained."
            if run.status in {RunStatus.SUCCEEDED, RunStatus.AWAITING_APPROVAL}:
                return
            if run.attempts and run.attempts[-1].status in {"generating", "verifying"}:
                run.attempts[-1].status = "inconclusive" if run.status == RunStatus.INCONCLUSIVE else "execution_failed"
            if not any(step.name == "report" for step in run.stages):
                terminal = run.status
                run.status = RunStatus.RUNNING
                with self.stage(run, "report") as step:
                    step.message = "Saved the run, stage history, attempts, and available evidence."
                run.status = terminal
            self.repository.save(run)
        except OrchestrationConflict:
            return
        finally:
            self.slot.release()

    def _process(self, run: OrchestrationRun) -> None:
        approved = run.request.pipeline_id is None
        with self.stage(run, "analyze") as step:
            if approved:
                dag = registered_source(DAG).encode("utf-8")
                script = registered_source(SCRIPT).encode("utf-8")
                run.pipeline_id = UUID(self.pipelines.upload((DAG, dag), [(SCRIPT, script)]).id)
            detail = self.pipelines.parse(str(run.pipeline_id))
            analysis = detail.analysis
            if not analysis or not analysis.valid:
                step.status = "blocked"
                step.message = "Source analysis did not resolve a valid dependency graph."
                raise IRConversionError(step.message)
        with self.stage(run, "generate_ir"):
            ir = self.pipelines.workflow_ir(str(run.pipeline_id))
            run.pipeline_key = ir.pipeline.id
        with self.stage(run, "validate_ir"):
            ir = WorkflowIR.model_validate_json(ir.model_dump_json())
        fault = run.request.exercise_fault
        attempt = self._attempt(run, ir, approved, fault, "fault_rehearsal" if fault else "generated")
        remediation = next((item for item in attempt.suggestions if item.eligible_for_retry), None)
        if approved and fault and remediation and run.retry_limit > 0:
            remediation.applied_in_attempt = 2
            attempt = self._attempt(run, ir, True, None, "corrected")
        elif remediation and run.retry_limit == 0:
            run.message = "A correction is available. The retry limit was zero, so the candidate was kept for review."

        if attempt.status == "equivalent" and approved and attempt.migration_id and attempt.verification_id:
            prior = self._previous_verified(run.created_at)
            with self.stage(run, "report") as step:
                step.message = "Saved the candidate and its verification evidence for local activation."
            self.repository.finish_verified(run, attempt.migration_id, attempt.verification_id, prior)
            return

        if attempt.status == "execution_failed":
            run.status = RunStatus.FAILED
        elif attempt.status == "inconclusive":
            run.status = RunStatus.INCONCLUSIVE
        else:
            run.status = RunStatus.NEEDS_REVIEW
        run.message = run.message or attempt.message or "Review the candidate and its recorded recommendations."

    def _attempt(
        self, run: OrchestrationRun, ir: WorkflowIR, approved: bool, fault: Fault | None, candidate: str,
    ) -> Attempt:
        attempt = Attempt(number=len(run.attempts) + 1, candidate=candidate, status="generating")
        run.attempts.append(attempt)
        if candidate != "generated":
            with self.stage(run, "validate_ir", attempt.number) as step:
                ir = WorkflowIR.model_validate_json((fixture_ir(fault) if fault else ir).model_dump_json())
                step.message = (
                    "Validated the registered rehearsal mutation separately from the source IR."
                    if fault else "Restored the pinned source mapping and validated the replacement IR."
                )
        with self.stage(run, "generate_target", attempt.number) as step:
            migration = self.migrations.generate(run.pipeline_id, ir)
            attempt.migration_id = migration.id
            summary = migration.summary
            if migration.status != JobStatus.SUCCEEDED or summary is None:
                attempt.status, attempt.message = "execution_failed", "The target artifact package could not be generated."
                step.status = "failed"
                return attempt
            attempt.confidence = confidence(summary, None, eligible=False)
            if not approved or ir.pipeline.id != REGISTERED_PIPELINE:
                attempt.status = "blocked"
                attempt.message = "Static artifacts were generated. Only the registered example is approved for local execution."
                step.message = "Saved artifacts for static review."
            elif not summary.dependencies_preserved or summary.migrated_tasks != summary.total_tasks:
                attempt.status = "blocked"
                attempt.message = "The candidate has blocking mappings or unresolved dependency preservation."
        if attempt.status == "blocked":
            with self.stage(run, "execute", attempt.number) as step:
                step.status, step.message = "blocked", attempt.message
            with self.stage(run, "recommend", attempt.number):
                attempt.suggestions.append(Suggestion(
                    code="review_static_mappings", title="Review the generated mapping report",
                    action="Resolve blocking mappings and use an explicitly registered fixture before running the candidate.",
                ))
            return attempt

        attempt.status = "verifying"
        with self.stage(run, "execute", attempt.number) as step:
            report = self.verification.run(
                VerificationRequest(dataset=run.request.dataset, fault=fault),
                registered_candidate_id=migration.id,
            )
            attempt.verification_id = report.id
            if report.status == VerificationStatus.EXECUTION_FAILED:
                step.status, step.message = "failed", "Local execution failed. The verification report retains the failure."
            elif not report.cases:
                step.status, step.message = "blocked", "The verification worker did not execute a candidate."
        with self.stage(run, "verify", attempt.number) as step:
            attempt.verification_status = report.status
            eligible = (
                fault is None and report.verified_migration_job_id == migration.id and bool(report.cases)
                and all(case.status == VerificationStatus.EQUIVALENT for case in report.cases)
            )
            if report.status == VerificationStatus.EQUIVALENT:
                attempt.status = "equivalent" if eligible else "inconclusive"
                attempt.message = (
                    "Equivalent for the tested input."
                    if eligible else "The test input did not expose the registered rehearsal fault. Activation was withheld."
                )
            else:
                attempt.status = report.status.value
                attempt.message = report.message or f"Verification result: {report.status.value.replace('_', ' ')}."
            step.message = attempt.message
            attempt.confidence = confidence(summary, report.status, eligible=eligible)
        with self.stage(run, "recommend", attempt.number):
            attempt.suggestions = recommendations(report, fault)
        return attempt

    def approve(self, run_id: UUID, expected: UUID) -> OrchestrationRun:
        run = self.repository.get(run_id)
        if run.status == RunStatus.AWAITING_APPROVAL and run.activation:
            attempt = run.attempts[-1]
            if not attempt.verification_id:
                raise OrchestrationConflict("The candidate has no verification evidence.")
            try:
                report = self.verification.get(attempt.verification_id)
            except (VerificationNotFound, VerificationUnavailable) as exc:
                raise OrchestrationConflict("The saved verification evidence is unavailable.") from exc
            if (
                report.request.fault is not None or report.status != VerificationStatus.EQUIVALENT
                or report.verified_migration_job_id != run.activation.candidate_id
                or not report.cases or any(case.status != VerificationStatus.EQUIVALENT for case in report.cases)
            ):
                raise OrchestrationConflict("The saved verification does not authorize this candidate.")
            try:
                self.verification.check_saved_candidate(run.activation.candidate_id)
            except (MigrationNotFound, ArtifactsUnavailable, FixtureUnavailable, ValueError, OSError) as exc:
                raise OrchestrationConflict("The candidate artifacts changed since verification.") from exc
        return self.repository.approve(run_id, expected)

    def _previous_verified(self, before: datetime) -> ActiveMigration | None:
        if self.repository.active(REGISTERED_PIPELINE):
            return
        for record in self.verification.list():
            if record.created_at >= before or record.status != VerificationStatus.EQUIVALENT or record.request.fault is not None:
                continue
            try:
                report = self.verification.get(record.id)
            except (VerificationNotFound, VerificationUnavailable):
                continue
            migration_id = report.verified_migration_job_id or report.request.migration_job_id
            if not migration_id or not report.cases or any(case.status != VerificationStatus.EQUIVALENT for case in report.cases):
                continue
            try:
                self.verification.check_saved_candidate(migration_id)
            except (MigrationNotFound, ArtifactsUnavailable, FixtureUnavailable, ValueError, OSError):
                continue
            return ActiveMigration(
                pipeline_key=REGISTERED_PIPELINE, migration_id=migration_id,
                verification_id=record.id, updated_at=now(),
            )
        return None
