from uuid import UUID

from fastapi import APIRouter, HTTPException, Request, status
from python_multipart.exceptions import MultipartParseError
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import UploadFile

from backend.app.api.routes import CurrentWorkspace
from backend.app.core.storage import read_bounded, workspace_path
from backend.app.schemas.ir import WorkflowIR
from backend.app.schemas.pipeline import DependencyGraph, Diagnostic, PipelineDetail, PipelineRecord
from backend.app.schemas.workspace import ErrorResponse
from backend.app.services.pipelines import MAX_SCRIPTS, PipelineNotFound
from backend.app.services.static_source import MAX_FILE_BYTES, SourceError

router = APIRouter(prefix="/api/v1", tags=["Source analysis"])


@router.get("/pipelines")
def list_pipelines(workspace: CurrentWorkspace) -> list[PipelineRecord]:
    return workspace.pipelines.repository.list()


@router.post(
    "/pipelines",
    status_code=status.HTTP_201_CREATED,
    openapi_extra={"requestBody": {"required": True, "content": {"multipart/form-data": {"schema": {
        "type": "object",
        "required": ["dag"],
        "properties": {
            "dag": {"type": "string", "format": "binary"},
            "scripts": {"type": "array", "items": {"type": "string", "format": "binary"}, "maxItems": MAX_SCRIPTS},
        },
    }}}}},
)
async def upload_pipeline(request: Request, workspace: CurrentWorkspace) -> PipelineRecord:
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "multipart/form-data":
        raise HTTPException(415, "Upload a multipart form with a DAG and optional scripts.")
    try:
        return await read_upload(request, workspace)
    except MultipartParseError as exc:
        raise HTTPException(400, "The multipart source upload is malformed.") from exc


async def read_upload(request: Request, workspace: CurrentWorkspace) -> PipelineRecord:
    async with request.form(max_files=MAX_SCRIPTS + 1, max_fields=0) as form:
        dags = form.getlist("dag")
        scripts = form.getlist("scripts")
        if (
            len(dags) != 1 or len(scripts) > MAX_SCRIPTS
            or set(form) - {"dag", "scripts"}
            or not all(isinstance(file, UploadFile) for file in [*dags, *scripts])
        ):
            raise SourceError("Provide one DAG file and up to four optional scripts.")

        async def read(file: UploadFile) -> tuple[str, bytes]:
            content = await file.read(MAX_FILE_BYTES + 1)
            if len(content) > MAX_FILE_BYTES:
                raise HTTPException(413, "Each Python source file must be at most 256 KiB.")
            return file.filename or "", content

        dag = await read(dags[0])
        sidecars = [await read(file) for file in scripts]
    return await run_in_threadpool(workspace.pipelines.upload, dag, sidecars)


@router.post("/examples/{example_id}/analyze", status_code=status.HTTP_201_CREATED)
def analyze_example(example_id: str, workspace: CurrentWorkspace) -> PipelineDetail:
    example = next((item for item in workspace.examples if item.id == example_id), None)
    if not example:
        raise PipelineNotFound("Example pipeline was not found.")
    root = workspace.settings.examples_dir.resolve()

    def read(filename: str) -> tuple[str, bytes]:
        try:
            return filename, read_bounded(workspace_path(root, filename), MAX_FILE_BYTES)
        except OSError as exc:
            raise PipelineNotFound("Example source file was not found.") from exc

    record = workspace.pipelines.upload(read(example.file_name), [read(name) for name in example.scripts])
    return workspace.pipelines.parse(record.id)


@router.post("/pipelines/{pipeline_id}/parse")
def parse_pipeline(pipeline_id: UUID, workspace: CurrentWorkspace) -> PipelineDetail:
    return workspace.pipelines.parse(str(pipeline_id))


@router.get("/pipelines/{pipeline_id}")
def get_pipeline(pipeline_id: UUID, workspace: CurrentWorkspace) -> PipelineDetail:
    return workspace.pipelines.get(str(pipeline_id))


@router.get("/pipelines/{pipeline_id}/graph")
def get_graph(pipeline_id: UUID, workspace: CurrentWorkspace) -> DependencyGraph:
    return workspace.pipelines.analysis(str(pipeline_id)).graph


@router.get("/pipelines/{pipeline_id}/warnings")
def get_warnings(pipeline_id: UUID, workspace: CurrentWorkspace) -> list[Diagnostic]:
    return workspace.pipelines.analysis(str(pipeline_id)).warnings


@router.get("/pipelines/{pipeline_id}/ir", responses={409: {"model": ErrorResponse}, 422: {"model": ErrorResponse}})
def get_ir(pipeline_id: UUID, workspace: CurrentWorkspace) -> WorkflowIR:
    return workspace.pipelines.workflow_ir(str(pipeline_id))
