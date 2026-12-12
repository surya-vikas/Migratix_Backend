import re
import shutil
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from threading import Lock
from uuid import uuid4

from backend.app.core.storage import StoragePathError, read_bounded, workspace_path
from backend.app.repositories.pipelines import PipelineRepository
from backend.app.schemas.ir import WorkflowIR
from backend.app.schemas.pipeline import PipelineAnalysis, PipelineDetail, PipelineRecord
from backend.app.services.airflow_parser import AirflowParser
from backend.app.services.ir_conversion import to_workflow_ir
from backend.app.services.static_source import MAX_FILE_BYTES, Source, SourceError
from backend.app.services.target_expressions import SECRET_PATTERN

PYTHON_FILENAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,115}\.py\Z", re.IGNORECASE)
MAX_SCRIPTS = 4
MAX_BATCH_BYTES = 1024 * 1024
MAX_CACHED_ANALYSIS_BYTES = 1024 * 1024


@lru_cache(maxsize=8)
def _checked_source(name: str, content: bytes) -> Source:
    source = Source.read(name, content)
    if SECRET_PATTERN.search(content.decode("utf-8-sig")):
        raise SourceError("The source bundle contains credential-like content.")
    # Both analyzers treat these trees as read-only.
    return source


@lru_cache(maxsize=8)
def _cached_ir(analysis_json: str) -> str | None:
    analysis = PipelineAnalysis.model_validate_json(analysis_json)
    if analysis.valid and analysis.lineage_version != 2:
        return None
    return to_workflow_ir(analysis).model_dump_json()


class PipelineNotFound(LookupError):
    pass


class AnalysisPending(LookupError):
    pass


class PipelineService:
    def __init__(self, database_path: Path, upload_dir: Path) -> None:
        self.repository = PipelineRepository(database_path)
        self.repository.initialize()
        self.upload_dir = upload_dir
        self._parse_locks = tuple(Lock() for _ in range(32))

    def upload(self, dag: tuple[str, bytes], scripts: list[tuple[str, bytes]]) -> PipelineRecord:
        if len(scripts) > MAX_SCRIPTS:
            raise SourceError("Provide no more than four optional transformation scripts.")
        files = [dag, *scripts]
        names = [name for name, _ in files]
        if len({name.casefold() for name in names}) != len(names):
            raise SourceError("DAG and script names must be unique.")
        if sum(len(content) for _, content in files) > MAX_BATCH_BYTES:
            raise SourceError("The complete source bundle must be at most 1 MiB.")
        for name, content in files:
            if not PYTHON_FILENAME.fullmatch(name):
                raise SourceError("Use a plain .py filename containing only letters, digits, dot, dash, or underscore.")
            _checked_source(name, content)

        pipeline_id = str(uuid4())
        record = PipelineRecord(
            id=pipeline_id, filename=dag[0], scripts=[name for name, _ in scripts],
            created_at=datetime.now(timezone.utc),
        )
        directory = workspace_path(self.upload_dir, pipeline_id)
        directory.mkdir(mode=0o700)
        try:
            (directory / "dag.py").write_bytes(dag[1])
            for index, (_, content) in enumerate(scripts):
                (directory / f"script-{index}.py").write_bytes(content)
            self.repository.add(record)
        except Exception:
            shutil.rmtree(directory, ignore_errors=True)
            raise
        return record

    def parse(self, pipeline_id: str) -> PipelineDetail:
        lock = self._parse_locks[hash(pipeline_id) % len(self._parse_locks)]
        with lock:
            record = self.get(pipeline_id)
            if record.analysis is not None:
                return record
            analysis, analysis_json = self.inspect_sources(record)
            parsed_at = datetime.now(timezone.utc)
            self.repository.save_analysis(record.id, analysis_json, parsed_at)
            return record.model_copy(update={"analysis": analysis, "parsed_at": parsed_at})

    def inspect_sources(self, record: PipelineRecord) -> tuple[PipelineAnalysis, str]:
        def read(name: str, stored_name: str) -> Source:
            try:
                content = read_bounded(workspace_path(self.upload_dir, record.id, stored_name), MAX_FILE_BYTES)
                return _checked_source(name, content)
            except (StoragePathError, FileNotFoundError, UnicodeDecodeError) as exc:
                raise SourceError("A stored source file is unavailable or invalid.") from exc

        source = read(record.filename, "dag.py")
        scripts = {
            name: read(name, f"script-{index}.py")
            for index, name in enumerate(record.scripts)
        }
        analysis = AirflowParser(source, scripts).parse()
        serialized = analysis.model_dump_json()
        if len(serialized.encode("utf-8")) > 8 * MAX_BATCH_BYTES:
            raise SourceError("The structured analysis exceeds the result size limit.")
        return analysis, serialized

    def get(self, pipeline_id: str) -> PipelineDetail:
        row = self.repository.get(pipeline_id)
        if row is None:
            raise PipelineNotFound("Source pipeline was not found.")
        record, analysis = row
        return PipelineDetail(
            **record.model_dump(),
            analysis=PipelineAnalysis.model_validate_json(analysis) if analysis else None,
        )

    def analysis(self, pipeline_id: str) -> PipelineAnalysis:
        detail = self.get(pipeline_id)
        if detail.analysis is None:
            raise AnalysisPending("Parse the source pipeline before retrieving analysis.")
        return detail.analysis

    def matches_source(self, pipeline_id: str, dag: tuple[str, str], script: tuple[str, str]) -> bool:
        row = self.repository.get(pipeline_id)
        if row is None:
            return False
        record, _ = row
        if record.filename != dag[0] or record.scripts != [script[0]]:
            return False
        for filename, expected in (("dag.py", dag[1]), ("script-0.py", script[1])):
            content = read_bounded(workspace_path(self.upload_dir, pipeline_id, filename), MAX_FILE_BYTES)
            text = content.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n")
            if text != expected:
                return False
        return True

    def workflow_ir(self, pipeline_id: str) -> WorkflowIR:
        row = self.repository.get(pipeline_id)
        if row is None:
            raise PipelineNotFound("Source pipeline was not found.")
        record, serialized = row
        if serialized is None:
            raise AnalysisPending("Parse the source pipeline before retrieving its IR.")
        if len(serialized.encode("utf-8")) <= MAX_CACHED_ANALYSIS_BYTES:
            cached = _cached_ir(serialized)
            if cached is not None:
                return WorkflowIR.model_validate_json(cached)
        analysis = PipelineAnalysis.model_validate_json(serialized)
        if analysis.valid and analysis.lineage_version != 2:
            analysis, _ = self.inspect_sources(record)
        return to_workflow_ir(analysis)
