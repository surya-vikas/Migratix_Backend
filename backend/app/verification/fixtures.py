"""Registered source code and deterministic mutations for the local benchmark."""

import hashlib
from pathlib import Path
from uuid import UUID

from backend.app.core.storage import read_bounded, workspace_path
from backend.app.schemas.verification import Fault, OperationTrace, VerificationStatus
from backend.app.services.airflow_parser import AirflowParser
from backend.app.services.databricks_generator import generate_databricks
from backend.app.services.ir_conversion import to_workflow_ir
from backend.app.services.static_source import MAX_FILE_BYTES, Source

FIXTURES = Path(__file__).resolve().parents[3] / "examples" / "source_pipelines"
PUBLIC_INPUTS = FIXTURES.parents[1] / "demo" / "datasets" / "noaa"
PUBLIC_FINGERPRINTS = {
    "orders.csv": "09bf76feab584dc0e3aab7eeba705c84752835c4aa417548f57c0011ab4dbe08",
    "regions.json": "715dcc35c26928ad835b2d48cf2f9dd28dba821d63d60cc2628ff1357dcd3ebb",
}
DAG = "regional_sales_dag.py"
SCRIPT = "regional_sales_transform.py"
FINGERPRINTS = {
    DAG: "4eca2ad2dfd025a6ed32de0fddf6c97c2cd3e318a1c46cada1c541c80fe68e98",
    SCRIPT: "3eaea8a54dd5070c49e4f34aca325db6184c3eccb183469f3735af04ec4a0374",
}
# Hashes cover normalized UTF-8 fixture text so Windows line endings are immaterial.
MUTATIONS = {
    Fault.FILTER_OPERATOR: ('.where(F.col("status") == "completed")', '.where(F.col("status") != "completed")'),
    Fault.MISSING_TRANSFORMATION: ('.where(F.col("status") == "completed")', ''),
    Fault.JOIN_CONDITION: ('.join(regions, "region_id", "inner")', '.join(regions, F.col("status") == regions["region_id"], "inner")'),
    Fault.AGGREGATION: ('F.sum("amount").alias("total_sales")', 'F.max("amount").alias("total_sales")'),
    Fault.TYPE_CONVERSION: ('.cast("double")', '.cast("decimal(12,1)")'),
    Fault.MISSING_COLUMN: ('result.write.mode', 'result.drop("total_sales").write.mode'),
    Fault.NULL_HANDLING: ('.fillna({"amount": 0.0})', '.fillna({"amount": 99.0})'),
}
ORDERS = {
    "edge": (
        "region_id,amount,status\n"
        "1,12.75,completed\n1,12.75,completed\n1,3.25,completed\n"
        "1,80.0,cancelled\n2,,completed\n2,,completed\n2,7.5,pending\n"
        "3,4.25,completed\n3,1.75,completed\n99,61.5,completed\n"
    ),
    "nominal": (
        "region_id,amount,status\n"
        "1,12.75,completed\n1,3.25,completed\n2,7.5,completed\n3,1.75,completed\n"
    ),
}
REGIONS = (
    '{"region_id":"1","region":"east"}\n'
    '{"region_id":"2","region":"west"}\n'
    '{"region_id":"3","region":"north"}\n'
)


class FixtureUnavailable(ValueError):
    pass


def registered_source(filename: str) -> str:
    if filename not in FINGERPRINTS:
        raise FixtureUnavailable("The requested source is not registered.")
    try:
        content = read_bounded(workspace_path(FIXTURES, filename), MAX_FILE_BYTES)
        text = content.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
    except (OSError, UnicodeDecodeError) as exc:
        raise FixtureUnavailable("The registered source fixture is unavailable.") from exc
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    if digest != FINGERPRINTS[filename]:
        raise FixtureUnavailable("The registered source fixture changed. Review and register it before execution.")
    return text


def case_id(dataset: str, fault: Fault | None) -> str:
    return f"{dataset}-{fault.value if fault else 'baseline'}"


def expected_outcome(dataset: str, fault: Fault | None) -> VerificationStatus:
    if fault is None or (dataset in {"nominal", "public"} and fault in {Fault.MISSING_TRANSFORMATION, Fault.NULL_HANDLING}):
        return VerificationStatus.EQUIVALENT
    return VerificationStatus.NOT_EQUIVALENT


def fixture_ir(fault: Fault | None = None):
    dag = registered_source(DAG)
    script = registered_source(SCRIPT)
    if fault is not None:
        original, replacement = MUTATIONS[fault]
        if script.count(original) != 1:
            raise FixtureUnavailable("The registered fault no longer targets exactly one source expression.")
        script = script.replace(original, replacement, 1)
    analysis = AirflowParser(
        Source.read(DAG, dag.encode("utf-8")),
        {SCRIPT: Source.read(SCRIPT, script.encode("utf-8"))},
    ).parse()
    return to_workflow_ir(analysis)


def build_fixture(job_id: UUID, fault: Fault | None = None):
    ir = fixture_ir(fault)
    package = generate_databricks(ir, job_id)
    trace = [
        OperationTrace(operation=op.kind, file=op.source.file, line=op.source.end_line or op.source.line, expression=op.expression)
        for task in ir.tasks for op in task.operations
    ]
    return package, trace


def write_inputs(directory: Path, dataset: str) -> tuple[dict[str, Path], dict[str, str]]:
    if dataset == "public":
        inputs = {}
        for name, expected in PUBLIC_FINGERPRINTS.items():
            try:
                content = read_bounded(workspace_path(PUBLIC_INPUTS, name), MAX_FILE_BYTES)
                text = content.decode("utf-8").replace("\r\n", "\n").replace("\r", "\n")
            except (OSError, UnicodeDecodeError) as exc:
                raise FixtureUnavailable("The registered public dataset is unavailable.") from exc
            content = text.encode("utf-8")
            if hashlib.sha256(content).hexdigest() != expected:
                raise FixtureUnavailable("The registered public dataset no longer matches its approved fingerprint.")
            inputs[name] = content
    else:
        inputs = {"orders.csv": ORDERS[dataset].encode("utf-8"), "regions.json": REGIONS.encode("utf-8")}
    locations, hashes = {}, {}
    for name, data in inputs.items():
        file = directory / name
        file.write_bytes(data)
        locations[f"data/datasets/{name}"] = file
        hashes[name] = hashlib.sha256(data).hexdigest()
    return locations, hashes
