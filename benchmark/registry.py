"""Fixed local fixtures and independently specified output expectations."""

import json
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from backend.app.core.storage import read_bounded, workspace_path
from backend.app.verification.fixtures import DAG, SCRIPT, write_inputs

ROOT = Path(__file__).resolve().parents[1]
BENCHMARK = ROOT / "benchmark"
EXAMPLES = ROOT / "examples" / "source_pipelines"


@dataclass(frozen=True)
class Fixture:
    id: str
    dag: Path
    operations: int
    script: Path | None = None
    inputs: tuple[str, ...] = ()
    output: str | None = None
    edges: tuple[tuple[str, str], ...] = ()
    expected: tuple[tuple, ...] = ()


SOURCES = BENCHMARK / "sources"
FIXTURES = (
    Fixture("original_daily_orders", EXAMPLES / "daily_orders.py", 6),
    Fixture("original_customer_snapshot", EXAMPLES / "customer_snapshot.py", 6),
    Fixture("regional_sales", EXAMPLES / DAG, 13, EXAMPLES / SCRIPT, (), "data/generated/regional_sales", (
        ("preflight.announce", "preflight.ready"), ("start", "preflight.announce"),
        ("start", "audit"), ("preflight.ready", "aggregate"), ("audit", "aggregate"),
    ), (("east", 28.75), ("north", 6.0), ("west", 0.0))),
    Fixture("daily_orders_parquet", SOURCES / "daily_orders.py", 8, SOURCES / "orders_task.py", ("orders.csv",),
            "output/daily_orders", (), (("east", 15.75), ("west", 15.0))),
    Fixture("customer_snapshot_parquet", SOURCES / "customer_snapshot.py", 6, SOURCES / "customer_task.py",
            ("customers.json", "accounts.json"), "output/customers",
            (("start", "customers_ready"), ("start", "accounts_ready"),
             ("customers_ready", "transform"), ("accounts_ready", "transform")),
            ((1, "east"), (3, None), (3, None))),
    Fixture("spark_public_people", SOURCES / "public_people.py", 4, SOURCES / "people_task.py", ("people.json",),
            "output/adults", (), (("Andy", 30),)),
    Fixture("spark_public_age_increment", SOURCES / "public_age_increment.py", 3, SOURCES / "age_task.py",
            ("people.json",), "output/ages", (), (("Michael", None), ("Andy", 31), ("Justin", 20))),
    Fixture("unsupported_deduplicate", SOURCES / "unsupported.py", 4, SOURCES / "deduplicate_task.py",
            ("duplicates.json",), "output/unique", (), ((1, "a"), (2, "b"))),
)
REGIONAL = next(fixture for fixture in FIXTURES if fixture.id == "regional_sales")
REGIONAL_NOMINAL = (("east", 16.0), ("north", 1.75), ("west", 7.5))


def normalized(path: Path) -> bytes:
    stored = workspace_path(ROOT, *path.relative_to(ROOT).parts)
    text = read_bounded(stored, 16 * 1024 * 1024).decode("utf-8")
    return text.replace("\r\n", "\n").replace("\r", "\n").encode("utf-8")


def registered_bytes(path: Path) -> bytes:
    declared = json.loads(normalized(BENCHMARK / "fixture-sha256.json"))
    expected = declared.get(path.relative_to(ROOT).as_posix())
    content = normalized(path)
    if sha256(content).hexdigest() != expected:
        raise ValueError("The benchmark fixture no longer matches its registered digest.")
    return content


def fixture_fingerprints() -> dict[str, str]:
    paths = {fixture.dag for fixture in FIXTURES} | {fixture.script for fixture in FIXTURES if fixture.script}
    paths.update(BENCHMARK / "datasets" / name for fixture in FIXTURES for name in fixture.inputs)
    return {path.relative_to(ROOT).as_posix(): sha256(normalized(path)).hexdigest() for path in sorted(paths)}


def check_fixtures() -> dict[str, str]:
    actual = fixture_fingerprints()
    declared = json.loads(normalized(BENCHMARK / "fixture-sha256.json"))
    if actual != declared:
        raise ValueError("A registered benchmark input changed. Audit and update the fixture registry before running.")
    return actual


def materialize_inputs(fixture: Fixture, scratch: Path, dataset: str) -> tuple[dict, dict]:
    inputs = scratch / "inputs"
    inputs.mkdir()
    if fixture == REGIONAL:
        return write_inputs(inputs, dataset)
    for name in fixture.inputs:
        (inputs / name).write_bytes(registered_bytes(BENCHMARK / "datasets" / name))
    return (
        {f"inputs/{name}": inputs / name for name in fixture.inputs},
        {name: sha256((inputs / name).read_bytes()).hexdigest() for name in fixture.inputs},
    )
