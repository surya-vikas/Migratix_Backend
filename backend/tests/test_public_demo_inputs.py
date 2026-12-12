import csv
from pathlib import Path

import pytest

from backend.app.schemas.orchestration import StartOrchestration
from backend.app.schemas.verification import Fault, VerificationRequest, VerificationStatus
from backend.app.verification import fixtures


def test_public_demo_materialization_preserves_noaa_measurements(tmp_path: Path):
    paths, hashes = fixtures.write_inputs(tmp_path, "public")
    with (fixtures.PUBLIC_INPUTS / "source.csv").open(encoding="utf-8", newline="") as raw:
        source = [(row["STATION"], row["PRCP"], row["DATE"]) for row in csv.DictReader(raw)]
    with paths["data/datasets/orders.csv"].open(encoding="utf-8", newline="") as prepared:
        rows = list(csv.DictReader(prepared))
    assert source == [(row["region_id"], row["amount"], row["observation_date"]) for row in rows]
    assert len(rows) == 30 and len({row["region_id"] for row in rows}) == 3
    assert {row["status"] for row in rows} == {"completed"}
    assert hashes == fixtures.PUBLIC_FINGERPRINTS
    assert VerificationRequest(dataset="public").dataset == StartOrchestration(dataset="public").dataset == "public"
    assert fixtures.expected_outcome("public", Fault.AGGREGATION) == VerificationStatus.NOT_EQUIVALENT


def test_changed_public_inputs_are_refused(tmp_path: Path, monkeypatch):
    inputs = tmp_path / "input"
    inputs.mkdir()
    (inputs / "orders.csv").write_text("region_id,amount,status\n", encoding="utf-8")
    monkeypatch.setattr(fixtures, "PUBLIC_INPUTS", inputs)
    output = tmp_path / "output"
    output.mkdir()
    with pytest.raises(fixtures.FixtureUnavailable, match="fingerprint"):
        fixtures.write_inputs(output, "public")
    assert list(output.iterdir()) == []
