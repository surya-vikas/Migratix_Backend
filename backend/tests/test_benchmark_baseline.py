from uuid import uuid4

import pytest

from benchmark.baseline import BaselineUnsupported, direct_translate
from benchmark.registry import FIXTURES, check_fixtures, normalized


def test_direct_baseline_copies_sidecar_and_retains_diamond():
    fixture = next(item for item in FIXTURES if item.id == "customer_snapshot_parquet")
    script = normalized(fixture.script).decode()
    result = direct_translate(normalized(fixture.dag).decode(), {fixture.script.name: script}, uuid4())
    assert result.scripts["tasks/transform.py"] == script
    assert {(parent.task_key, task.task_key) for task in result.configuration.tasks for parent in task.depends_on} == set(fixture.edges)


def test_direct_baseline_rejects_taskflow_and_fixture_hashes_are_pinned():
    fixture = FIXTURES[0]
    with pytest.raises(BaselineUnsupported):
        direct_translate(normalized(fixture.dag).decode(), {}, uuid4())
    assert len(check_fixtures()) >= 15
