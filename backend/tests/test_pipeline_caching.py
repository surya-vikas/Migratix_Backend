from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from backend.app.services import pipelines
from backend.app.services.static_source import SourceError


def test_parse_reuses_checked_tree_and_rejects_changed_bytes(client, settings, monkeypatch):
    service = client.app.state.workspace.pipelines
    read = pipelines.Source.read
    calls = []

    def count_read(name, content):
        calls.append((name, content))
        return read(name, content)

    monkeypatch.setattr(pipelines.Source, "read", count_read)
    payload = b"from airflow import DAG\nwith DAG('cache_bytes_test'):\n    pass\n"
    first = service.upload(("cache_bytes_test.py", payload), [])
    service.parse(first.id)
    assert calls == [("cache_bytes_test.py", payload)]

    second = service.upload(("cache_bytes_test.py", payload), [])
    stored = settings.data_dir / "uploads" / second.id / "dag.py"
    stored.write_bytes(b"def broken(:")
    with pytest.raises(SourceError, match="invalid Python syntax"):
        service.parse(second.id)


def test_concurrent_requests_parse_the_same_bundle_once(client, monkeypatch):
    service = client.app.state.workspace.pipelines
    record = service.upload(("concurrent.py", b"from airflow import DAG\nwith DAG('concurrent'):\n    pass\n"), [])
    inspect = service.inspect_sources
    analyzed = []
    barrier = Barrier(2)

    def observe(record):
        analyzed.append(record.id)
        return inspect(record)

    def parse():
        barrier.wait(timeout=5)
        return service.parse(record.id)

    monkeypatch.setattr(service, "inspect_sources", observe)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.submit(parse), pool.submit(parse)
        assert first.result() == second.result()
    assert analyzed == [record.id]


def test_cached_ir_is_isolated_from_caller_mutation(client, monkeypatch):
    service = client.app.state.workspace.pipelines
    source = b"""from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
with DAG("cached_ir_unique"):
    task = EmptyOperator(task_id="original_task")
"""
    record = service.upload(("cache_ir.py", source), [])
    service.parse(record.id)
    convert = pipelines.to_workflow_ir
    observed = []

    def count_conversion(analysis):
        observed.append(analysis.dag.id)
        return convert(analysis)

    monkeypatch.setattr(pipelines, "to_workflow_ir", count_conversion)
    first = service.workflow_ir(record.id)
    expected = first.model_dump_json()
    first.tasks.clear()
    assert service.workflow_ir(record.id).model_dump_json() == expected
    assert observed == ["cached_ir_unique"]
