import sqlite3

from backend.app.core.config import Settings
from backend.app.models.job import JobStatus
from backend.app.repositories.jobs import JobRepository


def test_settings_read_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("ETL_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("ETL_ENVIRONMENT", "test")
    monkeypatch.setenv("ETL_CORS_ORIGINS", " https://local.example, http://localhost:5173 ")
    settings = Settings.from_environment()
    assert settings.environment == "test"
    assert settings.database_path == tmp_path / "metadata.sqlite3"
    assert settings.cors_origins == ("https://local.example", "http://localhost:5173")


def test_repository_initialization_preserves_rows_and_filters(settings):
    settings.prepare_storage()
    repository = JobRepository(settings.database_path)
    repository.initialize()
    with sqlite3.connect(settings.database_path) as connection:
        connection.executemany(
            "INSERT INTO migration_jobs VALUES (?, ?, ?, ?)",
            [
                ("1", "Orders", "queued", "2026-12-01T09:00:00+00:00"),
                ("2", "Customers", "failed", "2026-12-02T09:00:00+00:00"),
                ("3", "Inventory", "queued", "2026-12-03T09:00:00+00:00"),
            ],
        )
    repository.initialize()
    repository.check()
    assert repository.count() == 3
    jobs, total = repository.list(limit=1, offset=1, status=JobStatus.QUEUED)
    assert total == 2
    assert [job.pipeline_name for job in jobs] == ["Orders"]
