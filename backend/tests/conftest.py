import pytest
from fastapi.testclient import TestClient

from backend.app.core.config import Settings
from backend.app.main import create_app


@pytest.fixture
def settings(tmp_path):
    return Settings(data_dir=tmp_path / "data", environment="test")


@pytest.fixture
def client(settings):
    with TestClient(create_app(settings), base_url="http://localhost", client=("127.0.0.1", 50000)) as test_client:
        yield test_client
