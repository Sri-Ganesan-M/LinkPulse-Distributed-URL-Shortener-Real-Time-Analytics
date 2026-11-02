from fastapi.testclient import TestClient

from url_shorten_project.main import app

client = TestClient(app)


def test_root_endpoint():

    response = client.get("/")

    assert response.status_code == 200

    assert response.json()["status"] == "running"


def test_health_endpoint():

    response = client.get("/api/v1/health/live")

    assert response.status_code == 200

    assert response.json()["status"] == "healthy"


def test_url_service_status():

    response = client.get("/api/v1/urls/status")

    assert response.status_code == 200

    assert response.json()["status"] == "not_implemented"