from fastapi.testclient import TestClient

from url_shorten_project.main import app

client = TestClient(app)


def test_health_check():

    response = client.get("/health/live")

    assert response.status_code == 200

    assert response.json() == {
        "status": "healthy"
    }