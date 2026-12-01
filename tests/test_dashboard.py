import uuid
import httpx
import pytest

from taskforge.api import app, lifespan


@pytest.fixture
async def api_client():
    async with lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


async def test_dashboard_serves_html(api_client: httpx.AsyncClient):
    """GET /dashboard should return the observability HTML page."""
    resp = await api_client.get("/dashboard")
    assert resp.status_code == 200
    assert "text/html" in resp.headers["content-type"]
    assert "TaskForge Observability" in resp.text


async def test_list_jobs_filters_by_queue_and_status(api_client: httpx.AsyncClient):
    """GET /jobs should return recently enqueued jobs filtered by queue_name and status."""
    queue_name = f"test_dash_{uuid.uuid4().hex[:8]}"

    create_resp = await api_client.post(
        "/jobs",
        json={"job_type": "index_doc", "payload": {"doc": 1}, "queue_name": queue_name},
    )
    job_id = create_resp.json()["job_id"]

    list_resp = await api_client.get(f"/jobs?queue_name={queue_name}&status=pending")
    assert list_resp.status_code == 200
    jobs = list_resp.json()
    assert len(jobs) == 1
    assert jobs[0]["id"] == job_id
    assert jobs[0]["job_type"] == "index_doc"