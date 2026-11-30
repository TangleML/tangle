import fastapi
import pytest
from fastapi import testclient

from cloud_pipelines_backend import local_web_app_static_files

INDEX_HTML = "<!doctype html><title>Web app</title>"
ASSET_JS = "console.log('app');"
BROWSER_NAVIGATION_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
}


@pytest.fixture
def web_app_dir(tmp_path):
    (tmp_path / "index.html").write_text(INDEX_HTML)
    (tmp_path / "assets").mkdir()
    (tmp_path / "assets" / "app.js").write_text(ASSET_JS)
    return tmp_path


def _create_client(web_app_dir) -> testclient.TestClient:
    app = fastapi.FastAPI()

    @app.get("/api/pipeline_runs/")
    def list_pipeline_runs():
        return {"pipeline_runs": []}

    @app.get("/services/ping")
    def ping():
        return {}

    app.mount(
        "/",
        local_web_app_static_files.SinglePageAppStaticFiles(
            directory=web_app_dir, html=True
        ),
        name="static",
    )
    return testclient.TestClient(app)


@pytest.fixture
def client(web_app_dir) -> testclient.TestClient:
    return _create_client(web_app_dir)


@pytest.mark.parametrize("path", ["/", "/runs", "/runs/abc", "/editor/My%20pipeline"])
def test_web_app_page_serves_index_html(client, path):
    response = client.get(path)

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert response.text == INDEX_HTML


def test_browser_navigation_to_a_page_with_a_dot_serves_index_html(client):
    response = client.get("/editor/pipeline.v2", headers=BROWSER_NAVIGATION_HEADERS)

    assert response.status_code == 200
    assert response.text == INDEX_HTML


def test_existing_asset_is_served(client):
    response = client.get("/assets/app.js")

    assert response.status_code == 200
    assert response.text == ASSET_JS


@pytest.mark.parametrize("path", ["/assets/missing.js", "/favicon.ico"])
def test_missing_asset_is_not_found(client, path):
    response = client.get(path)

    assert response.status_code == 404


def test_api_route_still_works(client):
    response = client.get("/api/pipeline_runs/")

    assert response.status_code == 200
    assert response.json() == {"pipeline_runs": []}


@pytest.mark.parametrize("path", ["/api/x", "/api/pipeline_runs/abc", "/services/x"])
@pytest.mark.parametrize("headers", [{}, BROWSER_NAVIGATION_HEADERS])
def test_unknown_backend_path_is_not_found(client, path, headers):
    response = client.get(path, headers=headers)

    assert response.status_code == 404
    assert response.text != INDEX_HTML


@pytest.mark.parametrize("path", ["/docs", "/openapi.json"])
def test_api_docs_still_work(client, path):
    response = client.get(path)

    assert response.status_code == 200
    assert response.text != INDEX_HTML


def test_non_get_request_to_a_page_is_not_allowed(client):
    response = client.post("/runs/abc")

    assert response.status_code == 405


def test_custom_not_found_page_is_kept_for_assets_but_not_for_pages(web_app_dir):
    (web_app_dir / "404.html").write_text("Not found page")
    client = _create_client(web_app_dir)

    page_response = client.get("/runs/abc")
    asset_response = client.get("/assets/missing.js")

    assert page_response.status_code == 200
    assert page_response.text == INDEX_HTML
    assert asset_response.status_code == 404
    assert asset_response.text == "Not found page"
