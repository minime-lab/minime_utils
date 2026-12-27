from unittest.mock import patch

from fastapi.testclient import TestClient

from minime_utils.apps.web import MinimeApp


@patch("minime_utils.apps.web.read_params", return_value={"limit": 5})
@patch("minime_utils.apps.logger.write_bytes")
def test_default_health_endpoint(upload, params, tmp_path, monkeypatch):
    monkeypatch.delenv("ENV", raising=False)
    (tmp_path / ".env").write_text("ENV=testing")
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname="minime-test-service"\nversion="2.0"'
    )
    (tmp_path / "settings.toml").write_text(
        '[logging]\nminio_bucket="test"\nminio_prefix="apps/example"'
    )
    app = MinimeApp(tmp_path / "src/example/app.py", title="Example")
    with TestClient(app) as client:
        assert app.env == "testing"
        assert app.params["limit"] == 5
        params.assert_called_once_with(
            bucket="minime-lab",
            key="apps/minime-test-service/params.json",
            create_if_missing=True,
        )
        assert app.local_paths.root == tmp_path
        assert app.minio_paths.paths.logs.key == "apps/example/logs"
        app.logger.info("test message")
        response = client.get("/health")
        assert upload.call_args.kwargs["bucket"] == "test"
        assert upload.call_args.kwargs["key"].startswith("apps/example/logs/")
        assert b"test message" in upload.call_args.kwargs["data"]
        assert response.status_code == 200
        assert response.json() == {"status": "ok"}
        schema = client.get("/openapi.json").json()
        assert schema["info"]["title"] == "Example"
        assert schema["info"]["version"] == "2.0"
        assert "get" in schema["paths"]["/health"]
        app.logger.info("shutdown message")
    assert b"shutdown message" in upload.call_args.kwargs["data"]
    assert not app.logger.handlers
