import pytest

docker = pytest.importorskip("docker")

from cloud_pipelines_backend.launchers import local_docker_launchers


class _FakeDockerClient:
    def __init__(self, version_error: Exception | None = None):
        self._version_error = version_error

    def version(self):
        if self._version_error:
            raise self._version_error
        return {"ApiVersion": "1.45"}


def test_returns_the_client_when_docker_is_reachable(monkeypatch):
    fake_client = _FakeDockerClient()
    monkeypatch.setattr(
        docker.DockerClient, "from_env", classmethod(lambda cls, **kwargs: fake_client)
    )

    assert local_docker_launchers.connect_to_local_docker() is fake_client


def test_missing_docker_socket_fails_with_a_hint(monkeypatch):
    socket_error = docker.errors.DockerException(
        "Error while fetching server API version: ('Connection aborted.',"
        " FileNotFoundError(2, 'No such file or directory'))"
    )

    def raise_socket_error(cls, **kwargs):
        raise socket_error

    monkeypatch.setattr(
        docker.DockerClient, "from_env", classmethod(raise_socket_error)
    )

    with pytest.raises(local_docker_launchers.DockerNotReachableError) as exc_info:
        local_docker_launchers.connect_to_local_docker()

    assert "DOCKER_HOST" in str(exc_info.value)
    assert "unix://$HOME/.colima/default/docker.sock" in str(exc_info.value)
    assert "docker context inspect" in str(exc_info.value)
    assert exc_info.value.__cause__ is socket_error


def test_unreachable_docker_daemon_fails_with_a_hint(monkeypatch):
    connection_error = ConnectionRefusedError("Connection refused")
    monkeypatch.setattr(
        docker.DockerClient,
        "from_env",
        classmethod(lambda cls, **kwargs: _FakeDockerClient(connection_error)),
    )

    with pytest.raises(RuntimeError) as exc_info:
        local_docker_launchers.connect_to_local_docker()

    assert "DOCKER_HOST" in str(exc_info.value)
    assert exc_info.value.__cause__ is connection_error


def test_nonexistent_docker_host_socket_fails_with_a_hint(monkeypatch, tmp_path):
    monkeypatch.setenv("DOCKER_HOST", f"unix://{tmp_path}/missing-docker.sock")

    with pytest.raises(RuntimeError, match="DOCKER_HOST") as exc_info:
        local_docker_launchers.connect_to_local_docker()

    assert isinstance(exc_info.value.__cause__, docker.errors.DockerException)
