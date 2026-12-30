"""Exercise installed images and controlled faults in a uniquely named Compose project."""

import base64
import hashlib
import json
import os
import secrets
import socket
import subprocess  # noqa: S404 - Only fixed Docker and local test commands are executed.
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

import pytest

from tests.fixtures import youtube_handoff_limits as long_media
from tests.fixtures.controlled_converter import MAX_MP3_BYTES
from tests.fixtures.controlled_mp3_conversion import URL as CONTROLLED_MP3_URL
from tests.fixtures.youtube_conversion import URL as YOUTUBE_URL
from tests.fixtures.youtube_live_fixture import (
    ABORT_VIDEO,
    CANCEL_VIDEO,
    CDN,
    FIXTURE_IP,
    OVERSIZE_VIDEO,
    SLOW_VIDEO,
    STALL_VIDEO,
    WEB,
)

pytestmark = pytest.mark.skipif(
    os.getenv("UVIBE_CONTAINER_TESTS") != "1",
    reason="requires Docker and built verification images",
)
ROOT = Path(__file__).resolve().parents[2]
BLOCK = b"Uvibe conversion output\n"
PYTHON = "/app/.venv/bin/python"
PROBE = "c94cec376877446dbf5db308a488c6a9"


def eventually[T](fetch: Callable[[], T], predicate: Callable[[T], bool], timeout: float = 15) -> T:
    deadline = time.monotonic() + timeout
    while True:
        result = fetch()
        if predicate(result):
            return result
        if time.monotonic() >= deadline:
            pytest.fail(f"condition not reached, last result: {result}")
        time.sleep(0.06)


@dataclass
class Project:
    name: str
    env_file: Path
    port: int
    env: dict[str, str] = field(repr=False)
    overlays: tuple[str, ...] = ()

    def docker(
        self,
        *args: str,
        stdin: str | None = None,
        check: bool = True,
        merge_output: bool = False,
        timeout: int = 120,
    ) -> str:
        result = subprocess.run(  # noqa: S603 - Executable and arguments belong to this test suite.
            ["docker", *args],
            cwd=ROOT,
            env=self.env,
            input=stdin,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT if merge_output else subprocess.PIPE,
            text=True,
            timeout=timeout,
            check=False,
        )
        if check and result.returncode:
            pytest.fail(f"Docker returned {result.returncode}\n{result.stdout}\n{result.stderr}")
        return result.stdout.strip()

    def compose(self, *args: str, stdin: str | None = None, check: bool = True) -> str:
        return self.docker(
            "compose",
            *self.overlays,
            "--env-file",
            str(self.env_file),
            "-p",
            self.name,
            "--profile",
            "processing",
            "--profile",
            "setup",
            *args,
            stdin=stdin,
            check=check,
        )

    def sql(self, statement: str) -> str:
        return self.compose(
            "exec",
            "-T",
            "db",
            "sh",
            "-ec",
            'PGPASSWORD="$POSTGRES_PASSWORD" psql -X -qAt -v ON_ERROR_STOP=1 '
            '-h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
            stdin=statement,
        )

    def http(
        self,
        path: str,
        *,
        method: str = "GET",
        key: str | None = None,
        repetitions: int = 3,
        media: dict[str, str] | None = None,
    ) -> tuple[int, bytes]:
        status, _, payload = self.http_response(
            path, method=method, key=key, repetitions=repetitions, media=media
        )
        return status, payload

    def http_response(
        self,
        path: str,
        *,
        method: str = "GET",
        key: str | None = None,
        repetitions: int = 3,
        media: dict[str, str] | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        body = (
            json.dumps(media if media is not None else {"repetitions": repetitions}).encode()
            if key
            else None
        )
        req = Request(
            f"http://127.0.0.1:{self.port}{path}",
            method=method,
            data=body,
            headers={"Idempotency-Key": key, "Content-Type": "application/json"} if key else {},
        )
        try:
            with urlopen(req, timeout=15) as result:  # noqa: S310 - Fixed loopback test port.
                return (
                    result.status,
                    {k.lower(): v for k, v in result.headers.items()},
                    result.read(),
                )
        except HTTPError as exc:
            with exc:
                return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()
        except OSError:
            return 0, {}, b""

    def submit(self, key: str, media: dict[str, str] | None = None) -> UUID:
        code, data = self.http("/conversions", method="POST", key=key, media=media)
        assert code == 202, (
            code,
            data,
            self.compose("logs", "--no-log-prefix", "--tail", "12", "api", "maintenance"),
        )
        record = json.loads(data)
        assert record["state"] == "queued"
        assert set(record) == {"id", "state", "created_at", "updated_at", "failure", "result_url"}
        return UUID(record["id"])

    def state(self, job: UUID) -> str:
        code, data = self.http(f"/conversions/{job}")
        assert code == 200, (code, data)
        return str(json.loads(data)["state"])

    def identifier(self, service: str) -> str:
        return self.compose("ps", "-a", "-q", service)

    def kill_main(self, container: str) -> None:
        self.docker(
            "exec",
            container,
            "sh",
            "-c",
            'read -r pid rest < /proc/1/task/1/children; kill -KILL "$pid"',
            check=False,
        )
        assert self.docker("wait", container) == "137"
        assert self.docker("inspect", "--format", "{{.State.Pid}}", container) == "0"


@contextmanager
def disposable_project(home: Path) -> Iterator[Project]:
    with socket.socket() as port:
        port.bind(("127.0.0.1", 0))
        port_number = port.getsockname()[1]
    env_file = home / "compose.env"
    env_file.touch(mode=0o600)
    keys = (
        "POSTGRES_PASSWORD",
        "UVIBE_MIGRATOR_PASSWORD",
        "UVIBE_API_PASSWORD",
        "UVIBE_WORKER_PASSWORD",
        "UVIBE_MAINTENANCE_PASSWORD",
    )
    env = os.environ | {key: secrets.token_hex(24) for key in keys}
    env |= {
        "UVIBE_IMAGE": os.getenv("UVIBE_IMAGE", "uvibe-durable-check:local"),
        "UVIBE_WORKER_IMAGE": os.getenv("UVIBE_WORKER_IMAGE", "uvibe-multimedia-check:local"),
        "UVIBE_EXECUTOR_IMAGE": os.getenv("UVIBE_EXECUTOR_IMAGE", "uvibe-executor-check:local"),
        "UVIBE_ENVIRONMENT": "local",
        "UVIBE_HTTP_PORT": str(port_number),
        "UVIBE_TRUSTED_JOBS": "true",
        "UVIBE_RETENTION_SECONDS": "0",
    }
    env_file.write_text("\n".join(f"{key}={env[key]}" for key in keys) + "\n")
    sandbox = Project(f"uvibe-ci-{secrets.token_hex(5)}", env_file, port_number, env)
    try:
        sandbox.compose("up", "--no-build", "-d", "--wait", "db")
        sandbox.compose("up", "--no-build", "-d", "api")
        eventually(lambda: sandbox.http("/health/live")[0], lambda code: code == 200)
        assert sandbox.http("/health/ready")[0] == 503
        sandbox.compose("run", "--rm", "--no-deps", "provision")
        applied = sandbox.compose("run", "--rm", "--no-deps", "migrate")
        assert applied.splitlines() == [
            "Applied queue 3.12.0",
            "Applied business 001",
            "Applied business 002",
            "Applied business 003",
            "Applied business 004",
            "Applied business 005",
            "Applied business 006",
            "Applied business 007",
            "Applied business 008",
            "Applied business 009",
            "Applied business 010",
            "Applied business 011",
            "Applied business 012",
            "Applied business 013",
            "Applied business 014",
            "Applied business 015",
        ]
        eventually(lambda: sandbox.http("/health/ready")[0], lambda code: code == 200)
        code, data = sandbox.http("/conversions", method="POST", key="pending-storage-audit")
        assert code == 503 and json.loads(data)["detail"] == "Local conversion capacity unavailable"
        sandbox.compose(
            "run",
            "--rm",
            "--no-deps",
            "maintenance",
            PYTHON,
            "-m",
            "uvibe.bootstrap.maintenance",
            "once",
        )
        yield sandbox
    finally:
        try:
            sandbox.compose("down", "--volumes", "--remove-orphans", "--timeout", "5")
        finally:
            env_file.unlink(missing_ok=True)


@pytest.fixture(scope="module")
def project(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Project]:
    with disposable_project(tmp_path_factory.mktemp("compose")) as sandbox:
        yield sandbox


@pytest.fixture
def fault_project(tmp_path: Path) -> Iterator[Project]:
    with disposable_project(tmp_path) as sandbox:
        yield sandbox


def test_durable_http_and_permissions(project: Project) -> None:
    project.compose("up", "--no-build", "-d", "--wait", "worker", "maintenance")
    worker = project.identifier("worker")
    inspection = json.loads(project.docker("inspect", worker))[0]
    host = inspection["HostConfig"]
    assert host["Init"] and not host["Privileged"] and host["PidMode"] == ""
    assert host["ReadonlyRootfs"] and host["PidsLimit"] == 64
    assert host["Memory"] == 192 * 1024 * 1024 and host["NanoCpus"] == 1_000_000_000
    assert set(host["CapAdd"]) == {"CAP_SETUID", "CAP_SETGID", "CAP_KILL"}
    db = json.loads(project.docker("inspect", project.identifier("db")))[0]
    assert not db["HostConfig"]["PortBindings"]
    api = json.loads(project.docker("inspect", project.identifier("api")))[0]
    assert api["HostConfig"]["PortBindings"]["8000/tcp"][0]["HostIp"] == "127.0.0.1"
    assert {mount["Destination"]: mount["RW"] for mount in api["Mounts"]}["/state"] is False
    assert all(mount["Destination"] != "/var/run/docker.sock" for mount in inspection["Mounts"])

    for role in ("uvibe_api", "uvibe_worker", "uvibe_maintenance"):
        assert (
            project.sql(
                f"SELECT has_table_privilege('{role}', 'uvibe.acquisitions', "
                "'SELECT,INSERT,UPDATE');"
            )
            == "f"
        )

    job = project.submit("flow")
    assert eventually(lambda: project.state(job), lambda value: value == "succeeded") == "succeeded"
    path = f"/conversions/{job}"
    assert project.http(f"{path}/result") == (200, BLOCK * 3)
    status, data = project.http("/conversions", method="POST", key="flow")
    assert status == 202 and json.loads(data)["id"] == str(job)
    assert project.http("/conversions", method="POST", key="flow", repetitions=5)[0] == 409
    assert json.loads(project.http(f"{path}/cancel", method="POST")[1])["state"] == "succeeded"
    artifact = project.sql(f"SELECT artifact_id FROM uvibe.jobs WHERE id='{job}';")
    assert (
        project.sql(f"SELECT sha256 FROM uvibe.artifacts WHERE id='{artifact}';")
        == hashlib.sha256(BLOCK * 3).hexdigest()
    )
    mode = project.compose(
        "exec", "-T", "worker", "stat", "-c", "%u:%g:%a", f"/state/objects/{UUID(artifact).hex}"
    )
    assert mode == "0:10001:440"
    repeated = project.compose("run", "--rm", "--no-deps", "migrate")
    assert not repeated
    project.compose("stop", "worker", "maintenance")
    assert project.docker("inspect", "--format", "{{.State.ExitCode}}", worker) == "0"
    project.compose("stop", "db")
    assert project.http("/health/live")[0] == 200
    assert project.http("/health/ready")[0] == 503
    assert project.http(f"{path}/result")[0] == 503
    project.compose("up", "--no-build", "-d", "--wait", "db")
    eventually(lambda: project.http("/health/ready")[0], lambda value: value == 200)
    assert project.http(f"{path}/result") == (200, BLOCK * 3)
    assert (
        project.sql("SHOW fsync; SHOW synchronous_commit; SHOW full_page_writes;") == "on\non\non"
    )
    services = ("worker", "api", "maintenance")
    previous = {service: project.identifier(service) for service in services}
    project.compose("up", "--no-build", "-d", "--wait", "--force-recreate", *services)
    assert all(project.identifier(service) != container for service, container in previous.items())
    assert project.http(f"{path}/result") == (200, BLOCK * 3)
    volume = project.docker("volume", "inspect", f"{project.name}_artifacts")
    volume_spec = json.loads(volume)[0]
    assert volume_spec["Driver"] == "local" and not volume_spec["Options"]
    topology = project.compose(
        "exec",
        "-T",
        "worker",
        "sh",
        "-ec",
        """awk '$5=="/state" {print $5,$6,$(NF-2),$NF}' /proc/self/mountinfo
           stat -f -c '%T %S %b %a %c %d' /state""",
    )
    print(f"Artifact mount and capacity probe\n{topology}")
    project.compose("stop", "worker", "maintenance")
    object_path = f"/state/objects/{UUID(artifact).hex}"
    project.compose(
        "run",
        "--rm",
        "--no-deps",
        "--entrypoint",
        "mv",
        "worker",
        object_path,
        object_path + ".held",
    )
    assert project.http(f"{path}/result") == (503, b'{"detail":"Committed result unavailable"}')
    project.compose(
        "run",
        "--rm",
        "--no-deps",
        "--entrypoint",
        "mv",
        "worker",
        object_path + ".held",
        object_path,
    )
    # Inject corruption after the result was consumed, limited to the disposable volume.
    project.compose(
        "run",
        "--rm",
        "--no-deps",
        "--entrypoint",
        "sh",
        "worker",
        "-ec",
        f"chmod 640 /state/objects/{UUID(artifact).hex}; "
        f"printf X | dd of=/state/objects/{UUID(artifact).hex} "
        "bs=1 count=1 conv=notrunc status=none",
    )
    assert project.http(f"{path}/result")[0] == 503
    queued = project.submit("cancel-queued")
    for _ in range(2):
        status, data = project.http(f"/conversions/{queued}/cancel", method="POST")
        assert status == 200 and json.loads(data)["state"] == "cancelled"


def test_http_expiration_preserves_conversion_history(project: Project) -> None:
    project.compose("up", "--no-build", "-d", "--wait", "worker", "maintenance")
    job = project.submit("lifecycle-http", {"operation": "wav-to-mp3", "fixture": "tone-wav"})
    path = f"/conversions/{job}"
    assert (
        eventually(lambda: project.state(job), lambda value: value in {"succeeded", "failed"})
        == "succeeded"
    )
    expires_at = datetime.fromisoformat(
        project.sql(f"SELECT expires_at FROM uvibe.artifacts WHERE job_id = '{job}';")
    )
    result_url = f"http://127.0.0.1:{project.port}{path}/result"
    with urlopen(result_url, timeout=5) as response:  # noqa: S310 - Fixed loopback test route.
        assert response.status == 200
        output = response.read()
        assert 0 < len(output) <= 65536
        header = response.headers["Uvibe-Result-Expires-At"]
        assert header is not None and "T" in header and header.endswith("Z")
        assert datetime.fromisoformat(header) == expires_at
    before = json.loads(project.http(path)[1])
    project.compose("stop", "worker", "maintenance")
    project.sql(f"""
        UPDATE uvibe.artifacts SET expires_at = NULL, delete_check_at = NULL
        WHERE job_id = '{job}';
    """)
    with urlopen(result_url, timeout=5) as response:  # noqa: S310 - Fixed loopback test route.
        assert response.status == 200
        assert "Uvibe-Result-Expires-At" not in response.headers
        assert response.read() == output
    project.sql(f"""
        UPDATE uvibe.artifacts SET published_at = clock_timestamp() - interval '2 hours',
            expires_at = clock_timestamp() - interval '1 hour',
            delete_check_at = clock_timestamp() - interval '1 hour' + interval '1 second'
        WHERE job_id = '{job}';
    """)
    assert project.http(f"{path}/result")[0] == 410
    assert json.loads(project.http(path)[1]) == before | {"result_url": None}
    project.compose(
        "run",
        "--rm",
        "--no-deps",
        "maintenance",
        PYTHON,
        "-m",
        "uvibe.bootstrap.maintenance",
        "once",
    )
    assert (
        project.sql(f"""
        SELECT (a.deleted_at IS NOT NULL), t.reserved FROM uvibe.artifacts a
        JOIN uvibe.attempts t ON t.artifact_id = a.id WHERE a.job_id = '{job}';
    """)
        == "t|f"
    )
    assert project.http(f"{path}/result")[0] == 410
    assert json.loads(project.http(path)[1]) == before | {"result_url": None}


def test_existing_schema_upgrade_preserves_retained_artifacts(project: Project) -> None:
    project.sql("CREATE DATABASE uvibe_upgrade;")
    project.compose(
        "run", "--rm", "--no-deps", "-e", "UVIBE_DATABASE_NAME=uvibe_upgrade", "provision"
    )
    previous_image = project.env["UVIBE_IMAGE"]
    project.env["UVIBE_IMAGE"] = os.getenv("UVIBE_VERIFICATION_IMAGE", "uvibe-durable-tests:local")
    try:
        project.compose(
            "run",
            "--rm",
            "--no-deps",
            "-e",
            "UVIBE_DATABASE_NAME=uvibe_upgrade",
            "migrate",
            PYTHON,
            "tests/fixtures/legacy_schema.py",
        )
    finally:
        project.env["UVIBE_IMAGE"] = previous_image
    command = ("run", "--rm", "--no-deps", "-e", "UVIBE_DATABASE_NAME=uvibe_upgrade", "migrate")
    assert project.compose(*command).splitlines() == [
        "Applied business 002",
        "Applied business 003",
        "Applied business 004",
        "Applied business 005",
        "Applied business 006",
        "Applied business 007",
        "Applied business 008",
        "Applied business 009",
        "Applied business 010",
        "Applied business 011",
        "Applied business 012",
        "Applied business 013",
        "Applied business 014",
        "Applied business 015",
    ]
    assert not project.compose(*command)
    assert project.sql(r"""
        \connect uvibe_upgrade
        SELECT j.state, (a.published_at = j.updated_at), (a.expires_at IS NULL),
               (a.deleted_at IS NULL), t.reserved
        FROM uvibe.jobs j JOIN uvibe.attempts t ON (t.job_id, t.generation) = (j.id, j.generation)
        LEFT JOIN uvibe.artifacts a ON a.id = j.artifact_id ORDER BY j.state;
    """).splitlines()[-3:] == ["failed||t|t|t", "queued||t|t|t", "succeeded|t|t|t|t"]


@pytest.mark.parametrize("after_commit", [False, True], ids=["before-commit", "before-queue-ack"])
def test_confirmed_worker_crash(project: Project, after_commit: bool) -> None:
    media = {"operation": "remux-mp4", "fixture": "av-mkv"}
    job = project.submit(f"crash-{after_commit}", None if after_commit else media)
    relation = "uvibe_queue.procrastinate_jobs" if after_commit else "uvibe.artifacts"
    event = "UPDATE" if after_commit else "INSERT"
    when = "WHEN (NEW.status = 'succeeded')" if after_commit else ""
    project.sql(f"""
        CREATE FUNCTION uvibe.pause_crash() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM pg_sleep(60);
          RETURN NEW;
        END $$;
        CREATE TRIGGER crash_barrier BEFORE {event} ON {relation} FOR EACH ROW
        {when} EXECUTE FUNCTION uvibe.pause_crash();
    """)
    project.compose("up", "--no-build", "-d", "worker")
    worker = project.identifier("worker")
    boundary = ""
    try:
        eventually(
            lambda: project.sql("""
                SELECT count(*) FROM pg_stat_activity
                WHERE usename='uvibe_worker' AND wait_event='PgSleep';
            """),
            lambda count: count == "1",
        )
        state = project.state(job)
        assert state == ("succeeded" if after_commit else "running")
        boundary = project.sql(f"SELECT boundary_id FROM uvibe.attempts WHERE job_id='{job}';")
        artifact = project.sql(f"SELECT artifact_id FROM uvibe.attempts WHERE job_id='{job}';")
        old_dispatch = project.sql(f"SELECT dispatch_id FROM uvibe.attempts WHERE job_id='{job}';")
        size = int(
            project.compose(
                "exec", "-T", "worker", "stat", "-c", "%s", f"/state/objects/{UUID(artifact).hex}"
            )
        )
        assert size == len(BLOCK) * 3 if after_commit else 0 < size <= 65536
        assert project.http(f"/conversions/{job}/result")[0] == (200 if after_commit else 409)
        project.kill_main(worker)
    finally:
        project.sql(f"DROP TRIGGER crash_barrier ON {relation}; DROP FUNCTION uvibe.pause_crash();")

    # Age only this test row for deterministic coordinator eligibility.
    project.sql(f"""
        UPDATE uvibe.jobs SET next_check_at = clock_timestamp()
          WHERE id='{job}' AND state='running';
        UPDATE uvibe_queue.procrastinate_workers SET last_heartbeat = now() - interval '1 day'
          WHERE id = (SELECT worker_id FROM uvibe_queue.procrastinate_jobs
                      WHERE id={int(old_dispatch)});
    """)
    project.compose(
        "run",
        "--rm",
        "--no-deps",
        "maintenance",
        PYTHON,
        "-m",
        "uvibe.bootstrap.maintenance",
        "once",
    )
    assert project.sql(f"""
        SELECT status FROM uvibe_queue.procrastinate_jobs WHERE id={int(old_dispatch)};
    """) == ("succeeded" if after_commit else "failed")
    assert project.sql(f"""
        SELECT exited_at IS NULL FROM uvibe.attempts WHERE dispatch_id={int(old_dispatch)};
    """) == ("f" if after_commit else "t")
    project.compose(
        "run",
        "--rm",
        "--no-deps",
        "maintenance",
        PYTHON,
        "-m",
        "uvibe.bootstrap.maintenance",
        "record-exit",
        "--verified-boundary",
        boundary,
    )
    project.sql(
        f"UPDATE uvibe.attempts SET cleanup_at=now() WHERE dispatch_id={int(old_dispatch)};"
    )
    project.compose(
        "run",
        "--rm",
        "--no-deps",
        "maintenance",
        PYTHON,
        "-m",
        "uvibe.bootstrap.maintenance",
        "once",
    )
    if not after_commit:
        assert project.sql(f"SELECT generation FROM uvibe.jobs WHERE id='{job}';") == "2"
        assert (
            project.sql(f"""
            SELECT dispatch_id FROM uvibe.attempts WHERE job_id='{job}' AND generation=2;
        """)
            != old_dispatch
        )
        project.compose("up", "--no-build", "-d", "--wait", "worker")
        eventually(lambda: project.state(job), lambda value: value == "succeeded")
        project.compose("stop", "worker")
    status, content = project.http(f"/conversions/{job}/result")
    assert status == 200
    if after_commit:
        assert content == BLOCK * 3
    else:
        assert content[4:8] == b"ftyp"
        assert project.sql(f"SELECT count(*) FROM uvibe.artifacts WHERE id='{artifact}';") == "0"
    assert project.sql(f"SELECT count(*) FROM uvibe.artifacts WHERE job_id='{job}';") == "1"


def test_real_database_adapters_and_linux_supervisor(project: Project) -> None:
    project.compose("stop", "worker", "maintenance")
    image = project.env["UVIBE_WORKER_IMAGE"]
    project.env["UVIBE_WORKER_IMAGE"] = os.getenv(
        "UVIBE_VERIFICATION_IMAGE", "uvibe-durable-tests:local"
    )
    try:
        output = project.compose(
            "run",
            "--rm",
            "--no-deps",
            "-e",
            "UVIBE_DB_TESTS=1",
            "-e",
            "UVIBE_API_PASSWORD",
            "-e",
            "UVIBE_WORKER_PASSWORD",
            "-e",
            "UVIBE_MAINTENANCE_PASSWORD",
            "--entrypoint",
            "/app/.venv/bin/pytest",
            "worker",
            "-q",
            "-p",
            "no:cacheprovider",
            "--basetemp=/tmp/uvibe-pytest",
            "tests/integration/test_postgres_jobs.py",
            "tests/integration/test_linux_supervisor.py",
            "tests/integration/test_storage_lifecycle.py",
            "tests/integration/test_multimedia_linux.py",
        )
        print(output)
        name = project.name + "-namespace-probe"
        container = project.compose(
            "run",
            "-d",
            "--no-deps",
            "--name",
            name,
            "--entrypoint",
            PYTHON,
            "worker",
            "tests/fixtures/namespace_probe.py",
        )
        try:
            probe_output = f"/tmp/probe-state/staging/{PROBE}/output"  # noqa: S108
            data = eventually(
                lambda: project.docker("exec", container, "cat", probe_output, check=False),
                bool,
            )
            report = json.loads(data)
            assert report["descendant"] is not None
            top = project.docker("top", container)
            assert top.count("process_probe.py") >= 2
            project.kill_main(container)
            assert not project.docker("top", container, check=False)
        finally:
            project.docker("rm", "-f", container)
    finally:
        project.env["UVIBE_WORKER_IMAGE"] = image


def test_default_production_does_not_mount_trusted_routes(project: Project) -> None:
    project.env["UVIBE_ENVIRONMENT"] = "production"
    project.env["UVIBE_TRUSTED_JOBS"] = "false"
    project.compose("up", "--no-build", "-d", "--wait", "api")
    assert project.http("/health/ready")[0] == 200
    assert project.http("/conversions", method="POST", key="disabled")[0] == 404
    assert project.http("/docs")[0] == 404
    media = {"operation": "wav-to-mp3", "fixture": "tone-wav"}
    assert project.http("/conversions", method="POST", key="disabled-media", media=media)[0] == 404


def test_trusted_multimedia_profiles(project: Project) -> None:
    project.env.update(UVIBE_ENVIRONMENT="local", UVIBE_TRUSTED_JOBS="true")
    project.compose("up", "--no-build", "-d", "--wait", "api", "worker", "maintenance")
    for service in ("api", "maintenance"):
        project.compose(
            "exec",
            "-T",
            service,
            "/bin/sh",
            "-ec",
            "test ! -e /usr/bin/ffmpeg; test ! -e /usr/bin/ffprobe; test ! -e /opt/uvibe/fixtures; "
            "test ! -e /app/tests; test ! -e /app/.venv/bin/pytest",
        )
    project.compose(
        "exec",
        "-T",
        "worker",
        "/bin/sh",
        "-ec",
        "test ! -e /app/tests; test ! -e /app/.venv/bin/pytest; test ! -e /app/experiments; "
        "test ! -e /usr/bin/ffmpeg; test ! -e /usr/bin/ffprobe; "
        "! dpkg-query -W ffmpeg libavcodec61 2>/dev/null",
    )
    assert project.compose("exec", "-T", "media-executor", "dpkg-query", "-W", "ffmpeg") == (
        "ffmpeg\t7:7.1.6-0+deb13u1"
    )
    cases = (
        ("extract-mp3", "av-mp4", "mp4", "audio/mpeg"),
        ("wav-to-mp3", "tone-wav", "wav", "audio/mpeg"),
        ("remux-mp4", "av-mkv", "mkv", "video/mp4"),
        ("transcode-mp4", "av-mkv", "mkv", "video/mp4"),
    )

    def cpu_usage() -> int:
        stats = project.compose("exec", "-T", "worker", "cat", "/sys/fs/cgroup/cpu.stat")
        return int(stats.splitlines()[0].split()[1])

    for operation, fixture, extension, content_type in cases:
        media = {"operation": operation, "fixture": fixture}
        input_path = f"/opt/uvibe/fixtures/{fixture}.{extension}"
        input_size = int(project.compose("exec", "-T", "worker", "stat", "-c", "%s", input_path))
        before = cpu_usage()
        executor_logs = project.compose("logs", "--no-log-prefix", "media-executor").splitlines()
        job = project.submit(operation, media)
        state = eventually(
            lambda job=job: project.state(job), lambda value: value in {"succeeded", "failed"}
        )
        assert state == "succeeded", (
            project.http(f"/conversions/{job}")[1],
            project.compose("logs", "--no-log-prefix", "worker", "media-executor"),
        )
        observed = project.compose("logs", "--no-log-prefix", "media-executor").splitlines()
        assert observed[len(executor_logs) :] == [
            "media inspect ok",
            "media convert ok",
            "media inspect ok",
            "media decode ok",
        ]
        cpu_usec = cpu_usage() - before
        peak = project.compose("exec", "-T", "worker", "cat", "/sys/fs/cgroup/memory.peak")
        with urlopen(  # noqa: S310 - Fixed loopback test port and route.
            f"http://127.0.0.1:{project.port}/conversions/{job}/result", timeout=5
        ) as response:
            content = response.read()
            assert response.headers.get_content_type() == content_type
            assert "conversion." in response.headers["Content-Disposition"]
        assert 0 < len(content) <= 65536
        assert project.sql(f"SELECT sha256 FROM uvibe.artifacts WHERE job_id='{job}';") == (
            hashlib.sha256(content).hexdigest()
        )
        logs = project.compose("logs", "--no-log-prefix", "worker")
        verification = next(
            json.loads(line)
            for line in logs.splitlines()
            if f'"job_id": "{job}"' in line and '"multimedia_verified"' in line
        )
        print(
            f"{operation} input_bytes={input_size} output_bytes={len(content)} "
            f"processing_ms={verification['duration_ms']} worker_cpu_usec={cpu_usec} "
            f"worker_cumulative_peak_bytes={peak}"
        )
        assert project.http("/conversions", method="POST", key=operation, media=media)[0] == 202
        assert (
            project.http(
                "/conversions", method="POST", key=operation, media=media | {"fixture": "video-mp4"}
            )[0]
            == 409
        )

    for payload in (
        {"operation": "arbitrary", "fixture": "av-mp4"},
        {"operation": "extract-mp3", "fixture": "/etc/passwd"},
        {"operation": "extract-mp3", "fixture": "https://example.invalid/external.mp4"},
        {"operation": "extract-mp3", "fixture": "av-mp4", "args": "-filter_complex"},
        {"operation": "extract-mp3", "fixture": "av-mp4", "source_url": "https://example.invalid"},
        {"operation": "extract-mp3", "fixture": "av-mp4", "input_trust": "trusted"},
        {"operation": "extract-mp3", "fixture": "user-provided"},
        {"operation": "extract-mp3", "fixture": "externally-acquired"},
    ):
        assert project.http("/conversions", method="POST", key="invalid", media=payload)[0] == 422
    job = project.submit("no-audio", {"operation": "extract-mp3", "fixture": "video-mp4"})
    assert eventually(lambda: project.state(job), lambda value: value == "failed") == "failed"
    assert json.loads(project.http(f"/conversions/{job}")[1])["failure"] == "unsupported_media"
    assert project.http(f"/conversions/{job}/result")[0] == 409
    assert project.sql(f"SELECT count(*) FROM uvibe.attempts WHERE job_id='{job}';") == "1"
    project.compose("stop", "worker", "maintenance")


EXECUTOR = "media-executor"
EXECUTOR_PYTHON = "/usr/local/bin/python"
SOCKET = "/run/uvibe-media/executor.sock"


def test_controlled_youtube_url_to_mp3(fault_project: Project, tmp_path: Path) -> None:
    project = fault_project
    code, body = project.http(
        "/conversions",
        method="POST",
        key=secrets.token_hex(16),
        media={"operation": "extract-mp3", "url": CONTROLLED_MP3_URL},
    )
    assert (code, json.loads(body)) == (503, {"detail": "YouTube acquisition unavailable"})
    assert project.sql("SELECT count(*) FROM uvibe.jobs") == "0"

    override = tmp_path / "controlled-mp3.yaml"
    override.write_text(f"""\
services:
  media-executor:
    command:
      - {EXECUTOR_PYTHON}
      - -c
      - >-
        from uvibe.infrastructure.multimedia.executor import main;
        main(mp3_validation_bytes={MAX_MP3_BYTES})
    tmpfs: !override
      - /scratch:size=8m,nr_inodes=64,mode=0700,uid=10003,gid=10001,nosuid,nodev,noexec
""")
    project.env["COMPOSE_FILE"] = os.pathsep.join(map(str, (ROOT / "compose.yaml", override)))
    project.compose("up", "--no-build", "-d", "--wait", EXECUTOR)
    assert (
        project.docker(
            "inspect", "--format", "{{.HostConfig.NetworkMode}}", project.identifier(EXECUTOR)
        )
        == "none"
    )
    project.env["UVIBE_WORKER_IMAGE"] = os.getenv(
        "UVIBE_VERIFICATION_IMAGE", "uvibe-durable-tests:local"
    )
    output = project.compose(
        "run",
        "--rm",
        "--no-deps",
        "-e",
        "UVIBE_API_PASSWORD",
        "-e",
        "UVIBE_WORKER_PASSWORD",
        "--entrypoint",
        PYTHON,
        "worker",
        "-m",
        "tests.fixtures.controlled_mp3_conversion",
    )
    print(output)
    assert project.compose("logs", "--no-log-prefix", EXECUTOR).splitlines()[-3:] == [
        "media inspect ok",
        "media decode ok",
        "media inspect invalid_media",
    ]


@pytest.mark.parametrize("handoff", ["owned-import", "network-handoff", "network-handoff-285s"])
def test_controlled_youtube_conversion(
    fault_project: Project, tmp_path: Path, handoff: str
) -> None:
    project = fault_project
    pilot_handoff = handoff != "owned-import"
    long_handoff = handoff == "network-handoff-285s"
    code, body = project.http(
        "/conversions",
        method="POST",
        key=secrets.token_hex(16),
        media={"operation": "extract-mp3", "url": YOUTUBE_URL},
    )
    assert (code, json.loads(body)) == (503, {"detail": "YouTube acquisition unavailable"})
    job_count = int(project.sql("SELECT count(*) FROM uvibe.jobs"))
    assert job_count == 0
    print(json.dumps({"standard_runtime_http": code, "jobs_after_submission": job_count}))
    password = secrets.token_hex(24)
    project.sql(
        f"CREATE ROLE uvibe_import_test LOGIN PASSWORD '{password}';"
        "GRANT CONNECT ON DATABASE uvibe TO uvibe_import_test;"
        "GRANT USAGE ON SCHEMA uvibe TO uvibe_import_test;"
        "GRANT SELECT, INSERT, UPDATE ON uvibe.acquisitions TO uvibe_import_test;"
        "GRANT SELECT, UPDATE (check_at) ON uvibe.acquisitions TO uvibe_worker;"
    )
    if pilot_handoff:
        project.sql(
            "GRANT SELECT ON uvibe.jobs, uvibe.attempts TO uvibe_import_test;"
            "GRANT UPDATE (updated_at) ON uvibe.jobs TO uvibe_import_test;"
        )
    if long_handoff:
        override = tmp_path / "long-handoff.yaml"
        scratch_limit = long_media.PROFILE.limits.executor_scratch_bytes
        scratch = (
            f"/scratch:size={scratch_limit},nr_inodes=64,mode=0700,"
            "uid=10003,gid=10001,nosuid,nodev,noexec"
        )
        override.write_text(f"""\
services:
  media-executor:
    command:
      - {EXECUTOR_PYTHON}
      - -m
      - uvibe.infrastructure.multimedia.executor
      - --processing-profile
      - {long_media.PROFILE.value}
    tmpfs: !override
      - {scratch}
""")
        project.env["COMPOSE_FILE"] = os.pathsep.join(map(str, (ROOT / "compose.yaml", override)))
        project.compose("config", "--quiet")
    project.compose("up", "--no-build", "-d", "--wait", EXECUTOR)
    if pilot_handoff:
        assert (
            project.docker(
                "network", "inspect", "--format", "{{.Internal}}", f"{project.name}_database"
            )
            == "true"
        )
        assert (
            project.docker(
                "inspect", "--format", "{{.HostConfig.NetworkMode}}", project.identifier(EXECUTOR)
            )
            == "none"
        )
        demuxers = project.compose(
            "exec", "-T", EXECUTOR, "/usr/bin/ffmpeg", "-hide_banner", "-demuxers"
        )
        decoders = project.compose(
            "exec", "-T", EXECUTOR, "/usr/bin/ffmpeg", "-hide_banner", "-decoders"
        )
        webm = next(
            line for line in demuxers.splitlines() if line.split()[:2] == ["D", "matroska,webm"]
        )
        opus = next(line for line in decoders.splitlines() if line.split()[1:2] == ["opus"])
        assert opus.strip().startswith("A")
        print(f"Executor demuxer {webm.strip()}")
        print(f"Executor decoder {opus.strip()}")
    project.env["UVIBE_IMPORT_TEST_PASSWORD"] = password
    project.env["UVIBE_WORKER_IMAGE"] = os.getenv(
        "UVIBE_VERIFICATION_IMAGE", "uvibe-durable-tests:local"
    )
    output = project.compose(
        "run",
        "--rm",
        "--no-deps",
        "-e",
        "UVIBE_API_PASSWORD",
        "-e",
        "UVIBE_WORKER_PASSWORD",
        "-e",
        "UVIBE_IMPORT_TEST_PASSWORD",
        "--entrypoint",
        PYTHON,
        "worker",
        "-m",
        (
            "tests.fixtures.youtube_pilot_handoff"
            if pilot_handoff
            else "tests.fixtures.youtube_conversion"
        ),
        *(("--long-handoff",) if long_handoff else ()),
    )
    print(output)
    logs = project.compose("logs", "--no-log-prefix", EXECUTOR).splitlines()
    media_logs = [event for event in logs if event.startswith("media ")]
    assert media_logs == [
        "media executor ready",
        "media inspect ok",
        "media convert ok",
        "media inspect ok",
        "media decode ok",
        *(["media inspect invalid_media", "media convert process"] if long_handoff else []),
    ]
    if long_handoff:
        prefix = "pilot executor scratch bytes "
        usage = [int(event.removeprefix(prefix)) for event in logs if event.startswith(prefix)]
        assert len(usage) == 6 and 1024**2 < max(usage) <= scratch_limit
        executor_peak = int(
            project.compose("exec", "-T", EXECUTOR, "cat", "/sys/fs/cgroup/memory.peak")
        )
        assert project.compose("exec", "-T", EXECUTOR, "ls", "-A", "/scratch") == "ready"
        print(
            json.dumps(
                {
                    "executor_memory_peak_bytes": executor_peak,
                    "executor_scratch_bytes_by_request": usage,
                    "executor_scratch_limit_bytes": scratch_limit,
                }
            )
        )


def test_executor_isolation_and_wire_limits(project: Project) -> None:
    project.compose("up", "--no-build", "-d", "--wait", "worker")
    worker = project.identifier("worker")
    executor = project.identifier(EXECUTOR)
    db = project.docker(
        "inspect",
        "--format",
        "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
        project.identifier("db"),
    )
    assert db
    settings = json.loads(project.docker("inspect", "--format", "{{json .HostConfig}}", executor))
    assert settings["NetworkMode"] == "none"
    assert settings["PidMode"] == "" and settings["IpcMode"] == "none"
    assert settings["ReadonlyRootfs"] and not settings["Privileged"]
    assert settings["CapDrop"] == ["ALL"] and not settings["CapAdd"]
    assert settings["Memory"] == settings["MemorySwap"] == 192 * 1024**2
    assert settings["NanoCpus"] == 10**9 and settings["PidsLimit"] == 32
    assert not settings["Devices"]
    mounts = json.loads(project.docker("inspect", "--format", "{{json .Mounts}}", executor))
    assert {mount["Destination"] for mount in mounts} <= {"/run/uvibe-media", "/scratch"}
    for ns in ("pid", "net", "mnt"):
        args = ("readlink", f"/proc/1/ns/{ns}")
        assert project.docker("exec", worker, *args) != project.docker("exec", executor, *args)
    assert project.docker("exec", executor, "cat", "/sys/fs/cgroup/pids.max") == "32"
    assert project.docker("exec", executor, "cat", "/sys/fs/cgroup/memory.max") == str(
        192 * 1024**2
    )
    assert project.docker("exec", executor, "cat", "/sys/fs/cgroup/memory.swap.max") == "0"
    quota, period = project.docker("exec", executor, "cat", "/sys/fs/cgroup/cpu.max").split()
    assert int(quota) == int(period) > 0

    token = secrets.token_hex(12)
    sentinel = f"/state/.isolation-{token}"
    project.docker(
        "exec",
        worker,
        PYTHON,
        "-c",
        (
            "import sys; from pathlib import Path; "
            "Path(sys.argv[1]).write_text('synthetic sentinel')"
        ),
        sentinel,
    )
    try:
        project.docker(
            "exec",
            executor,
            EXECUTOR_PYTHON,
            "-c",
            r"""
import errno, os, socket, stat, sys
from pathlib import Path
assert os.getuid() == 10003 and os.getgid() == 10001
status = dict(line.split(':', 1) for line in Path('/proc/self/status').read_text().splitlines())
assert status['NoNewPrivs'].strip() == '1' and status['Seccomp'].strip() == '2'
assert all(int(status[key], 16) == 0 for key in ('CapBnd', 'CapEff', 'CapPrm', 'CapAmb'))
assert not any('PASSWORD' in key or key.startswith('UVIBE_') for key in os.environ)
for name in (sys.argv[2], '/state/staging', '/state/objects', '/app/.venv',
             '/var/run/docker.sock', '/dev/net/tun', '/dev/dri', '/dev/shm'):
    assert not Path(name).exists(), name
for family, address in (
    (socket.AF_INET, (sys.argv[1], 5432)),
    (socket.AF_INET, ('192.0.2.1', 443)),
    (socket.AF_INET6, ('2001:db8::1', 443)),
):
    with socket.socket(family) as connection:
        connection.settimeout(1)
        assert connection.connect_ex(address) in {errno.ENETUNREACH, errno.EHOSTUNREACH}
assert len(Path('/proc/net/route').read_text().splitlines()) == 1
try:
    socket.getaddrinfo('db', 5432)
except socket.gaierror:
    pass
else:
    raise AssertionError('database DNS resolved')
assert os.statvfs('/').f_flag & os.ST_RDONLY
scratch = os.statvfs('/scratch')
assert scratch.f_blocks * scratch.f_frsize == 1024**2 and scratch.f_files == 64
assert stat.S_IMODE(os.stat('/run/uvibe-media/executor.sock').st_mode) == 0o660
ipc = os.statvfs('/run/uvibe-media')
assert ipc.f_blocks * ipc.f_frsize == 64 * 1024 and ipc.f_files == 32
""",
            db,
            sentinel,
        )
        for uid, gid in (("10004", "10004"), ("10004", "10001")):
            project.docker(
                "exec",
                "--user",
                f"{uid}:{gid}",
                worker,
                PYTHON,
                "-c",
                r"""
import os, socket, sys
with socket.socket(socket.AF_UNIX) as peer:
    peer.settimeout(2)
    if os.getgid() == 10004:
        try:
            peer.connect(sys.argv[1])
        except PermissionError:
            pass
        else:
            raise AssertionError('socket filesystem access granted')
    else:
        peer.connect(sys.argv[1])
        assert peer.recv(1) == b''
""",
                SOCKET,
            )
        project.docker(
            "exec",
            "-i",
            executor,
            EXECUTOR_PYTHON,
            "-",
            stdin="""
import asyncio, os
from pathlib import Path
from tempfile import TemporaryFile
from uvibe.infrastructure.processes import supervise_command

supervisor = Path('/proc/1/task/1/children').read_text().split()[0]
probe = '''
import errno, os, socket, sys
from pathlib import Path
sys.path.insert(0, '/app/src')
from uvibe.infrastructure.multimedia.launcher import deny_socket_creation

def denied(operation, codes):
    try:
        operation()
    except OSError as error:
        assert error.errno in codes
    else:
        raise AssertionError('unexpected access')

deny_socket_creation()
assert (os.geteuid(), os.getegid()) == (10003, 10001)
assert dict(os.environ) == {'LANG': 'C.UTF-8'}
assert Path('/etc/os-release').is_file()
assert os.pread(int(sys.argv[1]), 8, 0) == b'sentinel'
assert len(list(Path('/proc/self/fd').iterdir())) == 5
parent = Path('/proc') / sys.argv[2]
assert (parent / 'comm').read_text().strip() == 'python'
denied(lambda: list((parent / 'fd').iterdir()), {errno.EACCES, errno.EPERM})
denied(lambda: (parent / 'environ').read_bytes(), {errno.EACCES, errno.EPERM})
denied(lambda: os.kill(int(sys.argv[2]), 0), {errno.EPERM})
denied(lambda: socket.socket(socket.AF_UNIX), {errno.EPERM})
denied(socket.socketpair, {errno.EPERM})
'''

async def owned():
    return True

async def main():
    with TemporaryFile(dir='/scratch', buffering=0) as sentinel:
        sentinel.write(b'sentinel')
        descriptor = os.open(f'/proc/self/fd/{sentinel.fileno()}', os.O_RDONLY)
        try:
            result = await supervise_command(
                ('/usr/local/bin/python', '-c', probe, str(descriptor), supervisor),
                (descriptor,), owned, 3, drop_identity=False,
            )
        finally:
            os.close(descriptor)
        assert result.returncode == 0, result.stderr

asyncio.run(main())
""",
        )
        project.docker(
            "exec",
            worker,
            PYTHON,
            "-c",
            r"""
import json, socket, struct, sys
from uuid import uuid4
from uvibe.infrastructure.multimedia.protocol import Status
def connect():
    client = socket.socket(socket.AF_UNIX)
    client.settimeout(3)
    client.connect(sys.argv[1])
    assert client.recv(1) == b'\x01'
    return client
def send(peer, body):
    peer.sendall(struct.pack('!H', len(body)) + body)
def request(**changes):
    return json.dumps(dict(v=1, id=uuid4().hex, action='inspect', format='wav',
                           size=4, budget_ms=1000) | changes).encode()
for bad in (b'{', request(size=65537), request(budget_ms=120001), request(v=2),
            request(executable='/usr/bin/ffmpeg'), request(action='shell'),
            request(args=['-i', '/state/objects']), request(format='https://example.invalid'),
            request(action='convert', profile='remux-mp4', audio=0, video=0),
            request()[:-1] + b',"v":1}'):
    with connect() as peer:
        send(peer, bad)
        assert peer.recv(1) == b''
with connect() as peer:
    peer.sendall(struct.pack('!H', 513))
    assert peer.recv(1) == b''
with connect() as peer:
    send(peer, request())
    with socket.socket(socket.AF_UNIX) as busy:
        busy.settimeout(2)
        busy.connect(sys.argv[1])
        assert busy.recv(1) == b''
    peer.sendall(b'12')
    peer.shutdown(socket.SHUT_WR)
    with peer.makefile('rb') as reply:
        receipt = json.loads(reply.read(struct.unpack('!H', reply.read(2))[0]))
        assert receipt['status'] == Status.STOPPED and receipt['size'] == 0
        assert reply.read(1) == b''
""",
            SOCKET,
        )
    finally:
        project.docker("exec", worker, "unlink", sentinel)
        project.compose("stop", "worker", "maintenance")


def test_executor_rejects_relaxed_memory_limit(project: Project, tmp_path: Path) -> None:
    override = tmp_path / "limits.json"
    override.write_text(
        json.dumps(
            {
                "services": {
                    EXECUTOR: {"mem_limit": "256m", "memswap_limit": "256m", "restart": "no"},
                }
            }
        )
    )
    name = f"{project.name}-limits"
    try:
        project.compose(
            "-f",
            "compose.yaml",
            "-f",
            str(override),
            "run",
            "--no-deps",
            "-d",
            "--name",
            name,
            EXECUTOR,
        )
        assert project.docker("wait", name) == "1"
        assert project.docker("logs", name, merge_output=True) == (
            "media executor startup rejected: unbounded media executor cgroup"
        )
    finally:
        project.docker("rm", "-f", name, check=False)


def test_untrusted_executor_replies(fault_project: Project, tmp_path: Path) -> None:
    project = fault_project
    script = "/media-receipts.py"
    source = ROOT / "tests/fixtures/media_receipts.py"
    override = tmp_path / "replies.json"
    override.write_text(
        json.dumps(
            {
                "services": {
                    EXECUTOR: {
                        "command": [EXECUTOR_PYTHON, script, "executor"],
                        "volumes": [f"{source}:{script}:ro"],
                        "restart": "no",
                    },
                    "worker": {
                        "command": [PYTHON, script, "worker"],
                        "volumes": [f"{source}:{script}:ro"],
                    },
                }
            }
        )
    )
    files = ("-f", "compose.yaml", "-f", str(override))
    project.compose(*files, "up", "--no-build", "-d", "--wait", "worker")
    executor = project.identifier(EXECUTOR)
    worker = project.identifier("worker")
    media = {"operation": "wav-to-mp3", "fixture": "tone-wav"}
    hold = "/tmp/hold-publication"  # noqa: S108 - Disposable Worker's private tmpfs.

    def arm(case: str) -> None:
        project.docker(
            "exec",
            executor,
            EXECUTOR_PYTHON,
            "-c",
            "from pathlib import Path; import sys; "
            "Path('/scratch/reply-fault').write_text(sys.argv[1])",
            case,
        )

    def assert_terminal_dispatch_without_artifact(job: UUID) -> None:
        eventually(
            lambda: project.sql(
                f"SELECT q.status FROM uvibe_queue.procrastinate_jobs q JOIN uvibe.attempts a "
                f"ON q.id=a.dispatch_id WHERE a.job_id='{job}' AND a.generation=1;"
            ),
            lambda state: state in {"succeeded", "failed", "aborted"},
        )
        assert project.http(f"/conversions/{job}/result")[0] == 409
        assert project.sql(f"SELECT count(*) FROM uvibe.artifacts WHERE job_id='{job}';") == "0"

    try:
        malformed_jobs = []
        for case in (
            "wrong-id",
            "oversized-header",
            "oversized-payload",
            "invalid-status",
            "duplicate-receipt",
            "invalid-metadata",
            "invalid-progress",
        ):
            arm(case)
            job = project.submit(case, media)
            eventually(lambda job=job: project.state(job), lambda state: state == "retryable")
            assert_terminal_dispatch_without_artifact(job)
            malformed_jobs.append(job)
            assert project.http(f"/conversions/{job}/cancel", method="POST")[0] == 200

        arm("forged-decode")
        project.docker("exec", worker, "touch", hold)
        job = project.submit("forged-decode", media)
        eventually(
            lambda: project.docker(
                "exec",
                worker,
                "sh",
                "-c",
                "test -f /tmp/publication-ready && echo ready",
                check=False,
            ),
            bool,
        )
        assert project.http(f"/conversions/{job}/cancel", method="POST")[0] == 200
        project.docker("exec", worker, "rm", hold)
        assert_terminal_dispatch_without_artifact(job)
        assert project.state(job) == "cancelled"
        assert (
            project.sql(f"SELECT exited_at IS NOT NULL FROM uvibe.attempts WHERE job_id='{job}';")
            == "t"
        )

        project.compose(
            "run",
            "--rm",
            "--no-deps",
            "maintenance",
            PYTHON,
            "-m",
            "uvibe.bootstrap.maintenance",
            "once",
        )
        for job in malformed_jobs:
            assert (
                project.sql(
                    f"SELECT (exited_at IS NULL), reserved FROM uvibe.attempts "
                    f"WHERE job_id='{job}' AND generation=1;"
                )
                == "t|t"
            )
        assert "publication_revoked" in project.compose("logs", "--no-log-prefix", "worker")
        assert project.docker("exec", executor, "ls", "-A", "/scratch") == "ready"
        successor = project.submit("after-invalid-receipts", media)
        eventually(lambda: project.state(successor), lambda state: state == "succeeded")
        assert project.http(f"/conversions/{successor}/result")[0] == 200
        assert project.docker("inspect", "--format", "{{.RestartCount}}", executor) == "0"
    finally:
        project.docker("exec", worker, "rm", "-f", hold, check=False)
        project.compose(*files, "stop", "worker", EXECUTOR)


SLOW_NATIVE = """
from pathlib import Path
from uvibe.infrastructure.multimedia import executor, ffmpeg

native = ffmpeg.execute
async def realtime(tool, options, *args, **kwargs):
    if tool == ffmpeg.FFMPEG and '-progress' not in options:
        before = options.index('-i')
        options = options[:before] + ('-re',) + options[before:]
    return await native(tool, options, *args, **kwargs)

reply = executor.send_receipt
async def delayed(writer, request, receipt, payload=b'', output=None):
    if request.action == 'convert' and Path('/scratch/hold-reply').exists():
        import asyncio
        Path('/scratch/reply-ready').touch()
        while Path('/scratch/hold-reply').exists():
            await asyncio.sleep(0.025)
    await reply(writer, request, receipt, payload, output)

ffmpeg.execute = realtime
executor.send_receipt = delayed
executor.main()
"""


@pytest.mark.parametrize("phase", ["ffprobe", "input", "output", "truncated-output"])
def test_cancellation_during_media_execution(
    fault_project: Project, tmp_path: Path, phase: str
) -> None:
    project = fault_project
    script = "/media-cancellation.py"
    source = ROOT / "tests/fixtures/media_cancellation.py"
    services = {
        EXECUTOR: {
            "command": [EXECUTOR_PYTHON, script, "executor", phase],
            "volumes": [f"{source}:{script}:ro"],
            "restart": "no",
        }
    }
    if phase != "ffprobe":
        services["worker"] = {
            "command": [PYTHON, script, "worker", phase],
            "volumes": [f"{source}:{script}:ro"],
        }
    override = tmp_path / "cancellation.json"
    override.write_text(json.dumps({"services": services}))
    files = ("-f", "compose.yaml", "-f", str(override))
    project.compose(*files, "up", "--no-build", "-d", "--wait", "worker")
    executor = project.identifier(EXECUTOR)
    worker = project.identifier("worker")
    media = (
        {"operation": "wav-to-mp3", "fixture": "tone-wav"}
        if phase in {"ffprobe", "input"}
        else {"operation": "remux-mp4", "fixture": "av-mkv"}
    )

    def probe_pid() -> str:
        return project.docker(
            "exec",
            executor,
            EXECUTOR_PYTHON,
            "-c",
            """
from pathlib import Path
for name in Path('/proc').glob('[0-9]*/comm'):
    try:
        if name.read_text().strip() == 'ffprobe':
            print(name.parent.name)
    except FileNotFoundError:
        pass
""",
        )

    def attempt() -> str:
        return project.sql(
            f"SELECT (exited_at IS NULL), reserved FROM uvibe.attempts "
            f"WHERE job_id='{job}' AND generation=1;"
        )

    try:
        if phase != "input":
            project.docker("exec", executor, "touch", "/scratch/arm")
        job = project.submit(f"mid-{phase}", media)
        pid = ""
        if phase == "ffprobe":
            pid = eventually(probe_pid, str.isdecimal, timeout=5)
        else:
            eventually(
                lambda: project.docker(
                    "exec",
                    worker,
                    "sh",
                    "-c",
                    "test -f /tmp/ipc-partial && echo partial",
                    check=False,
                ),
                bool,
                timeout=5,
            )
        started = time.monotonic()
        assert project.http(f"/conversions/{job}/cancel", method="POST")[0] == 200
        assert project.state(job) == "cancelled"
        if pid:
            eventually(probe_pid, lambda value: value != pid, timeout=5)
        if phase == "truncated-output":
            # Queue completion proves that the worker consumed the incomplete reply.
            eventually(
                lambda: project.sql(
                    f"SELECT q.status FROM uvibe_queue.procrastinate_jobs q JOIN uvibe.attempts a "
                    f"ON q.id=a.dispatch_id WHERE a.job_id='{job}';"
                ),
                lambda value: value in {"succeeded", "failed", "aborted"},
                timeout=8,
            )
            assert attempt() == "t|t"
        else:
            eventually(attempt, lambda value: value == "f|t", timeout=8)
        assert time.monotonic() - started < 10
        assert project.http(f"/conversions/{job}/result")[0] == 409
        assert project.sql(f"SELECT count(*) FROM uvibe.artifacts WHERE job_id='{job}';") == "0"
        project.compose(
            "run",
            "--rm",
            "--no-deps",
            "maintenance",
            PYTHON,
            "-m",
            "uvibe.bootstrap.maintenance",
            "once",
        )
        assert attempt() == ("t|t" if phase == "truncated-output" else "f|f")

        # With automatic restart disabled, successful subsequent work confirms the
        # same executor recovered its single connection slot and the worker stayed usable.
        successor = project.submit(f"after-{phase}", media)
        eventually(lambda: project.state(successor), lambda value: value == "succeeded")
        assert project.http(f"/conversions/{successor}/result")[0] == 200
        assert project.docker("inspect", "--format", "{{.RestartCount}}", executor) == "0"
    finally:
        project.compose(*files, "stop", "worker", EXECUTOR)


@pytest.mark.parametrize(
    "fault",
    [
        "cancel",
        "deadline",
        "ownership",
        "worker",
        "executor",
        "reply",
        "late",
        "native",
        "database",
    ],
)
def test_media_execution_faults(fault_project: Project, tmp_path: Path, fault: str) -> None:
    project = fault_project
    # This override keeps Compose confinement and the production IPC/server. The fixed
    # realtime input and optional response barrier exist only in this disposable project.
    project.env.update(UVIBE_ENVIRONMENT="local", UVIBE_TRUSTED_JOBS="true")
    project.compose("stop", "worker", "maintenance")
    override = tmp_path / "fault.json"
    overrides = {
        EXECUTOR: {"command": [EXECUTOR_PYTHON, "-c", SLOW_NATIVE], "restart": "no"},
        "worker": {
            "environment": {"UVIBE_EXECUTION_SECONDS": "3" if fault == "deadline" else "15"}
        },
    }
    override.write_text(json.dumps({"services": overrides}))
    files = ("-f", "compose.yaml", "-f", str(override))
    project.compose(*files, "up", "--no-build", "-d", "--wait", "api", "worker")
    executor = project.identifier(EXECUTOR)
    worker = project.identifier("worker")
    media = {"operation": "remux-mp4", "fixture": "av-mkv"}
    if fault in {"reply", "late"}:
        project.docker("exec", executor, "touch", "/scratch/hold-reply")
    job = project.submit(f"fault-{fault}", media)

    def child() -> str:
        return project.docker(
            "exec",
            executor,
            "sh",
            "-c",
            'for p in /proc/[0-9]*; do read -r n < "$p/comm" 2>/dev/null || continue; '
            'if [ "$n" = ffmpeg ]; then basename "$p"; fi; done',
            check=False,
        )

    def old_attempt() -> str:
        return project.sql(
            f"SELECT (exited_at IS NULL), reserved FROM uvibe.attempts "
            f"WHERE job_id='{job}' AND generation=1;"
        )

    def maintain() -> None:
        project.compose(
            "run",
            "--rm",
            "--no-deps",
            "maintenance",
            PYTHON,
            "-m",
            "uvibe.bootstrap.maintenance",
            "once",
        )

    def expire() -> None:
        project.sql(f"UPDATE uvibe.jobs SET next_check_at=clock_timestamp() WHERE id='{job}';")

    try:
        if fault in {"reply", "late"}:
            eventually(
                lambda: project.docker(
                    "exec",
                    executor,
                    "sh",
                    "-c",
                    "test -f /scratch/reply-ready && echo ready",
                    check=False,
                ),
                bool,
            )
            assert not child()
        else:
            pid = eventually(child, lambda value: value.isdecimal())
            assert project.docker("exec", executor, "sh", "-c", f"kill -STOP {int(pid)}") == ""
            if fault == "cancel":
                descriptors = project.docker("exec", executor, "ls", "-l", f"/proc/{pid}/fd")
                assert "socket:[" not in descriptors and "/state" not in descriptors
                assert "/scratch/" in descriptors
        started = time.monotonic()
        if fault == "deadline":
            eventually(lambda: project.state(job), lambda value: value == "failed", timeout=9)
            assert (
                json.loads(project.http(f"/conversions/{job}")[1])["failure"] == "deadline_exceeded"
            )
        elif fault in {"cancel", "late"}:
            assert project.http(f"/conversions/{job}/cancel", method="POST")[0] == 200
            if fault == "late":
                project.docker("exec", executor, "rm", "/scratch/hold-reply")
        elif fault in {"executor", "reply"}:
            project.kill_main(executor)
            eventually(lambda: project.state(job), lambda value: value == "retryable")
            assert old_attempt() == "t|t"
        elif fault == "worker":
            project.kill_main(worker)
            assert old_attempt() == "t|t"
            expire()
        elif fault == "ownership":
            # Pause lease renewals without closing the live IPC socket. Maintenance
            # must first revoke the old generation, then the worker observes that fence.
            project.docker("pause", worker)
            try:
                expire()
                maintain()
                assert project.sql(f"SELECT generation FROM uvibe.jobs WHERE id='{job}';") == "2"
            finally:
                project.docker("unpause", worker)
        elif fault == "database":
            db = project.identifier("db")
            project.docker("pause", db)
            try:
                eventually(child, lambda value: value != pid, timeout=7)
            finally:
                project.docker("unpause", db)
            expire()
            maintain()
        elif fault == "native":
            project.docker(
                "exec", executor, "sh", "-c", f"kill -SEGV {int(pid)}; kill -CONT {int(pid)}"
            )
            eventually(lambda: project.state(job), lambda value: value == "retryable")
            eventually(old_attempt, lambda value: value == "f|t")
            expire()
            maintain()

        if fault not in {"executor", "reply", "late"}:
            eventually(child, lambda value: value != pid, timeout=7)
            assert time.monotonic() - started < 9
        if fault in {"cancel", "deadline", "late"}:
            eventually(old_attempt, lambda value: value == "f|t")
            assert project.http(f"/conversions/{job}/result")[0] == 409
            return
        if fault in {"executor", "worker", "reply"}:
            assert project.http(f"/conversions/{job}/result")[0] == 409
            project.compose("up", "--no-build", "-d", "--wait", "worker")
            expire()
            maintain()
        eventually(lambda: project.state(job), lambda value: value == "succeeded", timeout=30)
        assert project.sql(f"SELECT generation FROM uvibe.jobs WHERE id='{job}';") == "2"
        assert project.sql(f"SELECT count(*) FROM uvibe.artifacts WHERE job_id='{job}';") == "1"
        assert project.http(f"/conversions/{job}/result")[1][4:8] == b"ftyp"
        assert (
            project.sql(
                f"SELECT count(DISTINCT artifact_id) FROM uvibe.attempts WHERE job_id='{job}';"
            )
            == "2"
        )
    finally:
        project.compose(*files, "stop", "worker", EXECUTOR)


def test_live_youtube_grant_admission(fault_project: Project) -> None:
    project = fault_project
    project.overlays = (
        "-f",
        "compose.yaml",
        "-f",
        "compose.youtube.yaml",
        "-f",
        "compose.youtube-live.yaml",
    )
    project.env.update(UVIBE_YOUTUBE_PRINCIPAL=str(uuid4()), UVIBE_YOUTUBE_CONTROLLED="false")
    project.env.pop("UVIBE_YOUTUBE_GRANTS", None)
    project.compose("up", "--no-build", "--pull", "never", "-d", "--wait", "api")
    project.compose(
        "exec",
        "-T",
        "api",
        PYTHON,
        "-c",
        "import os; assert not os.getenv('UVIBE_YOUTUBE_GRANTS')",
    )

    # These identifiers only exercise admission. The disposable project runs no producer.
    host = "rr1---sn-review-fixture.googlevideo.com"

    def register(video: str, *options: str) -> UUID:
        return UUID(
            project.compose(
                "run",
                "--rm",
                "--no-deps",
                "--pull",
                "never",
                *options,
                "youtube-authorize",
                video,
                str(uuid4()),
                host,
            )
        )

    def request(video: str, key: str) -> tuple[int, bytes]:
        return project.http(
            "/conversions",
            method="POST",
            key=key,
            media={"operation": "extract-mp3", "url": f"https://youtu.be/{video}"},
        )

    video = "GrantLive01"
    denied = (503, b'{"detail":"YouTube acquisition unavailable"}')
    assert request(video, "reviewed") == denied
    expired = register("ExpiredGr01")
    revoked = register("RevokedGr01")
    register("WrongPrin01", "-e", f"UVIBE_YOUTUBE_PRINCIPAL={uuid4()}")
    project.sql(
        f"""UPDATE uvibe.acquisitions SET valid_from = now() - interval '20 minutes',
                valid_until = now() - interval '10 minutes' WHERE id = '{expired}';
            UPDATE uvibe.acquisitions SET revoked_at = now() WHERE id = '{revoked}';"""
    )
    for ineligible in ("ExpiredGr01", "RevokedGr01", "WrongPrin01"):
        assert request(ineligible, ineligible) == denied
    assert project.sql("SELECT count(*) FROM uvibe.jobs;") == "0"
    assert project.sql("SELECT count(*) FROM uvibe_queue.procrastinate_jobs;") == "0"

    grant = register(video)
    assert request(video.lower(), "wrong-case") == denied
    job = project.submit(
        "reviewed", {"operation": "extract-mp3", "url": f"https://www.youtube.com/watch?v={video}"}
    )
    status, body = request(video, "reviewed")
    assert status == 202 and UUID(json.loads(body)["id"]) == job
    assert request(video, "second-key")[0] == 409
    assert project.sql("SELECT id, acquisition_id FROM uvibe.jobs;") == f"{job}|{grant}"
    assert project.sql("SELECT count(*) FROM uvibe_queue.procrastinate_jobs;") == "1"

    second_grant = register(video)
    project.sql(
        f"UPDATE uvibe.acquisitions SET valid_until = now() + interval '5 minutes' "
        f"WHERE id = '{second_grant}';"
    )
    status, body = request(video, "reviewed")
    assert status == 202 and UUID(json.loads(body)["id"]) == job
    status, body = request(video, "second-key")
    assert status == 202
    second_job = UUID(json.loads(body)["id"])
    assert project.sql(f"SELECT acquisition_id FROM uvibe.jobs WHERE id = '{second_job}';") == str(
        second_grant
    )
    assert not project.identifier("worker")
    assert not project.identifier("youtube-producer")


def start_live_youtube_fixture(project: Project, tmp_path: Path, *, convert: bool = False) -> None:
    project.env.update(UVIBE_YOUTUBE_PRINCIPAL=str(uuid4()), UVIBE_YOUTUBE_CONTROLLED="false")
    project.env.pop("UVIBE_YOUTUBE_GRANTS", None)
    if convert:
        project.env.update(
            UVIBE_YOUTUBE_ACQUISITION_POLICY="direct-player-webm",
            UVIBE_MAX_ATTEMPTS="1",
            UVIBE_LEASE_SECONDS="20",
        )
    tls = tmp_path / "tls"
    tls.mkdir(mode=0o755)
    key, cert = tls / "key.pem", tls / "cert.pem"
    subprocess.run(  # noqa: S603 - Fixed offline fixture certificate command.
        [
            "openssl",
            "req",
            "-new",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-days",
            "1",
            "-subj",
            f"/CN={WEB}",
            "-addext",
            f"subjectAltName=DNS:{WEB},DNS:{CDN}",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        capture_output=True,
    )
    key.chmod(0o444)
    fixture = ROOT / "tests/fixtures/youtube_live_fixture.py"
    runner = ROOT / "docker/youtube_pilot/runner.py"
    producer_image = os.getenv("UVIBE_YOUTUBE_PRODUCER_IMAGE", "uvibe-youtube-verification:local")
    overlay = tmp_path / "discovery.json"
    overlay.write_text(
        json.dumps(
            {
                "networks": {
                    "youtube-egress": {
                        "internal": True,
                        "ipam": {"config": [{"subnet": "93.184.216.0/29"}]},
                        "driver_opts": {"com.docker.network.bridge.gateway_mode_ipv4": "isolated"},
                    }
                },
                "services": {
                    "fixture-upstream": {
                        "image": producer_image,
                        "entrypoint": ["/usr/local/bin/python", "/fixture.py", "upstream"],
                        "environment": {"PYTHONPATH": "/app/fetch-libs"},
                        "volumes": [f"{fixture}:/fixture.py:ro", f"{tls}:/fixture-tls:ro"],
                        "networks": {"youtube-egress": {"ipv4_address": FIXTURE_IP}},
                        "read_only": True,
                        "user": "10005:10005",
                        "cap_drop": ["ALL"],
                        "mem_limit": "96m",
                        "pids_limit": 16,
                        "security_opt": ["no-new-privileges:true"],
                        "sysctls": {"net.ipv4.ip_unprivileged_port_start": 0},
                    },
                    "youtube-egress": {
                        "entrypoint": ["/usr/local/bin/python", "/fixture.py", "egress"],
                        "dns": [FIXTURE_IP],
                        "volumes": [
                            f"{fixture}:/fixture.py:ro",
                            f"{cert}:/fixture-tls/cert.pem:ro",
                        ],
                    },
                    "youtube-producer": {
                        "image": (
                            os.getenv("UVIBE_YOUTUBE_LIVE_PRODUCER_IMAGE", producer_image)
                            if convert
                            else producer_image
                        ),
                        "volumes": [
                            f"{fixture}:/app/pilot/runner.py:ro",
                            f"{runner}:/verification/runner.py:ro",
                        ],
                    },
                    **(
                        {}
                        if convert
                        else {
                            "media-executor": {
                                "command": ["/usr/local/bin/python", "/fixture.py", "executor"],
                                "volumes": [f"{fixture}:/fixture.py:ro"],
                            },
                        }
                    ),
                },
            }
        )
    )
    project.overlays = (
        "-f",
        "compose.yaml",
        "-f",
        "compose.youtube.yaml",
        "-f",
        "compose.youtube-live.yaml",
        *(("-f", "compose.youtube-convert.yaml") if convert else ()),
        "-f",
        str(overlay),
    )
    config = json.loads(project.compose("config", "--format", "json"))
    assert config["networks"]["youtube-egress"]["internal"] is True
    for service in ("youtube-egress", "fixture-upstream"):
        assert set(config["services"][service]["networks"]) == {"youtube-egress"}
    assert config["services"]["youtube-producer"]["network_mode"] == "none"
    project.compose("up", "--no-build", "--pull", "never", "-d", "fixture-upstream")
    eventually(
        lambda: project.docker("logs", project.identifier("fixture-upstream")),
        lambda output: output == "fixture ready",
    )
    project.compose("up", "--no-build", "--pull", "never", "-d", "--wait", "api", "worker")


def test_live_youtube_cdn_discovery(fault_project: Project, tmp_path: Path) -> None:
    project = fault_project
    start_live_youtube_fixture(project, tmp_path)

    def upstream_events() -> list[str]:
        return project.docker(
            "logs", project.identifier("fixture-upstream"), merge_output=True
        ).splitlines()

    def media(video: str) -> dict[str, str]:
        return {"operation": "extract-mp3", "url": f"https://youtu.be/{video}"}

    assert (
        project.http("/conversions", method="POST", key="missing", media=media("NotGranted1"))[0]
        == 503
    )
    assert project.sql("SELECT count(*) FROM uvibe.jobs") == "0"
    assert upstream_events() == ["fixture ready"]

    events = ["fixture ready"]
    for video, destination, sealed in (
        ("Discover001", "--discover-cdn", True),
        ("Mismatch001", "--discover-cdn", False),
        ("Rejected001", "--discover-cdn", False),
        ("Allowlist01", CDN, True),
    ):
        acquisition_id = UUID(
            project.compose(
                "run",
                "--rm",
                "--no-deps",
                "--pull",
                "never",
                "youtube-authorize",
                video,
                str(uuid4()),
                destination,
            )
        )
        job = project.submit(video, media(video))
        assert (
            eventually(lambda job=job: project.state(job), lambda state: state == "failed")
            == "failed"
        )
        status, body = project.http(f"/conversions/{job}")
        assert status == 200 and json.loads(body)["failure"] == "unsupported_media"
        row = project.sql(
            "SELECT a.source_id, a.state, a.received_bytes, a.sha256, a.resource_sha256, "
            "a.object_id, a.fetch_exited_at <= a.finished_at, a.final_origin, a.failure, "
            "cardinality(a.destination_hosts) "
            "FROM uvibe.acquisitions a JOIN uvibe.jobs j ON j.acquisition_id = a.id "
            f"WHERE j.id = '{job}' AND a.id = '{acquisition_id}'"
        ).split("|")
        events.append(f"player {video}")
        assert row[0] == video and row[9] == ("0" if destination == "--discover-cdn" else "1")
        if sealed:
            assert row[1] == "sealed" and row[6:9] == ["t", f"https://{CDN}", ""]
            audio = base64.b64decode(
                project.compose(
                    "exec", "-T", "worker", "base64", f"/quarantine/inputs/{UUID(row[5]).hex}/input"
                )
            )
            assert int(row[2]) == len(audio) and row[3] == hashlib.sha256(audio).hexdigest()
            fixture_digest = project.compose(
                "exec", "-T", "fixture-upstream", "sha256sum", "/opt/uvibe/youtube/tone-a.webm"
            ).split()[0]
            assert row[3] == fixture_digest
            if destination == "--discover-cdn":
                resource = (
                    f"https://{CDN}/videoplayback?id={video}&itag=251&clen={len(audio)}"
                    "&sparams=id%2Citag%2Cclen&sig=synthetic-signature"
                )
                assert row[4] == hashlib.sha256(resource.encode()).hexdigest()
            else:
                assert row[4] == ""
            events.append(f"media {video}")
            print(
                f"{video}: HTTP 202, {row[2]} bytes, SHA-256 {row[3]}, "
                f"resource {row[4] or 'exact allowlist'}, exit before seal"
            )
        else:
            assert row[1:8] == ["stopped", "", "", "", "", "t", ""]
            print(f"{video}: {row[8]}, no media request or seal")
        assert upstream_events() == events
        assert project.http(f"/conversions/{job}/result")[0] == 409
    logs = project.compose("logs", "--no-log-prefix", "youtube-egress")
    assert "pilot_egress invalid_player_video" in logs
    assert "pilot_egress local_egress_denied" in logs
    assert "executor called" not in project.docker(
        "logs", project.identifier("media-executor"), merge_output=True
    )
    assert project.sql("SELECT count(*) FROM uvibe.artifacts") == "0"


def test_youtube_webm_stream_and_verified_exit(fault_project: Project, tmp_path: Path) -> None:
    project = fault_project
    start_live_youtube_fixture(project, tmp_path, convert=True)

    def acquisition(job: UUID) -> list[str]:
        return project.sql(
            "SELECT a.state, a.failure, a.reserved_bytes, a.fetch_reserved_bytes, "
            "a.fetch_exited_at <= COALESCE(a.deleted_at, a.finished_at), "
            "a.fetch_boundary_id, a.received_bytes, "
            "EXTRACT(EPOCH FROM a.finished_at - a.started_at), a.sha256, a.object_id, "
            "EXTRACT(EPOCH FROM a.attempt_until - a.started_at), "
            "EXTRACT(EPOCH FROM statement_timestamp() - a.started_at), "
            "EXTRACT(EPOCH FROM j.next_check_at - statement_timestamp()), j.state "
            "FROM uvibe.acquisitions a JOIN uvibe.jobs j ON j.acquisition_id = a.id "
            f"WHERE j.id = '{job}';"
        ).split("|")

    for video, terminal in (
        (ABORT_VIDEO, "failed"),
        (OVERSIZE_VIDEO, "failed"),
        (STALL_VIDEO, "failed"),
        (CANCEL_VIDEO, "cancelled"),
        (SLOW_VIDEO, "succeeded"),
    ):
        job = project.submit(
            video, {"operation": "extract-mp3", "url": f"https://youtu.be/{video}"}
        )
        if video in {STALL_VIDEO, CANCEL_VIDEO, SLOW_VIDEO}:
            held = eventually(
                lambda job=job: acquisition(job), lambda row: row[0] == "transferring"
            )
            assert held[2:5] == ["5242880", "2621440", ""]
        if video in {CANCEL_VIDEO, SLOW_VIDEO}:
            # Observe the same claimed job after its former acquisition fence and initial lease.
            time.sleep(31)
            active = acquisition(job)
            assert active[0] == "transferring" and active[2:5] == ["5242880", "2621440", ""]
            assert float(active[11]) > 30 and 15 < float(active[12]) <= 20
            assert active[13] == "running"
            print(
                f"{video} acquisition_age_seconds={active[11]} "
                f"lease_remaining_seconds={active[12]}",
                flush=True,
            )
        if video == CANCEL_VIDEO:
            code, body = project.http(f"/conversions/{job}/cancel", method="POST")
            assert code == 200 and json.loads(body)["state"] == "cancelled"
        assert (
            eventually(
                lambda job=job: project.state(job),
                lambda state, terminal=terminal: state == terminal,
                30,
            )
            == terminal
        )
        row = (
            eventually(lambda job=job: acquisition(job), lambda row: row[2:4] == ["0", "0"])
            if terminal != "succeeded"
            else acquisition(job)
        )
        (
            state,
            failure,
            reserved,
            fetch_reserved,
            verified,
            boundary_id,
            received,
            elapsed,
            digest,
            object_id,
            attempt_seconds,
            _age,
            _lease_remaining,
            job_state,
        ) = row
        assert job_state == terminal and 194.99 <= float(attempt_seconds) <= 195.01
        producer_log = project.compose("logs", "--no-log-prefix", "youtube-producer")
        egress_log = project.compose("logs", "--no-log-prefix", "youtube-egress")
        assert verified == "t" and fetch_reserved == "0", (
            video,
            row,
            producer_log,
            egress_log,
        )
        assert (
            project.docker("exec", project.identifier("youtube-producer"), "ls", "/scratch") == ""
        )

        (producer_timing,) = (
            line
            for line in producer_log.splitlines()
            if line.startswith(f"producer_timing boundary_id={boundary_id} ")
        )
        fields = dict(field.split("=", 1) for field in producer_timing.split()[1:])
        started = int(fields["started_ns"])
        deadline = int(fields["deadline_ns"])
        exited = int(fields["exited_ns"])
        assert deadline - started == 180_000_000_000

        assert "synthetic-signature" not in egress_log
        assert "Synthetic watch page" not in egress_log
        timings: dict[tuple[str, str], tuple[int, int]] = {}
        for line in egress_log.splitlines():
            if line.startswith("pilot_egress_timing ") and line.endswith(
                f"boundary_id={boundary_id}"
            ):
                _, route, phase, stamp, value, _ = line.split()
                timings[route, phase] = (int(stamp), int(value))
        watch_start = timings["watch", "request"][0]
        watch_end = timings["watch", "body_complete"][0]
        player_start = timings["player", "request"][0]
        player_end = timings["player", "body_complete"][0]
        media_start = timings["media", "request"][0]
        media_headers, status = timings["media", "headers"]
        assert status == 200
        assert started <= watch_start <= watch_end <= player_start <= player_end
        assert player_end <= media_start <= media_headers

        if video == SLOW_VIDEO:
            media_end, size = timings["media", "body_complete"]
            first_received = timings["media", "first_chunk_received"][0]
            first_forwarded = timings["media", "first_chunk_forwarded"][0]
            last_received = timings["media", "last_chunk_received"][0]
            last_forwarded = timings["media", "last_chunk_forwarded"][0]
            fixture_log = project.docker("logs", project.identifier("fixture-upstream"))
            chunks = [
                int(line.split()[2])
                for line in fixture_log.splitlines()
                if line.startswith(f"fixture_chunk {video} ")
            ]
            assert len(chunks) == 12
            assert media_start <= chunks[0] <= first_received <= first_forwarded
            assert first_forwarded < chunks[1]
            assert 30_000_000_000 < last_received - first_received
            assert chunks[-1] <= last_received <= last_forwarded <= media_end <= exited < deadline
            assert all(
                later - earlier < 5_000_000_000
                for earlier, later in zip(chunks, chunks[1:], strict=False)
            )
            assert fields["reason"] == "exit"
            assert state == "sealed" and failure == "" and int(received) == size > 0
            assert (
                digest
                == project.docker(
                    "exec",
                    project.identifier("fixture-upstream"),
                    "sha256sum",
                    "/opt/uvibe/youtube/tone-a.webm",
                ).split()[0]
            )
            assert object_id and 30 < float(elapsed) < 72
            code, headers, payload = project.http_response(f"/conversions/{job}/result")
            assert code == 200 and headers["content-type"] == "audio/mpeg"
            assert decode_mp3(project, payload) == "mp3,16000,1"
        else:
            assert state == "stopped" and reserved == "0" and received == digest == object_id == ""
            assert ("media", "body_complete") not in timings
            first, first_bytes = timings["media", "first_chunk_forwarded"]
            assert project.http(f"/conversions/{job}/result")[0] == 409
            if video == STALL_VIDEO:
                close = timings["media", "client_closed"][0]
                assert fields["reason"] == "exit" and failure == "acquisition_failed"
                assert first_bytes == 32 and timings["media", "last_chunk_forwarded"] == (first, 32)
                assert 11_000_000_000 <= close - first < 14_000_000_000 and exited < deadline
                assert ("media", "transport_error") not in timings
            elif video == CANCEL_VIDEO:
                assert fields["reason"] == failure == "authority_lost"
                last, last_count = timings["media", "last_chunk_forwarded"]
                assert first < last <= timings["media", "client_closed"][0]
                assert last_count > first_bytes and exited < deadline
            elif video == OVERSIZE_VIDEO:
                assert fields["reason"] == "exit" and failure == "acquisition_failed"
                assert first_bytes == 32 and exited < deadline
                assert "pilot_egress unexpected_media_response" in egress_log
            else:
                error = timings["media", "transport_error"][0]
                assert fields["reason"] == "exit" and failure == "acquisition_failed"
                assert first_bytes == 32 and media_headers <= error <= exited < deadline
                assert ("media", "client_closed") not in timings

        elapsed_ms = {
            f"{route}.{phase}": (stamp - started) // 1_000_000
            for (route, phase), (stamp, _) in timings.items()
        }
        print(
            video,
            elapsed_ms,
            f"producer_exit_ms={(exited - started) // 1_000_000}",
            f"acquisition_seconds={elapsed}",
            fields["reason"],
            flush=True,
        )


def decode_mp3(project: Project, payload: bytes) -> str:
    return project.docker(
        "exec",
        "-i",
        project.identifier("media-executor"),
        "python",
        "-c",
        "import base64, subprocess, sys;"
        "body=base64.b64decode(sys.stdin.buffer.read());"
        "subprocess.run(['/usr/bin/ffprobe','-v','error','-show_entries',"
        "'stream=codec_name,sample_rate,channels','-of','csv=p=0','-i','pipe:0'],"
        "input=body,check=True);"
        "subprocess.run(['/usr/bin/ffmpeg','-v','error','-xerror','-i','pipe:0',"
        "'-f','null','-'],input=body,check=True)",
        stdin=base64.b64encode(payload).decode(),
    )


def test_local_youtube_runtime(fault_project: Project) -> None:
    project = fault_project
    videos = (
        "ControlledA",
        "ControlledB",
        "Mismatch_01",
        "Oversized01",
        "ProviderDny",
        "Timeout__01",
        "Cancelled01",
        "Crash____01",
    )
    grants = {video: str(uuid4()) for video in videos}
    project.overlays = ("-f", "compose.yaml", "-f", "compose.youtube.yaml")
    project.env.update(
        UVIBE_YOUTUBE_PRINCIPAL=str(uuid4()),
        UVIBE_YOUTUBE_GRANTS=json.dumps(grants),
        UVIBE_YOUTUBE_CONTROLLED="true",
        UVIBE_YOUTUBE_PRODUCER_IMAGE=os.getenv(
            "UVIBE_YOUTUBE_PRODUCER_IMAGE", "uvibe-youtube-verification:local"
        ),
    )
    for video in videos:
        project.compose("run", "--rm", "--no-deps", "youtube-authorize", video, str(uuid4()))

    project.compose("up", "--no-build", "-d", "--wait", "api", "worker", "maintenance")
    producer = project.identifier("youtube-producer")
    executor = project.identifier("media-executor")
    image = json.loads(project.docker("inspect", producer))[0]
    host = image["HostConfig"]
    assert (host["NetworkMode"], host["Memory"], host["MemorySwap"], host["PidsLimit"]) == (
        "none",
        96 * 1024**2,
        96 * 1024**2,
        16,
    )
    assert host["ReadonlyRootfs"] and host["Init"] and host["NanoCpus"] == 1_000_000_000
    assert {mount["Destination"] for mount in image["Mounts"]} == {"/run/uvibe-youtube"}
    assert all("PASSWORD" not in entry for entry in image["Config"]["Env"])
    assert project.docker("exec", producer, "python", "-m", "yt_dlp", "--version") == "2026.11.23"
    for tool in ("ffmpeg", "ffprobe"):
        version = project.docker("exec", executor, tool, "-version").splitlines()[0]
        assert "7.1.6-0+deb13u1" in version
        print(version)

    def submit(video: str, key: str) -> tuple[int, dict[str, str], bytes]:
        return project.http_response(
            "/conversions",
            method="POST",
            key=key,
            media={"operation": "extract-mp3", "url": f"https://youtu.be/{video}"},
        )

    def accepted(video: str) -> tuple[str, UUID]:
        status, headers, body = project.http_response(
            "/conversions",
            method="POST",
            key=video,
            media={
                "operation": "extract-mp3",
                "url": f"https://www.youtube.com/watch?v={video}&list=ControlledList&index=2",
            },
        )
        assert status == 202, (status, body)
        job = UUID(json.loads(body)["id"])
        assert headers["location"] == f"/conversions/{job}"
        return headers["location"], job

    assert submit("invalid", "invalid")[0] == 422
    assert submit("Unknown__01", "missing")[0] == 503
    results = {}
    for video in videos[:2]:
        location, job = accepted(video)
        assert json.loads(submit(video, video)[2])["id"] == str(job)
        assert submit(video, "different-key")[0] == 409
        assert (
            eventually(
                lambda job=job: project.state(job), lambda value: value not in {"queued", "running"}
            )
            == "succeeded"
        )
        status, headers, payload = project.http_response(f"{location}/result")
        assert status == 200 and headers["content-type"] == "audio/mpeg"
        assert headers["content-disposition"].startswith("attachment;")
        assert int(headers["content-length"]) == len(payload)
        result_digest = hashlib.sha256(payload).hexdigest()
        row = project.sql(
            "SELECT a.source_id, a.sha256, a.received_bytes, "
            "a.fetch_exited_at <= a.finished_at, j.state, o.sha256, o.size "
            "FROM uvibe.acquisitions a JOIN uvibe.jobs j ON j.acquisition_id = a.id "
            "JOIN uvibe.artifacts o ON o.job_id = j.id "
            f"WHERE j.id = '{job}'"
        ).split("|")
        assert row[0] == video and row[3:] == ["t", "succeeded", result_digest, str(len(payload))]
        results[video] = (row[1], result_digest)
        probe = decode_mp3(project, payload)
        assert probe == "mp3,16000,1"
        print(
            json.dumps(
                {
                    "job_id": str(job),
                    "source_id": video,
                    "input_sha256": row[1],
                    "input_bytes": int(row[2]),
                    "output_sha256": result_digest,
                    "content_length": len(payload),
                    "status": status,
                    "probe": probe,
                }
            )
        )
    assert all(a != b for a, b in zip(*results.values(), strict=True))
    assert submit("ControlledA", "ControlledB")[0] == 409
    assert submit("ControlledB", "ControlledA")[0] == 409

    def assert_no_artifact(location: str, job: UUID, state: str, reason: str) -> None:
        assert eventually(lambda: project.state(job), lambda value: value == state) == state
        assert project.http(f"{location}/result")[0] == 409
        assert project.sql(f"SELECT count(*) FROM uvibe.artifacts WHERE job_id = '{job}'") == "0"
        assert (
            eventually(
                lambda: project.sql(
                    "SELECT a.failure, a.fetch_reserved_bytes, a.reserved_bytes "
                    "FROM uvibe.acquisitions a JOIN uvibe.jobs j ON j.acquisition_id = a.id "
                    f"WHERE j.id = '{job}'"
                ),
                lambda value: value == f"{reason}|0|0",
            )
            == f"{reason}|0|0"
        )
        print(f"{job} {state} {reason} no artifact; cleared reservations")

    for video, reason in (
        ("Mismatch_01", "source_mismatch"),
        ("Oversized01", "resource_exhausted"),
        ("ProviderDny", "provider_denied"),
        ("Timeout__01", "deadline_exceeded"),
    ):
        location, job = accepted(video)
        assert_no_artifact(location, job, "failed", reason)

    for video in ("Cancelled01", "Crash____01"):
        location, job = accepted(video)
        eventually(
            lambda: project.docker("exec", producer, "ls", "/scratch"),
            lambda output: output.startswith("attempt-"),
        )
        if video == "Crash____01":
            boundary = UUID(
                project.sql(
                    "SELECT boundary_id FROM uvibe.attempts "
                    f"WHERE job_id = '{job}' AND generation = 1"
                )
            )
            project.kill_main(project.identifier("worker"))
            project.compose(
                "exec",
                "-T",
                "maintenance",
                PYTHON,
                "-m",
                "uvibe.bootstrap.maintenance",
                "record-exit",
                "--verified-boundary",
                str(boundary),
            )
        assert project.http(f"{location}/cancel", method="POST")[0] == 200
        if video == "Crash____01":
            project.compose("start", "worker")
        assert_no_artifact(
            location,
            job,
            "cancelled",
            "authority_lost" if video == "Cancelled01" else "interrupted",
        )
        assert not project.docker("exec", producer, "ls", "/scratch")


def test_local_youtube_grant_authority(fault_project: Project, tmp_path: Path) -> None:
    project = fault_project
    grants = {
        video: str(uuid4())
        for video in (
            "Timeout__01",
            "Cancelled01",
            "ControlledA",
            "ControlledB",
            "MediaGate01",
            "RetryTest01",
            "CancelSeal1",
        )
    }
    hook = ROOT / "tests/fixtures/youtube_publication_barrier.py"
    overlay = tmp_path / "authority.yaml"
    overlay.write_text(
        "services:\n  worker:\n"
        f"    command: [{PYTHON}, /grant-barrier.py]\n"
        f"    volumes: [{json.dumps(f'{hook}:/grant-barrier.py:ro')}]\n"
    )
    project.overlays = (
        "-f",
        "compose.yaml",
        "-f",
        "compose.youtube.yaml",
        "-f",
        str(overlay),
    )
    project.env.update(
        UVIBE_YOUTUBE_PRINCIPAL=str(uuid4()),
        UVIBE_YOUTUBE_GRANTS=json.dumps(grants),
        UVIBE_YOUTUBE_CONTROLLED="true",
        UVIBE_YOUTUBE_PRODUCER_IMAGE=os.getenv(
            "UVIBE_YOUTUBE_PRODUCER_IMAGE", "uvibe-youtube-verification:local"
        ),
    )
    for video in grants:
        project.compose("run", "--rm", "--no-deps", "youtube-authorize", video, str(uuid4()))
    project.compose("up", "--no-build", "-d", "--wait", "api", "worker")
    producer = project.identifier("youtube-producer")

    def submit(video: str) -> UUID:
        return project.submit(
            video, {"operation": "extract-mp3", "url": f"https://youtu.be/{video}"}
        )

    def grant_update(video: str, column: str) -> str:
        return (
            f"UPDATE uvibe.acquisitions SET {column} = clock_timestamp() "
            f"WHERE id = '{grants[video]}'"
        )

    def inspect(job: UUID) -> dict[str, object]:
        # Wait for producer/consumer exit recording, with maintenance stopped.
        settled = eventually(
            lambda: project.sql(
                "SELECT (t.exited_at IS NOT NULL), j.state, j.failure, j.generation, "
                "(SELECT count(*) FROM uvibe.artifacts WHERE job_id = j.id) "
                "FROM uvibe.jobs j JOIN uvibe.attempts t ON t.job_id = j.id "
                f"WHERE j.id = '{job}' AND t.generation = 1"
            ),
            lambda row: row.startswith("t|"),
        )
        _, state, failure, generation, artifacts = settled.split("|")
        download = project.http(f"/conversions/{job}/result")[0]
        observed = {
            "job": str(job),
            "state": state,
            "failure": failure or None,
            "generation": int(generation),
            "artifacts": int(artifacts),
            "download": download,
        }
        print(json.dumps(observed))
        return observed

    observations = []
    for video, column, code in (
        ("Timeout__01", "revoked_at", "authorization_revoked"),
        ("Cancelled01", "valid_until", "authorization_expired"),
    ):
        job = submit(video)
        eventually(
            lambda: project.docker("exec", producer, "ls", "/scratch"),
            lambda output: output.startswith("attempt-"),
        )
        project.sql(grant_update(video, column))
        observations.append((inspect(job), code))
        eventually(
            lambda video=video: project.sql(
                "SELECT fetch_exited_at IS NOT NULL AND deleted_at IS NOT NULL "
                "AND fetch_reserved_bytes = 0 AND reserved_bytes = 0 FROM uvibe.acquisitions "
                f"WHERE id = '{grants[video]}'"
            ),
            lambda row: row == "t",
        )
        assert not project.docker("exec", producer, "ls", "/scratch")

    worker = project.identifier("worker")

    def ready_at(video: str, phase: str = "publish") -> UUID:
        job = submit(video)
        eventually(
            lambda: project.docker("exec", worker, "ls", "/tmp"),  # noqa: S108
            lambda output: f"{phase}-{grants[video]}" in output.splitlines(),
        )
        assert (
            project.sql(f"SELECT state FROM uvibe.acquisitions WHERE id = '{grants[video]}'")
            == "sealed"
        )
        return job

    def release(video: str, phase: str = "publish") -> None:
        marker = f"/tmp/release-{phase}-{grants[video]}"  # noqa: S108 - private Worker tmpfs.
        project.docker("exec", worker, "touch", marker)

    video = "ControlledA"
    job = ready_at(video)
    command = [
        "docker",
        "exec",
        "-i",
        project.identifier("db"),
        "sh",
        "-ec",
        'PGPASSWORD="$POSTGRES_PASSWORD" psql -X -qAt -v ON_ERROR_STOP=1 '
        '-h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
    ]
    # Hold an uncommitted revocation while the Worker enters PostgresJobs.publish.
    with subprocess.Popen(  # noqa: S603 - Fixed Docker and psql commands.
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as revoker:
        assert revoker.stdin is not None and revoker.stdout is not None
        revoker.stdin.write(
            "BEGIN; SET LOCAL lock_timeout = '3s'; "
            + grant_update(video, "revoked_at")
            + "; SELECT 'row_locked';\n"
        )
        revoker.stdin.flush()
        assert revoker.stdout.readline().strip() == "row_locked"
        release(video)
        race = eventually(
            lambda: project.sql(
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_stat_activity "
                "WHERE usename = 'uvibe_worker' AND wait_event_type = 'Lock' "
                "AND query LIKE '%uvibe.acquisitions%FOR UPDATE%') THEN 'blocked' "
                f"ELSE (SELECT state FROM uvibe.jobs WHERE id = '{job}') END"
            ),
            lambda state: state in {"blocked", "succeeded", "failed"},
            timeout=3,
        )
        print(f"Publication with revocation holding the acquisition row: {race}")
        revoker.stdin.write("COMMIT;\n")
        revoker.stdin.close()
        assert revoker.wait(timeout=5) == 0
    observations.append((inspect(job), "authorization_revoked"))

    video = "ControlledB"
    job = ready_at(video)
    project.sql(grant_update(video, "valid_until"))
    release(video)
    observations.append((inspect(job), "authorization_expired"))

    assert race == "blocked"
    for observed, failure in observations:
        assert observed == {
            "job": observed["job"],
            "state": "failed",
            "failure": failure,
            "generation": 1,
            "artifacts": 0,
            "download": 409,
        }

    video = "MediaGate01"
    job = ready_at(video, "media")
    project.sql(grant_update(video, "valid_until"))
    release(video, "media")
    assert inspect(job) == {
        "job": str(job),
        "state": "failed",
        "failure": "authorization_expired",
        "generation": 1,
        "artifacts": 0,
        "download": 409,
    }

    video = "CancelSeal1"
    job = ready_at(video)
    assert project.http(f"/conversions/{job}/cancel", method="POST")[0] == 200
    project.sql(grant_update(video, "revoked_at"))
    release(video)
    assert inspect(job) == {
        "job": str(job),
        "state": "cancelled",
        "failure": None,
        "generation": 1,
        "artifacts": 0,
        "download": 409,
    }

    project.compose("up", "--no-build", "-d", "--wait", "maintenance")
    video = "RetryTest01"
    job = ready_at(video)
    acquisition = grants[video]
    seal = project.sql(
        f"SELECT object_id, sha256 FROM uvibe.acquisitions WHERE id = '{acquisition}'"
    )
    release(video)
    eventually(lambda: project.state(job), lambda state: state == "succeeded")
    assert project.http_response(f"/conversions/{job}/result")[1]["content-type"] == "audio/mpeg"
    assert (
        project.sql(
            "SELECT j.generation, t.failure, a.object_id, a.sha256 "
            "FROM uvibe.jobs j JOIN uvibe.attempts t ON t.job_id = j.id AND t.generation = 1 "
            f"JOIN uvibe.acquisitions a ON a.id = j.acquisition_id WHERE j.id = '{job}'"
        )
        == f"2|storage_unavailable|{seal}"
    )
    print(f"{job} succeeded in generation 2 using the original seal after a storage failure")
    eventually(
        lambda: project.docker("exec", worker, "ls", "-A", "/state/staging"),
        lambda output: not output,
    )
    assert not project.docker("exec", producer, "ls", "/scratch")
