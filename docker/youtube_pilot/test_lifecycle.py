import os
import stat
import subprocess
import sys
from io import BytesIO
from pathlib import Path

import pytest
import seal

LAUNCHER = Path(__file__).with_name("run-in-guest.sh")
STUBS = """
set -eu
mode=$1
attempt=stub-attempt
job_id=stub-job
proxy_id=
network_created=
mounted=
removals=0

timeout() {
    shift
    "$@"
}
docker() {
    case "$1" in
        start)
            test "$mode" != start-failed || return 1
            if [ "$mode" = session ]; then
                test "$2 $3" = "-a -i" || return 2
                IFS= read -r value
                test "$value" = dummy-session || return 3
                printf 'private result %s\n' "$value"
                printf 'private error %s\n' "$value" >&2
            fi ;;
        inspect)
            case "$3" in
                *ExitCode*)
                    printf '%s\n' '0 false'
                    test "$mode" != stage-inspect-failed ;;
                *Labels*)
                    printf '%s\n' "$attempt"
                    test "$mode" != owner-inspect-failed ;;
                *RestartCount*) printf '%s\n' 'false 0 0' ;;
                *Running*)
                    printf '%s\n' false
                    test "$mode" != running-inspect-failed ;;
                *) return 99 ;;
            esac ;;
        rm)
            removals=$((removals + 1))
            printf 'remove %s\n' "$3" >&2
            case "$mode" in
                remove-once) test "$removals" -gt 1 ;;
                remove-always) return 1 ;;
            esac ;;
        *) return 99 ;;
    esac
}
"""
DRIVER = """
authenticated=0
if [ "$mode" = session ]; then authenticated=1; fi
if run_job "$authenticated"; then
    printf 'stage succeeded <%s>\n' "$job_id"
else
    printf 'stage failed <%s>\n' "$job_id"
    exit 7
fi
"""


def run_stubbed_job(mode: str) -> subprocess.CompletedProcess[str]:
    launcher = LAUNCHER.read_text()
    cleanup = launcher[launcher.index("exit_container()") : launcher.index("scratch()")]
    stage = launcher[launcher.index("run_job()") : launcher.index("start_proxy local 0")]
    return subprocess.run(  # noqa: S603 - fixed shell and local launcher with a stub Docker function.
        ["/bin/sh", "-c", STUBS + cleanup + stage + DRIVER, "pilot-test", mode],
        capture_output=True,
        text=True,
        input="dummy-session\n" if mode == "session" else None,
        check=False,
        timeout=5,
    )


@pytest.mark.parametrize(
    ("mode", "exit_code", "removals", "cleaned"),
    (
        ("success", 0, 1, True),
        ("start-failed", 7, 1, True),
        ("stage-inspect-failed", 7, 1, True),
        ("owner-inspect-failed", 1, 0, False),
        ("running-inspect-failed", 1, 0, False),
        ("remove-once", 7, 2, True),
        ("remove-always", 1, 2, False),
    ),
)
def test_stage_preserves_identifier_until_cleanup_succeeds(
    mode: str, exit_code: int, removals: int, *, cleaned: bool
) -> None:
    result = run_stubbed_job(mode)
    assert result.returncode == exit_code
    assert result.stderr.splitlines().count("remove stub-job") == removals
    if mode == "success":
        assert "stage succeeded <>" in result.stdout
    else:
        assert "stage failed <stub-job>" in result.stdout
        assert "stage succeeded" not in result.stdout
    assert ("Pilot containers exited and scratch mounts were removed." in result.stdout) == cleaned
    assert ("Unable to establish complete pilot teardown." in result.stderr) != cleaned


def test_authenticated_stage_uses_stdin_and_suppresses_raw_output() -> None:
    result = run_stubbed_job("session")
    assert result.returncode == 0
    assert "stage succeeded <>" in result.stdout
    assert "dummy-session" not in result.stdout + result.stderr


def test_source_only_mode_exports_after_the_proxy_exit() -> None:
    launcher = LAUNCHER.read_text()
    start = launcher.index("proxy_running=")
    stage = launcher[start : launcher.index("for mode in convert verify")]
    stubs = """
set -eu
handoff=1
proxy_id=stub-proxy
root=/private-attempt
pilot_scripts=/pilot-launcher
pilot_pythonpath=/pilot-src
grant_file=$root/grant.json
exec 3>&1 1>&2
docker() {
    test "$1" = inspect
    printf 'true\n'
}
exit_container() {
    test "$1" = stub-proxy
    printf 'proxy exit verified\n'
}
sudo() {
    case "$1" in
        cat) printf 'provider receipt\n' ;;
        env)
            test "$2 $3 $4 $5" = 'PYTHONPATH=/pilot-src python3 /pilot-launcher/seal.py handoff'
            test "$6 $7" = '/private-attempt /private-attempt/grant.json'
            printf 'source frame\n' ;;
        *) exit 99 ;;
    esac
}
"""
    result = subprocess.run(  # noqa: S603 - Fixed shell and local launcher with stubbed commands.
        ["/bin/sh", "-c", stubs + stage + "exit 99"],
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    )
    assert result.returncode == 0
    assert result.stdout == "source frame\n"
    assert result.stderr == "proxy exit verified\nprovider receipt\n"


PROXY_DOCKER = r"""#!/bin/sh
set -eu
case "$1" in
    inspect)
        test "$4" = stub-acquisition
        case "$3" in
            *Labels*) printf 'stub-attempt\n' ;;
            *RestartCount*) printf 'false 0 0\n' ;;
            *Running*)
                if [ -e "$PILOT_TEST_ROOT/stopped" ]; then
                    printf 'false\n'
                else
                    printf 'true\n'
                fi ;;
            *) exit 99 ;;
        esac ;;
    exec)
        test "$2 $3 $4" = "stub-acquisition sh -c"
        printf 'probe\n' >>"$PILOT_TEST_ROOT/events"
        case "$PILOT_TEST_MODE" in
            early-exit) touch "$PILOT_TEST_ROOT/stopped"; exit 1 ;;
            timeout) exec sleep 30 ;;
        esac
        if [ -e "$PILOT_TEST_ROOT/probed" ]; then
            if [ -e "$PILOT_TEST_ROOT/marker" ]; then
                printf '  0: 02FB1DAC:1F90 00000000:0000 0A 0\n' >"$PILOT_TEST_ROOT/tcp"
            else
                printf '  0: 02FB1DAC:1F90 00000000:0000 01 0\n' >"$PILOT_TEST_ROOT/tcp"
                touch "$PILOT_TEST_ROOT/marker"
            fi
        else
            touch "$PILOT_TEST_ROOT/probed"
        fi
        probe=$(printf '%s\n' "$5" | sed \
            -e 's|/tmp/uvibe-pilot-ready|"$PILOT_TEST_ROOT/marker"|' \
            -e 's|/proc/net/tcp|"$PILOT_TEST_ROOT/tcp"|')
        sh -c "$probe" ;;
    kill)
        test "$3" = stub-acquisition
        touch "$PILOT_TEST_ROOT/stopped"
        printf 'kill proxy\n' >>"$PILOT_TEST_ROOT/events" ;;
    rm)
        test "$3" = stub-acquisition
        printf 'remove proxy\n' >>"$PILOT_TEST_ROOT/events" ;;
    *) exit 99 ;;
esac
"""
PROXY_DRIVER = """
set -eu
attempt=stub-attempt
job_id=
proxy_id=
network_created=
mounted=
authenticated=0
start_proxy() {
    test "$*" = 'none 1 0'
    proxy_id=stub-acquisition
}
create_downloader() {
    printf 'create downloader\n' >>"$PILOT_TEST_ROOT/events"
}
run_job() {
    printf 'start downloader\n' >>"$PILOT_TEST_ROOT/events"
}
"""


@pytest.mark.parametrize(
    ("mode", "exit_code", "events"),
    (
        ("delayed", 0, ["probe"] * 3 + ["create downloader", "start downloader", "kill proxy"]),
        ("early-exit", 1, ["probe"]),
        ("timeout", 1, ["probe", "kill proxy"]),
    ),
)
def test_acquisition_readiness_gates_downloader_and_cleans_up(
    tmp_path: Path, mode: str, exit_code: int, events: list[str]
) -> None:
    docker = tmp_path / "docker"
    docker.write_text(PROXY_DOCKER)
    docker.chmod(0o700)
    launcher = LAUNCHER.read_text()
    cleanup = launcher[launcher.index("exit_container()") : launcher.index("scratch()")]
    readiness = launcher[launcher.index("wait_for_proxy()") : launcher.index("create_downloader()")]
    acquisition = launcher[launcher.index("start_proxy none") : launcher.index("proxy_running=")]
    result = subprocess.run(  # noqa: S603 - fixed shell and launcher with a local Docker stub.
        ["/bin/sh", "-c", PROXY_DRIVER + cleanup + readiness + acquisition],
        env=os.environ
        | {
            "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
            "PILOT_TEST_ROOT": str(tmp_path),
            "PILOT_TEST_MODE": mode,
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    assert result.returncode == exit_code
    assert (tmp_path / "events").read_text().splitlines() == [*events, "remove proxy"]
    assert ("Acquisition result local_proxy_failure" in result.stdout) == (exit_code != 0)
    assert "Pilot containers exited and scratch mounts were removed." in result.stdout


@pytest.mark.skipif(not hasattr(os, "O_TMPFILE"), reason="requires a Linux filesystem")
def test_publish_reuses_private_directory_and_preserves_collision(tmp_path: Path) -> None:
    result = tmp_path / "result"
    result.mkdir(mode=0o700)
    earlier = result / "earlier.mp3"
    earlier.write_bytes(b"earlier output")
    uid, gid = os.getuid(), os.getgid()
    destination = result / seal.OUTPUT_NAME

    seal.publish(BytesIO(b"verified output"), result, uid, gid)
    original = destination.stat()
    assert (original.st_uid, original.st_gid, stat.S_IMODE(original.st_mode)) == (uid, gid, 0o400)

    with pytest.raises(FileExistsError):
        seal.publish(BytesIO(b"new output"), result, uid, gid)
    assert destination.stat().st_ino == original.st_ino
    assert destination.read_bytes() == b"verified output"
    assert earlier.read_bytes() == b"earlier output"
    assert set(result.iterdir()) == {earlier, destination}


@pytest.mark.skipif(
    not hasattr(os, "O_TMPFILE") or os.geteuid() != 0,
    reason="requires Linux root to exercise the launcher ownership handoff",
)
def test_publish_cli_sets_invoking_owner_group_and_mode(tmp_path: Path) -> None:
    output = tmp_path / "output"
    output.mkdir()
    source = output / seal.OUTPUT_NAME
    source.write_bytes(b"verified output")
    os.chown(source, 10005, 10005)
    result = tmp_path / "result"
    result.mkdir(mode=0o700)
    os.chown(result, 1000, 1000)
    command = [
        sys.executable,
        str(LAUNCHER.with_name("seal.py")),
        "publish",
        str(tmp_path),
        str(result),
        "1000",
        "1000",
    ]
    subprocess.run(command, check=True, timeout=5)  # noqa: S603 - local pilot CLI and fixtures.
    destination = result / seal.OUTPUT_NAME
    published = destination.stat()
    assert (published.st_uid, published.st_gid) == (1000, 1000)
    assert stat.S_IMODE(published.st_mode) == 0o400
    assert destination.read_bytes() == b"verified output"


@pytest.mark.parametrize("unsafe", ("symlink", "mode"))
def test_publish_rejects_unsafe_result_directory(tmp_path: Path, unsafe: str) -> None:
    private = tmp_path / "private"
    private.mkdir(mode=0o700)
    result = tmp_path / "result"
    if unsafe == "symlink":
        result.symlink_to(private, target_is_directory=True)
    else:
        result.mkdir()
        result.chmod(0o750)
    with pytest.raises((OSError, ValueError)):
        seal.publish(BytesIO(b"verified output"), result, os.getuid(), os.getgid())
    assert not list(private.iterdir())
    assert not list(result.iterdir())


@pytest.mark.parametrize(
    ("status", "state", "proxy_code", "expected"),
    (
        ("1", "1 false", "provider_denial_login_required", "provider_denial_login_required"),
        ("1", "1 false", "invalid_player_response", "invalid_player_response"),
        ("1", "1 false", "local_egress_denied", "local_egress_denied"),
        ("1", "1 false", "dummy-secret", "extractor_failure"),
        ("65", "65 false", "", "invalid_session_input"),
        ("137", "137 true", "", "acquisition_memory_exhausted"),
        ("124", "143 false", "", "acquisition_deadline_exceeded"),
        ("1", "", "", "local_launcher_failure"),
    ),
)
def test_launcher_reports_only_sanitized_codes(
    tmp_path: Path, status: str, state: str, proxy_code: str, expected: str
) -> None:
    launcher = LAUNCHER.read_text()
    classify = launcher[
        launcher.index("acquisition_failure()") : launcher.index("start_proxy local 0")
    ]
    (tmp_path / "claim").mkdir()
    (tmp_path / "claim/failure-code").write_text(proxy_code + "\n")
    stub = 'set -eu\nstatus=$1\nstate=$2\nroot=$3\nsudo() { "$@"; }\n'
    result = subprocess.run(  # noqa: S603 - fixed shell and local classifier with stubbed sudo.
        [
            "/bin/sh",
            "-c",
            stub + classify + "acquisition_failure",
            "pilot-test",
            status,
            state,
            str(tmp_path),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert result.stdout == expected + "\n"
