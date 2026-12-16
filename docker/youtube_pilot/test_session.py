from io import BytesIO
from pathlib import Path

import pytest
import session
from session import MAX_SESSION_BYTES, InvalidSession, load_session

HEADER = "# Netscape HTTP Cookie File\n"
LOGIN = "#HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t0\tLOGIN_INFO\tdummy-login\n"
SID = "www.youtube.com\tFALSE\t/\tTRUE\t9999999999\tSAPISID\tdummy-sid\n"


def test_session_input_is_scoped_and_disposed_in_memory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with load_session(BytesIO((HEADER + LOGIN + SID).encode())) as credentials:
        assert (
            credentials.getvalue()
            == HEADER + LOGIN.replace(".youtube.com\tTRUE", "www.youtube.com\tFALSE") + SID
        )
    assert credentials.closed
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "payload",
    (
        b"",
        b"x" * (MAX_SESSION_BYTES + 1),
        (HEADER + LOGIN).encode(),
        (HEADER + LOGIN + SID + SID).encode(),
        (HEADER + LOGIN + SID.replace("www.youtube.com", ".google.com")).encode(),
        (HEADER + LOGIN + SID.replace("FALSE\t/\tTRUE", "FALSE\t/\tFALSE")).encode(),
        (HEADER + LOGIN + SID.replace("\t/\t", "\t/watch\t")).encode(),
        (HEADER + LOGIN + SID.replace("9999999999", "1")).encode(),
        (HEADER + LOGIN + SID.replace("dummy-sid", "dummy-sid; bad")).encode(),
        (HEADER + LOGIN + SID.replace("dummy-sid", "dummy-sid\tbad")).encode(),
        (HEADER + LOGIN).encode() + b"\xff",
    ),
    ids=(
        "empty",
        "oversized",
        "no-sid",
        "duplicate-cookie",
        "unapproved-domain",
        "insecure-cookie",
        "wrong-path",
        "expired",
        "invalid-value",
        "extra-field",
        "invalid-encoding",
    ),
)
def test_invalid_session_is_rejected_without_echo(
    payload: bytes, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(session, "time", lambda: 2)
    with pytest.raises(InvalidSession) as rejected:
        load_session(BytesIO(payload))
    assert not str(rejected.value)
