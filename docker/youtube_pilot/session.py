"""Load an explicitly supplied YouTube session into an in-memory yt-dlp cookie stream."""

import re
from io import StringIO
from time import time
from typing import BinaryIO

MAX_SESSION_BYTES = 16 * 1024
_HEADER = "# Netscape HTTP Cookie File"
_HTTP_ONLY = "#HttpOnly_"
_NAME = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_VALUE = re.compile(r"[!#-+\--:<-\[\]-~]+")
_SID_COOKIES = {"SAPISID", "__Secure-1PAPISID", "__Secure-3PAPISID"}


class InvalidSession(ValueError):
    """The supplied input cannot be used as a pilot session."""


def load_session(source: BinaryIO) -> StringIO:
    payload = source.read(MAX_SESSION_BYTES + 1)
    if not 0 < len(payload) <= MAX_SESSION_BYTES:
        raise InvalidSession
    try:
        header, *lines = payload.decode("ascii").replace("\r\n", "\n").split("\n")
    except UnicodeDecodeError:
        raise InvalidSession from None
    if header != _HEADER:
        raise InvalidSession
    now = int(time())
    names: set[str] = set()
    scoped = [_HEADER]
    for line in lines:
        http_only = line.startswith(_HTTP_ONLY)
        if not http_only and (not line or line.startswith("#")):
            continue
        fields = line.removeprefix(_HTTP_ONLY).split("\t")
        if len(fields) != 7:
            raise InvalidSession
        domain, subdomains, path, secure, expires, name, value = fields
        if (
            (domain, subdomains) not in {("www.youtube.com", "FALSE"), (".youtube.com", "TRUE")}
            or path != "/"
            or secure != "TRUE"
            or not re.fullmatch(r"0|[1-9][0-9]{0,11}", expires)
            or (expires != "0" and int(expires) <= now)
            or not _NAME.fullmatch(name)
            or name in names
            or not _VALUE.fullmatch(value)
        ):
            raise InvalidSession
        names.add(name)
        host = _HTTP_ONLY + "www.youtube.com" if http_only else "www.youtube.com"
        scoped.append("\t".join((host, "FALSE", "/", "TRUE", expires, name, value)))
    if "LOGIN_INFO" not in names or not names.intersection(_SID_COOKIES):
        raise InvalidSession
    return StringIO("\n".join(scoped) + "\n")
