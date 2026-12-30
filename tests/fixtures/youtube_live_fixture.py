"""Offline DNS, TLS provider, extractor, and Media Executor probe for live Compose tests."""

import json
import os
import socket
import ssl
import sys
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socketserver import BaseRequestHandler, UDPServer
from threading import Event, Thread
from time import monotonic_ns, sleep
from urllib.parse import parse_qs, urlsplit

CDN = "rr1---sn-discovery-fixture.googlevideo.com"
WEB = "www.youtube.com"
FIXTURE_IP = "93.184.216.3"
PLAYER = "/youtubei/v1/player"
TLS = Path("/fixture-tls")
SLOW_VIDEO = "SlowWebM001"
STALL_VIDEO = "StallWebM01"
ABORT_VIDEO = "AbortWebM01"
OVERSIZE_VIDEO = "BigWebM0001"
CANCEL_VIDEO = "CancelWebM1"
TIMED_VIDEOS = {SLOW_VIDEO, STALL_VIDEO, ABORT_VIDEO, OVERSIZE_VIDEO, CANCEL_VIDEO}


def upstream() -> None:
    from dns import message, rcode, rdatatype, rrset

    audio = Path("/opt/uvibe/youtube/tone-a.webm").read_bytes()

    class DNS(BaseRequestHandler):
        def handle(self) -> None:
            data, transport = self.request
            query = message.from_wire(data)
            answer = message.make_response(query)
            (question,) = query.question
            if question.name.to_text() not in {f"{WEB}.", f"{CDN}."}:
                answer.set_rcode(rcode.REFUSED)
            elif question.rdtype == rdatatype.A:
                answer.answer.append(rrset.from_text(question.name, 30, "IN", "A", FIXTURE_IP))
            transport.sendto(answer.to_wire(), self.client_address)

    class HTTPS(BaseHTTPRequestHandler):
        def log_message(self, _format: str, *args: object) -> None:
            pass

        def send_headers(self, kind: str, size: int) -> None:
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(size))
            self.end_headers()

        def send_body(self, kind: str, body: bytes) -> None:
            self.send_headers(kind, len(body))
            self.wfile.write(body)

        def send_timed_audio(self, video: str) -> None:
            if video == OVERSIZE_VIDEO:
                self.protocol_version = "HTTP/1.1"
                self.send_response(200)
                self.send_header("Content-Type", "audio/webm")
                self.send_header("Transfer-Encoding", "chunked")
                self.send_header("Connection", "close")
                self.end_headers()
                for chunk in (audio[:32], audio[32:] + b"excess"):
                    self.wfile.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
                    print(f"fixture_chunk {video} {monotonic_ns()} {len(chunk)}", flush=True)
                # The proxy must stop on excess data without waiting for a terminator.
                Event().wait(18)
                return
            self.send_headers("audio/webm", len(audio))
            if video in {SLOW_VIDEO, CANCEL_VIDEO}:
                for index in range(12):
                    start = len(audio) * index // 12
                    end = len(audio) * (index + 1) // 12
                    if index:
                        sleep(3.2)
                    self.wfile.write(audio[start:end])
                    print(f"fixture_chunk {video} {monotonic_ns()} {end}", flush=True)
            else:
                self.wfile.write(audio[:32])
                print(f"fixture_chunk {video} {monotonic_ns()} 32", flush=True)
                if video == STALL_VIDEO:
                    Event().wait(18)
                else:
                    self.connection.shutdown(socket.SHUT_WR)

        def do_POST(self) -> None:
            if urlsplit(self.path).path != PLAYER or self.headers["Host"] != WEB:
                self.send_error(404)
                return
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            video = request["videoId"]
            print(f"player {video}", flush=True)
            if video in {SLOW_VIDEO, CANCEL_VIDEO}:
                sleep(0.1)
            payload = {
                "playabilityStatus": {"status": "OK"},
                "videoDetails": {
                    "videoId": "Different01" if video == "Mismatch001" else video,
                    "title": "Synthetic individual video",
                    "isLiveContent": False,
                    "isLive": False,
                    "lengthSeconds": "1",
                },
                "streamingData": {
                    "adaptiveFormats": [
                        {
                            "itag": 251,
                            "contentLength": str(len(audio)),
                            "mimeType": 'audio/webm; codecs="opus"',
                            "url": f"https://{CDN}/videoplayback?id={video}&itag=251&clen={len(audio)}"
                            "&sparams=id%2Citag%2Cclen&sig=synthetic-signature",
                        }
                    ]
                },
            }
            self.send_body("application/json", json.dumps(payload).encode())

        def do_GET(self) -> None:
            url = urlsplit(self.path)
            if url.path == "/watch" and self.headers["Host"] == WEB:
                video = parse_qs(url.query)["v"][0]
                if video in TIMED_VIDEOS:
                    if video in {SLOW_VIDEO, CANCEL_VIDEO}:
                        sleep(0.1)
                    self.send_body("text/html", b"<html>Synthetic watch page</html>")
                    return
            if url.path != "/videoplayback" or self.headers["Host"] != CDN:
                self.send_error(404)
                return
            video = parse_qs(url.query)["id"][0]
            print(f"media {video}", flush=True)
            if video in TIMED_VIDEOS:
                self.send_timed_audio(video)
            else:
                self.send_body("audio/webm", audio)

    with (
        UDPServer((FIXTURE_IP, 53), DNS) as dns,
        ThreadingHTTPServer((FIXTURE_IP, 443), HTTPS) as server,
    ):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(TLS / "cert.pem", TLS / "key.pem")
        server.socket = context.wrap_socket(server.socket, server_side=True)
        Thread(target=dns.serve_forever, daemon=True).start()
        print("fixture ready", flush=True)
        server.serve_forever()


def producer() -> None:
    from yt_dlp.extractor.common import InfoExtractor

    sys.path.insert(0, "/verification")
    import runner  # type: ignore[import-not-found]

    class FixtureIE(InfoExtractor):
        _VALID_URL = r"https://www\.youtube\.com/watch\?v=(?P<id>[A-Za-z0-9_-]{11})$"

        @classmethod
        def ie_key(cls) -> str:
            return "Youtube"

        def _real_extract(self, url: str) -> dict[str, object]:
            video = self._match_id(url)
            if video in TIMED_VIDEOS:
                self._download_webpage(url + "&bpctr=9999999999&has_verified=1", video)
            response = self._download_json(
                f"https://{WEB}{PLAYER}",
                video,
                data=json.dumps({"videoId": video}).encode(),
                headers={"Content-Type": "application/json"},
            )
            (audio,) = response["streamingData"]["adaptiveFormats"]
            media = audio["url"]
            if video == "Rejected001":
                media = media.replace("id=Rejected001", "id=Unapproved1")
            return {
                "id": response["videoDetails"]["videoId"],
                "title": "Synthetic individual video",
                "live_status": "not_live",
                "duration": 1,
                "formats": [
                    {
                        "url": media,
                        "ext": "webm",
                        "format_id": "251",
                        "vcodec": "none",
                        "acodec": "opus",
                        "filesize": int(audio["contentLength"]),
                    }
                ],
            }

    runner.acquire = partial(
        runner.acquire, setup=lambda downloader: downloader.add_info_extractor(FixtureIE())
    )
    runner.main()


def egress() -> None:
    sys.path.insert(0, "/app/pilot")
    import proxy_service  # type: ignore[import-not-found]

    launch = proxy_service.asyncio.create_subprocess_exec

    async def trust_fixture(*args: str, **kwargs: object) -> object:
        return await launch(
            *args, "--set", "ssl_verify_upstream_trusted_ca=/fixture-tls/cert.pem", **kwargs
        )

    proxy_service.asyncio.create_subprocess_exec = trust_fixture
    proxy_service.asyncio.run(proxy_service.serve())


def executor() -> None:
    path = Path("/run/uvibe-media/executor.sock")
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(str(path))
        os.chmod(path, 0o660)
        server.listen()
        Path("/scratch/ready").touch()
        while True:
            client, _ = server.accept()
            with client:
                print("executor called", flush=True)


if __name__ == "__main__":
    if Path(sys.argv[0]).name == "runner.py":
        producer()
    else:
        {"upstream": upstream, "egress": egress, "executor": executor}[sys.argv[1]]()
