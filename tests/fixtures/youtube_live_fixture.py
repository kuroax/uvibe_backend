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
from threading import Thread
from urllib.parse import parse_qs, urlsplit

CDN = "rr1---sn-discovery-fixture.googlevideo.com"
WEB = "www.youtube.com"
FIXTURE_IP = "93.184.216.3"
PLAYER = "/youtubei/v1/player"
TLS = Path("/fixture-tls")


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

        def send_body(self, kind: str, body: bytes) -> None:
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:
            if self.path != PLAYER or self.headers["Host"] != WEB:
                self.send_error(404)
                return
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            video = request["videoId"]
            print(f"player {video}", flush=True)
            payload = {
                "playabilityStatus": {"status": "OK"},
                "videoDetails": {
                    "videoId": "Different01" if video == "Mismatch001" else video,
                    "isLiveContent": False,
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
            if url.path != "/videoplayback" or self.headers["Host"] != CDN:
                self.send_error(404)
                return
            print(f"media {parse_qs(url.query)['id'][0]}", flush=True)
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
