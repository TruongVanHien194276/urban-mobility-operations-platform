import io
import zipfile
from pathlib import Path

import httpx

from urban_mobility.ingest import trips


def test_download_resumes_partial_with_http_206(monkeypatch, tmp_path: Path) -> None:
    archive_bytes = io.BytesIO()
    with zipfile.ZipFile(archive_bytes, "w") as archive:
        archive.writestr("trips.csv", "ride_id\nA\n")
    payload = archive_bytes.getvalue()
    offset = 30

    monkeypatch.chdir(tmp_path)
    download_dir = Path("data/tmp/week3/downloads")
    download_dir.mkdir(parents=True)
    (download_dir / "202602.zip.partial").write_bytes(payload[:offset])
    (download_dir / "202602.etag").write_text('"etag-1"')

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.headers["Range"] == f"bytes={offset}-"
        assert request.headers["If-Range"] == '"etag-1"'
        return httpx.Response(
            206,
            headers={
                "ETag": '"etag-1"',
                "Content-Range": f"bytes {offset}-{len(payload) - 1}/{len(payload)}",
            },
            content=payload[offset:],
        )

    real_client = httpx.Client

    def client_factory(**kwargs):
        return real_client(transport=httpx.MockTransport(handle), **kwargs)

    monkeypatch.setattr(trips.httpx, "Client", client_factory)
    zip_path, etag = trips.download("https://example.test/trips.zip", "202602", 1_000_000)

    assert zip_path.read_bytes() == payload
    assert etag == '"etag-1"'
    assert not (download_dir / "202602.zip.partial").exists()
