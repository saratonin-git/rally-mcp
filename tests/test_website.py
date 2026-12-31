import io
import os
import tarfile
import tempfile

import httpx
import pytest

from rally_mcp import website
from rally_mcp.app import create_app


@pytest.fixture(autouse=True)
def clear_cache(monkeypatch):
    monkeypatch.setattr(website, "_cache_key", None)
    monkeypatch.setattr(website, "_cache", {})


def write_bundle(path, files):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        temp = tmp.name
    with tarfile.open(temp, "w:gz") as tar:
        for name, content in files.items():
            data = content.encode() if isinstance(content, str) else content
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    os.replace(temp, path)


async def test_separate_website_bundle(tmp_path, monkeypatch):
    bundle = tmp_path / "bundle.tar.gz"
    files = {
        "index.html": "<h1>Rally {{base_url}} {{version}}</h1>",
        "about/index.html": "About Rally",
        "assets/logo.png": b"PNG",
        "llms.txt": "Rally",
    }
    write_bundle(bundle, files)
    monkeypatch.setenv("RALLY_WEB_BUNDLE", str(bundle))
    app = create_app()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        home = await client.get("/")
        assert home.status_code == 200
        assert "{{" not in home.text
        assert (await client.get("/about/")).text == "About Rally"
        assert (await client.get("/assets/logo.png")).content == b"PNG"
        assert (await client.head("/")).status_code == 200
        assert (await client.post("/mcp")).status_code == 401
        assert (await client.post("/")).status_code == 401
        assert (await client.get("/unknown")).status_code == 404  # unknown public URLs return 404
        assert (await client.get("/openapi.json")).status_code == 200

        files["index.html"] = "<h1>Updated</h1>"
        write_bundle(bundle, files)
        assert (await client.get("/")).text == "<h1>Updated</h1>"

        bundle.write_bytes(b"broken")
        assert (await client.get("/")).text == "<h1>Updated</h1>"


async def test_missing_website_does_not_break_mcp(tmp_path, monkeypatch):
    monkeypatch.setenv("RALLY_WEB_BUNDLE", str(tmp_path / "missing.tar.gz"))
    app = create_app()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/")).status_code == 503
        assert (await client.post("/mcp")).status_code == 401
        assert (await client.get("/openapi.json")).status_code == 200


async def test_directory_mode_streams_binary_with_ranges_and_404(tmp_path, monkeypatch):
    site = tmp_path / "site"
    (site / "assets").mkdir(parents=True)
    (site / "index.html").write_text("<h1>Rally {{base_url}}</h1>")
    payload = bytes(range(256)) * 4096  # 1 MiB
    (site / "assets" / "clip.mp4").write_bytes(payload)
    monkeypatch.delenv("RALLY_WEB_BUNDLE", raising=False)
    monkeypatch.setenv("RALLY_WEB_DIR", str(site))
    app = create_app()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        home = await client.get("/")
        assert home.status_code == 200 and "{{" not in home.text
        full = await client.get("/assets/clip.mp4")
        assert full.status_code == 200 and full.content == payload
        assert full.headers["accept-ranges"] == "bytes"
        part = await client.get("/assets/clip.mp4", headers={"Range": "bytes=100-199"})
        assert part.status_code == 206 and part.content == payload[100:200]
        assert part.headers["content-range"] == f"bytes 100-199/{len(payload)}"
        tail = await client.get("/assets/clip.mp4", headers={"Range": "bytes=-10"})
        assert tail.status_code == 206 and tail.content == payload[-10:]
        bad = await client.get("/assets/clip.mp4", headers={"Range": f"bytes={len(payload) + 5}-"})
        assert bad.status_code == 416
        head = await client.head("/assets/clip.mp4")
        assert head.status_code == 200 and head.headers["content-length"] == str(len(payload))
        assert (await client.get("/does-not-exist")).status_code == 404
        assert (await client.get("/privacy")).status_code == 404
        assert (await client.get("/mcp")).status_code == 401
        assert (await client.post("/mcp")).status_code == 401

        # Live update: a replaced file is served without restart.
        (site / "index.html").write_text("<h1>Updated</h1>")
        assert (await client.get("/")).text == "<h1>Updated</h1>"


async def test_plain_http_redirects_to_https(tmp_path, monkeypatch):
    bundle = tmp_path / "bundle.tar.gz"
    write_bundle(bundle, {"index.html": "<h1>Rally</h1>"})
    monkeypatch.setenv("RALLY_WEB_BUNDLE", str(bundle))
    app = create_app()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r = await client.get("/?a=1", headers={"CF-Visitor": '{"scheme":"http"}', "Host": "rallymcp.com"})
        assert r.status_code == 301 and r.headers["location"] == "https://rallymcp.com/?a=1"
        # Behind the tunnel Traefik reports X-Forwarded-Proto: http for HTTPS visitors too.
        r = await client.get("/", headers={"X-Forwarded-Proto": "http", "CF-Visitor": '{"scheme":"https"}', "Host": "rallymcp.com"})
        assert r.status_code == 200
        r = await client.get("/", headers={"X-Forwarded-Proto": "http", "Host": "rallymcp.com"})
        assert r.status_code == 200
        r = await client.get("/", headers={"X-Forwarded-Proto": "https"})
        assert r.status_code == 200
        r = await client.get("/")
        assert r.status_code == 200
        r = await client.post("/mcp", headers={"CF-Visitor": '{"scheme":"http"}'})
        assert r.status_code == 401
