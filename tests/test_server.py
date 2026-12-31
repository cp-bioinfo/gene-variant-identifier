"""Security and integration tests for the GVI-107 localhost bridge (`gvi-serve`)."""

from __future__ import annotations

import http.client
import json
import shutil
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest

from gvi.server import GviLocalServer, resolve_confined_path

FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture()
def running_server(tmp_path: Path) -> Iterator[GviLocalServer]:
    # Copy synthetic VCF & SnpEff fixtures inside authorized workspace root
    shutil.copytree(FIXTURES / "snpeff_pools", tmp_path / "snpeff_pools")
    shutil.copytree(FIXTURES / "vcf_pools", tmp_path / "vcf_pools")
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    (static_dir / "index.html").write_text("<html><body>GVI UI</body></html>", encoding="utf-8")

    server = GviLocalServer(workspace_root=tmp_path, static_dir=static_dir, port=0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _request(
    port: int,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        req_headers = {"Host": f"127.0.0.1:{port}"}
        if headers:
            req_headers.update(headers)
        conn.request(method, path, body=body, headers=req_headers)
        resp = conn.getresponse()
        return resp.status, dict(resp.getheaders()), resp.read()
    finally:
        conn.close()


def test_localhost_bridge_rejects_missing_and_invalid_tokens(
    running_server: GviLocalServer,
) -> None:
    status, _, _ = _request(running_server.bound_port, "GET", "/api/health")
    assert status == 401

    status, _, _ = _request(
        running_server.bound_port,
        "GET",
        "/api/health",
        headers={"Authorization": "Bearer wrong-token"},
    )
    assert status == 401


def test_localhost_bridge_rejects_dns_rebinding_and_cross_origin(
    running_server: GviLocalServer,
) -> None:
    auth = {"Authorization": f"Bearer {running_server.session_token}"}

    # DNS rebinding attempt via foreign Host header
    status, _, _ = _request(
        running_server.bound_port,
        "GET",
        "/api/health",
        headers={**auth, "Host": "evil.example:80"},
    )
    assert status == 403

    # Cross-tab CSRF attempt via foreign Origin header
    status, _, _ = _request(
        running_server.bound_port,
        "GET",
        "/api/health",
        headers={**auth, "Origin": "https://evil.example"},
    )
    assert status == 403


def test_localhost_bridge_blocks_path_traversal(
    running_server: GviLocalServer,
    tmp_path: Path,
) -> None:
    auth = {
        "Authorization": f"Bearer {running_server.session_token}",
        "Content-Type": "application/json",
    }
    payload = json.dumps({"pool_root": "../.."}).encode("utf-8")
    status, _, raw = _request(
        running_server.bound_port,
        "POST",
        "/api/analyze",
        headers=auth,
        body=payload,
    )
    assert status == 403
    assert "escapes authorized workspace root" in raw.decode("utf-8")

    with pytest.raises(Exception, match="escapes authorized workspace root"):
        resolve_confined_path(tmp_path, "/etc/passwd")


def test_localhost_bridge_runs_snpeff_and_bcf_analysis(
    running_server: GviLocalServer,
) -> None:
    auth = {
        "Authorization": f"Bearer {running_server.session_token}",
        "Content-Type": "application/json",
    }

    # Health check
    status, headers, raw = _request(
        running_server.bound_port,
        "GET",
        "/api/health",
        headers={"X-GVI-Token": running_server.session_token},
    )
    assert status == 200
    assert headers.get("X-Content-Type-Options") == "nosniff"
    assert json.loads(raw)["status"] == "ok"

    # SnpEff -> XLSX inside authorized workspace
    body = json.dumps(
        {
            "pool_root": "snpeff_pools",
            "output": "snpeff_out.xlsx",
            "format": "xlsx",
        }
    ).encode("utf-8")
    status, _, raw = _request(
        running_server.bound_port,
        "POST",
        "/api/analyze",
        headers=auth,
        body=body,
    )
    assert status == 200
    res = json.loads(raw)
    assert Path(res["output_file"]).is_file()
    assert res["pools"] == ["pool_1", "pool_2", "pool_10"]
    assert res["sheets"]["Candidate: Gene"] > 0

    # VCF -> binary BCF (power-user format unsupported in pure browser)
    bcf_body = json.dumps(
        {
            "pool_root": "vcf_pools",
            "output": "candidates.bcf",
            "format": "bcf",
        }
    ).encode("utf-8")
    status, _, raw = _request(
        running_server.bound_port,
        "POST",
        "/api/analyze",
        headers=auth,
        body=bcf_body,
    )
    assert status == 200
    bcf_res = json.loads(raw)
    assert Path(bcf_res["output_file"]).is_file()
    assert len(bcf_res["vcf_provenance_files"]) == 2
