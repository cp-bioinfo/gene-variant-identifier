"""Hardened localhost bridge (`gvi-serve`) for multi-GB cohorts and `.bcf` files (GVI-107).

Binds strictly to `127.0.0.1` on an ephemeral OS-assigned port, enforces a random
per-session bearer token plus strict `Host`/`Origin` validation against DNS rebinding
and CSRF, and confines all filesystem reads/writes to the explicitly authorized
workspace root directory.
"""

from __future__ import annotations

import hmac
import html as html_lib
import json
import math
import mimetypes
import secrets
import sys
import time
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import parse_qs, unquote, urlparse

import pandas as pd
import typer

from gvi import GeneVariantIdentifier, __version__
from gvi import columns as c
from gvi.filters import BooleanFilterTree, FilterConfigError

_MAX_REQUEST_BODY_BYTES = 2 * 1024 * 1024  # 2 MiB JSON control payload cap
_DEFAULT_PREVIEW_LIMIT = 5_000
_MAX_PREVIEW_LIMIT = 10_000


def _json_cell(val: Any) -> str | int | float | bool | None:
    """Convert pandas/numpy scalars into strict JSON-safe primitives."""
    if val is None or pd.isna(val):
        return None
    if isinstance(val, bool):
        return val
    item = getattr(val, "item", None)
    if callable(item):
        val = item()
    if isinstance(val, bool):
        return val
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return None if (math.isnan(val) or math.isinf(val)) else val
    return str(val)


def _serialize_preview(
    results: dict[str, pd.DataFrame],
    limit: int,
) -> dict[str, Any]:
    """Serialize analysis DataFrames into the exact UI DataTable schema (bounded by `limit`)."""
    sheet_order = list(results.keys())
    sheets: dict[str, Any] = {}
    truncated_sheets: list[str] = []
    for name, df in results.items():
        cols = [str(col) for col in df.columns]
        if len(df) > limit:
            truncated_sheets.append(name)
        sliced = df.iloc[:limit]
        rows = [
            {col: _json_cell(val) for col, val in zip(cols, row_vals, strict=True)}
            for row_vals in sliced.itertuples(index=False, name=None)
        ]
        sheets[name] = {"columns": cols, "rows": rows}
    return {
        "sheetOrder": sheet_order,
        "sheets": sheets,
        "truncatedSheets": truncated_sheets,
        "previewLimit": limit,
    }


class LocalServerError(Exception):
    """HTTP-mapped error raised by localhost bridge validation."""

    def __init__(self, status: HTTPStatus, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


def resolve_confined_path(workspace_root: Path, candidate: str) -> Path:
    """Resolve `candidate` relative to `workspace_root` and reject any traversal outside it."""
    if not candidate or "\x00" in candidate:
        raise LocalServerError(HTTPStatus.BAD_REQUEST, "Invalid path.")
    root = workspace_root.resolve()
    raw_path = Path(candidate)
    resolved = raw_path.resolve() if raw_path.is_absolute() else (root / raw_path).resolve()
    if not resolved.is_relative_to(root):
        raise LocalServerError(
            HTTPStatus.FORBIDDEN,
            f"Path escapes authorized workspace root: {candidate}",
        )
    return resolved


class GviLocalServer(ThreadingHTTPServer):
    """Threading HTTP server bound strictly to 127.0.0.1 with session token auth."""

    allow_reuse_address = True

    def __init__(
        self,
        workspace_root: Path,
        static_dir: Path | None = None,
        port: int = 0,
        session_token: str | None = None,
    ) -> None:
        self.workspace_root = workspace_root.resolve()
        self.static_dir = static_dir.resolve() if static_dir and static_dir.is_dir() else None
        self.session_token = session_token or secrets.token_urlsafe(32)
        super().__init__(("127.0.0.1", port), _GviRequestHandler)

    @property
    def bound_port(self) -> int:
        return int(self.server_address[1])

    @property
    def allowed_hosts(self) -> frozenset[str]:
        p = self.bound_port
        return frozenset({f"127.0.0.1:{p}", f"localhost:{p}"})

    @property
    def allowed_origins(self) -> frozenset[str]:
        p = self.bound_port
        return frozenset({f"http://127.0.0.1:{p}", f"http://localhost:{p}"})

    @property
    def session_url(self) -> str:
        return f"http://127.0.0.1:{self.bound_port}/#token={self.session_token}"


class _GviRequestHandler(BaseHTTPRequestHandler):
    server: GviLocalServer

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        # Suppress default noisy stderr logging in unit tests & quiet mode
        return

    def _send_security_headers(self) -> None:
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Cache-Control", "no-store")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
            "img-src 'self' data: blob:; worker-src 'self' blob:; connect-src 'self'; "
            "object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
        )

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self._send_security_headers()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _validate_host_and_origin(self) -> None:
        host = (self.headers.get("Host") or "").strip().lower()
        if host not in self.server.allowed_hosts:
            raise LocalServerError(
                HTTPStatus.FORBIDDEN,
                f"Rejected unexpected Host header: {host!r}",
            )
        origin = self.headers.get("Origin")
        if origin is not None and origin.strip().lower() not in self.server.allowed_origins:
            raise LocalServerError(
                HTTPStatus.FORBIDDEN,
                f"Rejected cross-origin request from Origin: {origin!r}",
            )

    def _validate_api_token(self) -> None:
        auth = self.headers.get("Authorization") or ""
        token = ""
        if auth.lower().startswith("bearer "):
            token = auth[7:].strip()
        elif self.headers.get("X-GVI-Token"):
            token = (self.headers.get("X-GVI-Token") or "").strip()
        if not token or not hmac.compare_digest(token, self.server.session_token):
            raise LocalServerError(HTTPStatus.UNAUTHORIZED, "Missing or invalid session token.")

    def _serve_static(self, url_path: str) -> None:
        static_dir = self.server.static_dir
        if static_dir is None:
            escaped_root = html_lib.escape(str(self.server.workspace_root))
            html = (
                "<!doctype html><html><head><meta charset='utf-8'>"
                "<title>GVI Localhost Bridge</title></head><body>"
                f"<h1>Gene Variant Identifier Localhost Bridge v{__version__}</h1>"
                f"<p>Workspace root: <code>{escaped_root}</code></p>"
                "<p>Build <code>web/dist/</code> (<code>cd web && npm run build</code>) "
                "or pass <code>--static-dir</code> to serve the interactive UI here.</p>"
                "</body></html>"
            ).encode()
            self.send_response(HTTPStatus.OK)
            self._send_security_headers()
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return

        rel = unquote(url_path.lstrip("/")) or "index.html"
        target = (static_dir / rel).resolve()
        if not target.is_relative_to(static_dir):
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Path escapes static root."})
            return
        if not target.is_file():
            target = (static_dir / "index.html").resolve()
            if not target.is_file():
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found."})
                return

        data = target.read_bytes()
        mime, _ = mimetypes.guess_type(str(target))
        self.send_response(HTTPStatus.OK)
        self._send_security_headers()
        self.send_header("Content-Type", mime or "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802
        try:
            self._validate_host_and_origin()
            parsed = urlparse(self.path)
            if parsed.path == "/api/health":
                self._validate_api_token()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "version": __version__,
                        "workspace_root": str(self.server.workspace_root),
                    },
                )
                return
            if parsed.path == "/api/workspaces":
                self._validate_api_token()
                root = self.server.workspace_root
                subdirs = ["."]
                for entry in sorted(root.iterdir(), key=lambda p: p.name):
                    if entry.is_dir() and not entry.name.startswith("."):
                        subdirs.append(entry.name)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "workspace_root": str(root),
                        "directories": subdirs,
                    },
                )
                return
            if parsed.path == "/api/download":
                self._validate_api_token()
                qs = parse_qs(parsed.query)
                rel = (qs.get("file") or [""])[0]
                target = resolve_confined_path(self.server.workspace_root, rel)
                if not target.is_file():
                    raise LocalServerError(HTTPStatus.NOT_FOUND, f"File not found: {rel}")
                data = target.read_bytes()
                mime, _ = mimetypes.guess_type(str(target))
                safe_name = target.name.replace('"', "").replace("\r", "").replace("\n", "")
                self.send_response(HTTPStatus.OK)
                self._send_security_headers()
                self.send_header("Content-Type", mime or "application/octet-stream")
                self.send_header("Content-Disposition", f'attachment; filename="{safe_name}"')
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            if parsed.path.startswith("/api/"):
                self._validate_api_token()
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown endpoint: {parsed.path}"})
                return
            self._serve_static(parsed.path)
        except LocalServerError as exc:
            self._send_json(exc.status, {"error": exc.message})

    def do_POST(self) -> None:  # noqa: N802
        try:
            self._validate_host_and_origin()
            self._validate_api_token()
            parsed = urlparse(self.path)
            if parsed.path != "/api/analyze":
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown endpoint: {parsed.path}"})
                return

            content_length = int(self.headers.get("Content-Length") or "0")
            if content_length <= 0 or content_length > _MAX_REQUEST_BODY_BYTES:
                raise LocalServerError(
                    HTTPStatus.BAD_REQUEST,
                    f"Request body must be between 1 and {_MAX_REQUEST_BODY_BYTES} bytes.",
                )
            raw_body = self.rfile.read(content_length)
            try:
                body = json.loads(raw_body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise LocalServerError(HTTPStatus.BAD_REQUEST, f"Invalid JSON: {exc}") from exc
            if not isinstance(body, dict):
                raise LocalServerError(HTTPStatus.BAD_REQUEST, "JSON payload must be an object.")

            pool_root_str = str(body.get("pool_root") or ".")
            pool_root = resolve_confined_path(self.server.workspace_root, pool_root_str)
            if not pool_root.is_dir():
                raise LocalServerError(
                    HTTPStatus.BAD_REQUEST,
                    f"Pool directory does not exist: {pool_root_str}",
                )

            flagged_path: Path | None = None
            if body.get("flagged_genes"):
                flagged_path = resolve_confined_path(
                    self.server.workspace_root,
                    str(body["flagged_genes"]),
                )

            output_path: Path | None = None
            if body.get("output"):
                output_path = resolve_confined_path(
                    self.server.workspace_root,
                    str(body["output"]),
                )

            filter_tree: BooleanFilterTree | None = None
            if body.get("filters") is not None:
                filter_tree = BooleanFilterTree(body["filters"])

            select_cols = body.get("columns")
            export_format = str(body.get("format") or "xlsx")
            hom_value = str(body.get("hom_value") or c.hom)
            gene_id_pattern = (
                c.DEFAULT_GENE_ID_REGEX
                if body.get("gene_id_pattern") is None
                else str(body["gene_id_pattern"])
            )

            t0 = time.perf_counter()
            identifier = GeneVariantIdentifier(
                str(pool_root),
                filters=filter_tree,
                select=select_cols,
                flagged_genes_path=str(flagged_path) if flagged_path is not None else None,
                flagged_genes_details=body.get("flagged_gene_details"),
                output_basename=str(output_path) if output_path is not None else None,
                exporter_format=export_format,
                gene_id_pattern=gene_id_pattern,
                hom_value=hom_value,
            )
            outfile = identifier.apply()
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            results = identifier.last_results or {}
            sheet_counts = {name: len(df) for name, df in results.items()}
            rel_out = str(Path(outfile).resolve().relative_to(self.server.workspace_root))
            response_payload: dict[str, Any] = {
                "output_file": outfile,
                "output_relpath": rel_out,
                "pools": list(identifier.pool_dirs),
                "sheets": sheet_counts,
                "applied_filters": [r.name for r in identifier.data_filter.rules],
                "vcf_provenance_files": [prov.path for prov in identifier.vcf_provenance],
                "elapsed_ms": round(elapsed_ms, 1),
            }
            if body.get("include_preview"):
                raw_limit = body.get("preview_limit", _DEFAULT_PREVIEW_LIMIT)
                limit = max(1, min(_MAX_PREVIEW_LIMIT, int(raw_limit)))
                response_payload["preview"] = _serialize_preview(results, limit)
            self._send_json(HTTPStatus.OK, response_payload)
        except LocalServerError as exc:
            self._send_json(exc.status, {"error": exc.message})
        except (FilterConfigError, ValueError, RuntimeError, OSError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})


serve_app = typer.Typer(
    name="gvi-serve",
    help=(
        "Launch the hardened localhost bridge (127.0.0.1) backed by Python/pysam "
        "for multi-GB cohorts and .bcf files."
    ),
    add_completion=False,
)


@serve_app.command()
def serve(
    workspace: Annotated[
        Path,
        typer.Argument(help="Authorized local directory containing pool folders."),
    ] = Path("."),
    static_dir: Annotated[
        Path | None,
        typer.Option(
            "--static-dir",
            help="Built web UI bundle directory (defaults to ./web/dist if present).",
        ),
    ] = None,
    port: Annotated[
        int,
        typer.Option("--port", "-p", help="Localhost port (0 = ephemeral OS-assigned port)."),
    ] = 0,
    no_open: Annotated[
        bool,
        typer.Option("--no-open", help="Do not automatically open the browser."),
    ] = False,
) -> None:
    """Start the token-authenticated 127.0.0.1 GVI bridge."""
    resolved_workspace = workspace.resolve()
    if not resolved_workspace.is_dir():
        typer.echo(f"Error: workspace directory not found: {workspace}", err=True)
        raise typer.Exit(code=1)

    resolved_static = static_dir
    if resolved_static is None:
        default_dist = Path(__file__).resolve().parents[2] / "web" / "dist"
        if default_dist.is_dir():
            resolved_static = default_dist

    server = GviLocalServer(
        workspace_root=resolved_workspace,
        static_dir=resolved_static,
        port=port,
    )
    typer.echo(f"GVI localhost bridge listening on {server.session_url}")
    typer.echo(f"Authorized workspace root: {server.workspace_root}")
    if not no_open:
        webbrowser.open(server.session_url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        typer.echo("\nShutting down GVI localhost bridge.")
    finally:
        server.server_close()


def main(argv: list[str] | None = None) -> None:
    if argv is not None:
        sys.argv = [sys.argv[0], *argv]
    serve_app()
