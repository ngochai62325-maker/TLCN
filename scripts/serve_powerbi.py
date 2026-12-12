"""Local HTTP server serving the latest verified Power BI CSV export bundle."""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 18090
DEFAULT_EXPORTS_ROOT = ROOT / "exports" / "powerbi"
DEFAULT_FORECAST_ROOT = ROOT / "exports" / "forecast"
FORMAT_VERSION = "powerbi-csv-2"

FORECAST_ALLOWED_FILES = frozenset(
    {
        "forecast_predictions.csv",
        "forecast_metrics.csv",
        "dq19_cross_audit_report.json",
    }
)

ALLOWED_FILES = frozenset(
    {
        "export_manifest.json",
        "fact_overview.csv",
        "fao_production.csv",
        "nso_national_annual.csv",
        "nso_national_seasonal.csv",
        "nso_reported_yield.csv",
        "sua_components.csv",
        "trade_exports.csv",
        "usda_price_reference.csv",
        "usda_psd.csv",
        "vn_quote.csv",
        "wb_benchmark.csv",
    }
)


def _validate_bundle_dir(folder: Path) -> dict | None:
    """Return parsed manifest if folder is a complete powerbi-csv-2 bundle, else None."""
    if not folder.is_dir() or folder.is_symlink() or folder.name.startswith("."):
        return None
    manifest_path = folder / "export_manifest.json"
    if not manifest_path.is_file() or manifest_path.is_symlink():
        return None
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if manifest.get("status") != "COMPLETE" or manifest.get("format_version") != FORMAT_VERSION:
        return None
    outputs = manifest.get("outputs")
    if not isinstance(outputs, dict) or not outputs:
        return None
    for name in outputs:
        candidate = folder / name
        if not candidate.is_file() or candidate.is_symlink():
            return None
    return manifest


def resolve_latest_bundle(exports_root: Path) -> tuple[Path, dict]:
    """Return the latest complete Power BI export bundle under exports_root."""
    root = Path(exports_root)
    if not root.is_dir():
        raise FileNotFoundError(f"Exports root does not exist: {root}")
    candidates: list[tuple[tuple[str, str], Path, dict]] = []
    for entry in root.iterdir():
        manifest = _validate_bundle_dir(entry)
        if manifest is not None:
            sort_key = (str(manifest.get("export_timestamp", "")), entry.name)
            candidates.append((sort_key, entry, manifest))
    if not candidates:
        raise FileNotFoundError(f"No complete {FORMAT_VERSION} bundle found under {root}")
    candidates.sort(key=lambda item: item[0], reverse=True)
    _, bundle_dir, manifest = candidates[0]
    return bundle_dir, manifest


def load_bundle(exports_root: Path, explicit_bundle: Path | None = None) -> tuple[Path, dict]:
    """Load either an explicit bundle directory or the latest bundle under exports_root."""
    if explicit_bundle is not None:
        folder = Path(explicit_bundle)
        manifest = _validate_bundle_dir(folder)
        if manifest is None:
            raise FileNotFoundError(f"Invalid or incomplete {FORMAT_VERSION} bundle: {folder}")
        return folder, manifest
    return resolve_latest_bundle(exports_root)


def make_handler(
    exports_root: Path,
    explicit_bundle: Path | None = None,
    forecast_root: Path | None = None,
):
    """Build a request handler class bound to exports_root (or explicit_bundle) and forecast_root."""
    active_forecast_root = Path(forecast_root) if forecast_root is not None else Path(exports_root).parent / "forecast"

    class PowerBIExportHandler(BaseHTTPRequestHandler):
        def _send_bytes(self, status: int, content_type: str, body: bytes, head_only: bool = False) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if not head_only:
                self.wfile.write(body)

        def _send_json(self, status: int, payload: dict, head_only: bool = False) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self._send_bytes(status, "application/json; charset=utf-8", body, head_only=head_only)

        def _handle(self, head_only: bool = False) -> None:
            req_path = urlparse(self.path).path
            if req_path in ("/", "/health"):
                try:
                    bundle_dir, manifest = load_bundle(exports_root, explicit_bundle)
                except FileNotFoundError as exc:
                    self._send_json(503, {"status": "error", "detail": str(exc)}, head_only=head_only)
                    return
                forecast_files = (
                    sorted(
                        f
                        for f in FORECAST_ALLOWED_FILES
                        if (active_forecast_root / f).is_file() and not (active_forecast_root / f).is_symlink()
                    )
                    if active_forecast_root.is_dir()
                    else []
                )
                self._send_json(
                    200,
                    {
                        "status": "ok",
                        "bundle": bundle_dir.name,
                        "published_batch": manifest.get("published_batch"),
                        "export_timestamp": manifest.get("export_timestamp"),
                        "files": sorted(ALLOWED_FILES),
                        "forecast_files": forecast_files,
                    },
                    head_only=head_only,
                )
                return

            if req_path.startswith("/forecast/"):
                filename = req_path[len("/forecast/"):]
                if not filename or "/" in filename or "\\" in filename or ".." in filename or filename not in FORECAST_ALLOWED_FILES:
                    self._send_json(404, {"status": "not_found"}, head_only=head_only)
                    return
                target = active_forecast_root / filename
                if not target.is_file() or target.is_symlink():
                    self._send_json(404, {"status": "not_found"}, head_only=head_only)
                    return
                content_type = "application/json; charset=utf-8" if filename.endswith(".json") else "text/csv; charset=utf-8"
                self._send_bytes(200, content_type, target.read_bytes(), head_only=head_only)
                return

            filename = req_path.lstrip("/")
            if not filename or "/" in filename or "\\" in filename or ".." in filename or filename not in ALLOWED_FILES:
                self._send_json(404, {"status": "not_found"}, head_only=head_only)
                return

            try:
                bundle_dir, _ = load_bundle(exports_root, explicit_bundle)
            except FileNotFoundError as exc:
                self._send_json(503, {"status": "error", "detail": str(exc)}, head_only=head_only)
                return

            target = bundle_dir / filename
            if not target.is_file() or target.is_symlink():
                self._send_json(404, {"status": "not_found"}, head_only=head_only)
                return

            content_type = "application/json; charset=utf-8" if filename.endswith(".json") else "text/csv; charset=utf-8"
            self._send_bytes(200, content_type, target.read_bytes(), head_only=head_only)

        def do_GET(self) -> None:
            self._handle(head_only=False)

        def do_HEAD(self) -> None:
            self._handle(head_only=True)

        def log_message(self, format: str, *args) -> None:
            print(f"[powerbi-http] {self.address_string()} - {format % args}")

    return PowerBIExportHandler


def create_server(
    exports_root: Path,
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    explicit_bundle: Path | None = None,
    forecast_root: Path | None = None,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer serving the Power BI export bundle and forecast CSVs."""
    handler_cls = make_handler(Path(exports_root), explicit_bundle=explicit_bundle, forecast_root=forecast_root)
    return ThreadingHTTPServer((host, port), handler_cls)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Bind host (default: {DEFAULT_HOST})")
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("POWERBI_HTTP_PORT", DEFAULT_PORT)),
        help=f"Bind port (default: env POWERBI_HTTP_PORT or {DEFAULT_PORT})",
    )
    parser.add_argument(
        "--exports-root",
        type=Path,
        default=DEFAULT_EXPORTS_ROOT,
        help=f"Exports root directory (default: {DEFAULT_EXPORTS_ROOT})",
    )
    parser.add_argument(
        "--forecast-root",
        type=Path,
        default=DEFAULT_FORECAST_ROOT,
        help=f"Forecast exports directory (default: {DEFAULT_FORECAST_ROOT})",
    )
    parser.add_argument("--bundle", type=Path, default=None, help="Optional explicit bundle directory to serve")
    parser.add_argument("--open", action="store_true", help="Open powerbi/Rice_Analytics_v2.pbip on Windows after binding")
    args = parser.parse_args(argv)

    bundle_dir, manifest = load_bundle(args.exports_root, args.bundle)
    server = create_server(
        args.exports_root,
        host=args.host,
        port=args.port,
        explicit_bundle=args.bundle,
        forecast_root=args.forecast_root,
    )
    actual_port = server.server_address[1]
    forecast_ready = (
        sorted(
            f
            for f in FORECAST_ALLOWED_FILES
            if (args.forecast_root / f).is_file() and not (args.forecast_root / f).is_symlink()
        )
        if args.forecast_root.is_dir()
        else []
    )
    print(f"Serving Power BI exports at http://{args.host}:{actual_port}")
    print(f"Active bundle: {bundle_dir.name} (batch: {str(manifest.get('published_batch', ''))[:12]})")
    print(f"Forecast files: {', '.join(forecast_ready) if forecast_ready else 'none'}")
    print("Press Ctrl+C to stop.")

    if args.open:
        pbip_path = ROOT / "powerbi" / "Rice_Analytics_v2.pbip"
        if hasattr(os, "startfile"):
            os.startfile(str(pbip_path))

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping Power BI export server.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
