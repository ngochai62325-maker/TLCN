"""CLI entrypoint to sync and verify `iceberg.bi_serving` (11 views + 6 forecast Iceberg tables)."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
for p in (ROOT, ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from analytics.bi_serving import (  # noqa: E402
    DEFAULT_FORECAST_DIR,
    FORECAST_TABLE_NAMES,
    SERVING_SCHEMA,
    VIEW_NAMES,
    sync_all,
    verify_bi_serving,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino-url", default=None, help="Trino coordinator URL (default: auto-detect)")
    parser.add_argument(
        "--forecast-dir",
        type=Path,
        default=DEFAULT_FORECAST_DIR,
        help=f"Forecast CSV export directory (default: {DEFAULT_FORECAST_DIR})",
    )
    parser.add_argument("--views-only", action="store_true", help="Only create/replace the 11 Trino views")
    parser.add_argument("--forecasts-only", action="store_true", help="Only rebuild the 6 forecast Iceberg tables")
    parser.add_argument("--verify", action="store_true", help="Verify row counts across all 17 objects")
    parser.add_argument("--verify-only", action="store_true", help="Skip DDL/DML and only verify row counts")
    args = parser.parse_args(argv)

    if args.views_only and args.forecasts_only:
        parser.error("Cannot combine --views-only and --forecasts-only")

    if args.verify_only:
        counts = verify_bi_serving(trino_url=args.trino_url)
    else:
        res = sync_all(
            forecast_dir=args.forecast_dir,
            trino_url=args.trino_url,
            views=not args.forecasts_only,
            forecasts=not args.views_only,
            verify=args.verify,
        )
        counts = res["verified_counts"]

    print(f"=== iceberg.{SERVING_SCHEMA} ===")
    if counts:
        for name in (*VIEW_NAMES, *FORECAST_TABLE_NAMES):
            kind = "SERVE" if name in VIEW_NAMES else "FCST"
            print(f"  [{kind:5s}] {name:38s} -> {counts.get(name, '?'):>8} rows")
    else:
        print("Sync complete (run with --verify to print row counts).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
