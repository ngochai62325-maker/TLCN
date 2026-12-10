"""Analytics Client, Direct Trino HTTP Transport & Notebook EDA Helpers."""
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import math
import os
from pathlib import Path
import time
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from analytics import VERSION
from analytics.queries import validate, compile_query

MAX_ROWS, MAX_BYTES, MAX_SECONDS = 5000, 5 * 1024 * 1024, 15


def trino_endpoint():
    """Resolve Trino HTTP URL for either Docker containers or Windows host."""
    if os.getenv("TRINO_URL"):
        return os.environ["TRINO_URL"].rstrip("/")
    if os.getenv("TRINO_HOST"):
        return f"http://{os.environ['TRINO_HOST']}:{os.getenv('TRINO_PORT', '8080')}"
    if os.name == "nt":
        return f"http://127.0.0.1:{os.getenv('TRINO_HOST_PORT', '18080')}"
    return "http://trino:8080"


def execute(sql, opener=urlopen, clock=time.monotonic):
    """Execute one bounded SQL query against Trino HTTP `/v1/statement`."""
    base = trino_endpoint()
    started, consumed, rows, columns, next_uri = clock(), 0, [], [], None
    headers = {
        "X-Trino-User": "tlcn_eda",
        "X-Trino-Client-Capabilities": "PARAMETRIC_DATETIME",
        "X-Trino-Session": "query_max_memory=64MB,query_max_execution_time=15s,query_max_run_time=15s,query_max_planning_time=5s",
    }

    def checked(uri):
        a, b = urlparse(uri), urlparse(base)
        if (a.scheme, a.hostname, a.port) != (b.scheme, b.hostname, b.port):
            raise RuntimeError("Unexpected Trino polling destination")
        return uri

    request = Request(base + "/v1/statement", data=sql.encode(), headers=headers)
    try:
        while True:
            remaining = MAX_SECONDS - (clock() - started)
            if remaining <= 0:
                raise TimeoutError("EDA query time budget exceeded")
            with opener(request, timeout=min(5, remaining)) as response:
                raw = response.read(MAX_BYTES - consumed + 1)
            consumed += len(raw)
            if consumed > MAX_BYTES:
                raise RuntimeError("EDA HTTP result byte budget exceeded")
            page = json.loads(raw, parse_float=Decimal)
            next_uri = checked(page["nextUri"]) if page.get("nextUri") else None
            if page.get("error"):
                raise RuntimeError(f"Trino {page.get('id')}: {page['error'].get('message')}")
            columns = page.get("columns", columns)
            rows.extend(page.get("data", []))
            if len(rows) > MAX_ROWS:
                raise RuntimeError("EDA output overflow; no partial result returned")
            if not next_uri:
                break
            request = Request(next_uri, headers={"X-Trino-User": "tlcn_eda"})
        if clock() - started > MAX_SECONDS:
            raise TimeoutError("EDA query time budget exceeded")
        return {
            "columns": columns,
            "rows": rows,
            "query_id": page.get("id"),
            "http_bytes": consumed,
            "query_seconds": clock() - started,
            "stats": {k: page.get("stats", {}).get(k) for k in ("elapsedTimeMillis", "processedBytes", "peakMemoryBytes", "spilledBytes")},
        }
    except Exception:
        if next_uri:
            try:
                with opener(Request(checked(next_uri), method="DELETE", headers={"X-Trino-User": "tlcn_eda"}), timeout=3):
                    pass
            except Exception:
                pass
        raise


def load_manifest(opener=urlopen):
    """Load verified published Gold manifest (MinIO in container, Trino `$snapshots` on host)."""
    if os.getenv("MINIO_ENDPOINT"):
        from gold.pipeline import Publication, read_window, verify_manifest

        if os.getenv("INGESTION_DB_URL"):
            with read_window() as manifest:
                return manifest
        store = Publication()
        pointer = store.get("published.json")
        if not pointer or not pointer.get("batch"):
            raise RuntimeError("Gold batch not published")
        manifest = store.get(pointer["batch"] + ".json")
        if not manifest:
            raise RuntimeError("Gold publication manifest missing")
        verify_manifest(manifest)
        return manifest

    from gold import BUILD_ORDER, MODEL_VERSION
    from gold.keys import fingerprint
    from gold.spec import load_spec

    specs = sorted(load_spec())
    parts = [
        f"SELECT '{tbl}' AS tbl, CAST(snapshot_id AS VARCHAR) AS snapshot_id, summary['total-records'] AS rows "
        f"FROM (SELECT snapshot_id, summary FROM iceberg.gold_local.\"{tbl}$snapshots\" ORDER BY committed_at DESC LIMIT 1)"
        for tbl in specs
    ]
    res = execute(" UNION ALL ".join(parts), opener=opener)
    outputs = {}
    for tbl, sid, row_count in res["rows"]:
        outputs[tbl] = {"uuid": f"gold-{tbl}", "snapshot_id": str(sid), "rows": int(row_count)}
    if set(outputs) != set(specs):
        raise RuntimeError("Gold batch not published")
    return {
        "batch": fingerprint(outputs),
        "model": MODEL_VERSION,
        "publication_status": "PUBLISHED",
        "dq": "ACCEPT",
        "context": {"inputs": {s: "trino" for s in BUILD_ORDER}},
        "outputs": outputs,
    }


def run_query(name, params=None, expected_batch=None):
    """Validate query parameters, bind to published Gold snapshots, and execute via Trino HTTP."""
    from gold.keys import fingerprint

    params = validate(name, params or {})
    manifest = load_manifest()
    if expected_batch is not None and expected_batch != manifest["batch"]:
        raise RuntimeError("Publication changed; restart notebook instead of mixing batches")
    sql, definition_hash = compile_query(name, params, manifest)
    if sql is None:
        result = {
            "columns": [{"name": k} for k in ("table", "rows", "uuid", "snapshot_id")],
            "rows": [[n, v["rows"], v["uuid"], v["snapshot_id"]] for n, v in sorted(manifest["outputs"].items())],
            "query_id": None,
            "http_bytes": 0,
            "query_seconds": 0,
        }
        result["publication_info"] = {
            "status": manifest.get("publication_status"),
            "model": manifest.get("model"),
            "source_count": len(manifest.get("context", {}).get("inputs", {})),
            "dq": manifest.get("dq"),
        }
    else:
        result = execute(sql)
    result.update(
        query=name,
        parameters=params,
        version=VERSION,
        definition_sha256=definition_hash,
        compiled_sql_sha256=hashlib.sha256((sql or "").encode()).hexdigest(),
        batch=manifest["batch"],
        manifest_sha256=fingerprint(manifest),
        snapshots={n: {k: v[k] for k in ("uuid", "snapshot_id")} for n, v in manifest["outputs"].items()},
        measured_at=datetime.now(timezone.utc).isoformat(),
        cache="DISABLED",
    )
    result["row_count"] = len(result["rows"])
    result["response_bytes"] = len(json.dumps(result, ensure_ascii=False, default=str).encode()) + 1
    if result["response_bytes"] > MAX_BYTES:
        raise RuntimeError("Serialized analytical response exceeds 5 MiB")
    return result


class EDAClient:
    """In-process Trino HTTP client pinned to one published Gold batch."""

    def __init__(self):
        self.batch = None
        self.evidence = []

    def close(self):
        pass

    def query(self, name, **parameters):
        import pandas as pd

        started = time.monotonic()
        response = run_query(name, parameters, expected_batch=self.batch)
        response["client_seconds"] = time.monotonic() - started
        if self.batch is not None and response["batch"] != self.batch:
            raise RuntimeError("Mixed published batches")
        self.batch = response["batch"]
        self.evidence.append({k: v for k, v in response.items() if k not in ("rows", "columns", "snapshots")})
        return pd.DataFrame(response["rows"], columns=[c["name"] for c in response["columns"]])


# ---------------------------------------------------------------------------
# Analytical Methods & Notebook Plot Helpers (`methods.py`, `notebook.py`)
# ---------------------------------------------------------------------------

def source_labels(text):
    items = json.loads(text)
    return " | ".join(dict.fromkeys(str(x["label"]) for x in items if x.get("label") is not None))


def calendar_yoy(frame, group, year="year_key", value="value"):
    """Exact year Y-1 join, not previous available row. Zero denominator stays undefined."""
    import pandas as pd

    keys = list(group) + [year]
    if frame.duplicated(keys).any():
        raise ValueError("Ambiguous publication/grain; do not resolve with MAX/FIRST")
    out = frame.copy()
    out[value] = pd.to_numeric(out[value], errors="raise")
    previous = out[keys + [value]].rename(columns={value: "previous_value"})
    previous[year] = previous[year] + 1
    out = out.merge(previous, on=keys, how="left", validate="one_to_one")
    out["yoy_pct"] = (out[value] / out["previous_value"].where(out["previous_value"] > 0) - 1) * 100
    return out


def endpoint_change(frame, year="year_key", value="value"):
    valid = frame.dropna(subset=[value]).sort_values(year)
    if len(valid) < 2:
        raise ValueError("Two numeric endpoints required")
    a, b = valid.iloc[0], valid.iloc[-1]
    lo, hi = float(a[value]), float(b[value])
    years = int(b[year]) - int(a[year])
    return dict(
        first_year=int(a[year]),
        last_year=int(b[year]),
        first_value=lo,
        last_value=hi,
        change_pct=(hi / lo - 1) * 100 if lo > 0 else None,
        cagr_pct=((hi / lo) ** (1 / years) - 1) * 100 if lo > 0 and hi > 0 and years > 0 else None,
        numeric_periods=len(valid),
        calendar_span=years + 1,
    )


def monthly_calendar(frame, period="period", value="value"):
    """Reindex only for analysis; preserve absent-row vs present-NULL indicators."""
    import pandas as pd

    if frame.duplicated(period).any():
        raise ValueError("Select exactly one series/reference grain")
    df = frame.copy()
    df.index = pd.to_datetime(df[period].astype(str), format="%Y%m")
    df[value] = pd.to_numeric(df[value], errors="raise")
    df["observed_row"] = True
    df = df.reindex(pd.date_range(df.index.min(), df.index.max(), freq="MS"))
    df["observed_row"] = df["observed_row"].eq(True)
    df["change_pct"] = (df[value] / df[value].shift(1).where(df[value].shift(1) > 0) - 1) * 100
    df["rolling_mean_12m"] = df[value].rolling(12, min_periods=12).mean()
    returns = df[value].where(df[value] > 0).apply(lambda v: math.log(v) if pd.notna(v) else float("nan")).diff()
    df["volatility_12m"] = returns.rolling(12, min_periods=12).std(ddof=1) * 100
    return df


def inspect_frame(frame):
    import pandas as pd
    return pd.DataFrame({"dtype": frame.dtypes.astype(str), "nulls": frame.isna().sum()})


def label(text):
    items = json.loads(text)
    return " | ".join(dict.fromkeys(str(x.get("label")) if isinstance(x, dict) else str(x) for x in items))


def resolve(frame, namespace, identity, key_name):
    matched = frame[(frame.identity_namespace == namespace) & (frame.source_identity == identity)]
    if len(matched) != 1:
        raise ValueError(f"Missing/ambiguous source identity: {namespace}/{identity}")
    return matched.iloc[0][key_name]


def annual_plot(frame, value, title, unit, year="year_key", group=None):
    import pandas as pd
    if frame.empty or not pd.to_numeric(frame[value], errors="raise").notna().any():
        raise ValueError("No numeric observations in this scope; refuse a blank analytical chart")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(9, 4))
    groups = frame.groupby(group, dropna=False) if group else [(None, frame)]
    for name, data in groups:
        data = data.sort_values(year)
        if data.duplicated(year).any():
            raise ValueError("Plot grain collision")
        x = data.set_index(year)[value]
        x = pd.to_numeric(x, errors="raise").reindex(range(int(x.index.min()), int(x.index.max()) + 1))
        ax.plot(x.index, x.values, label=str(name) if name is not None else None)
    ax.set(title=title, xlabel="Year / source reporting label", ylabel=unit)
    ax.grid(alpha=0.2)
    if group:
        ax.legend(fontsize=8)
    fig.text(0.01, 0.005, "Source: published TLCN Gold; scope and snapshot in notebook query evidence", fontsize=8)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    plt.show()
    plt.close(fig)


def save_evidence(root, slug, client, findings):
    folder = Path(root) / "docs/analytics/evidence"
    folder.mkdir(exist_ok=True)
    path = folder / (slug + ".json")
    payload = {"notebook": slug, "batch": client.batch, "queries": client.evidence, "findings": findings}
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return path.relative_to(root).as_posix()
