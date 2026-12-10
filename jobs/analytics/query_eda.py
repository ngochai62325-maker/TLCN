"""One read-only allowlisted Analytics request via JSON stdin/stdout."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from analytics.client import run_query


def main():
    request = json.loads(sys.stdin.read(16385))
    if not isinstance(request, dict) or "query" not in request:
        raise ValueError("Invalid EDA request envelope")
    result = run_query(request["query"], request.get("parameters", {}), request.get("expected_batch"))
    print(json.dumps(result, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()
