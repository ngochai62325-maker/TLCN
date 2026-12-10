"""Source-scoped local Gold model with backward-compatible module aliases."""
import sys

MODEL_VERSION = "gold-20261025.1"
INPUT_NAMESPACE = "iceberg.silver_local"
OUTPUT_NAMESPACE = "iceberg.gold_local"
OWNER = "tlcn-local"
ACTIONS = ("preflight", "dimensions", "fact", "validate", "publish")
BUILD_ORDER = (
    "worldbank_pinksheet",
    "faostat_production",
    "faostat_supply_utilization",
    "faostat_trade",
    "usda_psd",
    "nso",
    "thitruongnongsan",
    "faostat_monthly_price",
    "usda_rice_yearbook",
)

from . import spec, quality, pipeline  # noqa: E402

for _alias, _target in {
    "rules": spec,
    "catalog": spec,
    "trade_validation": quality,
    "admission": pipeline,
    "preflight": pipeline,
    "publication": pipeline,
    "recovery": pipeline,
    "consumer": pipeline,
    "orchestration": pipeline,
    "api": pipeline,
}.items():
    setattr(sys.modules[__name__], _alias, _target)
    sys.modules[f"{__name__}.{_alias}"] = _target
    sys.modules[f"src.{__name__}.{_alias}"] = _target
