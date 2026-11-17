"""KPI entry point for the shared Gold runtime; not an API ingestion registry."""
import argparse
from dataclasses import dataclass
import os


@dataclass(frozen=True)
class KpiGoldConfig:
    dataset: str = "kpi.cusc"
    silver_table: str = "lakehouse.silver.kpi_cusc_master"
    gold_table: str = "lakehouse.gold.kpi_tong_hop_don_vi"
    dbt_selector: str = "tag:kpi"


CONFIG = KpiGoldConfig()


UNIVERSAL_PREFIX = "universal_lakehouse_pipeline::"


def validate_target(target, run_id, mode=None):
    """Explicit production opt-in, plus run identity; sandbox remains the default."""
    mode = mode or os.environ.get("KPI_GOLD_MODE", "sandbox")
    if not isinstance(run_id, str) or not run_id:
        raise ValueError("Missing KPI run identity")
    if mode in ("api_sandbox", "api_main") and target == "main" and run_id.startswith(UNIVERSAL_PREFIX) and len(run_id) > len(UNIVERSAL_PREFIX):
        from kpi_api_scope import require_api_scope
        scope = require_api_scope()
        if scope.get("mode") != mode:
            raise ValueError("KPI API mode differs from verified scope")
        return
    if mode == "sandbox" and target.startswith("dbt_gold_test_kpi_"):
        return
    if mode == "universal" and target == "main" and run_id.startswith(UNIVERSAL_PREFIX) and len(run_id) > len(UNIVERSAL_PREFIX):
        return
    raise ValueError("KPI target/mode/run identity is not authorized")


def completed(run_id):
    import dbt_gold_runtime as runtime
    from dbt_gold_contract import KPI_OUTPUTS
    state = runtime.load(CONFIG, run_id)
    if state.get("phase") != "published" or not state.get("published_hash"):
        raise RuntimeError("KPI bundle has not been published")
    candidates = state.get("candidate_contents", {})
    if set(candidates) != set(KPI_OUTPUTS):
        raise RuntimeError("Incomplete KPI publication")
    current_hash = runtime.head(state["target_ref"])
    for name in KPI_OUTPUTS:
        current = runtime.content(state["target_ref"], "gold." + name, current_hash)
        if (not current or current.get("type") != "ICEBERG_TABLE"
                or not candidates[name].get("metadataLocation")
                or current.get("metadataLocation") != candidates[name]["metadataLocation"]):
            raise RuntimeError("Published KPI output changed or is missing")
    return {"dataset_id": CONFIG.dataset, "run_id": run_id, "status": "PUBLISHED",
            "target_ref": state["target_ref"], "published_hash": state["published_hash"],
            "gold_tables": ["lakehouse.gold." + name for name in KPI_OUTPUTS]}


def execute(phase, run_id):
    validate_target(os.environ.get("GOLD_TARGET_REF", "main"), run_id)
    if phase == "complete":
        return completed(run_id)
    if phase not in ("prepare", "build", "validate", "publish"):
        raise ValueError("Unknown KPI Gold phase")
    import dbt_gold_runtime
    result = getattr(dbt_gold_runtime, phase)(CONFIG, run_id)
    return completed(run_id) if phase == "publish" else result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("prepare", "build", "validate", "publish", "complete"))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--mode", choices=("sandbox", "universal"), default="sandbox")
    args = parser.parse_args()
    os.environ["KPI_GOLD_MODE"] = args.mode
    import json
    result = execute(args.phase, args.run_id)
    if args.phase in ("publish", "complete"):
        print(json.dumps(result))
