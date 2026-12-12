"""Shared dbt Gold identity and validation policy for configured models."""

import hashlib
import re

from api_models import get_model

SQL_VALIDATION_CONTRACT = "dbt_sql_ozone_v1_learning13_teaching15"


def contract(dataset, version=None):
    model = get_model(dataset, version)
    definition = model.definition
    dbt = definition.get("dbt")
    gold_table = definition.get("gold_table", "")
    selector = definition.get("dbt_selector", "")
    if not dbt or not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", selector):
        raise ValueError("Model has no valid dbt Gold contract")
    if not re.fullmatch(r"lakehouse\.gold\.[a-zA-Z_][a-zA-Z_0-9]*", gold_table):
        raise ValueError("Invalid dbt Gold table")
    if gold_table.split(".")[-1] not in dbt["outputs"] or any(
        not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", value)
        for pair in dbt["outputs"].items() for value in pair
    ):
        raise ValueError("Invalid dbt output table or alias variable")
    if not dbt.get("expected_models") or not dbt.get("expected_tests"):
        raise ValueError("dbt Gold contract requires expected model and test results")
    return definition


def identity(dataset, run_id, version=None):
    definition = contract(dataset, version)
    if not isinstance(run_id, str) or not run_id or len(run_id) > 1000:
        raise ValueError("Invalid run ID")
    digest = hashlib.sha256(f"{dataset}\n{run_id}".encode()).hexdigest()[:24]
    table = definition["gold_table"].split(".")[-1]
    return digest, "dbt_gold_" + digest, table + "_" + digest


def outputs(dataset, run_id, version=None):
    job, _, _ = identity(dataset, run_id, version)
    return {name: name + "_" + job for name in contract(dataset, version)["dbt"]["outputs"]}


def require_config(config):
    definition = contract(config.dataset, config.model_version)
    for key in ("dbt_selector", "silver_table", "gold_table"):
        if getattr(config, key) != definition[key]:
            raise ValueError(f"Dataset dbt routing does not match configured {key}")
