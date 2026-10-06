from types import SimpleNamespace
import sys
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from services.superset_generator import _chart_payload, _native_filters, _position_json, sync_dashboard_spec


class FakeClient:
    def __init__(self):
        self.next_id = 10
        self.created = []
        self.updated = []

    def authenticate(self):
        return None

    def create(self, resource, payload):
        self.created.append((resource, payload))
        self.next_id += 1
        return self.next_id

    def update(self, resource, resource_id, payload):
        self.updated.append((resource, resource_id, payload))

    def refresh_dataset(self, dataset_id):
        self.updated.append(("dataset_refresh", dataset_id, {}))

    def find_dataset(self, table_name, schema, database_id):
        return None

    def find_chart(self, title, dataset_id):
        return None

    def find_dashboard(self, slug):
        return None


SPEC = {
    "dataset": "gold.kpi_chi_tiet_dashboard",
    "dataset_type": "KPI",
    "dashboard_key": "auto-kpi-test",
    "source_file_id": 42,
    "spec_version": "1.1",
    "filters": ["quy_danh_gia", "nhom_don_vi", "ket_qua_he_thong"],
    "fields": [
        {"name": "source_file_id", "valid_ratio": 1},
        {"name": "quy_danh_gia", "valid_ratio": 1},
        {"name": "nhom_don_vi", "valid_ratio": 1},
        {"name": "ket_qua_he_thong", "valid_ratio": 1},
    ],
    "charts": [{
        "id": "total_records", "chart_type": "big_number", "title": "Tổng KPI",
        "fields": ["ma_chi_tieu"], "metric": "COUNT(ma_chi_tieu)",
        "reason": ["identifier count"],
    }],
}


def test_superset_sync_is_idempotent_with_registry_ids():
    client = FakeClient()
    registry = SimpleNamespace(
        resources={}, superset_dataset_id=None, superset_dashboard_id=None,
        dashboard_key="auto-kpi-dashboard", sync_status="pending", last_error=None,
    )
    sync_dashboard_spec(client, SPEC, registry, database_id=1)
    assert [item[0] for item in client.created] == ["dataset", "chart", "dashboard"]

    client.created.clear()
    sync_dashboard_spec(client, SPEC, registry, database_id=1)
    assert client.created == []
    assert {item[0] for item in client.updated} == {"dataset_refresh", "chart", "dashboard"}


def test_chart_payload_uses_superset_31_controls():
    big = _chart_payload(SPEC["charts"][0], 3)
    big_params = __import__("json").loads(big["params"])
    assert "metric" in big_params
    assert "metrics" not in big_params

    bar = _chart_payload({
        "chart_type": "stacked_bar", "title": "Status", "fields": [],
        "metric": "COUNT(*)", "dimensions": ["unit", "status"],
    }, 3)
    bar_params = __import__("json").loads(bar["params"])
    assert bar_params["x_axis"] == "unit"
    assert bar_params["groupby"] == ["status"]
    assert bar_params["metrics"][0]["expressionType"] == "SQL"

    table = _chart_payload({
        "chart_type": "table", "title": "Detail", "fields": ["id"],
    }, 3)
    table_params = __import__("json").loads(table["params"])
    assert table_params["query_mode"] == "raw"

    filtered = _chart_payload(SPEC["charts"][0], 3, source_file_id=42)
    filtered_params = __import__("json").loads(filtered["params"])
    assert filtered_params["adhoc_filters"][0]["subject"] == "source_file_id"
    assert filtered_params["adhoc_filters"][0]["comparator"] == 42


def test_native_filters_are_stable_and_target_available_columns():
    filters = _native_filters(SPEC, 7)
    assert [item["targets"][0]["column"]["name"] for item in filters] == [
        "source_file_id", "quy_danh_gia", "nhom_don_vi", "ket_qua_he_thong",
    ]
    assert filters == _native_filters(SPEC, 7)


def test_dashboard_payload_contains_native_filter_metadata():
    client = FakeClient()
    registry = SimpleNamespace(
        resources={}, superset_dataset_id=None, superset_dashboard_id=None,
        dashboard_key="auto-kpi-dashboard", sync_status="pending", last_error=None,
    )
    sync_dashboard_spec(client, SPEC, registry, database_id=1)
    dashboard = next(payload for resource, payload in client.created if resource == "dashboard")
    metadata = __import__("json").loads(dashboard["json_metadata"])
    assert len(metadata["native_filter_configuration"]) == 4


def test_detail_table_is_always_last_and_full_width():
    spec = {
        "charts": [
            {"id": "detail_table", "chart_type": "table", "title": "Chi tiết"},
            {"id": "status_distribution", "chart_type": "donut", "title": "Trạng thái"},
            {"id": "total_records", "chart_type": "big_number", "title": "Tổng"},
            {"id": "target_vs_actual", "chart_type": "grouped_bar", "title": "So sánh"},
        ],
    }
    layout = __import__("json").loads(_position_json(spec, {
        "detail_table": 1, "status_distribution": 2, "total_records": 3, "target_vs_actual": 4,
    }))
    last_row = layout[layout["GRID_ID"]["children"][-1]]
    detail = layout[last_row["children"][0]]
    assert detail["meta"]["chartId"] == 1
    assert detail["meta"]["width"] == 12
    assert detail["meta"]["height"] == 65
