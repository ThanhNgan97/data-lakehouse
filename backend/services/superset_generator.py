"""Idempotent Superset synchronization for a Dashboard Spec.

Resource ids are persisted in DashboardRegistry. Stable chart keys are never
derived from an upload id, so repeated syncs update rather than duplicate.
"""

from __future__ import annotations

import json
import hashlib
import re
from typing import Any

import requests


VIZ_TYPES = {
    "big_number": "big_number_total",
    "donut": "pie",
    "stacked_bar": "echarts_timeseries_bar",
    "grouped_bar": "echarts_timeseries_bar",
    "line": "echarts_timeseries_line",
    "table": "table",
}

METRIC_LABELS = {
    "muc_dang_ky": "Mức đăng ký trung bình",
    "muc_dang_ky_numeric": "Mức đăng ký trung bình",
    "muc_dat": "Mức đạt trung bình",
    "muc_dat_numeric": "Mức đạt trung bình",
    "ty_le_hoan_thanh_numeric": "Tỷ lệ hoàn thành trung bình",
    "thoi_gian_xu_ly_tb_gio": "Thời gian xử lý trung bình (giờ)",
    "diem_hai_long": "Điểm hài lòng trung bình",
    "so_loi": "Tổng số lỗi",
    "chi_phi_trieu": "Tổng chi phí (triệu)",
}

FILTER_LABELS = {
    "source_file_id": "Tệp dữ liệu",
    "quy_danh_gia": "Quý đánh giá",
    "thoi_gian_kpi": "Thời gian KPI",
    "nhom_don_vi": "Đơn vị",
    "ten_phong_ban": "Phòng ban",
    "ket_qua_he_thong": "Trạng thái KPI",
    "nhom_rui_ro": "Nhóm rủi ro",
}

FILTER_PRIORITY = [
    "source_file_id", "quy_danh_gia", "thoi_gian_kpi", "nhom_don_vi",
    "ten_phong_ban", "ket_qua_he_thong", "nhom_rui_ro",
]


class SupersetClient:
    def __init__(self, base_url: str, username: str, password: str, timeout: int = 20):
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = timeout
        self.session = requests.Session()

    def authenticate(self) -> None:
        response = self.session.post(
            f"{self.base_url}/api/v1/security/login",
            json={"username": self.username, "password": self.password, "provider": "db", "refresh": True},
            timeout=self.timeout,
        )
        response.raise_for_status()
        token = response.json()["access_token"]
        self.session.headers.update({"Authorization": f"Bearer {token}"})
        csrf = self.session.get(f"{self.base_url}/api/v1/security/csrf_token/", timeout=self.timeout)
        csrf.raise_for_status()
        self.session.headers.update({"X-CSRFToken": csrf.json()["result"]})

    def create(self, resource: str, payload: dict[str, Any]) -> int:
        response = self.session.post(f"{self.base_url}/api/v1/{resource}/", json=payload, timeout=self.timeout)
        if not response.ok:
            raise RuntimeError(f"Superset {resource} create failed [{response.status_code}]: {response.text}")
        body = response.json()
        result = body.get("result", body)
        resource_id = body.get("id") or body.get("key") or result.get("id") or result.get("key")
        if resource_id is None:
            raise RuntimeError(f"Superset {resource} create returned no id: {response.text}")
        return int(resource_id)

    def update(self, resource: str, resource_id: int, payload: dict[str, Any]) -> None:
        response = self.session.put(f"{self.base_url}/api/v1/{resource}/{resource_id}", json=payload, timeout=self.timeout)
        if not response.ok:
            raise RuntimeError(f"Superset {resource} update failed [{response.status_code}]: {response.text}")

    def refresh_dataset(self, dataset_id: int) -> None:
        """Reload physical columns after the Gold table schema evolves."""
        response = self.session.put(
            f"{self.base_url}/api/v1/dataset/{dataset_id}/refresh",
            json={}, timeout=self.timeout,
        )
        if not response.ok:
            raise RuntimeError(f"Superset dataset refresh failed [{response.status_code}]: {response.text}")

    def find_dataset(self, table_name: str, schema: str, database_id: int) -> int | None:
        response = self.session.get(
            f"{self.base_url}/api/v1/dataset/",
            params={"q": "(page:0,page_size:1000)"}, timeout=self.timeout,
        )
        if not response.ok:
            raise RuntimeError(f"Superset dataset lookup failed [{response.status_code}]: {response.text}")
        for item in response.json().get("result", []):
            database = item.get("database") or {}
            item_database_id = database.get("id") if isinstance(database, dict) else item.get("database_id")
            if (item.get("table_name") == table_name and item.get("schema") == schema
                    and (item_database_id is None or int(item_database_id) == int(database_id))):
                return int(item["id"])
        return None

    def _list(self, resource: str) -> list[dict[str, Any]]:
        response = self.session.get(
            f"{self.base_url}/api/v1/{resource}/",
            params={"q": "(page:0,page_size:1000)"}, timeout=self.timeout,
        )
        if not response.ok:
            raise RuntimeError(f"Superset {resource} lookup failed [{response.status_code}]: {response.text}")
        return response.json().get("result", [])

    def find_chart(self, title: str, dataset_id: int) -> int | None:
        for item in self._list("chart"):
            datasource_id = item.get("datasource_id")
            if item.get("slice_name") == title and (datasource_id is None or int(datasource_id) == int(dataset_id)):
                return int(item["id"])
        return None

    def find_dashboard(self, slug: str) -> int | None:
        for item in self._list("dashboard"):
            if item.get("slug") == slug:
                return int(item["id"])
        return None


def _metric(expression: str, label: str | None = None) -> dict[str, Any]:
    """Build a Superset 3.1 adhoc SQL metric from the portable spec syntax."""
    original = expression
    column_match = re.fullmatch(r"(?:AVG|SUM|MIN|MAX)\(([^)]+)\)", original, flags=re.IGNORECASE)
    match = re.fullmatch(r"AVG\(([^)]+)\)", expression, flags=re.IGNORECASE)
    if match:
        # TRY_CAST also works when the source is already numeric and protects
        # dashboards generated from PDF values that were ingested as VARCHAR.
        expression = f"AVG(TRY_CAST({match.group(1)} AS DOUBLE))"
    return {
        "expressionType": "SQL",
        "sqlExpression": expression,
        "hasCustomLabel": True,
        "label": label or METRIC_LABELS.get(column_match.group(1) if column_match else "", expression),
    }


def _chart_payload(chart: dict[str, Any], dataset_id: int, source_file_id: int | None = None) -> dict[str, Any]:
    viz_type = VIZ_TYPES[chart["chart_type"]]
    dimensions = chart.get("dimensions", [])
    expressions = chart.get("metrics") or ([chart["metric"]] if chart.get("metric") else [])
    metrics = [_metric(expression) for expression in expressions]
    source_filters = []
    if source_file_id is not None:
        source_filters.append({
            "clause": "WHERE", "comparator": source_file_id,
            "expressionType": "SIMPLE", "filterOptionName": f"source_file_id_{source_file_id}",
            "fromFormData": True, "operator": "==", "sqlExpression": None,
            "subject": "source_file_id",
        })
    params = {
        "viz_type": viz_type, "datasource": f"{dataset_id}__table",
        "adhoc_filters": source_filters, "row_limit": 1000, "show_legend": True,
    }
    if viz_type == "table":
        params.update({"all_columns": chart.get("fields", []), "query_mode": "raw"})
    elif chart["chart_type"] in {"big_number", "donut"}:
        params["metric"] = metrics[0]
        if chart["chart_type"] == "donut":
            params["groupby"] = dimensions
    else:
        params["metrics"] = metrics
        if dimensions:
            params["x_axis"] = dimensions[0]
            params["groupby"] = dimensions[1:]
        else:
            params["groupby"] = []
    if chart["chart_type"] == "donut":
        params["donut"] = True
    if chart["chart_type"] == "stacked_bar":
        params["stack"] = True
    return {
        "slice_name": chart["title"], "viz_type": viz_type,
        "datasource_id": dataset_id, "datasource_type": "table",
        "params": json.dumps(params, ensure_ascii=False),
        "description": " | ".join(chart.get("reason", [])),
    }


def _position_json(spec: dict[str, Any], chart_ids: dict[str, int]) -> str:
    layout: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "parents": ["ROOT_ID"], "children": []},
    }
    priority = {
        "total_records": 10,
        "status_distribution": 20,
        "target_vs_actual": 30,
        "status_by_dimension": 40,
        "measure_over_time": 50,
        "errors_over_time": 60,
        "satisfaction_over_time": 70,
        "risk_distribution": 80,
        "completion_by_unit": 90,
        "cost_by_unit": 100,
        "processing_time_by_unit": 110,
        "detail_table": 1000,
    }
    charts = sorted(spec["charts"], key=lambda chart: (priority.get(chart["id"], 500), chart["id"]))
    rows: list[list[dict[str, Any]]] = []
    regular_charts = [chart for chart in charts if chart["chart_type"] != "table"]
    table_charts = [chart for chart in charts if chart["chart_type"] == "table"]
    rows.extend(regular_charts[index:index + 2] for index in range(0, len(regular_charts), 2))
    rows.extend([[chart] for chart in table_charts])
    for row_index, row_charts in enumerate(rows):
        row_id = f"ROW-AUTO-{row_index}"
        layout["GRID_ID"]["children"].append(row_id)
        layout[row_id] = {
            "id": row_id, "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"],
            "children": [], "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for chart in row_charts:
            chart_id = chart_ids[chart["id"]]
            component_id = f"CHART-AUTO-{chart_id}"
            width = 12 if len(row_charts) == 1 else 6
            height = 65 if chart["chart_type"] == "table" else 35
            layout[row_id]["children"].append(component_id)
            layout[component_id] = {
                "id": component_id, "type": "CHART",
                "parents": ["ROOT_ID", "GRID_ID", row_id], "children": [],
                "meta": {"chartId": chart_id, "sliceName": chart["title"], "width": width, "height": height},
            }
    return json.dumps(layout, ensure_ascii=False)


def _native_filters(spec: dict[str, Any], dataset_id: int) -> list[dict[str, Any]]:
    """Build stable Superset native filters only for columns present in the spec."""
    available = {field["name"] for field in spec.get("fields", []) if field.get("valid_ratio", 0) > 0}
    requested = set(spec.get("filters", [])) | ({"source_file_id"} if "source_file_id" in available else set())
    ordered = [name for name in FILTER_PRIORITY if name in requested]
    ordered.extend(sorted(requested - set(ordered)))
    result = []
    for column_name in ordered[:7]:
        stable_id = hashlib.sha256(
            f"{spec.get('dashboard_key')}:{dataset_id}:{column_name}".encode()
        ).hexdigest()[:12].upper()
        result.append({
            "id": f"NATIVE_FILTER-{stable_id}",
            "controlValues": {
                "enableEmptyFilter": True,
                "inverseSelection": False,
                "multiSelect": True,
                "searchAllOptions": False,
            },
            "name": FILTER_LABELS.get(column_name, column_name.replace("_", " ").title()),
            "filterType": "filter_select",
            "targets": [{"column": {"name": column_name}, "datasetId": dataset_id}],
            "defaultDataMask": {"extraFormData": {}, "filterState": {}},
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
            "type": "NATIVE_FILTER",
            "description": f"Lọc dashboard theo {column_name}",
        })
    return result


def sync_dashboard_spec(client: SupersetClient, spec: dict[str, Any], registry, database_id: int) -> dict[str, Any]:
    """Create missing resources and update known resources using persisted ids."""
    client.authenticate()
    resources = dict(registry.resources or {})
    dataset_id = registry.superset_dataset_id
    table_name = spec["dataset"].split(".")[-1]
    if not dataset_id:
        dataset_id = client.find_dataset(table_name, "gold", database_id)
    if dataset_id:
        # Reuse the physical dataset. Database binding is immutable in the
        # Superset 3.1 update schema and must not be sent in a PUT payload.
        registry.superset_dataset_id = dataset_id
    else:
        dataset_id = client.create("dataset", {"table_name": table_name, "schema": "gold", "database": database_id})
        registry.superset_dataset_id = dataset_id

    # Gold schemas can gain canonical/numeric fields between uploads. Superset
    # caches dataset columns, so refresh before validating or updating charts.
    client.refresh_dataset(dataset_id)

    chart_ids = resources.get("charts", {})
    for chart in spec["charts"]:
        payload = _chart_payload(chart, dataset_id, spec.get("source_file_id"))
        chart_id = chart_ids.get(chart["id"])
        if chart_id:
            client.update("chart", chart_id, payload)
            chart_ids[chart["id"]] = chart_id
        else:
            chart_ids[chart["id"]] = client.create("chart", payload)

    dashboard_payload = {
        "dashboard_title": f"Auto {spec['dataset_type']} Dashboard",
        "slug": registry.dashboard_key,
        "published": True,
        "position_json": _position_json(spec, chart_ids),
        "json_metadata": json.dumps({
            "native_filter_configuration": _native_filters(spec, dataset_id),
            "filter_bar_orientation": "VERTICAL",
        }, ensure_ascii=False),
    }
    if not registry.superset_dashboard_id:
        registry.superset_dashboard_id = client.find_dashboard(registry.dashboard_key)
    if registry.superset_dashboard_id:
        client.update("dashboard", registry.superset_dashboard_id, dashboard_payload)
    else:
        registry.superset_dashboard_id = client.create("dashboard", dashboard_payload)

    # Superset stores the chart-dashboard relationship on the chart API.
    # Reapplying this list is idempotent and makes newly generated charts
    # visible in the reusable dashboard without creating copies.
    for chart in spec["charts"]:
        payload = _chart_payload(chart, dataset_id, spec.get("source_file_id"))
        payload["dashboards"] = [registry.superset_dashboard_id]
        client.update("chart", chart_ids[chart["id"]], payload)
    registry.resources = {"charts": chart_ids}
    registry.sync_status = "ready"
    registry.last_error = None
    return {"dataset_id": dataset_id, "dashboard_id": registry.superset_dashboard_id, "chart_ids": chart_ids}
