"""Offline fixture/golden-output validation; no Spark, Docker, Nessie or S3."""
import copy
import importlib.util
import json
import os
from pathlib import Path
import unittest


REPO = Path(__file__).resolve().parents[3]
SCRIPT = Path(os.environ.get("KPI_SANDBOX_SCRIPT", str(REPO / "scripts/verify_kpi_dbt_sandbox.py")))
FIXTURES = Path(os.environ.get("KPI_FIXTURE_DIR", str(REPO / "tests/fixtures/kpi")))
spec = importlib.util.spec_from_file_location("kpi_fixture_tool", SCRIPT)
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)


class MemoryJson:
    def __init__(self, data): self.data = data
    def read_text(self, **kwargs): return json.dumps(self.data)


class Row(dict):
    def asDict(self): return dict(self)


class Frame:
    def __init__(self, rows): self.rows = copy.deepcopy(rows)
    def count(self): return len(self.rows)
    def collect(self): return [Row(row) for row in self.rows]


def fixture(name="cusc_multiperiod_synthetic.json"):
    return tool.read_fixture(FIXTURES / name)


def frames(data):
    result = {name: Frame(rows) for name, rows in tool.expected_fixture_tables(data).items()}
    result["kpi_chi_tiet_dashboard"] = Frame(data["rows"])
    return result


class KpiFixtureTest(unittest.TestCase):
    def test_both_fixture_versions_remain_supported(self):
        self.assertEqual(len(fixture("cusc_q1_2026.json")["rows"]), 35)
        data = fixture()
        self.assertEqual(len(data["rows"]), 24)
        self.assertEqual(len(data["expected"]["summary"]), 13)
        self.assertEqual(set(data["coverage"]), tool.MULTIPERIOD_CASES)
        self.assertEqual(tool.fixture_periods(data)[0], "Q3/2025")
        self.assertEqual(tool.fixture_periods(data)[-1], "Q4/2026")

    def test_quarter_order_and_invalid_periods(self):
        self.assertLess(tool.period_key("Q4/2025"), tool.period_key("Q1/2026"))
        self.assertEqual(tool.period_key("Q4/2026")-tool.period_key("Q2/2026"), 2)
        for value in (None, "Q0/2026", "Q5/2026", "Q01/2026", "2026/Q1", "Q1/26"):
            with self.subTest(value=value), self.assertRaises(ValueError): tool.period_key(value)

    def test_hand_enumerated_lag_growth_and_gaps(self):
        rows = {(r["ma_chi_tieu"],r["quy_danh_gia"]):r for r in fixture()["expected"]["comparison"]}
        for code, quarter, previous, value, growth in (
            ("VP-SYN-GROW","Q3/2025",None,None,None),
            ("VP-SYN-GROW","Q4/2025","Q3/2025",80.0,25.0),
            ("VP-SYN-GROW","Q1/2026","Q4/2025",100.0,-50.0),
            ("VP-SYN-GROW","Q2/2026","Q1/2026",50.0,0.0),
            ("VP-SYN-GROW","Q4/2026","Q2/2026",50.0,50.0),
            ("PM-SYN-ZERO","Q4/2025","Q3/2025",0.0,None),
            ("PM-SYN-ZERO","Q1/2026","Q4/2025",10.0,-100.0),
            ("HT-SYN-NULL","Q1/2026","Q4/2025",None,None),
            ("HT-SYN-NOTDUE","Q1/2026","Q4/2025",None,None)):
            with self.subTest(code=code, quarter=quarter):
                row=rows[code,quarter]
                self.assertEqual(row["quy_danh_gia_ky_truoc"],previous)
                self.assertEqual(row["muc_dat_numeric_ky_truoc"],value)
                self.assertEqual(row["tang_truong_phan_tram"],growth)

    def test_global_rank_and_null_average_goldens(self):
        rows={(r["quy_danh_gia"],r["nhom_don_vi"]):r for r in fixture()["expected"]["summary"]}
        at_risk=rows["Q1/2026","PM"]
        self.assertEqual(at_risk["ty_le_hoan_thanh_phan_tram"],75.0)
        self.assertEqual(at_risk["risk_score"],0.59)
        self.assertEqual(at_risk["performance_tier"],"TIER_B")
        self.assertEqual(rows["Q1/2026","VP"]["risk_score"],0.95)
        self.assertEqual(rows["Q4/2025","HT"]["avg_muc_dat_numeric"],0.0)
        self.assertEqual(rows["Q4/2025","HT"]["ty_le_hoan_thanh_phan_tram"],100.0)

    def test_source_order_does_not_define_previous_quarter(self):
        data=fixture()
        data["rows"]=list(reversed(data["rows"]))
        self.assertEqual(tool.read_fixture(MemoryJson(data))["expected"],fixture()["expected"])

    def test_fixture_tampering_is_refused(self):
        for kind in ("number","status","duplicate","description","provenance","coverage"):
            data=fixture()
            if kind=="number": data["rows"][0]["muc_dat_numeric"]=999.0
            elif kind=="status": data["rows"][0]["ket_qua_he_thong"]="PASSED"
            elif kind=="duplicate": data["rows"][1]=copy.deepcopy(data["rows"][0])
            elif kind=="description": data["rows"][0]["noi_dung_muc_tieu"]="conflicting description"
            elif kind=="provenance": data["source_document"]={"filename":"pretend.pdf"}
            else: data["coverage"].remove("previous_zero")
            with self.subTest(kind=kind), self.assertRaises(ValueError): tool.read_fixture(MemoryJson(data))

    def test_golden_comparison_summary_dictionary_tampering_is_refused(self):
        for table,field,value in (("comparison","quy_danh_gia_ky_truoc","Q1/1999"),
                                  ("comparison","tang_truong_phan_tram",0.0),
                                  ("summary","risk_score",0.53),
                                  ("dictionary","ky_gan_nhat_cap_nhat","Q4/2099")):
            data=fixture()
            data["expected"][table][0][field]=value
            with self.subTest(table=table,field=field), self.assertRaises(ValueError): tool.read_fixture(MemoryJson(data))

    def test_expected_fields_cannot_be_removed(self):
        data=fixture()
        for row in data["expected"]["comparison"]: row.pop("tang_truong_phan_tram")
        with self.assertRaises(ValueError): tool.read_fixture(MemoryJson(data))

    def test_output_checker_accepts_both_golden_bundles(self):
        for name in ("cusc_q1_2026.json","cusc_multiperiod_synthetic.json"):
            data=fixture(name)
            result=tool.check_fixture_outputs(frames(data),data)
            self.assertEqual(result["status"],"PASS")
            if data["fixture_version"]==2:
                self.assertTrue(all(result["coverage"][case] for case in tool.MULTIPERIOD_CASES))

    def test_output_checker_rejects_wrong_growth_and_global_rank(self):
        data=fixture()
        for table,column in (("kpi_so_sanh_ky","tang_truong_phan_tram"),
                             ("kpi_so_sanh_ky","quy_danh_gia_ky_truoc"),
                             ("kpi_tong_hop_don_vi","risk_score"),
                             ("dm_chi_tieu","ky_gan_nhat_cap_nhat")):
            actual=frames(data)
            actual[table].rows[0][column]="wrong" if 'quy' in column or 'ky_' in column else 999.0
            with self.subTest(table=table,column=column), self.assertRaises(RuntimeError):
                tool.check_fixture_outputs(actual,data)

    def test_output_checker_rejects_duplicate_keys_even_with_same_count(self):
        data=fixture()
        actual=frames(data)
        actual["kpi_tong_hop_don_vi"].rows[1]=copy.deepcopy(actual["kpi_tong_hop_don_vi"].rows[0])
        with self.assertRaises(RuntimeError): tool.check_fixture_outputs(actual,data)

    def test_output_checker_rejects_missing_table_and_row(self):
        data=fixture()
        actual=frames(data)
        actual.pop("dm_chi_tieu")
        with self.assertRaises(RuntimeError): tool.check_fixture_outputs(actual,data)
        actual=frames(data)
        actual["kpi_chi_tiet_dashboard"].rows.pop()
        with self.assertRaises(RuntimeError): tool.check_fixture_outputs(actual,data)


if __name__ == "__main__":
    unittest.main()


class KpiForecastFixtureTest(unittest.TestCase):
    def test_wma_fixture_golden_and_tampering(self):
        data=fixture("cusc_wma_forecast_synthetic.json")
        self.assertEqual(len(data["rows"]),28)
        risk = next(r["risk_score"] for r in data["expected"]["summary"]
                    if r["quy_danh_gia"] == "Q3/2025" and r["nhom_don_vi"] == "PM")
        self.assertEqual(risk, 0.97)  # Both engines: ROUND(0.9749999999999999, 2)

        for row in data["rows"]:
            for column, value in row.items():
                if column.endswith("_numeric") and value is not None:
                    self.assertIs(type(value), float, "Spark DoubleType requires float: " + column)
        self.assertEqual(len(data["forecast_expected"]),11)
        data["forecast_expected"][0]["muc_dat_du_doan"]=999
        with self.assertRaises(ValueError): tool.read_fixture(MemoryJson(data))
