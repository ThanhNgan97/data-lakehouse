"""Independent chronological forecast golden and edge cases; no services."""
import copy
import json
from pathlib import Path
import unittest
from kpi_forecast_reference import forecast


class ForecastTest(unittest.TestCase):
    def rows(self, values):
        return [dict(ma_chi_tieu="VP-X", nhom_don_vi="VP", quy_danh_gia=q, muc_dat_numeric=v) for q,v in values]

    def test_year_rollover_and_chronological_weighting(self):
        rows=self.rows([("Q3/2025",80),("Q4/2025",100),("Q1/2026",50),("Q2/2026",50),("Q4/2026",75)])
        result=forecast(list(reversed(rows)))[0]
        self.assertEqual(result["avg_growth_pct"],12.5)
        self.assertEqual(result["muc_dat_du_doan"],84.38)
        self.assertEqual(result["quy_du_doan"],"Q1/2027")

    def test_null_growth_filtered_before_weights_and_no_cap(self):
        result=forecast(self.rows([("Q3/2025",100),("Q4/2025",120),("Q1/2026",None),("Q2/2026",100),("Q4/2026",150)]))[0]
        self.assertEqual(result["avg_growth_pct"],40)
        self.assertEqual(result["muc_dat_du_doan"],210)

    def test_no_growth_zero_and_latest_null(self):
        for values,prediction in [([("Q1/2026",0),("Q2/2026",10)],10),([("Q4/2025",12)],12),([("Q1/2026",10),("Q2/2026",None)],None)]:
            result=forecast(self.rows(values))[0]
            self.assertEqual(result["avg_growth_pct"],0)
            self.assertEqual(result["muc_dat_du_doan"],prediction)

    def test_negative_and_unchanged_growth(self):
        self.assertEqual(forecast(self.rows([("Q1/2026",100),("Q2/2026",50)]))[0]["muc_dat_du_doan"],25)
        self.assertEqual(forecast(self.rows([("Q1/2026",50),("Q2/2026",50)]))[0]["muc_dat_du_doan"],50)

    def test_invalid_duplicate_and_nonfinite_inputs_refused(self):
        for values in [ [("Q0/2026",1)],[("Q1/2026",1),("Q1/2026",2)],[("Q1/2026",float("inf"))] ]:
            with self.assertRaises(ValueError): forecast(self.rows(values))

    def test_persisted_synthetic_golden(self):
        path=Path(__file__).resolve().parents[3]/"tests/fixtures/kpi/cusc_wma_forecast_synthetic.json"
        data=json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(forecast(data["rows"]),data["forecast_expected"])
        self.assertEqual(len(data["forecast_expected"]),11)
