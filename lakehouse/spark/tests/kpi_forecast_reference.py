"""Bounded Decimal oracle, independent of SQL/Spark; chronological KPI forecast."""
from decimal import Decimal, ROUND_HALF_UP
import re


def period_key(value):
    match = re.fullmatch(r"Q([1-4])/([0-9]{4})", value or "")
    if not match:
        raise ValueError("Invalid forecast quarter")
    q, y = map(int, match.groups())
    return y * 4 + q


def forecast(rows):
    groups, seen = {}, set()
    for row in rows:
        code = row["ma_chi_tieu"]
        key = (code, period_key(row["quy_danh_gia"]))
        if not code or key in seen:
            raise ValueError("Duplicate/null forecast key")
        seen.add(key)
        value = row["muc_dat_numeric"]
        if value is not None and not Decimal(str(value)).is_finite():
            raise ValueError("Nonfinite forecast input")
        groups.setdefault(code, []).append(row)
    result = []
    for code, history in sorted(groups.items()):
        history = sorted(history, key=lambda r: period_key(r["quy_danh_gia"]))
        growth = []
        for previous, current in zip(history, history[1:]):
            a, b = previous["muc_dat_numeric"], current["muc_dat_numeric"]
            if a is not None and a != 0 and b is not None:
                growth.append(((Decimal(str(b))-Decimal(str(a)))/Decimal(str(a))*100
                               ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        total_weight = len(growth)*(len(growth)+1)//2
        wma = sum((value*i for i,value in enumerate(growth, 1)), Decimal(0))/total_weight if growth else Decimal(0)
        latest = history[-1]
        key = period_key(latest["quy_danh_gia"])
        q, y = (key-1)%4+1, (key-1)//4
        value = latest["muc_dat_numeric"]
        prediction = (Decimal(str(value))*(1+wma/100)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) if value is not None else None
        result.append(dict(ma_chi_tieu=code, nhom_don_vi=latest["nhom_don_vi"],
            quy_hien_tai=latest["quy_danh_gia"], muc_dat_hien_tai=value,
            quy_du_doan=f"Q{1 if q == 4 else q+1}/{y+1 if q == 4 else y}",
            muc_dat_du_doan=float(prediction) if prediction is not None else None, avg_growth_pct=float(wma)))
    return result
