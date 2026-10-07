# -*- coding: utf-8 -*-
"""
spark_ingest_bronze.py (Phiên bản tối ưu hóa hiệu năng cao)
------------------------------------------------------------
TẦNG BRONZE - AI & NATIVE HYBRID INGESTION
- Tối ưu 1: Trích xuất trực tiếp bảng DOCX siêu nhanh bằng XML (0.05s).
- Tối ưu 2: Dùng Inline Bytes (types.Part.from_bytes) cho PDF/ảnh trong Gemini API (1-2s).
- Tối ưu 3: Loại bỏ time.sleep(30) cố định, chỉ backoff thông minh khi gặp lỗi 429.
- Tối ưu 4: Xử lý đa luồng (Multi-threading) khi có nhiều file trong staging.
"""

import io
import os
import sys
import hashlib
import re
import zipfile
import xml.etree.ElementTree as ET
import boto3
import json
import time
from datetime import datetime
import pandas as pd
from pydantic import BaseModel
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed

from kpi_dynamic_schema import KPI_ALIASES, KPI_CANONICAL_FIELDS, REQUIRED_KPI_FIELDS, separate_fields

from db_utils import update_pipeline_error, save_parsed_data

from google import genai
from google.genai import types

from env_config import (
    MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, 
    MINIO_BUCKET_NAME, GEMINI_API_KEY
)

# Cấu hình Gemini Client
if GEMINI_API_KEY:
    client = genai.Client(api_key=GEMINI_API_KEY)
else:
    client = None
    print("WARNING: GEMINI_API_KEY is not set. The Gemini API calls will fail.")


def retry_with_backoff(func, max_retries=3, initial_delay=5):
    """
    Retry function with exponential backoff for quota errors.
    """
    for attempt in range(max_retries):
        try:
            return func()
        except Exception as e:
            error_str = str(e)
            # Check for quota/rate limit errors
            if any(k in error_str.lower() for k in ["429", "resource_exhausted", "quota", "503", "unavailable", "high demand"]):
                if attempt < max_retries - 1:
                    wait_time = initial_delay * (2 ** attempt)
                    print(f"⚠️ Quota/Rate limit exceeded. Retrying in {wait_time}s (Attempt {attempt + 1}/{max_retries})...")
                    time.sleep(wait_time)
                    continue
            raise


BUCKET_NAME    = MINIO_BUCKET_NAME
SOURCE_PREFIX  = "staging/"
ARCHIVE_PREFIX = "archive/"

KETQUA_KHONG_DAT     = "KHÔNG ĐẠT"
KETQUA_DAT           = "ĐẠT"
KETQUA_CHUA_DEN_KY   = "CHƯA ĐẾN KỲ ĐÁNH GIÁ"
QUY_DANH_GIA_UNKNOWN = "UNKNOWN_KY"


class KpiRecord(BaseModel):
    ma_chi_tieu: str
    quy_danh_gia: str
    noi_dung_muc_tieu: str
    dinh_ky_thu_thap: str
    muc_dang_ky: str
    muc_dat: str
    ket_qua_he_thong: str
    nguyen_nhan: str
    hanh_dong_khac_phuc: str
    thoi_gian_kpi: str | None = None
    ty_le_hoan_thanh_numeric: float | None = None
    so_ho_so: float | None = None
    thoi_gian_xu_ly_tb_gio: float | None = None
    diem_hai_long: float | None = None
    so_loi: float | None = None
    chi_phi_trieu: float | None = None
    nhom_rui_ro: str | None = None
    ghi_chu: str | None = None


LEGACY_ROW_FIELDS = (
    "ma_chi_tieu", "noi_dung_muc_tieu", "dinh_ky_thu_thap", "muc_dang_ky",
    "muc_dat", "ket_qua_he_thong", "nguyen_nhan", "hanh_dong_khac_phuc",
    "thoi_gian_kpi", "ty_le_hoan_thanh_numeric", "so_ho_so",
    "thoi_gian_xu_ly_tb_gio", "diem_hai_long", "so_loi", "chi_phi_trieu",
    "nhom_rui_ro", "ghi_chu",
)


def get_s3_client():
    return boto3.client(
        "s3", endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY, aws_secret_access_key=MINIO_SECRET_KEY,
    )


def generate_checksum(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def clean_status_text(text: str) -> str:
    text = str(text).upper().strip()
    if re.search(r"(KHÔNG ĐẠT|FAILED)", text):
        return KETQUA_KHONG_DAT
    if re.search(r"(CHƯA ĐẾN KỲ|NOT DUE)", text):
        return KETQUA_CHUA_DEN_KY
    if re.search(r"(ĐẠT|PASSED|SUCCESS)", text):
        return KETQUA_DAT
    return text.replace("\n", " ").strip()


def parse_percent_or_number(text):
    if text is None or text == "N/A" or not str(text).strip():
        return None
    cleaned = str(text).strip().replace("%", "").replace(",", ".")
    try:
        return float(cleaned)
    except ValueError:
        return None


def extract_table_from_docx_fast(file_bytes: bytes):
    """
    Trích xuất bảng trực tiếp từ XML trong DOCX (xử lý siêu nhanh < 0.05s).
    Nếu bảng có cấu trúc hợp lệ (các cột KPI), trả về (rows, quy_danh_gia, ky_candidates).
    Nếu không phải bảng chuẩn, trả về None để fallback sang Gemini API.
    """
    try:
        with zipfile.ZipFile(io.BytesIO(file_bytes)) as z:
            if "word/document.xml" not in z.namelist():
                return None
            xml_content = z.read("word/document.xml")
        
        root = ET.fromstring(xml_content)
        ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
        
        # Tìm tiêu đề / Quý đánh giá trong văn bản
        all_p_texts = []
        for p in root.findall(".//w:p", ns):
            t = "".join([node.text for node in p.findall(".//w:t", ns) if node.text])
            if t.strip():
                all_p_texts.append(t.strip())
        full_text = "\n".join(all_p_texts)
        
        quy_danh_gia_candidate = None
        quy_match = re.search(r"(?:Q|QUÝ|QUY)\s*([1-4])\s*(?:/|-|NĂM|NAM)\s*(\d{4})", full_text, re.IGNORECASE)
        if quy_match:
            quy_danh_gia_candidate = f"Q{quy_match.group(1)}/{quy_match.group(2)}"
        else:
            nam_match = re.search(r"(?:NĂM|NAM)\s*(\d{4})", full_text, re.IGNORECASE)
            if nam_match:
                quy_danh_gia_candidate = f"NĂM {nam_match.group(1)}"

        tables = root.findall(".//w:tbl", ns)
        extracted_rows = []
        for table in tables:
            rows = table.findall(".//w:tr", ns)
            if len(rows) < 2:
                continue
            
            header_cells = rows[0].findall(".//w:tc", ns)
            headers = ["".join([node.text for node in c.findall(".//w:t", ns) if node.text]).strip().upper() for c in header_cells]
            header_str = " ".join(headers)
            
            if not any(k in header_str for k in ["MÃ", "MA", "MỤC TIÊU", "MUC TIEU", "MỨC ĐẠT", "MUC DAT", "MỨC ĐĂNG KÝ"]):
                continue
            
            col_map = {}
            for idx, h in enumerate(headers):
                if re.search(r"^(MÃ|MA|MÃ CHỈ TIÊU)$", h) or "MÃ" in h:
                    col_map.setdefault("ma", idx)
                elif "NỘI DUNG" in h or "MỤC TIÊU" in h or "CHỈ TIÊU" in h:
                    col_map.setdefault("noi_dung", idx)
                elif "ĐỊNH KỲ" in h or "DINH KY" in h or "THU THẬP" in h:
                    col_map.setdefault("dinh_ky", idx)
                elif "ĐĂNG KÝ" in h or "DANG KY" in h or "KẾ HOẠCH" in h:
                    col_map.setdefault("muc_dang_ky", idx)
                elif "MỨC ĐẠT" in h or "MUC DAT" in h or "KẾT QUẢ ĐẠT" in h:
                    col_map.setdefault("muc_dat", idx)
                elif "KẾT QUẢ" in h or "KET QUA" in h or "ĐÁNH GIÁ" in h:
                    col_map.setdefault("ket_qua", idx)
                elif "NGUYÊN NHÂN" in h or "NGUYEN NHAN" in h:
                    col_map.setdefault("nguyen_nhan", idx)
                elif "HÀNH ĐỘNG" in h or "KHẮC PHỤC" in h or "HANH DONG" in h:
                    col_map.setdefault("hanh_dong", idx)
            
            if "ma" not in col_map:
                continue

            for r in rows[1:]:
                cells = r.findall(".//w:tc", ns)
                cell_texts = ["".join([node.text for node in c.findall(".//w:t", ns) if node.text]).strip() for c in cells]
                if not cell_texts or len(cell_texts) <= col_map["ma"]:
                    continue
                
                ma_val = cell_texts[col_map["ma"]].strip()
                if not ma_val or ma_val.upper() in ["N/A", "STT", "TT", "MÃ", "MA"] or len(ma_val) < 2:
                    continue

                def get_c(key, default="N/A"):
                    idx = col_map.get(key)
                    if idx is not None and idx < len(cell_texts):
                        val = cell_texts[idx].strip()
                        return val if val else default
                    return default

                raw_record = {
                    "ma_chi_tieu": ma_val,
                    "quy_danh_gia": quy_danh_gia_candidate or "N/A",
                    "noi_dung_muc_tieu": get_c("noi_dung", "N/A"),
                    "dinh_ky_thu_thap": get_c("dinh_ky", "N/A"),
                    "muc_dang_ky": get_c("muc_dang_ky", "N/A"),
                    "muc_dat": get_c("muc_dat", "N/A"),
                    "ket_qua_he_thong": get_c("ket_qua", "N/A"),
                    "nguyen_nhan": get_c("nguyen_nhan", ""),
                    "hanh_dong_khac_phuc": get_c("hanh_dong", ""),
                }
                mapped_indexes = set(col_map.values())
                for idx, header in enumerate(headers):
                    if idx not in mapped_indexes and header and idx < len(cell_texts):
                        raw_record[header] = cell_texts[idx]
                extracted_rows.append(raw_record)

        if extracted_rows:
            print(f"⚡ [Fast Native Parser] Đã trích xuất thành công {len(extracted_rows)} dòng từ DOCX trong < 0.05s!")
            return extracted_rows, quy_danh_gia_candidate, {quy_danh_gia_candidate} if quy_danh_gia_candidate else set()
    except Exception as e:
        print(f"DEBUG: Fast DOCX parsing failed ({e}), fallback sang Gemini.")
    
    return None


def extract_text_from_docx(file_bytes: bytes) -> str:
    """Trích xuất văn bản thô từ file DOCX."""
    text_runs = []
    with zipfile.ZipFile(io.BytesIO(file_bytes)) as z:
        try:
            xml_content = z.read("word/document.xml")
        except KeyError:
            return ""

    root = ET.fromstring(xml_content)
    namespace = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
    for paragraph in root.findall(".//w:p", namespace):
        texts = [node.text for node in paragraph.findall(".//w:t", namespace) if node.text]
        if texts:
            text_runs.append("".join(texts))

    return "\n".join(text_runs)


def parse_with_gemini(file_bytes: bytes, ext: str, file_key: str):
    """
    Sử dụng Gemini API với phương thức Inline Bytes trực tiếp (siêu nhanh ~1-2s).
    Trả về (rows, quy_danh_gia, ky_candidates)
    """
    if not client:
        raise ValueError("GEMINI_API_KEY chưa được cấu hình!")

    prompt = (
        "Bạn là một chuyên gia phân tích dữ liệu. "
        "Hãy đọc tài liệu/hình ảnh đính kèm và trích xuất tất cả các dòng dữ liệu trong bảng ĐÁNH GIÁ MỤC TIÊU (KPI). "
        "Trả về một mảng JSON các đối tượng có cấu trúc yêu cầu. "
        "Lưu ý: "
        "1. ma_chi_tieu là cột MÃ trong bảng, hãy lấy nguyên văn (VD: ĐT-MT01, QTCL MT001). "
        "2. quy_danh_gia hãy lấy từ tiêu đề (VD: QUÝ 4/2026). Nếu không thấy thì để 'N/A'. "
        "3. Nếu không có giá trị ở ô nào, trả về 'N/A' hoặc chuỗi rỗng. "
        "4. Đảm bảo trích xuất đầy đủ tất cả các trang, không bỏ sót dòng nào."
    )
    prompt += (
        " IMPORTANT: return every source table column in each row object, including unknown columns. "
        "Do not discard a field merely because it is absent from the known KPI schema."
    )

    if ext == ".docx":
        file_text = extract_text_from_docx(file_bytes)
        if not file_text.strip():
            raise ValueError("Không thể trích xuất văn bản từ file DOCX.")
        full_contents = [f"{prompt}\n\nVĂN BẢN:\n{file_text}"]
    else:
        mime_map = {
            ".pdf": "application/pdf",
            ".jpg": "image/jpeg",
            ".jpeg": "image/jpeg",
            ".png": "image/png"
        }
        mime_type = mime_map.get(ext, "application/pdf")
        # Sử dụng inline Part bytes trực tiếp, không cần upload Files API và polling!
        file_part = types.Part.from_bytes(data=file_bytes, mime_type=mime_type)
        prompt += (
            " Nếu có, giữ riêng các trường mở rộng: thoi_gian_kpi, "
            "ty_le_hoan_thanh_numeric, so_ho_so, thoi_gian_xu_ly_tb_gio, "
            "diem_hai_long, so_loi, chi_phi_trieu, nhom_rui_ro và ghi_chu."
        )
        full_contents = [file_part, prompt]

    print(f"🚀 Gửi yêu cầu trích xuất trực tiếp tới Gemini API cho file {file_key}...")
    def make_api_call():
        return client.models.generate_content(
            model="gemini-flash-lite-latest",
            contents=full_contents,
            config=types.GenerateContentConfig(
                response_mime_type="application/json",
                temperature=0.0,
            )
        )

    response = retry_with_backoff(make_api_call, max_retries=3, initial_delay=5)
    raw_json = response.text
    data = json.loads(raw_json)
    if isinstance(data, dict):
        data = data.get("records") or data.get("rows") or data.get("data") or []
    if not isinstance(data, list):
        raise ValueError("Gemini response must be a JSON array of row objects")

    print(f"✅ Đã nhận kết quả JSON từ Gemini cho {file_key}")

    rows = []
    quy_list = []
    for item in data:
        if not isinstance(item, dict):
            continue
        quy = item.get("quy_danh_gia", item.get("ky_danh_gia", item.get("quy", "N/A")))

        # Required-field validation happens after deterministic alias mapping.
        # Keeping every dictionary here prevents aliases/unknown fields from
        # being discarded before the Extraction Envelope is created.
        if item:
            rows.append(dict(item))

            quy_raw = str(quy).upper()
            quy_match = re.search(r"(?:Q|QUÝ|QUY)\s*([1-4])\s*(?:/|-|NĂM|NAM)\s*(\d{4})", quy_raw)
            if quy_match:
                standardized_quy = f"Q{quy_match.group(1)}/{quy_match.group(2)}"
                quy_list.append(standardized_quy)
            else:
                nam_match = re.search(r"(?:NĂM|NAM)\s*(\d{4})", quy_raw)
                thang_match = re.search(r"(?:THÁNG|THANG|T)\s*([0-9]{1,2})\s*(?:/|-|NĂM|NAM)\s*(\d{4})", quy_raw)
                
                if nam_match:
                    quy_list.append(f"NĂM {nam_match.group(1)}")
                elif thang_match:
                    quy_list.append(f"T{thang_match.group(1)}/{thang_match.group(2)}")
                elif quy_raw and quy_raw not in ["N/A", "NONE", "NULL", ""]:
                    quy_list.append(quy_raw)

    quy_danh_gia_final = None
    if quy_list:
        quy_danh_gia_final = max(set(quy_list), key=quy_list.count)

    return rows, quy_danh_gia_final, set(quy_list)


def raw_record_from_parser_row(row, default_period: str) -> dict:
    """Adapt legacy tuple parsers while preserving dictionary fields from Gemini."""
    if isinstance(row, dict):
        return dict(row)
    values = tuple(row) + (None,) * max(0, len(LEGACY_ROW_FIELDS) - len(row))
    raw_record = dict(zip(LEGACY_ROW_FIELDS, values[:len(LEGACY_ROW_FIELDS)]))
    raw_record["quy_danh_gia"] = default_period
    return raw_record


def process_single_file(s3_client, file_key, source_file_id=None, upload_id=None, source_checksum=""):
    """Xử lý trích xuất dữ liệu cho 1 file từ S3."""
    ext = os.path.splitext(file_key)[1].lower()
    file_bytes = s3_client.get_object(Bucket=BUCKET_NAME, Key=file_key)["Body"].read()

    raw_rows, quy_danh_gia, ky_candidates = [], None, set()

    if ext == ".docx":
        # Thử parse nhanh trước
        fast_result = extract_table_from_docx_fast(file_bytes)
        if fast_result is not None:
            raw_rows, quy_danh_gia, ky_candidates = fast_result
        else:
            try:
                raw_rows, quy_danh_gia, ky_candidates = parse_with_gemini(file_bytes, ext, file_key)
            except Exception as exc:
                print(f"WARNING: Lỗi bóc tách qua AI cho file {file_key}: {exc}")
    elif ext in [".pdf", ".jpg", ".jpeg", ".png"]:
        try:
            raw_rows, quy_danh_gia, ky_candidates = parse_with_gemini(file_bytes, ext, file_key)
        except Exception as exc:
            print(f"WARNING: Lỗi bóc tách qua AI cho file {file_key}: {exc}")
    elif ext in [".mp4", ".mov"]:
        print(f"SKIP: File video {file_key} được lưu trữ thô thành công.")
        return file_key, [], True
    else:
        print(f"SKIP: Định dạng không hỗ trợ cho file {file_key}")
        return file_key, [], False

    if len(ky_candidates) > 1:
        print(f"⚠️ CẢNH BÁO: file '{file_key}' có thể chứa nhiều kỳ khác nhau {ky_candidates}")

    quy_danh_gia_final = quy_danh_gia or QUY_DANH_GIA_UNKNOWN

    file_extracted = []
    for row in raw_rows:
        raw_record = raw_record_from_parser_row(row, quy_danh_gia_final)
        envelope = separate_fields(raw_record, KPI_CANONICAL_FIELDS, KPI_ALIASES)
        canonical = dict(envelope.canonical_fields)
        if envelope.mapping_conflicts and any(
            conflict.canonical_field in REQUIRED_KPI_FIELDS for conflict in envelope.mapping_conflicts
        ):
            print(f"WARNING: Skipping record with required-field mapping conflict: {envelope.mapping_conflicts}")
            continue

        ma = canonical.get("ma_chi_tieu", "N/A")
        if not str(ma).strip() or str(ma).upper() == "N/A":
            continue
        noi_dung = canonical.get("noi_dung_muc_tieu", "N/A")
        dk = canonical.get("dinh_ky_thu_thap", "N/A")
        m_dk = canonical.get("muc_dang_ky", "N/A")
        m_dat = canonical.get("muc_dat", "N/A")
        kq = canonical.get("ket_qua_he_thong", "N/A")
        nguyen_nhan = canonical.get("nguyen_nhan", "")
        hanh_dong = canonical.get("hanh_dong_khac_phuc", "")
        thoi_gian_kpi = canonical.get("thoi_gian_kpi")
        ty_le_hoan_thanh = canonical.get("ty_le_hoan_thanh_numeric")
        so_ho_so = canonical.get("so_ho_so")
        thoi_gian_xu_ly = canonical.get("thoi_gian_xu_ly_tb_gio")
        diem_hai_long = canonical.get("diem_hai_long")
        so_loi = canonical.get("so_loi")
        chi_phi = canonical.get("chi_phi_trieu")
        nhom_rui_ro = canonical.get("nhom_rui_ro")
        ghi_chu = canonical.get("ghi_chu")
        ma_str = str(ma).strip().upper()
        nhom = ma_str.split("-")[0].strip() if "-" in ma_str else ma_str.split(" ")[0].strip()

        ma_clean = ma_str
        quy_clean = str(quy_danh_gia_final).strip().upper()
        dk_clean = str(dk).strip().lower()
        mdk_clean = str(m_dk).strip().lower()
        mdat_clean = str(m_dat).strip().lower()
        kq_clean = clean_status_text(kq)

        canonical.update({
            "ma_chi_tieu": ma_str,
            "nhom_don_vi": nhom,
            "quy_danh_gia": quy_danh_gia_final,
            "noi_dung_muc_tieu": str(noi_dung).strip(),
            "dinh_ky_thu_thap": str(dk).strip(),
            "muc_dang_ky": str(m_dk).strip(),
            "muc_dang_ky_numeric": parse_percent_or_number(m_dk),
            "muc_dat": str(m_dat).strip(),
            "muc_dat_numeric": parse_percent_or_number(m_dat),
            "ket_qua_he_thong": kq_clean,
        })
        envelope.canonical_fields = canonical

        checksum = generate_checksum(
            f"{file_key}_{ma_clean}_{quy_clean}_{dk_clean}_{mdk_clean}_{mdat_clean}_{kq_clean}"
        )

        extracted_record = {
            "source_file_id": source_file_id,
            "upload_id": upload_id,
            "source_checksum_sha256": source_checksum,
            "dataset_type": "KPI",
            "file_nguon": os.path.basename(file_key),
            "ma_chi_tieu": ma_str,
            "nhom_don_vi": nhom,
            "quy_danh_gia": quy_danh_gia_final,
            "noi_dung_muc_tieu": str(noi_dung).strip(),
            "dinh_ky_thu_thap": str(dk).strip(),
            "muc_dang_ky": str(m_dk).strip(),
            "muc_dang_ky_numeric": parse_percent_or_number(m_dk),
            "muc_dat": str(m_dat).strip(),
            "muc_dat_numeric": parse_percent_or_number(m_dat),
            "ket_qua_he_thong": kq_clean,
            "nguyen_nhan": str(nguyen_nhan).strip(),
            "hanh_dong_khac_phuc": str(hanh_dong).strip(),
            "thoi_gian_kpi": str(thoi_gian_kpi).strip() if thoi_gian_kpi else None,
            "ty_le_hoan_thanh_numeric": parse_percent_or_number(ty_le_hoan_thanh),
            "so_ho_so": parse_percent_or_number(so_ho_so),
            "thoi_gian_xu_ly_tb_gio": parse_percent_or_number(thoi_gian_xu_ly),
            "diem_hai_long": parse_percent_or_number(diem_hai_long),
            "so_loi": parse_percent_or_number(so_loi),
            "chi_phi_trieu": parse_percent_or_number(chi_phi),
            "nhom_rui_ro": str(nhom_rui_ro).strip() if nhom_rui_ro else None,
            "ghi_chu": str(ghi_chu).strip() if ghi_chu else None,
            "minh_chung_type": ext.replace(".", "").lower(),
            "minh_chung_path": file_key,
            "checksum_sha256": checksum,
        }
        extracted_record.update(envelope.storage_columns())
        file_extracted.append(extracted_record)

    is_success = bool(raw_rows)
    return file_key, file_extracted, is_success


def main():
    parser = argparse.ArgumentParser(description="Bronze Ingestion")
    parser.add_argument("--run_id", type=str, help="Airflow DAG Run ID", default="")
    parser.add_argument("--object_key", type=str, default="")
    parser.add_argument("--source_file_id", type=int, default=None)
    parser.add_argument("--upload_id", type=int, default=None)
    parser.add_argument("--source_checksum", type=str, default="")
    args = parser.parse_args()
    
    sys.stdout.reconfigure(encoding="utf-8")
    s3_client = get_s3_client()
    extracted_data = []
    if args.object_key:
        s3_client.head_object(Bucket=BUCKET_NAME, Key=args.object_key)
        file_keys = [args.object_key]
    else:
        response = s3_client.list_objects_v2(Bucket=BUCKET_NAME, Prefix=SOURCE_PREFIX)
        file_keys = [obj["Key"] for obj in response.get("Contents", []) if not obj["Key"].endswith("/")]

    if not file_keys:
        print("Không có file hợp lệ trong staging.")
        sys.exit(0)

    successful_keys = []
    failed_keys = []

    # Xử lý song song nếu có nhiều file (tối đa 4 workers để tránh quá tải)
    max_workers = min(4, len(file_keys))
    print(f"⚡ Bắt đầu Ingestion cho {len(file_keys)} file(s) với {max_workers} worker(s)...")

    start_time = time.time()
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_key = {
            executor.submit(
                process_single_file, s3_client, key,
                args.source_file_id, args.upload_id, args.source_checksum,
            ): key
            for key in file_keys
        }
        for future in as_completed(future_to_key):
            key = future_to_key[future]
            try:
                f_key, f_data, success = future.result()
                if success or f_data:
                    successful_keys.append(f_key)
                    extracted_data.extend(f_data)
                else:
                    failed_keys.append(f_key)
            except Exception as e:
                print(f"❌ Lỗi khi xử lý file {key}: {e}")
                failed_keys.append(key)

    elapsed = round(time.time() - start_time, 2)
    print(f"⏱️ Thời gian trích xuất Bronze: {elapsed}s")

    if extracted_data:
        # Lưu dữ liệu thô vừa parse được vào DB để Frontend hiển thị
        save_parsed_data(args.run_id, extracted_data)
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
        partition = f"source_file_id={args.source_file_id}" if args.source_file_id else "legacy"
        output_key = f"bronze/{partition}/data_extracted_{timestamp}.parquet"

        df = pd.DataFrame(extracted_data)
        parquet_buffer = io.BytesIO()
        df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
        s3_client.put_object(Bucket=BUCKET_NAME, Key=output_key, Body=parquet_buffer.getvalue())
        print(f"✅ Đã tạo Parquet: {output_key} ({len(extracted_data)} dòng)")

        # Tạo file JSON theo định dạng camelCase chuẩn
        json_payload = [
            {
                "ma": row.get("ma_chi_tieu", ""),
                "noiDungMucTieu": row.get("noi_dung_muc_tieu", ""),
                "dinhKyThuThap": row.get("dinh_ky_thu_thap", ""),
                "mucDangKy": row.get("muc_dang_ky", ""),
                "mucDat": row.get("muc_dat", "") if row.get("muc_dat") not in ["", "N/A", None] else "Chưa có dữ liệu",
                "ketQua": row.get("ket_qua_he_thong", "") if row.get("ket_qua_he_thong") not in ["", "N/A", None] else "Chưa có dữ liệu",
                "nguyenNhan": row.get("nguyen_nhan", "") if row.get("nguyen_nhan") not in ["", "N/A", None] else "Chưa có dữ liệu",
                "hanhDongKeHoachKhacPhuc": row.get("hanh_dong_khac_phuc", "") if row.get("hanh_dong_khac_phuc") not in ["", "N/A", None] else "Chưa có dữ liệu"
            }
            for row in extracted_data
        ]

        output_json_key = f"bronze/{partition}/data_extracted_{timestamp}.json"
        json_bytes = json.dumps(json_payload, ensure_ascii=False, indent=2).encode("utf-8")
        s3_client.put_object(
            Bucket=BUCKET_NAME,
            Key=output_json_key,
            Body=json_bytes,
            ContentType="application/json; charset=utf-8"
        )
        print(f"✅ Đã tạo JSON (camelCase): {output_json_key}")
    else:
        print("❌ Không có dữ liệu hợp lệ nào được trích xuất để ghi Parquet.")

    if successful_keys:
        for key in successful_keys:
            archive_key = key.replace(SOURCE_PREFIX, ARCHIVE_PREFIX, 1)
            s3_client.copy_object(
                Bucket=BUCKET_NAME,
                CopySource=f"{BUCKET_NAME}/{key}",
                Key=archive_key,
            )
            s3_client.delete_object(Bucket=BUCKET_NAME, Key=key)

        print(f"✨ HOÀN THÀNH INGEST! Đã dọn dẹp {len(successful_keys)} file(s) thành công khỏi staging.")

    if failed_keys:
        print(f"⚠️ CẢNH BÁO: {len(failed_keys)} file(s) trong staging không trích xuất được dữ liệu: {failed_keys}")
        print("Các file lỗi được giữ nguyên ở staging/ để kiểm tra và xử lý.")

    if not extracted_data and failed_keys:
        err_msg = "AI OCR: File không đúng định dạng KPI hoặc chất lượng ảnh quá kém, không trích xuất được dữ liệu."
        print(f"❌ ERROR: {err_msg}")
        update_pipeline_error(args.run_id, err_msg)
        sys.exit(1)


if __name__ == "__main__":
    main()
