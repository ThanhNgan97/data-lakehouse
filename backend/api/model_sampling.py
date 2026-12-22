"""Bounded, read-only sampling of saved API sources for the model builder."""

import ipaddress
import json
import os
import re
import socket
import ssl
import time
from threading import Lock
from urllib.parse import parse_qsl, urlencode, urlsplit

import urllib3
from fastapi import HTTPException

from lakehouse.api_models import extract_records
from lakehouse.spark.pagination import CursorPagination, OffsetLimitPagination, PageLimitPagination

PAGE_SIZE = 10
IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,95}")
MAX_BYTES = 512 * 1024
STRATEGIES = {"cursor": CursorPagination, "page": PageLimitPagination, "offset": OffsetLimitPagination}
TYPE_NAMES = {bool: "boolean", int: "integer", float: "number", str: "string", list: "array", dict: "object"}
_sample_slots = {}
_sample_lock = Lock()


def claim_sample_slot(user_id):
    now = time.monotonic()
    with _sample_lock:
        for uid, deadline in list(_sample_slots.items()):
            if deadline <= now:
                del _sample_slots[uid]
        if user_id in _sample_slots or len(_sample_slots) >= 64:
            raise HTTPException(429, "Đang giới hạn yêu cầu lấy mẫu. Vui lòng thử lại.")
        _sample_slots[user_id] = now + 15


def _public_address(host):
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        # Use an absolute DNS name so container search domains cannot change the target.
        name = host.removesuffix(".")
        if ("." not in name or name == "localhost" or name.endswith((".localhost", ".local"))
                or len(name) > 253 or any(not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                                        for label in name.split("."))):
            raise ValueError
        try:
            answers = socket.getaddrinfo(name + ".", None, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise HTTPException(502, "Không thể phân giải tên miền API nguồn.") from exc
        addresses = [ipaddress.ip_address(answer[4][0]) for answer in answers]
    else:
        addresses = [literal]

    if not addresses:
        raise ValueError
    for address in addresses:
        # is_global alone includes multicast and some special ranges on Python 3.11.
        if not address.is_global or address.is_multicast or address.is_reserved:
            raise ValueError
        if address.version == 4:
            if address in ipaddress.ip_network("192.0.0.0/24") or str(address) == "168.63.129.16":
                raise ValueError
        elif (address not in ipaddress.ip_network("2000::/3")
              or address in ipaddress.ip_network("2002::/16")
              or address in ipaddress.ip_network("2001::/23")
              or address in ipaddress.ip_network("3fff::/20")):
            raise ValueError
    return addresses[0]


def _connection(url):
    try:
        parts = urlsplit(url)
        host = parts.hostname
        if (parts.scheme not in {"http", "https"} or not host or parts.username is not None
                or parts.password is not None or parts.fragment or parts.path.startswith("//")
                or "%" in host or "\\" in parts.netloc or parts.port == 0
                or any(ord(char) < 32 or ord(char) == 127 for char in url)):
            raise ValueError
        host = host.encode("idna").decode("ascii").lower()
        default_port = 443 if parts.scheme == "https" else 80
        port = parts.port or default_port
        authority = f"[{host}]" if ":" in host else host
        if port != default_port:
            authority += f":{port}"
        origin = f"{parts.scheme}://{authority}"
        origins = json.loads(os.getenv("API_MODEL_PREVIEW_ORIGINS") or "{}")
        if not isinstance(origins, dict):
            raise ValueError
        if origin in origins:
            ip = ipaddress.ip_address(origins[origin])
        elif parts.scheme == "https":
            ip = _public_address(host)
        else:
            raise ValueError
        checked_ip = getattr(ip, "ipv4_mapped", None) or ip
        if checked_ip.is_unspecified or checked_ip.is_link_local or checked_ip.is_multicast or checked_ip.is_loopback:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise HTTPException(403, "Chỉ lấy mẫu từ API HTTPS công khai hoặc nguồn đã được cấp phép.")
    kwargs = {"port": port, "timeout": urllib3.Timeout(connect=3, read=2.0)}
    if parts.scheme == "https":
        pool = urllib3.HTTPSConnectionPool(
            str(ip), server_hostname=host, assert_hostname=host,
            ssl_context=ssl.create_default_context(), **kwargs,
        )
    else:
        pool = urllib3.HTTPConnectionPool(str(ip), **kwargs)
    return pool, parts, authority


def fetch_page(pool, parts, authority, token, paging, deadline):
    query = [(key, value) for key, value in parse_qsl(parts.query, keep_blank_values=True)
             if key not in paging]
    query.extend((key, value) for key, value in paging.items() if value is not None)
    path = parts.path or "/"
    if query:
        path += "?" + urlencode(query)
    headers = {"Host": authority, "Accept": "application/json", "Accept-Encoding": "identity"}
    if token:
        headers["Authorization"] = "Bearer " + token
    response = None
    try:
        if time.monotonic() >= deadline:
            raise TimeoutError
        response = pool.urlopen("GET", path, headers=headers, retries=False, redirect=False, preload_content=False)
        if response.status in (401, 403):
            raise HTTPException(422, f"Nguồn API từ chối xác thực (HTTP {response.status}).")
        if response.status != 200:
            raise HTTPException(502, f"Nguồn API trả HTTP {response.status}.")
        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
            raise HTTPException(422, "Nguồn API cần trả mẫu JSON không nén.")
        chunks = bytearray()
        while True:
            if time.monotonic() >= deadline:
                raise TimeoutError
            chunk = response.read1(min(16384, MAX_BYTES + 1 - len(chunks)), decode_content=False)
            if not chunk:
                break
            chunks.extend(chunk)
            if len(chunks) > MAX_BYTES:
                raise HTTPException(422, "Mẫu API vượt giới hạn dung lượng.")
        return json.loads(chunks)
    except (urllib3.exceptions.TimeoutError, TimeoutError):
        raise HTTPException(504, "Hết thời gian lấy mẫu từ API nguồn.")
    except (urllib3.exceptions.HTTPError, OSError):
        raise HTTPException(502, "Không thể kết nối API nguồn.")
    except (ValueError, RecursionError):
        raise HTTPException(422, "Nguồn API không trả JSON hợp lệ.")
    finally:
        if response is not None:
            response.close()
            response.release_conn()


def record_paths(payload):
    paths = []

    def visit(value, path, depth):
        if depth > 6 or len(paths) >= 40:
            return
        if isinstance(value, list) and all(isinstance(row, dict) for row in value):
            paths.append(path)
        elif isinstance(value, dict):
            for key, child in list(value.items())[:100]:
                if isinstance(key, str) and IDENTIFIER.fullmatch(key):
                    visit(child, path + "." + key if path else key, depth + 1)

    visit(payload, "", 0)
    return paths


def describe_sample(payloads, selected_path):
    paths = record_paths(payloads[0])
    if selected_path is None:
        if len(paths) != 1:
            return {"paths": paths, "records_path": None, "row_count": 0, "fields": [], "sample": []}
        selected_path = paths[0]
    if selected_path not in paths:
        raise HTTPException(422, "Đường dẫn cần trỏ đến mảng bản ghi JSON.")
    try:
        pages = [extract_records(payload, selected_path) for payload in payloads]
    except ValueError:
        raise HTTPException(422, "Cấu trúc bản ghi không nhất quán giữa các trang.")
    if len(pages) > 1 and pages[1] and pages[0] == pages[1]:
        raise HTTPException(422, "API trả lại cùng một trang dữ liệu.")
    rows = [row for page in pages for row in page[:PAGE_SIZE]][:20]
    fields = {}
    samples = []
    for row in rows[:20]:
        redacted = {}
        for name, value in list(row.items())[:100]:
            if not isinstance(name, str) or not IDENTIFIER.fullmatch(name):
                continue
            if name not in fields and len(fields) >= 100:
                continue
            observed = fields.setdefault(name, set())
            if value is not None:
                observed.add(TYPE_NAMES.get(type(value), "unknown"))
            redacted[name] = None if value is None else "•••"
        samples.append(redacted)
    return {
        "paths": paths, "records_path": selected_path, "row_count": len(rows), "sample": samples[:3],
        "fields": [
            {"name": name, "observed_type": next(iter(types)) if len(types) == 1 else "mixed" if types else "null-only"}
            for name, types in fields.items()
        ],
    }


def sample_source(url, token, mode, records_path, *, inspect_rows=None):
    pool, parts, authority = _connection(url)
    deadline = time.monotonic() + 9
    strategy = STRATEGIES[mode]() if mode in STRATEGIES else None
    state = strategy.initial_state() if strategy else None
    pages = []
    try:
        for _ in range(2 if strategy else 1):
            paging = strategy.request_params(state, limit=PAGE_SIZE) if strategy else {}
            payload = fetch_page(pool, parts, authority, token, paging, deadline)
            pages.append(payload)
            if not strategy:
                break
            if not isinstance(payload, dict):
                raise ValueError
            decision = strategy.advance(state, payload, limit=PAGE_SIZE)
            if decision.done:
                break
            if decision.next_state == state:
                raise ValueError
            state = decision.next_state
        result = describe_sample(pages, records_path)
        result["pages_checked"] = len(pages)
        if inspect_rows is not None:
            path = result["records_path"]
            rows = ([row for payload in pages for row in extract_records(payload, path)[:PAGE_SIZE]]
                    if path is not None else [])
            result["validation"] = inspect_rows(rows[:20])
        return result
    except ValueError:
        raise HTTPException(422, "Metadata phân trang không hợp lệ hoặc cursor bị lặp.")
    finally:
        pool.close()
