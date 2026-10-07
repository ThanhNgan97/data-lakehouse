"""Safe discovery and download for direct HTTP(S) file sources."""

from __future__ import annotations

import ipaddress
import mimetypes
import os
import socket
from dataclasses import dataclass
from tempfile import SpooledTemporaryFile
from urllib.parse import unquote, urlparse
from urllib.parse import urljoin

import requests

from services.ingestion_limits import MAX_FILE_BYTES, MAX_FILE_MB


SUPPORTED_EXTENSIONS = {".pdf", ".docx", ".csv", ".xlsx", ".json"}


class SourceUrlError(ValueError):
    pass


@dataclass(frozen=True)
class FileCandidate:
    name: str
    source_url: str
    path: str
    size: int | None
    mime_type: str | None
    provider: str = "http"
    supported: bool = True
    reason: str | None = None

    def to_dict(self) -> dict:
        return self.__dict__.copy()


def _validate_public_http_url(url: str) -> str:
    parsed = urlparse(url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password:
        raise SourceUrlError("Chỉ hỗ trợ URL HTTP/HTTPS công khai.")
    try:
        addresses = {item[4][0] for item in socket.getaddrinfo(parsed.hostname, parsed.port or 443)}
    except socket.gaierror as exc:
        raise SourceUrlError("Không thể phân giải tên miền nguồn.") from exc
    for address in addresses:
        ip = ipaddress.ip_address(address)
        if not ip.is_global:
            raise SourceUrlError("URL trỏ tới địa chỉ nội bộ hoặc không công khai.")
    return parsed.geturl()


def _filename(url: str, content_disposition: str | None = None) -> str:
    if content_disposition and "filename=" in content_disposition.lower():
        value = content_disposition.split("filename=", 1)[1].split(";", 1)[0].strip(' "')
        if value:
            return os.path.basename(unquote(value))
    return os.path.basename(unquote(urlparse(url).path)) or "download.bin"


def _request(method: str, url: str, **kwargs):
    """Follow a small number of redirects, validating every destination first."""
    current = _validate_public_http_url(url)
    for _ in range(6):
        response = requests.request(method, current, allow_redirects=False, **kwargs)
        if response.is_redirect or response.is_permanent_redirect:
            location = response.headers.get("location")
            response.close()
            if not location:
                raise SourceUrlError("Nguồn trả về redirect không hợp lệ.")
            current = _validate_public_http_url(urljoin(current, location))
            continue
        return response
    raise SourceUrlError("URL chuyển hướng quá nhiều lần.")


def discover_direct_file(url: str) -> FileCandidate:
    safe_url = _validate_public_http_url(url)
    try:
        response = _request("HEAD", safe_url, timeout=10)
        if response.status_code >= 400 or response.status_code in {405, 501}:
            response.close()
            response = _request("GET", safe_url, stream=True, timeout=15)
        response.raise_for_status()
    except requests.RequestException as exc:
        raise SourceUrlError(f"Không thể truy cập URL: {exc}") from exc
    name = _filename(response.url, response.headers.get("content-disposition"))
    content_type = response.headers.get("content-type", "").split(";", 1)[0] or None
    size_value = response.headers.get("content-length")
    size = int(size_value) if size_value and size_value.isdigit() else None
    extension = os.path.splitext(name)[1].lower()
    supported = extension in SUPPORTED_EXTENSIONS
    if size is not None and size > MAX_FILE_BYTES:
        supported = False
        reason = f"File vượt giới hạn {MAX_FILE_MB} MB"
    else:
        reason = None if supported else "Định dạng không được hỗ trợ"
    response.close()
    return FileCandidate(name, safe_url, urlparse(safe_url).path, size, content_type, supported=supported, reason=reason)


def download_direct_file(candidate: FileCandidate):
    if not candidate.supported:
        raise SourceUrlError(candidate.reason or "File không được hỗ trợ.")
    try:
        response = _request("GET", candidate.source_url, stream=True, timeout=(10, 60))
        response.raise_for_status()
        stream = SpooledTemporaryFile(max_size=8 * 1024 * 1024)
        total = 0
        for chunk in response.iter_content(1024 * 1024):
            if not chunk:
                continue
            total += len(chunk)
            if total > MAX_FILE_BYTES:
                stream.close()
                raise SourceUrlError(f"File vượt giới hạn {MAX_FILE_MB} MB")
            stream.write(chunk)
        stream.seek(0)
        mime_type = response.headers.get("content-type", "").split(";", 1)[0]
        return stream, (mime_type or candidate.mime_type or mimetypes.guess_type(candidate.name)[0])
    except requests.RequestException as exc:
        raise SourceUrlError(f"Tải file thất bại: {exc}") from exc
