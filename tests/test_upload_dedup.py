from io import BytesIO
import hashlib
import sys
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from services.file_identity import duplicate_action, hash_stream


def test_hash_upload_uses_content_and_rewinds_stream():
    payload = b"same filename, content identity matters"
    stream = BytesIO(payload)
    checksum, size = hash_stream(stream)
    assert checksum == hashlib.sha256(payload).hexdigest()
    assert size == len(payload)
    assert stream.tell() == 0
    assert stream.read() == payload


def test_duplicate_action_keeps_normal_deduplication():
    assert duplicate_action("success") == "already_processed"
    assert duplicate_action("running") == "already_processing"


def test_duplicate_action_allows_explicit_test_rerun():
    assert duplicate_action("success", force_reprocess=True) == "reprocess"
    assert duplicate_action("running", force_reprocess=True) == "reprocess"
