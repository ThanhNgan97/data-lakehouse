"""Content identity helpers shared by upload workflows."""

import hashlib


def hash_stream(stream, chunk_size: int = 1024 * 1024) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    while chunk := stream.read(chunk_size):
        digest.update(chunk)
        size += len(chunk)
    stream.seek(0)
    return digest.hexdigest(), size


def duplicate_action(status: str | None, force_reprocess: bool = False) -> str:
    """Decide whether a matching payload is reused or sent through a new run."""
    if force_reprocess:
        return "reprocess"
    if status == "success":
        return "already_processed"
    if status in {"pending", "uploaded", "running"}:
        return "already_processing"
    return "reprocess"
