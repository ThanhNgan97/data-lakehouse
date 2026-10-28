"""Validate Universal inputs before staging scans, profiling or API requests."""
from collections.abc import Mapping
from urllib.parse import urlsplit


API_INPUT = "registered_api"
FILE_INPUT = "file"


def validate_input(conf):
    """Return a credential-free routing envelope. Never infer API from a file."""
    if not isinstance(conf, Mapping):
        raise ValueError("Universal input configuration must be an object")
    kind = conf.get("input_type", FILE_INPUT)
    if kind not in (API_INPUT, FILE_INPUT):
        raise ValueError("Unsupported Universal input_type")
    api_fields = ("dataset_id", "source_api_url", "source_api_key")
    file_fields = ("input_path", "context_id", "airbyte_job_id", "source_name")
    if kind == FILE_INPUT:
        if any(conf.get(key) not in (None, "") for key in api_fields):
            raise ValueError("API fields require input_type=registered_api")
        if conf.get("gold_mode", "auto") not in ("auto", "silver_only"):
            raise ValueError("Unsupported file gold_mode")
        return {"input_type": FILE_INPUT}
    if "gold_mode" in conf:
        raise ValueError("Registered API Gold cannot be disabled or overridden")
    if any(conf.get(key) not in (None, "") for key in file_fields):
        raise ValueError("API and file inputs cannot be mixed")
    dataset = conf.get("dataset_id")
    url = conf.get("source_api_url")
    token = conf.get("source_api_key", "")
    if not isinstance(dataset, str) or not dataset.strip() or dataset != dataset.strip():
        raise ValueError("Registered API requires a dataset_id")
    # Use the same Registry and readiness requirement as the existing API DAG.
    from api_dataset_registry import get_dataset_config
    config = get_dataset_config(dataset)
    if not config.orchestration_ready:
        raise ValueError("Dataset has no supported API orchestration contract")
    if not isinstance(url, str) or not url or url != url.strip():
        raise ValueError("Registered API requires a source_api_url")
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        raise ValueError("Invalid API source URL") from None
    if (parsed.scheme not in ("http", "https") or not parsed.hostname
            or parsed.username is not None or parsed.password is not None
            or parsed.fragment or any(c.isspace() for c in url)
            or (port is not None and not 1 <= port <= 65535)):
        raise ValueError("Invalid API source URL")
    if not isinstance(token, str) or "\r" in token or "\n" in token:
        raise ValueError("Invalid API credential format")
    # URL and credential remain in the restricted DagRun config, not XCom.
    return {"input_type": API_INPUT, "dataset_id": dataset}
