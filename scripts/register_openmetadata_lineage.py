"""Register table-level lineage for the student course results API flow."""

import argparse
import json
import os
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dashboard-fqn", required=True,
                        help="Exact fully qualified name from the imported Superset dashboard")
    parser.add_argument("--url", default="http://127.0.0.1:8585",
                        help="OpenMetadata base URL, without /api")
    args = parser.parse_args()
    token = os.environ.get("OPENMETADATA_JWT_TOKEN", "").strip()
    if not token:
        parser.error("Set OPENMETADATA_JWT_TOKEN to an OpenMetadata bot token")
    url = urlsplit(args.url)
    if url.scheme not in ("http", "https") or not url.hostname or url.username or url.query or url.fragment or url.path.rstrip("/"):
        parser.error("--url must be an OpenMetadata base URL")
    if url.scheme == "http" and url.hostname not in ("127.0.0.1", "localhost", "::1"):
        parser.error("Use HTTPS or a loopback SSH tunnel when sending the bot token")
    if not args.dashboard_fqn.startswith("lakehouse-superset."):
        parser.error("--dashboard-fqn must belong to lakehouse-superset")

    def request(method, path, payload=None):
        body = json.dumps(payload).encode() if payload is not None else None
        req = Request(f"{args.url.rstrip('/')}/api/v1/{path}", data=body, method=method,
                      headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        try:
            with urlopen(req, timeout=20) as response:
                result = response.read()
                return json.loads(result) if result else None
        except HTTPError as exc:
            hint = " See OpenMetadata logs and check bot permissions."
            if exc.code == 404 and "/name/" in path:
                hint = " Import the missing asset before registering lineage."
            raise RuntimeError(f"{method} {path}: HTTP {exc.code}.{hint}") from None

    def lookup(resource, fqn, entity_type):
        entity = request("GET", f"{resource}/name/{quote(fqn, safe='')}")
        return {"id": entity["id"], "type": entity_type}

    # Confirm connector assets exist before creating any metadata.
    silver = lookup("tables", "lakehouse-trino.lakehouse.silver.student_course_results", "table")
    gold = lookup("tables", "lakehouse-trino.lakehouse.gold.student_course_results", "table")
    dashboard = lookup("dashboards", args.dashboard_fqn, "dashboard")

    request("PUT", "services/apiServices", {"name": "lakehouse-api", "serviceType": "Rest"})
    request("PUT", "apiCollections", {"name": "education", "service": "lakehouse-api"})
    endpoint = request("PUT", "apiEndpoints", {
        "name": "student-course-results",
        "apiCollection": "lakehouse-api.education",
        "endpointURL": "http://172.16.20.144:8091/student-course-results",
        "requestMethod": "GET",
        "description": "Student course results API source for the Lakehouse pipeline.",
    })
    request("PUT", "services/storageServices", {"name": "lakehouse-ozone", "serviceType": "S3"})
    prefix = "bronze/api/education/student_course_results/"
    bronze = request("PUT", "containers", {
        "name": "student_course_results_bronze",
        "service": "lakehouse-ozone",
        "prefix": prefix,
        "fullPath": f"s3://{os.environ.get('S3_BUCKET_NAME', 'university-lakehouse')}/{prefix}",
        "fileFormats": ["parquet"],
        "description": "Logical Bronze asset representing the Parquet batches stored in Ozone.",
    })

    nodes = [{"id": endpoint["id"], "type": "apiEndpoint"},
             {"id": bronze["id"], "type": "container"}, silver, gold, dashboard]
    for source, target in zip(nodes, nodes[1:]):
        request("PUT", "lineage", {"edge": {"fromEntity": source, "toEntity": target}})
    print("Registered 4 lineage edges for education.student_course_results")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, URLError, KeyError, ValueError) as exc:
        sys.exit(f"OpenMetadata lineage registration failed: {exc}")
