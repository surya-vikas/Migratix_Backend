"""Run the live Phase 11 demonstration through the built dashboard's local API proxy."""

import argparse
import json
import re
import sys
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPMessage
from io import BytesIO
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4
from zipfile import BadZipFile, ZipFile

PROJECT = Path(__file__).resolve().parents[2]
ORIGIN = "http://127.0.0.1:5173"
API = "/api/v1"
EXAMPLES = PROJECT / "examples" / "source_pipelines"
DATA = PROJECT / "demo" / "datasets" / "noaa"
EQUIVALENT = "equivalent_for_tested_input"
MISMATCH = "not_equivalent"


class DemoError(Exception):
    pass


@dataclass(frozen=True)
class Response:
    status_code: int
    headers: HTTPMessage
    content: bytes

    def json(self):
        return json.loads(self.content)


class LocalClient:
    def request(self, method, path, *, body=None, files=None, timeout=260):
        headers = {}
        payload = None
        if files:
            boundary = uuid4().hex.encode("ascii")
            parts = []
            for field, (filename, content) in files:
                parts.extend((
                    b"--" + boundary + b"\r\n",
                    f'Content-Disposition: form-data; name="{field}"; filename="{filename}"\r\n'.encode("ascii"),
                    b"Content-Type: application/octet-stream\r\n\r\n", content, b"\r\n",
                ))
            payload = b"".join([*parts, b"--" + boundary + b"--\r\n"])
            headers["Content-Type"] = f"multipart/form-data; boundary={boundary.decode('ascii')}"
        elif body is not None:
            payload = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        with closing(HTTPConnection("127.0.0.1", 5173, timeout=timeout)) as connection:
            connection.request(method, path, body=payload, headers=headers)
            response = connection.getresponse()
            limit = 16 * 1024 * 1024
            content = response.read(limit + 1)
            require(len(content) <= limit, f"{path} exceeded the demo download size limit.")
            return Response(response.status, response.headers, content)


def require(condition, message):
    if not condition:
        raise DemoError(message)


def request(client, method, path, **options):
    response = client.request(method, path, **options)
    if 200 <= response.status_code < 300:
        return response
    try:
        message = response.json().get("error", {}).get("message", "")
    except (ValueError, AttributeError):
        message = ""
    raise DemoError(f"{method} {path} returned HTTP {response.status_code}. {message}".strip())


def get(client, path):
    return request(client, "GET", f"{API}{path}").json()


def post(client, path, body=None, **options):
    return request(client, "POST", f"{API}{path}", body=body, **options).json()


def save(out, filename, content):
    with (out / filename).open("xb") as file:
        file.write(content)


def download(client, out, path, filename):
    result = request(client, "GET", f"{API}{path}")
    require("attachment" in result.headers.get("content-disposition", "").lower(), f"{path} did not offer an attachment.")
    save(out, filename, result.content)
    return result.content


def packages(client, out, job_id, label, mapping):
    archive_bytes = download(client, out, f"/migration-jobs/{job_id}/artifacts", f"{label}-package.zip")
    with ZipFile(BytesIO(archive_bytes)) as archive:
        require(archive.testzip() is None, f"The {label} package has a corrupt ZIP member.")
        config = json.loads(archive.read("job.json"))
        scripts = [archive.read(name).decode("utf-8") for name in archive.namelist() if name.startswith("tasks/")]
        require(any(mapping in script for script in scripts), f"The {label} package lacks the expected aggregation mapping.")
        require(get(client, f"/migration-jobs/{job_id}/configuration") == config, f"The {label} configuration differs from its archive.")
    return sorted((edge["task_key"], task["task_key"]) for task in config["tasks"] for edge in task["depends_on"])


def one_case(report, expected, fingerprints):
    require(report["status"] == expected and len(report["cases"]) == 1, f"Expected verification result {expected}.")
    case = report["cases"][0]
    require(case["dataset"] == "public", "The comparison did not use the NOAA precipitation fixture.")
    require(case["input_fingerprints"] == fingerprints, "The Spark worker used inputs different from the checked-in demo dataset.")
    require(len(case["outputs"]) == 1, "Expected one observed output.")
    output = case["outputs"][0]
    require(output["status"] == expected, "The overall result and output result disagree.")
    return output


def wait_for_rehearsal(client, run):
    require(run["status"] == "queued", "The API did not enqueue the rehearsal.")
    deadline = monotonic() + 265
    while monotonic() < deadline:
        run = request(client, "GET", f"{API}/orchestrations/{run['id']}", timeout=5).json()
        if run["status"] not in {"queued", "running"}:
            return run
        sleep(1)
    raise DemoError("The rehearsal exceeded its time limit. Check the API log and Automation page.")


def migrate_and_verify(client, out, fingerprints):
    print("1/3  Uploading, parsing, and migrating regional sales", flush=True)
    files = [
        ("dag", ("regional_sales_dag.py", (EXAMPLES / "regional_sales_dag.py").read_bytes())),
        ("scripts", ("regional_sales_transform.py", (EXAMPLES / "regional_sales_transform.py").read_bytes())),
    ]
    source = post(client, "/pipelines", files=files)
    analysis = post(client, f"/pipelines/{source['id']}/parse")
    ir = get(client, f"/pipelines/{source['id']}/ir")
    require(analysis["analysis"]["valid"] and ir["pipeline"]["id"] == "regional_sales", "The source analysis or IR is invalid.")
    save(out, "source-analysis.json", (json.dumps(analysis, indent=2) + "\n").encode("utf-8"))
    save(out, "workflow-ir.json", (json.dumps(ir, indent=2) + "\n").encode("utf-8"))

    migration = post(client, "/migration-jobs", {"pipeline_id": source["id"]})
    summary = migration["summary"]
    require(
        migration["status"] == "succeeded" and summary and summary["dependencies_preserved"]
        and summary["total_tasks"] > 0 and summary["migrated_tasks"] == summary["total_tasks"],
        "The clean migration did not generate a complete package.",
    )
    edges = packages(client, out, migration["id"], "successful", "F.sum(")
    report = post(client, "/verifications", {"migration_job_id": migration["id"], "dataset": "public"})
    output = one_case(report, EQUIVALENT, fingerprints)
    require(
        output["source_rows"] == output["target_rows"] > 0
        and output["source_schema"] == output["target_schema"]
        and output["source_only_rows"] == output["target_only_rows"] == 0,
        "The successful comparison did not provide agreement in schemas and full rows.",
    )
    download(client, out, f"/verifications/{report['id']}/report", "successful-verification.json")
    print(f"     Equivalent on the tested input. {output['source_rows']} rows on each side.", flush=True)
    return migration, report, output, edges


def rehearse_fault(client, out, fingerprints, source_edges):
    print("2/3  Generating and verifying the deliberate sum-to-max migration fault", flush=True)
    run = wait_for_rehearsal(client, post(client, "/orchestrations", {
        "exercise_fault": "aggregation", "dataset": "public", "retry_limit": 0,
    }))
    require(run["status"] == "needs_review" and len(run["attempts"]) == 1, "The faulty rehearsal did not finish for review.")
    attempt = run["attempts"][0]
    require(attempt["status"] == MISMATCH and attempt["migration_id"] and attempt["verification_id"],
            "The faulty package lacks a recorded semantic comparison failure.")
    job_id = attempt["migration_id"]
    require(get(client, f"/migration-jobs/{job_id}")["status"] == "succeeded",
            "The rehearsal must show a successful package generation followed by a failed comparison.")
    edges = packages(client, out, job_id, "faulty", "F.max(")
    require(edges == source_edges, "The faulty package changed the task dependency graph.")
    report = get(client, f"/verifications/{attempt['verification_id']}")
    output = one_case(report, MISMATCH, fingerprints)
    require(
        output["source_rows"] == output["target_rows"]
        and output["source_schema"] == output["target_schema"]
        and any(item["category"] == "row_values" for item in output["differences"])
        and output["row_samples"],
        "The deliberate fault must appear as a row-value mismatch with matching row counts and schemas.",
    )
    download(client, out, f"/verifications/{report['id']}/report", "faulty-verification.json")
    download(client, out, f"/orchestrations/{run['id']}/report", "fault-orchestration.json")
    print(f"     Not equivalent. {output['source_only_rows']} source-only and {output['target_only_rows']} target-only rows.", flush=True)
    return run, job_id, report, output


def record_run(client, out, fingerprints, successful, faulty):
    migration, passed, source, edges = successful
    run, fault_id, rejected, mismatch = faulty
    print("3/3  Downloading reports and checking live history", flush=True)
    for label, job_id, observed in (("successful", migration["id"], passed), ("faulty", fault_id, rejected)):
        report = json.loads(download(client, out, f"/migration-jobs/{job_id}/report/download", f"{label}-migration-report.json"))
        require(report["verification"]["id"] == observed["id"], f"The {label} report does not link to its observed comparison.")
    history = {item["id"]: item for item in get(client, "/migration-jobs")["items"]}
    require(
        history[migration["id"]]["verification_status"] == EQUIVALENT and history[fault_id]["verification_status"] == MISMATCH,
        "Migration history did not expose both verified outcomes.",
    )
    summary = {
        "application_version": get(client, "/status")["version"],
        "spark_version": passed["spark_version"],
        "dataset": "NOAA GHCN-Daily precipitation, 1–10 January 2024, 3 stations",
        "input_sha256": fingerprints,
        "migration_ids": {"successful": migration["id"], "faulty": fault_id},
        "verification_ids": {"successful": passed["id"], "faulty": rejected["id"]},
        "outcomes": {"successful": passed["status"], "faulty": rejected["status"], "orchestration": run["status"]},
        "preserved_dependencies": len(edges),
        "matching_output_rows": source["source_rows"],
        "faulty_comparison": {
            "source_rows": mismatch["source_rows"], "target_rows": mismatch["target_rows"],
            "source_only_rows": mismatch["source_only_rows"], "target_only_rows": mismatch["target_only_rows"],
            "samples": mismatch["row_samples"],
        },
        "live_dashboard_links": {
            "history": f"{ORIGIN}/#/history",
            "successful_report": f"{ORIGIN}/#/reports?migration={migration['id']}",
            "faulty_report": f"{ORIGIN}/#/reports?migration={fault_id}",
        },
    }
    save(out, "summary.json", (json.dumps(summary, indent=2) + "\n").encode("utf-8"))
    for name, url in summary["live_dashboard_links"].items():
        print(f"     {name}: {url}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="New directory for captured evidence.")
    args = parser.parse_args()
    try:
        require(not args.out.exists(), "Choose a new output directory to preserve prior evidence.")
        fingerprints = {
            name: sha256((DATA / name).read_text(encoding="utf-8").encode("utf-8")).hexdigest()
            for name in ("orders.csv", "regions.json")
        }
        client = LocalClient()
        page = request(client, "GET", "/").content.decode("utf-8")
        asset = re.search(r'src="(/assets/[^"]+\.js)"', page)
        require("Pipeline Workspace" in page and asset, "The production dashboard is unavailable. Start the Vite preview.")
        bundle = request(client, "GET", asset.group(1))
        require("javascript" in bundle.headers.get("content-type", ""), "The dashboard JavaScript did not load.")
        require(request(client, "GET", "/health").json() == {"status": "ok", "database": "ready"},
                "The local API health check failed.")
        overview = get(client, "/overview")
        require(overview["total_pipelines"] == overview["total_migration_jobs"] == 0
                and not get(client, "/verifications") and not get(client, "/orchestrations"),
                "The API is using an existing workspace. Restart it with a new demo data directory.")
        args.out.mkdir(parents=True, exist_ok=False)
        successful = migrate_and_verify(client, args.out, fingerprints)
        faulty = rehearse_fault(client, args.out, fingerprints, successful[-1])
        record_run(client, args.out, fingerprints, successful, faulty)
    except (DemoError, HTTPException, OSError, ValueError, KeyError, TypeError, BadZipFile) as exc:
        print(f"Demo stopped: {exc}", file=sys.stderr)
        return 1
    print(f"Evidence saved in {args.out.resolve()}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
