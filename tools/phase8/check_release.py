"""Validate reference evidence and scan the shareable project for credential indicators."""

import argparse
import json
import re
import subprocess
from hashlib import sha256
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

from backend.app.core.storage import read_bounded, workspace_path
from backend.app.schemas.migration import DatabricksJob
from backend.app.services.target_expressions import SECRET_PATTERN
from benchmark.registry import ROOT, check_fixtures
from benchmark.run import fingerprints
from benchmark.summarize import MAX_EVIDENCE_BYTES, summarize

SCAN_SUFFIXES = {".py", ".ts", ".tsx", ".css", ".json", ".csv", ".toml", ".ini", ".md", ".sh", ".ps1", ".txt", ".mmd"}
CREDENTIAL_INDICATOR = re.compile(
    r"\bdapi[a-f0-9]{16,}\b|\b(?:AKIA|ASIA)[A-Z0-9]{16}\b|"
    r"\bgh[pousr]_[A-Za-z0-9]{20,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}\b|"
    r"\bxox[baprs]-[A-Za-z0-9-]{12,}\b|\bsk-(?:proj-)?[A-Za-z0-9_-]{20,}\b|"
    r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b|"
    r"-----BEGIN (?:[A-Z ]+ )?PRIVATE KEY-----|"
    r"^\s*(?:DATABRICKS_TOKEN|AWS_SECRET_ACCESS_KEY|OPENAI_API_KEY|GOOGLE_API_KEY)=[^\s#]+",
    re.MULTILINE,
)


def package_checks(out):
    migrations, comparisons, summary = summarize(out)
    expected = {}
    stable_cases = {}
    stable_migrations = {}
    for record in [*migrations, *comparisons]:
        if record.get("artifact"):
            key = record["artifact"]
            path = workspace_path(out, f"trial-{record['trial']}", *key.split("/"))
            if sha256(read_bounded(path, MAX_EVIDENCE_BYTES)).hexdigest() != record["artifact_sha256"]:
                raise ValueError(f"Artifact digest mismatch: {path}")
            prior = expected.setdefault(key, record["artifact_sha256"])
            if prior != record["artifact_sha256"]:
                raise ValueError(f"Artifact regeneration differs across trials: {key}")
    for row in comparisons:
        key = (row["pipeline"], row["method"], row["dataset"], row["fault"])
        result = (row["status"], row.get("oracle_equivalent"), row.get("oracle_source_rows"), row.get("oracle_target_rows"))
        if stable_cases.setdefault(key, result) != result:
            raise ValueError(f"Comparison evidence changed across trials: {key}")
    for row in migrations:
        key = (row["pipeline"], row["method"])
        result = (row["available"], row["operation_emitted"], row["dependency_preserved"])
        if stable_migrations.setdefault(key, result) != result:
            raise ValueError(f"Migration coverage changed across trials: {key}")

    archives = sorted(out.glob("trial-*/packages/**/*.zip"))
    expected_count = sum(bool(row.get("artifact")) for row in [*migrations, *comparisons])
    if len(archives) != expected_count:
        raise ValueError("Physical archive count differs from the raw evidence.")
    members = 0
    for path in archives:
        checked = workspace_path(out, *path.relative_to(out).parts)
        if checked.stat().st_size > MAX_EVIDENCE_BYTES:
            raise ValueError(f"Oversized ZIP: {path}")
        with ZipFile(checked) as archive:
            names = archive.namelist()
            if sum(item.file_size for item in archive.infolist()) > MAX_EVIDENCE_BYTES:
                raise ValueError(f"Oversized ZIP members: {path}")
            if archive.testzip() is not None or len(set(names)) != len(names):
                raise ValueError(f"Bad ZIP: {path}")
            config = DatabricksJob.model_validate_json(archive.read("job.json"))
            required_scripts = {"tasks/" + PurePosixPath(task.spark_python_task.python_file).name for task in config.tasks}
            if set(names) - {"job.json", "summary.json"} != required_scripts:
                raise ValueError(f"Unexpected archive member: {path}")
            for name in names:
                text = archive.read(name).decode("utf-8")
                if SECRET_PATTERN.search(text) or CREDENTIAL_INDICATOR.search(text):
                    raise ValueError(f"Credential-like content in {path}:{name}")
                if name.endswith(".py"):
                    compile(text, name, "exec")
            members += len(names)
    saved_summary = json.loads(read_bounded(workspace_path(out, "summary.json"), MAX_EVIDENCE_BYTES))
    if saved_summary != summary or summary["execution_failures"]:
        raise ValueError("Published summary is inconsistent with the successful raw trials.")
    return {"archives_checked": len(archives), "archive_members_checked": members, "stable_case_keys": len(stable_cases)}


def source_checks():
    # Exclude ignored local configuration, databases, caches, and credentials.
    listed = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT,
    ).decode("utf-8").split("\0")
    scanned = 0
    findings = []
    for name in sorted(set(listed) - {""}):
        path = workspace_path(ROOT, *name.split("/"))
        if not path.is_file() or (path.suffix not in SCAN_SUFFIXES and name != ".env.example"):
            continue
        scanned += 1
        for line, value in enumerate(read_bounded(path, MAX_EVIDENCE_BYTES).decode("utf-8").splitlines(), 1):
            if CREDENTIAL_INDICATOR.search(value):
                findings.append(f"{name}:{line}")
    if findings:
        raise ValueError("Credential indicators require review at " + ", ".join(findings))
    return {"text_files_scanned": scanned, "credential_pattern_findings": len(findings)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    args = parser.parse_args()
    root = args.run.resolve(strict=True)
    environment = json.loads(read_bounded(workspace_path(root, "environment.json"), MAX_EVIDENCE_BYTES))
    if environment["fixture_sha256"] != check_fixtures() or environment["source_sha256"] != fingerprints():
        raise ValueError("Reference evidence does not match this source tree.")
    print(json.dumps({**package_checks(root), **source_checks()}, indent=2))


if __name__ == "__main__":
    main()
