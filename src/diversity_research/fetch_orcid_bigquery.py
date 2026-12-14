"""Fetch public given and family names for an ID-only ORCID target list in BigQuery."""

import argparse
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from .full_wgnd import _sha256
from .orcid_names import valid_orcid


DEFAULT_SNAPSHOT = "ds-open-datasets.orcid.summaries_2026"


def _field_path(fields, *parts):
    path = []
    for part in parts:
        normalized = part.replace("_", "")
        field = next((item for item in fields if re.sub(r"[^a-z0-9]", "", item["name"].lower()) == normalized), None)
        if field is None or field.get("mode") == "REPEATED" or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", field["name"]):
            raise ValueError(f"The BigQuery snapshot has no supported field at {'.'.join(parts)}.")
        path.append(field["name"])
        fields = field.get("fields", [])
    return path, field


def _string_path(fields, *parts):
    path, field = _field_path(fields, *parts)
    if field["type"] == "RECORD" or field["type"] == "STRUCT":
        content = next((item for item in field["fields"] if item["name"] in ("content", "value")), None)
        if content is None:
            raise ValueError(f"Missing name text at {'.'.join(parts)}.")
        path.append(content["name"])
        field = content
    if field["type"] != "STRING" or field.get("mode") == "REPEATED":
        raise ValueError(f"Expected a string at {'.'.join(parts)}.")
    return "p." + ".".join(f"`{name}`" for name in path)


def _identifier(value, pieces):
    parts = value.split(".")
    if len(parts) != pieces or not re.fullmatch(r"[a-z][a-z0-9-]*", parts[0]) or any(
        not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", item) for item in parts[1:]
    ):
        raise ValueError(f"Invalid BigQuery identifier: {value}")
    return parts


def _query(fields, snapshot, target_table):
    _identifier(snapshot, 3)
    _identifier(target_table, 3)
    key = _string_path(fields, "orcid_identifier", "path")
    visibility = _string_path(fields, "person", "name", "visibility")
    given = _string_path(fields, "person", "name", "given_names")
    family = _string_path(fields, "person", "name", "family_name")
    return f"""WITH candidates AS (
    SELECT t.orcid, NULLIF(TRIM({given}), '') AS given, NULLIF(TRIM({family}), '') AS family
    FROM `{snapshot}` AS p
    JOIN `{target_table}` AS t ON {key} = t.orcid
    WHERE LOWER({visibility}) = 'public'
), resolved AS (
    SELECT c.orcid, ANY_VALUE(c.given) AS given, ANY_VALUE(c.family) AS family
    FROM candidates AS c
    WHERE c.given IS NOT NULL AND c.family IS NOT NULL
    GROUP BY c.orcid
    HAVING COUNT(DISTINCT TO_JSON_STRING(STRUCT(c.given AS given, c.family AS family))) = 1
)
SELECT orcid, given, family, COUNT(*) OVER () AS total_rows
FROM resolved;
"""


def _read_ids(path):
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream)
        if next(reader, None) != ["orcid"]:
            raise ValueError("The upload CSV must contain a single orcid column.")
        keys = set()
        for row in reader:
            if len(row) != 1 or valid_orcid(row[0]) != row[0] or row[0] in keys:
                raise ValueError("The upload CSV contains an invalid or repeated ORCID.")
            keys.add(row[0])
    if not keys:
        raise ValueError("The prepared list has no ORCID IDs to retrieve.")
    return keys


def _save_results(raw, output, keys):
    rows = 0
    expected = 0
    with raw.open(encoding="utf-8-sig", newline="") as source, output.open("x", encoding="utf-8", newline="") as sink:
        reader = csv.reader(source)
        header = next(reader, None)
        if header is not None and header != ["orcid", "given", "family", "total_rows"]:
            raise ValueError("Unexpected BigQuery CSV output.")
        writer = csv.writer(sink, lineterminator="\n")
        writer.writerow(["orcid", "given", "family"])
        for orcid, given, family, total in reader:
            if rows == 0:
                expected = int(total)
            if orcid not in keys or not given or not family or int(total) != expected:
                raise ValueError("BigQuery returned a repeated, unrequested, or invalid record.")
            keys.remove(orcid)
            writer.writerow([orcid, given, family])
            rows += 1
    if rows != expected:
        raise ValueError(f"The BigQuery result is incomplete. Expected {expected} rows, received {rows}.")
    return rows


def fetch(directory, output, project, dataset, snapshot, max_bytes, dry_run):
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    _identifier(f"{project}.{dataset}", 2)
    source_project, source_dataset, source_table = _identifier(snapshot, 3)
    ids = directory / "orcid_ids.csv"
    sha = _sha256(ids)
    target_audit = json.loads((directory / "target_audit.json").read_text(encoding="utf-8"))
    if sha != target_audit["orcid_ids_sha256"]:
        raise ValueError("The upload CSV checksum differs from its target audit.")
    keys = _read_ids(ids)
    cli = shutil.which("bq")
    if cli is None:
        raise FileNotFoundError("The authenticated Google Cloud bq CLI is required for retrieval.")
    prefix = [cli, "--quiet", f"--project_id={project}"]

    def metadata(ref):
        return json.loads(subprocess.check_output([*prefix, "--format=prettyjson", "show", ref], text=True, encoding="utf-8"))

    location = metadata(f"{source_project}:{source_dataset}")["location"]
    if metadata(f"{project}:{dataset}")["location"] != location:
        raise ValueError(f"The staging dataset must be in the source location {location}.")
    fields = metadata(f"{source_project}:{source_dataset}.{source_table}")["schema"]["fields"]
    stage_name = f"orcid_ids_{uuid4().hex}"
    stage = f"{project}:{dataset}.{stage_name}"
    sql = _query(fields, snapshot, f"{project}.{dataset}.{stage_name}")
    run = [*prefix, f"--location={location}"]
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".orcid-bigquery-", dir=output.parent) as temp:
        scratch = Path(temp) / "result"
        scratch.mkdir(mode=0o700)
        target_count = len(keys)
        subprocess.run([*run, "mk", "--table", "--expiration=86400", stage, "orcid:STRING"], check=True)
        try:
            subprocess.run([*run, "load", "--source_format=CSV", "--skip_leading_rows=1", stage, str(ids)], check=True)
            if _sha256(ids) != sha:
                raise RuntimeError("The upload CSV changed during the BigQuery load.")
            command = [*run, "--format=csv", "query", "--use_legacy_sql=false", f"--max_rows={target_count}"]
            if dry_run:
                subprocess.run([*command, "--dry_run", sql], check=True)
                return {"target_ids": target_count, "snapshot": snapshot, "dry_run": True}
            raw = Path(temp) / "query_result.csv"
            with raw.open("wb") as stream:
                subprocess.run([*command, f"--maximum_bytes_billed={max_bytes}", sql], stdout=stream, check=True)
        finally:
            subprocess.run([*run, "rm", "-f", "-t", stage], check=False)
        names = scratch / "orcid_names.csv"
        matched = _save_results(raw, names, keys)
        audit = {"target_ids": target_count, "matched_ids": matched, "snapshot": snapshot,
                 "snapshot_source": "https://info.orcid.org/orcid-public-data-file-on-google-big-query/",
                 "license": "CC0", "provider": "ORCID and Digital Science", "location": location,
                 "retrieved_at_utc": datetime.now(timezone.utc).isoformat(), "maximum_bytes_billed": max_bytes,
                 "orcid_ids_sha256": sha, "orcid_names_sha256": _sha256(names)}
        (scratch / "query.sql").write_text(sql, encoding="utf-8")
        (scratch / "bigquery_audit.json").write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        scratch.rename(output)
    return audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="Local ORCID target preparation directory")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--project", required=True, help="Billing and staging project ID")
    parser.add_argument("--dataset", required=True, help="Existing writable staging dataset in the snapshot's location")
    parser.add_argument("--snapshot", default=DEFAULT_SNAPSHOT)
    parser.add_argument("--max-bytes-billed", type=int, default=2**30)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.max_bytes_billed < 1:
        parser.error("--max-bytes-billed must be positive")
    try:
        audit = fetch(args.input, args.output, args.project, args.dataset, args.snapshot, args.max_bytes_billed, args.dry_run)
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, sort_keys=True))


if __name__ == "__main__":
    main()
