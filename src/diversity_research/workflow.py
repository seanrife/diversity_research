"""Verify the research inputs and reproduce the paper-level dataset."""

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from .full_wgnd import run_full
from .merge_ethnea import merge_ethnea
from .merge_fields import merge_fields, read_field_catalog
from .merge_wgnd import merge_citations
from .minify_diversity import MINIFICATION_RULE, minify_diversity


_INPUT_NAMES = ("citations", "wgnd", "ethnea", "fields", "field_catalog")
_WORKER_STAGES = ("full_wgnd", "merge_wgnd", "merge_ethnea")


def verify_inputs(manifest_path: Path) -> dict:
    """Verify each input's structure and byte identity."""
    inputs = tomllib.loads(manifest_path.read_text(encoding="utf-8"))["inputs"]
    if set(inputs) != set(_INPUT_NAMES):
        raise ValueError(f"Input manifest must specify {', '.join(_INPUT_NAMES)}.")

    verified = {}
    for name in _INPUT_NAMES:
        entry = inputs[name]
        path = Path(entry["path"])
        if name == "field_catalog":
            rows = len(read_field_catalog(path))
        else:
            with pq.ParquetFile(path) as file:
                schema = {field.name: str(field.type) for field in file.schema_arrow}
                rows = file.metadata.num_rows
                groups = file.num_row_groups
            if schema != entry["schema"]:
                raise ValueError(f"Parquet schema differs from the input manifest for {path}.")
            if groups != entry["row_groups"]:
                raise ValueError(f"Parquet row groups differ from the input manifest for {path}.")
        if rows != entry["rows"]:
            raise ValueError(f"Row count differs from the input manifest for {path}.")

        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if digest != entry["sha256"]:
            raise ValueError(f"SHA-256 differs from the input manifest for {path}. "
                             f"Expected {entry['sha256']}, found {digest}.")
        verified[name] = {**entry, "sha256": digest}
        print(f"Verified {path} ({rows:,} rows).", file=sys.stderr, flush=True)
    return verified


def _git_revision() -> dict | None:
    if shutil.which("git") is None:
        return None
    revision = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True)
    if revision.returncode:
        return None
    status = subprocess.run(
        ["git", "status", "--porcelain", "--", "src", "config", "Makefile", "pyproject.toml", "poetry.lock"],
        capture_output=True, text=True, check=True,
    )
    return {"commit": revision.stdout.strip(), "local_workflow_changes": bool(status.stdout)}


def run_workflow(manifest: Path, config_path: Path, output: Path) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}. Choose a new run directory.")
    config = tomllib.loads(config_path.read_text(encoding="utf-8"))
    workers = config["workers"]
    for stage in _WORKER_STAGES:
        if type(workers[stage]) is not int or workers[stage] < 1:
            raise ValueError(f"Worker count must be a positive integer for {stage}.")
    if config["minification"]["rule"] != MINIFICATION_RULE:
        raise ValueError(f"The minification rule must be {MINIFICATION_RULE}.")

    expected = config["expected"]
    verified = verify_inputs(manifest)
    if expected["citation_rows"] != verified["citations"]["rows"]:
        raise ValueError("The expected citation row count differs from the input manifest.")
    citations, wgnd, ethnea, fields, field_catalog = (Path(verified[name]["path"]) for name in _INPUT_NAMES)
    revision = _git_revision()

    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".reproduction-") as directory:
        run = Path(directory) / "run"
        run.mkdir(mode=0o700)
        (run / "wgnd").mkdir(mode=0o700)
        associations = run / "wgnd/full_by_doi"
        with_wgnd = run / "wgnd/citations_with_wgnd.parquet"
        with_ethnea = run / "citations_with_wgnd_ethnea.parquet"
        with_fields = run / "citations_with_wgnd_ethnea_fields.parquet"
        minified = run / "diversity_minified_with_fields.parquet"

        wgnd_lookup_audit = run_full(citations, wgnd, associations, workers["full_wgnd"])
        wgnd_audit = merge_citations(citations, associations, with_wgnd, workers["merge_wgnd"])
        ethnea_audit = merge_ethnea(citations, with_wgnd, ethnea, with_ethnea, workers["merge_ethnea"])
        field_audit = merge_fields(with_ethnea, fields, with_fields, field_catalog=field_catalog)

        source_hashes = {
            "citations": wgnd_lookup_audit["citations_sha256"],
            "wgnd": wgnd_lookup_audit["wgnd_sha256"],
            "ethnea": ethnea_audit["ethnea_sha256"],
            "fields": field_audit["fields_sha256"],
            "field_catalog": field_audit["field_catalog_sha256"],
        }
        if any(digest != verified[name]["sha256"] for name, digest in source_hashes.items()):
            raise RuntimeError("A stage used an input different from the verified snapshot.")
        if field_audit["citation_rows"] != expected["citation_rows"]:
            raise RuntimeError("Citation row count differs from the configured target.")
        if "field_matches" in expected and field_audit["matched_papers"] != expected["field_matches"]:
            raise RuntimeError("OpenAlex field match count differs from the configured target.")
        kept = minify_diversity(with_fields, minified)

        audit = {
            "inputs": verified,
            "configuration": config,
            "git": revision,
            "platform": platform.platform(),
            "wgnd_lookup": wgnd_lookup_audit,
            "wgnd_merge": wgnd_audit,
            "ethnea_merge": ethnea_audit,
            "field_merge": field_audit,
            "minification": {
                "input_rows": field_audit["citation_rows"],
                "retained_rows": kept,
                "excluded_rows": field_audit["citation_rows"] - kept,
            },
        }
        (run / "run_audit.json").write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        (run / "run_audit.json").chmod(0o600)
        if os.path.lexists(output):
            raise FileExistsError(f"Output already exists: {output}. Choose a new run directory.")
        run.rename(output)
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    verify = commands.add_parser("verify-inputs", help="Verify the declared Parquet and CSV snapshots")
    verify.add_argument("--inputs", type=Path, required=True)
    full = commands.add_parser("run", help="Verify the inputs and run the full workflow")
    full.add_argument("--inputs", type=Path, required=True)
    full.add_argument("--config", type=Path, required=True)
    full.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = (verify_inputs(args.inputs) if args.command == "verify-inputs"
                  else run_workflow(args.inputs, args.config, args.output))
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
