"""Run a bounded, offline pilot with Ethnicolr's Wikipedia/Wikidata models."""

import argparse
import hashlib
import json
import math
import os
import sys
import time
import unicodedata
from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from importlib.metadata import distribution, version
from pathlib import Path
from threading import Lock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .lib import decode_authors, name_query, sample_citation_row_groups, write_private_parquet


_ETHNICOLR_VERSION = "2.1.0"
_MODEL_SOURCE = "https://huggingface.co/gojiberries/ethnicolr"
_MODEL_REVISION = "0b89b64ea7b8ace75917ab3681e0358e08ed6a5c"
_FULL_NAME = "wikipedia-full-name"
_SURNAME = "wikipedia-surname"
_WEIGHTS = {
    _FULL_NAME: ("wiki_name", "cf643ee2e3d52d81902fa6b754671ea7436258d4f9699a96c13cb2b498fffc96"),
    _SURNAME: ("wiki_ln", "1683e4ab5fb1b0007937f01e066419f7f2926932a1d720ce0a1c6f5315da77a9"),
}
_BATCH_SIZE = 1024
_REFERENCE_COVERAGE = 0.90
_DEVICES = ("cpu", "cuda")
_MODEL_LOCK = Lock()
_OUTPUT_SCHEMA = pa.schema([
    pa.field("doi", pa.string(), nullable=False),
    pa.field("author_index", pa.int64(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    ("top_label", pa.string()),
    ("top_score", pa.float64()),
    ("class_scores", pa.map_(pa.string(), pa.float64())),
    ("prediction_set", pa.list_(pa.string())),
])

type NameKey = tuple[str, str]


@dataclass(frozen=True)
class Estimate:
    status: str
    top_label: str | None = None
    top_score: float | None = None
    class_scores: list[tuple[str, float]] | None = None
    prediction_set: list[str] | None = None


def _name_key(author: object, model: str) -> tuple[NameKey | None, str]:
    if not isinstance(author, dict):
        return None, "invalid_author"

    parts = {}
    for column in (("given", "family") if model == _FULL_NAME else ("family",)):
        value = author.get(column)
        if value is not None and not isinstance(value, str):
            return None, f"invalid_{column}"
        part = unicodedata.normalize("NFC", " ".join((value or "").split()))
        if not part:
            return None, f"missing_{column}"
        if column == "given" and name_query(part).unmatched_status == "leading_initial":
            return None, "leading_initial"
        parts[column] = part
    return (parts.get("given", ""), parts["family"]), "eligible"


def _sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@contextmanager
def _local_model(directory: Path, weight: Path, device: str):
    from ethnicolr.neural_name_model import NeuralNameModel

    settings = {"ETHNICOLR_MODEL_DIR": str(directory), "ETHNICOLR_DEVICE": device}
    with _MODEL_LOCK:
        # Ethnicolr 2.1.0 keys its in-process cache by weight path alone.
        cache = NeuralNameModel._model_cache
        key = str(weight)
        cached = cache.get(key)
        if cached is not None and cached["device"].type != device:
            cache.pop(key)

        previous = {key: os.environ.get(key) for key in settings}
        os.environ.update(settings)
        try:
            yield
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value


def _score(
    keys: list[NameKey], model: str, model_dir: Path, *, device: str = "cpu",
) -> tuple[dict[NameKey, Estimate], dict]:
    package = distribution("ethnicolr")
    if package.version != _ETHNICOLR_VERSION:
        raise ValueError(f"This pilot uses ethnicolr {_ETHNICOLR_VERSION}; install the locked environment.")
    stem, expected_hash = _WEIGHTS[model]
    model_dir = model_dir.resolve()
    weight = model_dir / "wiki/lstm" / f"{stem}_lstm_pt.pt"
    weight_url = f"{_MODEL_SOURCE}/resolve/{_MODEL_REVISION}/wiki/lstm/{weight.name}"
    if not weight.is_file():
        raise FileNotFoundError(f"Missing local model weight {weight}. Download it from {weight_url}.")
    weight_hash = _sha256(weight)
    if weight_hash != expected_hash:
        raise ValueError(f"SHA-256 differs from the pinned Wikipedia weight for {weight}.")

    artifacts = [Path(package.locate_file(f"ethnicolr/models/wiki/lstm/{stem}_{part}_pt.json"))
                 for part in ("labels", "vocab", "stats")]
    labels = json.loads(artifacts[0].read_text(encoding="utf-8"))["labels"]
    stats = json.loads(artifacts[2].read_text(encoding="utf-8"))
    audit = {
        "model": model,
        "ethnicolr_version": package.version,
        "model_source": weight_url,
        "artifact_commit": _MODEL_REVISION,
        "artifact_license": "MIT",
        "artifact_sha256": {weight.name: weight_hash, **{path.name: _sha256(path) for path in artifacts}},
        "class_labels": labels,
        "reference_population": stats["calibration_weighting"],
        "prediction_set_reference_coverage": _REFERENCE_COVERAGE,
        "device": device,
        "torch_version": version("torch"),
        "batch_size": _BATCH_SIZE,
    }
    if device == "cuda":
        from torch import cuda, version as torch_version

        if not cuda.is_available():
            raise ValueError("CUDA was requested, but PyTorch cannot access a CUDA device.")
        audit["gpu_name"] = cuda.get_device_name()
        audit["cuda_build_version"] = torch_version.cuda

    estimates = {}
    if not keys:
        return estimates, audit

    from ethnicolr import estimate_wikipedia_full_name, estimate_wikipedia_surname
    from torch import get_num_threads

    audit["torch_cpu_threads"] = get_num_threads()
    with _local_model(model_dir, weight, device):
        for start in range(0, len(keys), _BATCH_SIZE):
            batch = keys[start:start + _BATCH_SIZE]
            names = pd.DataFrame(batch, columns=["given", "family"])
            names["pilot_row_id"] = range(start, start + len(batch))
            if model == _FULL_NAME:
                predicted = estimate_wikipedia_full_name(names, "family", "given",
                                                         conformal_coverage=_REFERENCE_COVERAGE)
            else:
                predicted = estimate_wikipedia_surname(names, "family", conformal_coverage=_REFERENCE_COVERAGE)
            if (not predicted["pilot_row_id"].equals(names["pilot_row_id"])
                    or not predicted["model_id"].eq(model).all()):
                raise RuntimeError("Ethnicolr returned a different model or changed the input rows.")
            audit["model_revision"] = predicted["model_revision"].iat[0]
            audit["calibration_status"] = predicted["calibration_status"].iat[0]
            for key, row in zip(batch, predicted.to_dict("records"), strict=True):
                if not row["scored"]:
                    estimates[key] = Estimate(row["abstention_reason"] or "abstained")
                    continue
                scores = {label: float(row[label]) for label in labels}
                top_label, prediction_set = row["predicted_label"], row["race_set"]
                if (top_label not in scores or top_label not in prediction_set
                        or any(label not in labels for label in prediction_set)
                        or any(not 0 <= score <= 1 for score in scores.values())
                        or scores[top_label] != max(scores.values())
                        or not math.isclose(sum(scores.values()), 1.0, abs_tol=1e-5)):
                    raise RuntimeError("Ethnicolr returned invalid class scores or a prediction set.")
                estimates[key] = Estimate("scored", top_label, scores[top_label],
                                          list(scores.items()), list(prediction_set))
    return estimates, audit


def run_pilot(citations_path: Path, model_dir: Path, group_count: int, rows_per_group: int,
              seed: int, model: str = _FULL_NAME, *, device: str = "cpu") -> tuple[pa.Table, dict]:
    if model not in _WEIGHTS:
        raise ValueError(f"Unknown Wikipedia model: {model}")
    if device not in _DEVICES:
        raise ValueError(f"Unknown inference device: {device}")
    started = time.perf_counter()
    queries = []
    groups = []
    seen_dois = set()
    payload_counts = Counter()
    zero_citations = 0
    with pq.ParquetFile(citations_path) as citations:
        file_rows = citations.metadata.num_rows
        file_groups = citations.num_row_groups
        columns = ["doi", "authors", "total"]
        has_field = "field" in citations.schema_arrow.names
        if has_field:
            columns.append("field")
        for group, papers in sample_citation_row_groups(citations, group_count, rows_per_group, seed, columns):
            groups.append(group)
            for paper in papers.to_pylist():
                doi = paper["doi"]
                doi_key = (doi or "").strip().lower()
                if not doi_key or doi_key in seen_dois:
                    raise ValueError("Sampled paper rows must have unique, nonblank DOIs.")
                seen_dois.add(doi_key)
                zero_citations += paper["total"] == 0
                payload_status, authors = decode_authors(paper["authors"])
                payload_counts[payload_status] += 1
                for index, author in enumerate(authors):
                    key, status = _name_key(author, model)
                    queries.append((doi, index, paper.get("field"), key, status))

    keys = list(dict.fromkeys(key for _, _, _, key, _ in queries if key is not None))
    scoring_started = time.perf_counter()
    estimates, audit = _score(keys, model, model_dir, device=device)
    scoring_seconds = time.perf_counter() - scoring_started
    rows = []
    status_counts = Counter()
    field_counts: dict[str | None, Counter] = {}
    multiple_candidates = 0
    for doi, index, field, key, status in queries:
        estimate = estimates[key] if key is not None else Estimate(status)
        rows.append({"doi": doi, "author_index": index, **asdict(estimate)})
        status_counts[estimate.status] += 1
        multiple = len(estimate.prediction_set or []) > 1
        multiple_candidates += multiple
        if has_field:
            counts = field_counts.setdefault(field, Counter())
            counts["author_positions"] += 1
            counts["scored"] += estimate.status == "scored"
            counts["multi_label_prediction_sets"] += multiple

    results = pa.Table.from_pylist(rows, schema=_OUTPUT_SCHEMA)
    audit.update({
        "citations_file": citations_path.name,
        "citations_size_bytes": citations_path.stat().st_size,
        "citation_rows_in_file": file_rows,
        "citation_row_groups_in_file": file_groups,
        "python_version": sys.version.split()[0],
        "pandas_version": pd.__version__,
        "pyarrow_version": pa.__version__,
        "unicode_version": unicodedata.unidata_version,
        "seed": seed,
        "requested_row_groups": group_count,
        "rows_per_group": rows_per_group,
        "sampled_row_groups": groups,
        "sampled_citation_rows": len(seen_dois),
        "sampled_rows_with_zero_total": zero_citations,
        "author_payload_counts": dict(payload_counts),
        "author_positions": len(queries),
        "output_rows": len(results),
        "unique_candidate_names": len(keys),
        "status_counts": dict(status_counts),
        "multi_label_prediction_sets": multiple_candidates,
        "coverage_by_field": [{"field": field, **counts} for field, counts in field_counts.items()],
        "scoring_seconds": round(scoring_seconds, 3),
        "pilot_seconds": round(time.perf_counter() - started, 3),
    })
    return results, audit


def write_results(path: Path, results: pa.Table, audit: dict) -> None:
    results = results.replace_schema_metadata({"ethnicolr_pilot_audit": json.dumps(audit, sort_keys=True)})
    write_private_parquet(path, results)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--model-dir", type=Path, default=Path("data/ethnicolr"))
    parser.add_argument("--model", choices=_WEIGHTS, default=_FULL_NAME)
    parser.add_argument("--device", choices=_DEVICES, default="cpu", help="Device used for model inference")
    parser.add_argument("--row-groups", type=int, default=8)
    parser.add_argument("--rows-per-group", type=int, default=256)
    parser.add_argument("--seed", type=int, default=20261206)
    parser.add_argument("--output", type=Path, help="Optional path for private author-position results")
    args = parser.parse_args()
    if args.output is not None and os.path.lexists(args.output):
        parser.error(f"Output already exists: {args.output}")
    try:
        results, audit = run_pilot(args.citations, args.model_dir, args.row_groups, args.rows_per_group,
                                   args.seed, args.model, device=args.device)
        if args.output is not None:
            write_results(args.output, results, audit)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
