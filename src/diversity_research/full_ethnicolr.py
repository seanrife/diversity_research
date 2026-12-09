"""Score all author positions with a local Ethnicolr Wikipedia/Wikidata model."""

import argparse
import json
import os
import sys
import time
import unicodedata
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from .ethnicolr_pilot import _DEVICES, _FULL_NAME, _OUTPUT_SCHEMA, _WEIGHTS, _name_key, _score
from .full_wgnd import _fingerprint, _sha256, verify_dois
from .lib import decode_authors


_PARTITIONS = 256
_PAPER_BATCH_SIZE = 4096
_AUTHOR_BATCH_SIZE = 32_768
_KEY_SCHEMA = pa.schema([
    ("doi", pa.string()),
    ("author_index", pa.int64()),
    ("given", pa.string()),
    ("family", pa.string()),
])
_PARTITIONED_SCHEMA = _KEY_SCHEMA.append(pa.field("bucket", pa.uint16()))


def _eligible_batches(source: pq.ParquetFile, model: str, writer: pq.ParquetWriter,
                      counts: Counter, payloads: Counter, statuses: Counter):
    keys = []
    unresolved = []
    batches = source.iter_batches(batch_size=_PAPER_BATCH_SIZE, columns=["doi", "authors", "total"])
    for batch_index, papers in enumerate(batches, start=1):
        counts["citation_rows"] += papers.num_rows
        counts["zero_total_rows"] += pc.sum(pc.equal(papers["total"], 0)).as_py() or 0
        for doi, raw in zip(papers["doi"].to_pylist(), papers["authors"].to_pylist(), strict=True):
            payload_status, authors = decode_authors(raw)
            payloads[payload_status] += 1
            counts["author_positions"] += len(authors)
            for index, author in enumerate(authors):
                key, status = _name_key(author, model)
                if key is None:
                    statuses[status] += 1
                    unresolved.append({"doi": doi, "author_index": index, "status": status})
                    if len(unresolved) == _AUTHOR_BATCH_SIZE:
                        writer.write_batch(pa.RecordBatch.from_pylist(unresolved, schema=_OUTPUT_SCHEMA))
                        unresolved.clear()
                else:
                    counts["eligible_positions"] += 1
                    keys.append({"doi": doi, "author_index": index, "given": key[0], "family": key[1]})
                    if len(keys) == _AUTHOR_BATCH_SIZE:
                        yield pa.RecordBatch.from_pylist(keys, schema=_KEY_SCHEMA)
                        keys.clear()
        if batch_index % 1024 == 0:
            print(f"Prepared {counts['citation_rows']:,} papers and {counts['author_positions']:,} author positions.",
                  file=sys.stderr, flush=True)
    if keys:
        yield pa.RecordBatch.from_pylist(keys, schema=_KEY_SCHEMA)
    if unresolved:
        writer.write_batch(pa.RecordBatch.from_pylist(unresolved, schema=_OUTPUT_SCHEMA))


def _with_buckets(batches):
    for batch in batches:
        names = batch.select(["given", "family"]).to_pandas()
        buckets = pd.util.hash_pandas_object(names, index=False, categorize=False).to_numpy() % _PARTITIONS
        yield batch.append_column("bucket", pa.array(buckets, type=pa.uint16()))


def _keys(batch: pa.RecordBatch):
    return zip(batch["given"].to_pylist(), batch["family"].to_pylist(), strict=True)


def _write_bucket(bucket: ds.Dataset, part: Path, model: str, model_dir: Path, device: str,
                  counts: Counter, statuses: Counter) -> dict:
    # Read only the names on the first pass. Every copy of a name hashes to this same bucket.
    unique = set()
    for batch in bucket.to_batches(columns=["given", "family"], batch_size=_AUTHOR_BATCH_SIZE):
        unique.update(_keys(batch))
    estimates, model_audit = _score(sorted(unique), model, model_dir, device=device)
    if len(estimates) != len(unique):
        raise RuntimeError("Ethnicolr returned a different number of names than the bucket contained.")
    counts["unique_candidate_names"] += len(unique)
    score_type = _OUTPUT_SCHEMA.field("class_scores").type
    set_type = _OUTPUT_SCHEMA.field("prediction_set").type
    with pq.ParquetWriter(part, _OUTPUT_SCHEMA, compression="zstd", compression_level=1) as writer:
        for batch in bucket.to_batches(batch_size=_AUTHOR_BATCH_SIZE):
            results = [estimates[key] for key in _keys(batch)]
            row_statuses = [estimate.status for estimate in results]
            statuses.update(row_statuses)
            counts["eligible_written"] += len(results)
            counts["multi_label_prediction_sets"] += sum(len(estimate.prediction_set or []) > 1 for estimate in results)
            writer.write_batch(pa.RecordBatch.from_arrays([
                batch["doi"], batch["author_index"], pa.array(row_statuses, type=pa.string()),
                pa.array([estimate.top_label for estimate in results], type=pa.string()),
                pa.array([estimate.top_score for estimate in results], type=pa.float64()),
                pa.array([estimate.class_scores for estimate in results], type=score_type),
                pa.array([estimate.prediction_set for estimate in results], type=set_type),
            ], schema=_OUTPUT_SCHEMA))
    return model_audit


def run_full(citations: Path, model_dir: Path, output: Path, model: str = _FULL_NAME,
             *, device: str = "cpu") -> dict:
    if model not in _WEIGHTS:
        raise ValueError(f"Unknown Wikipedia model: {model}")
    if device not in _DEVICES:
        raise ValueError(f"Unknown inference device: {device}")
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    started = time.perf_counter()
    source_identity = _fingerprint(citations)
    _, model_audit = _score([], model, model_dir, device=device)
    counts, payloads, statuses = Counter(), Counter(), Counter()
    output.parent.mkdir(parents=True, exist_ok=True, mode=0o700)

    with TemporaryDirectory(dir=output.parent, prefix=".ethnicolr-") as directory:
        scratch = Path(directory)
        keys_dir = scratch / "keys"
        staging = scratch / "dataset"
        staging.mkdir(mode=0o700)

        print("Partitioning names and verifying citation input.", file=sys.stderr, flush=True)
        with ThreadPoolExecutor(max_workers=2) as checks, pq.ParquetFile(citations) as source:
            doi_check = checks.submit(verify_dois, citations, scratch)
            checksum = checks.submit(_sha256, citations)
            expected_rows, source_groups = source.metadata.num_rows, source.num_row_groups
            with pq.ParquetWriter(staging / "part-unresolved.parquet", _OUTPUT_SCHEMA,
                                  compression="zstd", compression_level=1) as writer:
                eligible = _eligible_batches(source, model, writer, counts, payloads, statuses)
                ds.write_dataset(_with_buckets(eligible), keys_dir, schema=_PARTITIONED_SCHEMA,
                                 format="parquet", partitioning=["bucket"], max_open_files=_PARTITIONS,
                                 min_rows_per_group=8192, max_rows_per_group=_AUTHOR_BATCH_SIZE)
            unique_dois, citations_sha256 = doi_check.result(), checksum.result()

        if counts["citation_rows"] != expected_rows or unique_dois != expected_rows:
            raise RuntimeError("Citation row count or DOI uniqueness differs from source metadata.")
        if _fingerprint(citations) != source_identity:
            raise RuntimeError("The citation file changed while preparing model inputs.")

        paths = sorted(keys_dir.glob("*/part-*.parquet"), key=lambda path: int(path.parent.name))
        bucket_paths = list(dict.fromkeys(path.parent for path in paths))
        print(f"Scoring {counts['eligible_positions']:,} eligible author positions in {len(bucket_paths):,} buckets.",
              file=sys.stderr, flush=True)
        scoring_started = time.perf_counter()
        for index, path in enumerate(bucket_paths, start=1):
            bucket = ds.dataset(path, format="parquet", schema=_KEY_SCHEMA)
            part = staging / f"part-{int(path.name):04d}.parquet"
            bucket_audit = _write_bucket(bucket, part, model, model_dir, device, counts, statuses)
            if any(bucket_audit.get(key) != value for key, value in model_audit.items()):
                raise RuntimeError("Model provenance differed across name buckets.")
            model_audit = bucket_audit
            print(f"Processed {index:,}/{len(bucket_paths):,} buckets and "
                  f"{counts['unique_candidate_names']:,} distinct inputs.", file=sys.stderr, flush=True)
        scoring_seconds = time.perf_counter() - scoring_started

        parts = sorted(staging.glob("part-*.parquet"))
        output_rows = 0
        for part in parts:
            part.chmod(0o600)
            with pq.ParquetFile(part) as file:
                if not file.schema_arrow.equals(_OUTPUT_SCHEMA):
                    raise RuntimeError(f"Unexpected schema for output part {part.name}.")
                output_rows += file.metadata.num_rows
        if (counts["eligible_positions"] != counts["eligible_written"]
                or counts["author_positions"] != output_rows or statuses.total() != output_rows
                or payloads.total() != expected_rows):
            raise RuntimeError("Ethnicolr output and source totals do not reconcile.")

        audit = {
            **model_audit,
            "citations_file": citations.name,
            "citations_sha256": citations_sha256,
            "citation_rows": expected_rows,
            "unique_dois": unique_dois,
            "source_row_groups": source_groups,
            "zero_total_rows": counts["zero_total_rows"],
            "author_payload_counts": dict(payloads),
            "author_positions": counts["author_positions"],
            "eligible_positions": counts["eligible_positions"],
            "output_rows": output_rows,
            "status_counts": dict(statuses),
            "unique_candidate_names": counts["unique_candidate_names"],
            "multi_label_prediction_sets": counts["multi_label_prediction_sets"],
            "partitions": _PARTITIONS,
            "python_version": sys.version.split()[0],
            "pandas_version": pd.__version__,
            "pyarrow_version": pa.__version__,
            "unicode_version": unicodedata.unidata_version,
            "scoring_and_writing_seconds": round(scoring_seconds, 3),
            "runtime_seconds": round(time.perf_counter() - started, 3),
        }
        audit_path = staging / "_audit.json"
        audit_path.write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        audit_path.chmod(0o600)
        if os.path.lexists(output):
            raise FileExistsError(f"Output already exists: {output}")
        staging.rename(output)
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("data/citations.parquet"))
    parser.add_argument("--model-dir", type=Path, default=Path("data/ethnicolr"))
    parser.add_argument("--model", choices=_WEIGHTS, default=_FULL_NAME)
    parser.add_argument("--device", choices=_DEVICES, default="cpu")
    parser.add_argument("--output", type=Path, required=True, help="New directory for private author-position results")
    args = parser.parse_args()
    try:
        audit = run_full(args.citations, args.model_dir, args.output, args.model, device=args.device)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(audit, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
