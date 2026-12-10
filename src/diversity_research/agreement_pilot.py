"""Compare name associations on the same sampled citation author positions."""

import argparse
import csv
import hashlib
import json
import os
import sys
from collections import Counter
from itertools import combinations
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from .lib import decode_authors, sample_citation_row_groups


_GENDER_METHODS = ("wgnd", "genni", "sexmac", "ssngender")
_ETHNICITY_METHODS = ("ethnea", "ethnicseer", "ethnicolr_full_name", "ethnicolr_surname")
_ETHNICOLR_MODELS = {"ethnicolr_full_name": "wikipedia-full-name", "ethnicolr_surname": "wikipedia-surname"}
_ETHNICOLR_PAIR = tuple(_ETHNICOLR_MODELS)
_SCOPE_COLUMNS = ("scope", "field_id", "field")
_PAIR_COLUMNS = (*_SCOPE_COLUMNS, "comparison", "method_a", "method_b")


def _read_pilot(path: Path, audit_key: str, cohort: dict, expected_keys: set, model: str | None = None) -> tuple[dict, dict]:
    table = pq.read_table(path)
    metadata = table.schema.metadata or {}
    try:
        audit = json.loads(metadata[audit_key.encode()])
    except KeyError as error:
        raise ValueError(f"Missing {audit_key} in {path}.") from error
    if any(audit.get(key) != value for key, value in cohort.items()):
        raise ValueError(f"Pilot sampling metadata differs from the citation sample in {path}.")
    if model is not None and audit.get("model") != model:
        raise ValueError(f"Expected model {model} in {path}.")
    keyed = {(row["doi"], row["author_index"]): row for row in table.to_pylist()}
    if len(keyed) != table.num_rows:
        raise ValueError(f"Duplicate (doi, author_index) keys in {path}.")
    if keyed.keys() != expected_keys:
        raise ValueError(f"Author-position keys differ from the citation sample in {path}.")
    return keyed, audit


def _read_cohort(path: Path, group_count: int, rows_per_group: int, seed: int) -> tuple[dict, dict, dict]:
    groups = []
    papers = set()
    payload_counts = Counter()
    fields = {}
    with pq.ParquetFile(path) as source:
        for group, batch in sample_citation_row_groups(
            source, group_count, rows_per_group, seed, columns=["doi", "authors", "field_id", "field"],
        ):
            groups.append(group)
            for row in batch.to_pylist():
                doi = row["doi"]
                doi_key = (doi or "").strip().lower()
                if not doi_key or doi_key in papers:
                    raise ValueError("Sampled citation rows must have unique, nonblank DOIs.")
                field = row["field_id"], row["field"]
                if (field[0] is None) != (field[1] is None):
                    raise ValueError("Sampled citation fields must have both an ID and a name or two nulls.")
                papers.add(doi_key)
                status, authors = decode_authors(row["authors"])
                payload_counts[status] += 1
                for index in range(len(authors)):
                    fields[doi, index] = field
        provenance = json.loads((source.metadata.metadata or {}).get(b"fields_merge_audit", b"{}"))
    cohort = {
        "seed": seed, "requested_row_groups": group_count, "rows_per_group": rows_per_group,
        "sampled_row_groups": groups, "sampled_citation_rows": len(papers), "author_positions": len(fields),
    }
    return fields, cohort, {"author_payload_counts": dict(payload_counts), "fields_merge_audit": provenance}


def _predictions(wgnd: dict, authority: dict, ethnicolr: dict) -> dict:
    methods = {"wgnd": wgnd, "ethnea": authority}
    methods.update({name: authority[name] for name in ("genni", "sexmac", "ssngender", "ethnicseer")})
    results = {name: (value["status"], value["association"], None) for name, value in methods.items()}
    for name, value in ethnicolr.items():
        label = value["top_label"] if value["status"] == "scored" else None
        prediction_set = value["prediction_set"] or []
        singleton = prediction_set[0] if label is not None and len(prediction_set) == 1 else None
        results[name] = value["status"], label, singleton
    return results


def _compare(rows: list[dict], method_a: str, method_b: str, comparison: str) -> tuple[dict, Counter]:
    label_index = 2 if comparison == "ethnicolr_singleton" else 1
    cells = Counter()
    for methods in rows:
        cells[methods[method_a][label_index], methods[method_b][label_index]] += 1
    cross_tab = Counter({(a, b): count for (a, b), count in cells.items() if a is not None and b is not None})
    both = cross_tab.total()
    agree = agreement = kappa = None
    if comparison != "ethnicity_native_labels":
        agree = sum(count for (a, b), count in cross_tab.items() if a == b)
        if both:
            marginals_a, marginals_b = Counter(), Counter()
            for (a, b), count in cross_tab.items():
                marginals_a[a] += count
                marginals_b[b] += count
            expected = sum(count * marginals_b[label] for label, count in marginals_a.items())
            agreement = agree / both
            if expected < both ** 2:
                kappa = (agree * both - expected) / (both ** 2 - expected)
    return {
        "author_positions": len(rows), "both_resolved": both,
        "a_only": sum(count for (a, b), count in cells.items() if a is not None and b is None),
        "b_only": sum(count for (a, b), count in cells.items() if a is None and b is not None),
        "neither": cells[None, None], "joint_coverage": both / len(rows) if rows else None,
        "same_label": agree, "agreement": agreement, "cohens_kappa": kappa,
    }, cross_tab


def _reports(by_field: dict, *, include_surname: bool) -> tuple[list[dict], list[dict], list[dict]]:
    ethnicity_methods = _ETHNICITY_METHODS if include_surname else _ETHNICITY_METHODS[:-1]
    comparisons = [(a, b, "gender") for a, b in combinations(_GENDER_METHODS, 2)]
    comparisons += [(a, b, "ethnicity_native_labels") for a, b in combinations(ethnicity_methods, 2)
                    if (a, b) != _ETHNICOLR_PAIR]
    if include_surname:
        comparisons.extend((*_ETHNICOLR_PAIR, name) for name in ("ethnicolr_top_label", "ethnicolr_singleton"))
    groups = [("all", None, None, [row for rows in by_field.values() for row in rows])]
    groups.extend(("field", field_id, field, rows) for (field_id, field), rows in sorted(
        by_field.items(), key=lambda item: (item[0][0] is None, item[0][0] or 0)))
    coverage, pairwise, cross_tabs = [], [], []
    for scope, field_id, field, rows in groups:
        group = {"scope": scope, "field_id": field_id, "field": field}
        for method in (*_GENDER_METHODS, *ethnicity_methods):
            counts = Counter(methods[method][0] for methods in rows)
            for status, count in sorted(counts.items()):
                coverage.append({**group, "method": method, "author_positions": len(rows),
                                 "status": status, "count": count})
        for a, b, comparison in comparisons:
            pair = {**group, "comparison": comparison, "method_a": a, "method_b": b}
            summary, cells = _compare(rows, a, b, comparison)
            pairwise.append({**pair, **summary})
            for (label_a, label_b), count in sorted(cells.items()):
                cross_tabs.append({**pair, "label_a": label_a, "label_b": label_b, "positions": count})
    return coverage, pairwise, cross_tabs


def _write_csv(path: Path, rows: list[dict], columns: tuple[str, ...]) -> None:
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def run_pilot(citations: Path, wgnd_path: Path, authority_path: Path, full_name: Path,
              surname: Path | None, output: Path, *, group_count: int = 8, rows_per_group: int = 256,
              seed: int = 20261206) -> dict:
    if os.path.lexists(output):
        raise FileExistsError(f"Output already exists: {output}")
    fields, cohort, provenance = _read_cohort(citations, group_count, rows_per_group, seed)
    expected_keys = set(fields)
    inputs = {
        "wgnd": (wgnd_path, "wgnd_pilot_audit", None),
        "authority": (authority_path, "ethnea_pilot_audit", None),
        "ethnicolr_full_name": (full_name, "ethnicolr_pilot_audit", _ETHNICOLR_MODELS["ethnicolr_full_name"]),
    }
    if surname is not None:
        inputs["ethnicolr_surname"] = (surname, "ethnicolr_pilot_audit", _ETHNICOLR_MODELS["ethnicolr_surname"])
    predictions, input_audits = {}, {}
    for name, (path, audit_key, model) in inputs.items():
        predictions[name], input_audit = _read_pilot(path, audit_key, cohort, expected_keys, model)
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        input_audits[name] = {"path": str(path), "sha256": digest, "pilot_audit": input_audit}

    if surname is not None:
        full_name_taxonomy, surname_taxonomy = (input_audits[name]["pilot_audit"].get("class_labels")
                                                for name in _ETHNICOLR_PAIR)
        if not full_name_taxonomy or full_name_taxonomy != surname_taxonomy:
            raise ValueError("The Ethnicolr pilots must use the same ordered class labels.")

    ethnicolr = {name: predictions[name] for name in _ETHNICOLR_MODELS if name in predictions}
    by_field = {}
    for key, field in fields.items():
        table = _predictions(predictions["wgnd"][key], predictions["authority"][key],
                             {name: rows[key] for name, rows in ethnicolr.items()})
        by_field.setdefault(field, []).append(table)
    coverage, pairwise, cross_tabs = _reports(by_field, include_surname=surname is not None)
    audit = {
        **cohort, **provenance, "citations": str(citations), "pilots": input_audits,
        "python_version": sys.version.split()[0], "pyarrow_version": pa.__version__,
    }
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".agreement-") as directory:
        staging = Path(directory) / "report"
        staging.mkdir(mode=0o700)
        _write_csv(staging / "method_coverage.csv", coverage,
                   (*_SCOPE_COLUMNS, "method", "author_positions", "status", "count"))
        _write_csv(staging / "pairwise_agreement.csv", pairwise, tuple(pairwise[0]))
        _write_csv(staging / "label_crosstabs.csv", cross_tabs, (*_PAIR_COLUMNS, "label_a", "label_b", "positions"))
        (staging / "audit.json").write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        if os.path.lexists(output):
            raise FileExistsError(f"Output already exists: {output}")
        staging.rename(output)
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("output/citations_with_wgnd_ethnea_openalex_fields.parquet"))
    parser.add_argument("--wgnd", type=Path, default=Path("output/wgnd/pilot_by_doi.parquet"))
    parser.add_argument("--authority", type=Path, default=Path("output/ethnea/author-ity_given_name_pilot_by_doi.parquet"))
    parser.add_argument("--full-name", type=Path, default=Path("output/agreement/ethnicolr-full-name.parquet"))
    parser.add_argument("--surname", type=Path, help="Optional earlier Ethnicolr surname pilot")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--row-groups", type=int, default=8)
    parser.add_argument("--rows-per-group", type=int, default=256)
    parser.add_argument("--seed", type=int, default=20261206)
    args = parser.parse_args()
    try:
        audit = run_pilot(args.citations, args.wgnd, args.authority, args.full_name, args.surname, args.output,
                          group_count=args.row_groups, rows_per_group=args.rows_per_group, seed=args.seed)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"{error}\n")
    print(f"Verified {audit['author_positions']:,} aligned author positions and wrote {args.output}.")


if __name__ == "__main__":
    main()
