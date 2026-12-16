"""Compare weighted WGND lookups for mixed-code names on the cached works sample."""

import argparse
from collections import Counter, defaultdict
import json
import math
import os
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from .ethnea_pilot import classify_position, load_lookup, name_key, undotted_initial
from .full_wgnd import _fingerprint, _sha256
from .lib import _ASSOCIATIONS, classify_name, decode_authors, given_name_query, load_wgnd_lookup, normalize_name
from .merge_openalex_authors import _author_id, _compatible_name, _doi_key
from .openalex_byline_pilot import _sample, _write_json


_METHODS = ("genni", "sexmac", "ssngender")
_VARIANTS = ("affiliation_country", "us_reference")
_CONSENSUS = "cross_country_consensus"
_REFERENCE_COUNTRY = "US"
_MINIMUM_OBSERVATIONS = 20
_MINIMUM_SHARE = 0.95


def affiliation_countries(row, work, authors):
    stored = row["openalex_authors"] or []
    observed = (work.get("authorships") or []) if work else []
    count = len(authors)
    if (not work or _doi_key(work.get("doi")) != _doi_key(row["doi"])
            or len(stored) != count or len(observed) != count):
        return [()] * count
    stored_ids = [p["author_id"] for p in stored]
    observed_ids = [_author_id((p.get("author") or {}).get("id")) for p in observed]
    stored_count, observed_count = Counter(stored_ids), Counter(observed_ids)
    countries = []
    for author, profile, candidate, authorship in zip(authors, stored, observed_ids, observed, strict=True):
        prior = profile["author_id"]
        if (candidate and candidate == prior and stored_count[prior] == observed_count[candidate] == 1
                and isinstance(author, dict) and _compatible_name(author, profile) is not None):
            codes = {code for code in (authorship.get("countries") or [])
                     if isinstance(code, str) and len(code) == 2 and code.isascii() and code.isalpha() and code.isupper()}
            countries.append(tuple(sorted(codes)))
        else:
            countries.append(())
    return countries


def _load_counts(path, keys, *, all_country_names=()):
    groups = defaultdict(Counter)
    with pq.ParquetFile(path) as file:
        for batch in file.iter_batches(columns=["name", "code", "gender", "src", "nobs"]):
            for name, country, code, source, nobs in zip(*(c.to_pylist() for c in batch.columns), strict=True):
                if not name or not country or source != f"{country}_gov":
                    continue
                key = (normalize_name(name), country)
                if key in keys or key[0] in all_country_names:
                    if code not in ("F", "M", "?") or nobs is None or not math.isfinite(nobs) or nobs < 0:
                        raise ValueError("A selected WGND government record has an invalid code or count.")
                    groups[key][code] += nobs
    return groups


def weighted_label(counts, minimum_observations, minimum_share):
    if not counts:
        return None, "no_government_name_record"
    total = counts.total()
    if total < minimum_observations:
        return None, "insufficient_observations"
    for code, association in _ASSOCIATIONS.items():
        if counts[code] / total >= minimum_share:
            return association, "added"
    return None, "below_minimum_share"


def consensus_label(country_counts, minimum_observations, minimum_share, minimum_countries):
    eligible = {country: counts for country, counts in country_counts.items()
                if counts.total() >= minimum_observations}
    if len(eligible) < minimum_countries:
        return None, "insufficient_countries", None
    for code, association in _ASSOCIATIONS.items():
        weakest = min(counts[code] / counts.total() for counts in eligible.values())
        if weakest >= minimum_share:
            evidence = {"supporting_countries": sorted(eligible), "weakest_share": weakest}
            return association, "added", evidence
    return None, "no_consensus", None


def _compare(counts, a, b):
    counts["positions"] += 1
    if a is not None and b is not None:
        counts["both_resolved"] += 1
        counts["same_label"] += a == b


def _summary(counts):
    both = counts["both_resolved"]
    return {"positions": counts["positions"], "both_resolved": both,
            "same_label": counts["same_label"], "agreement": counts["same_label"] / both if both else None}


def run(sample_dir, wgnd, authority, output, minimum_observations, minimum_share, *, minimum_countries=None):
    if os.path.lexists(output):
        raise FileExistsError(output)
    before = {path: _fingerprint(path) for path in (wgnd, authority)}
    sample, sample_sha = _sample(sample_dir)
    report_path = sample_dir / "results.json"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if report["sample_sha256"] != sample_sha or len(report["works"]) != len(sample):
        raise ValueError("The cached work audit differs from the sampled papers.")
    baseline_lookup = load_wgnd_lookup(wgnd)
    baseline = Counter()
    targets, wanted = [], set()
    for row, item in zip(sample, report["works"], strict=True):
        path = sample_dir / item["file"]
        if _sha256(path) != item["sha256"]:
            raise ValueError("A cached OpenAlex work differs from its audit checksum.")
        raw = json.loads(path.read_text(encoding="utf-8"))
        if raw["doi"] != row["doi"]:
            raise ValueError("A cached OpenAlex lookup does not match its sampled paper.")
        _, authors = decode_authors(row["authors"])
        countries = affiliation_countries(row, raw["work"], authors)
        for author, codes in zip(authors, countries, strict=True):
            query = given_name_query(author)
            match = classify_name(query, baseline_lookup)
            baseline[match.status] += 1
            if match.status != "ambiguous":
                continue
            name = query.candidates[0 if match.method == "exact" else 1]
            country = codes[0] if len(codes) == 1 else None
            key, status = name_key(author)
            targets.append((name, codes, key, status, query, row["field_id"]))
            wanted.add((name, _REFERENCE_COUNTRY))
            if country:
                wanted.add((name, country))
    del baseline_lookup
    consensus_names = {target[0] for target in targets} if minimum_countries is not None else set()
    government = _load_counts(wgnd, wanted, all_country_names=consensus_names)
    consensus = {}
    if minimum_countries is not None:
        by_name = defaultdict(dict)
        for (name, country), counts in government.items():
            by_name[name][country] = counts
        consensus = {name: consensus_label(by_name[name], minimum_observations, minimum_share, minimum_countries)
                     for name in consensus_names}

    full_keys = {name for _, _, key, _, _, _ in targets if key is not None
                 for name in (key, undotted_initial(key)) if name is not None}
    given_keys = {name for _, _, _, _, query, _ in targets for name in query.candidates}
    with pq.ParquetFile(authority) as table:
        full_lookup, given_lookup, _ = load_lookup(table, full_keys, given_candidates=given_keys)

    variants = (*_VARIANTS, _CONSENSUS) if minimum_countries is not None else _VARIANTS
    outcomes = {variant: Counter() for variant in variants}
    labels = {variant: Counter() for variant in variants}
    by_affiliation = defaultdict(Counter)
    by_field = defaultdict(Counter)
    pairs = {variant: {method: Counter() for method in _METHODS} for variant in variants}
    variant_overlap, known_country_overlap = Counter(), Counter()
    consensus_overlap = {variant: Counter() for variant in _VARIANTS}
    consensus_hits = Counter()
    for name, codes, key, status, query, field in targets:
        a_country = codes[0] if len(codes) == 1 else None
        context = a_country or ("multiple_countries" if codes else "no_aligned_country")
        counts = by_affiliation[context]
        counts["mixed_code_positions"] += 1
        by_field[str(field)]["mixed_code_positions"] += 1
        results = {"us_reference": weighted_label(government.get((name, _REFERENCE_COUNTRY)),
                                                  minimum_observations, minimum_share)}
        results["affiliation_country"] = (weighted_label(government.get((name, a_country)),
                                                         minimum_observations, minimum_share)
                                          if a_country else (None, "no_single_aligned_country"))
        if minimum_countries is not None:
            label, outcome, _ = consensus[name]
            results[_CONSENSUS] = label, outcome
            if label is not None:
                consensus_hits[name] += 1
            for variant in _VARIANTS:
                _compare(consensus_overlap[variant], label, results[variant][0])
        picked = {variant: label for variant, (label, _) in results.items() if label is not None}
        for variant, (_, outcome) in results.items():
            outcomes[variant][outcome] += 1
        _compare(variant_overlap, picked.get("affiliation_country"), picked.get("us_reference"))
        if a_country:
            _compare(known_country_overlap, picked.get("affiliation_country"), picked.get("us_reference"))
        if not picked:
            continue
        comparators = classify_position(key, status, query, full_lookup, given_lookup)
        for variant, label in picked.items():
            labels[variant][label] += 1
            counts[variant] += 1
            by_field[str(field)][variant] += 1
            for method in _METHODS:
                _compare(pairs[variant][method], label, comparators[method]["association"])
    source_sha = {"sample": sample_sha, "cached_works_audit": _sha256(report_path),
                  "wgnd": _sha256(wgnd), "authority": _sha256(authority)}
    if any(_fingerprint(path) != initial for path, initial in before.items()):
        raise ValueError("A lookup source changed while running the pilot.")
    total = baseline.total()
    if not total:
        raise ValueError("The cached sample has no observed author positions.")
    coverage = {variant: {"added": labels[variant].total(), "added_labels": dict(labels[variant]),
                          "all_resolved": baseline["classified"] + labels[variant].total(),
                          "coverage": (baseline["classified"] + labels[variant].total()) / total}
                for variant in variants}
    added_either = sum(labels[v].total() for v in _VARIANTS) - variant_overlap["both_resolved"]
    audit = {"sample_dois": len(sample), "author_positions": total, "baseline_status_counts": dict(baseline),
             "single_affiliation_country_for_ambiguous_name": sum(counts["mixed_code_positions"]
                 for country, counts in by_affiliation.items() if len(country) == 2),
             "minimum_observations": minimum_observations, "minimum_share": minimum_share,
             "country_free_reference": "US_gov", "coverage": coverage, "variant_outcomes": outcomes,
             "added_by_either_variant": added_either,
             "agreement_on_added_positions": {variant: {method: _summary(c) for method, c in methods.items()}
                                              for variant, methods in pairs.items()},
             "agreement_between_variants": _summary(variant_overlap),
             "agreement_between_variants_where_country_known": _summary(known_country_overlap),
             "added_by_affiliation_country": dict(by_affiliation), "added_by_field_id": dict(by_field),
             "sha256": source_sha,
             "python_version": sys.version.split()[0], "pyarrow_version": pa.__version__}
    if minimum_countries is not None:
        audit["consensus"] = {
            "minimum_countries": minimum_countries,
            "agreement_with_weighted_variants": {
                variant: {**_summary(counts), "consensus_only": consensus_hits.total() - counts["both_resolved"],
                          "other_only": labels[variant].total() - counts["both_resolved"]}
                for variant, counts in consensus_overlap.items()},
            "evidence_by_name": {name: {**consensus[name][2], "label": consensus[name][0], "positions_added": count}
                                 for name, count in consensus_hits.items()},
        }
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _write_json(output, audit)
    return audit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", type=Path, default=Path("output/openalex_work_name_pilot"))
    parser.add_argument("--wgnd", type=Path, default=Path("data/wgnd.parquet"))
    parser.add_argument("--authority", type=Path, default=Path("data/genni_ethnea.parquet"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--minimum-observations", type=int, default=_MINIMUM_OBSERVATIONS)
    parser.add_argument("--minimum-share", type=float, default=_MINIMUM_SHARE)
    parser.add_argument("--minimum-countries", type=int, help="Include consensus across this many or more countries")
    args = parser.parse_args()
    if args.minimum_observations < 1 or not 0.5 < args.minimum_share <= 1:
        parser.error("Require a positive minimum count and a name share greater than 0.5 and at most 1.")
    if args.minimum_countries is not None and args.minimum_countries < 2:
        parser.error("Cross-country consensus requires at least two countries.")
    try:
        report = run(args.sample, args.wgnd, args.authority, args.output,
                     args.minimum_observations, args.minimum_share, minimum_countries=args.minimum_countries)
    except (OSError, ValueError, RuntimeError) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps({key: report[key] for key in ("author_positions", "baseline_status_counts", "coverage",
                                                 "agreement_on_added_positions")}, sort_keys=True))


if __name__ == "__main__":
    main()
