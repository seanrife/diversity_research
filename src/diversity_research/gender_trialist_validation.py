"""Evaluate the project's three given-name methods on clinical trialist and physician benchmarks."""

import argparse
import csv
import json

import sys
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from .ethnea_pilot import _given_name_results, load_lookup
from .gender_evidence import mixed_name
from .lib import classify_name, load_wgnd_lookup, name_query
from .wgnd_ambiguity_pilot import _load_counts, consensus_label


def hemonc_frequencies(path):
    # Each evaluated API repeats the same cohort. Use one copy of the frequencies.
    frequencies = {}
    with path.open(newline="", encoding="utf-8") as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            if row["method"] == "genderize_no_country" and row["delimiter"] == "method_not_comparing_delim":
                name = row["first_name"]
                if name in frequencies:
                    raise ValueError("Duplicate given name in selected cohort")
                frequencies[name] = int(row["man_count"]), int(row["woman_count"])
    if sum(sum(counts) for counts in frequencies.values()) != 32968:
        raise ValueError("Trialist count differs from published denominator")
    return frequencies


def physician_frequencies(path):
    frame = pd.read_stata(path, columns=["fname", "real_gender"])
    if len(frame) != 6131 or frame.isna().any().any() or set(frame.real_gender) != {"male", "female"}:
        raise ValueError("Unexpected physician reference data.")
    counts = frame.groupby(["fname", "real_gender"], observed=True).size().unstack(fill_value=0)
    return {name: (int(row.male), int(row.female)) for name, row in counts.iterrows()}


def run(path, paired_report=None, *, physicians=False):
    frequencies = physician_frequencies(path) if physicians else hemonc_frequencies(path)
    queries = {name: name_query(name) for name in frequencies}
    keys = {candidate for query in queries.values() for candidate in query.candidates}
    lookup = load_wgnd_lookup(Path("data/wgnd.parquet"), keys)
    with pq.ParquetFile("data/genni_ethnea.parquet") as source:
        _, given_lookup, _ = load_lookup(source, set(), given_candidates=keys)
    matches = {name: classify_name(query, lookup) for name, query in queries.items()}
    mixed = {name: mixed_name(queries[name], match.status, match.method) for name, match in matches.items()}
    counts = _load_counts(Path("data/wgnd.parquet"), set(), all_country_names=set(mixed.values()) - {None})
    countries = defaultdict(dict)
    for (key, country), evidence in counts.items():
        countries[key][country] = evidence
    consensus = {key: consensus_label(group, 20, 0.95, 3)[0] for key, group in countries.items()}
    totals = defaultdict(Counter)
    paired = []
    for name, (men, women) in frequencies.items():
        pair = []
        others = _given_name_results(queries[name], given_lookup)
        baseline = matches[name].association
        for variant, wgnd in (("baseline", baseline), ("consensus", baseline or consensus.get(mixed[name]))):
            votes = [wgnd, others["sexmac"]["association"], others["ssngender"]["association"]]
            available = [v for v in votes if v]
            unanimous = bool(available) and len(set(available)) == 1
            total = men + women if unanimous else 0
            errors = (women if available[0] == "male" else men) if unanimous else 0
            pair.extend((total, errors))
            for minimum in (1, 2, 3):
                result = totals[variant, minimum]
                result["total"] += men + women
                if len(available) >= minimum and len(set(available)) == 1:
                    result["covered"] += men + women
                    result["errors"] += women if available[0] == "male" else men
        paired.append(pair)
    if paired_report:
        data = np.array(paired)
        before, before_errors, after, after_errors = data.T
        gained = (before == 0) & (after > 0)
        lost = (before > 0) & (after == 0)
        rng = np.random.default_rng(20261214)
        differences = []
        for _ in range(4000):
            n0, e0, n1, e1 = data[rng.integers(len(data), size=len(data))].sum(axis=0)
            differences.append(100 * (e1 / n1 - e0 / n0))
        report = {"gained_records": int(after[gained].sum()), "gained_given_names": int(gained.sum()),
                  "gained_errors": int(after_errors[gained].sum()), "lost_records": int(before[lost].sum()),
                  "lost_given_names": int(lost.sum()), "lost_errors": int(before_errors[lost].sum()),
                  "error_change_pp": 100 * (after_errors.sum()/after.sum() - before_errors.sum()/before.sum()),
                  "paired_name_bootstrap_95_percent_interval_pp": np.quantile(differences, [.025, .975]).tolist(),
                  "bootstrap_seed": 20261214, "bootstrap_draws": 4000}
        paired_report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return totals


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference_file", type=Path)
    parser.add_argument("--paired-report", type=Path)
    parser.add_argument("--swiss-physicians", action="store_true")
    args = parser.parse_args()
    writer = csv.writer(sys.stdout)
    writer.writerow(["wgnd", "minimum_unanimous_votes", "reference_records", "covered", "reference_mismatches"])
    for (variant, minimum), counts in run(args.reference_file, args.paired_report, physicians=args.swiss_physicians).items():
        writer.writerow([variant, minimum, counts["total"], counts["covered"], counts["errors"]])
