"""Compare voting rules on published reference names and the matched enriched pilot."""

import argparse
import csv
import json
import hashlib
import sys
from collections import defaultdict
from itertools import combinations
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

from .ethnea_pilot import classify_position, load_lookup, name_key, undotted_initial
from .wgnd_ambiguity_pilot import _load_counts, consensus_label
from .lib import decode_authors, classify_name, given_name_query, load_wgnd_lookup

METHODS = ("wgnd", "genni", "sexmac", "ssngender")
CODES = {None: 0, "female": 1, "male": -1}


def mixed_name(query, status, method):
    if status == "ambiguous":
        return query.candidates[0 if method == "exact" else 1]
    return None


def benchmark(path):
    with path.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    queries = []
    for row in rows:
        given = " ".join(filter(None, (row["first_name"], row["middle_name"])))
        author = {"given": given, "family": row["last_name"]}
        key, status = name_key(author)
        queries.append((key, status, given_name_query(author)))
    given_keys = {candidate for _, _, query in queries for candidate in query.candidates}
    pairs = {candidate for key, _, _ in queries if key for candidate in (key, undotted_initial(key)) if candidate}
    wgnd = load_wgnd_lookup(Path("data/wgnd.parquet"), given_keys)
    with pq.ParquetFile("data/genni_ethnea.parquet") as source:
        lookup, given_lookup, _ = load_lookup(source, pairs, given_candidates=given_keys)
    votes = []
    mixed = []
    for key, status, query in queries:
        result = classify_position(key, status, query, lookup, given_lookup)
        match = classify_name(query, wgnd)
        mixed.append(mixed_name(query, match.status, match.method))
        votes.append([CODES[match.association],
                      *(CODES[result[m]["association"]] for m in METHODS[1:])])
    truth = np.array([{"f": 1, "m": -1, "u": 0}[row["gender"]] for row in rows])
    return np.array(votes), truth, mixed


def pilot(directory):
    wgnd = pq.read_table(directory / "wgnd.parquet")
    authority = pq.read_table(directory / "authority.parquet")
    keys = ["doi", "author_index"]
    if not wgnd.select(keys).equals(authority.select(keys)):
        raise ValueError("Pilot author positions differ between methods.")
    citations = pq.read_table(directory / "citations.parquet", columns=["doi", "authors"]).to_pylist()
    papers = [paper["doi"] for paper in citations]
    byline = {paper["doi"]: decode_authors(paper["authors"])[1] for paper in citations}
    paper_index = {doi: i for i, doi in enumerate(papers)}
    positions = [(r["doi"], r["author_index"]) for r in wgnd.select(keys).to_pylist()]
    if len(paper_index) != len(papers) or len(set(positions)) != len(positions):
        raise ValueError("Duplicate pilot keys.")
    owners = np.array([paper_index[doi] for doi, _ in positions])
    votes = [[CODES[w], *(CODES[a[m]["association"]] for m in METHODS[1:])]
             for w, a in zip(wgnd["association"].to_pylist(), authority.to_pylist(), strict=True)]
    mixed = [mixed_name(given_name_query(byline[doi][index]), row["status"], row["match_method"])
             for (doi, index), row in zip(positions, wgnd.select(["status", "match_method"]).to_pylist(), strict=True)]
    return np.array(votes), owners, len(papers), mixed


def paired_changes(before, after, truth, owners, papers, group_sizes=None):
    def classify(votes):
        positive = (votes == 1).any(axis=1)
        negative = (votes == -1).any(axis=1)
        return positive.astype(int) - negative.astype(int)

    results = {}
    for population, original, updated in zip(("reference", "pilot"), before, after, strict=True):
        baseline = classify(original)
        consensus = classify(updated)
        eligible = truth != 0 if population == "reference" else np.ones(len(original), dtype=bool)
        gained = eligible & (baseline == 0) & (consensus != 0)
        lost = eligible & (baseline != 0) & (consensus == 0)
        if np.any(baseline * consensus < 0):
            raise ValueError("An additional WGND vote reversed a previously unanimous label.")
        counts = {"gained": int(gained.sum()), "lost": int(lost.sum())}
        if population == "reference":
            counts.update(gained_errors=int((gained & (consensus != truth)).sum()),
                          lost_errors=int((lost & (baseline != truth)).sum()))
        else:
            sizes = np.bincount(owners, minlength=papers)
            complete_before = (sizes > 0) & (np.bincount(owners[baseline != 0], minlength=papers) == sizes)
            complete_after = (sizes > 0) & (np.bincount(owners[consensus != 0], minlength=papers) == sizes)
            counts.update(gained_complete=int((complete_after & ~complete_before).sum()),
                          lost_complete=int((complete_before & ~complete_after).sum()))
            if group_sizes is not None:
                if sum(group_sizes) != papers or min(group_sizes) < 1:
                    raise ValueError("Pilot group sizes do not reconcile.")
                gains = complete_after.astype(int) - complete_before.astype(int)
                starts = np.cumsum([0, *group_sizes[:-1]])
                net = np.add.reduceat(gains, starts)
                rng = np.random.default_rng(20261214)
                groups = rng.integers(len(net), size=(20000, len(net)))
                estimates = 100 * net[groups].sum(axis=1) / np.asarray(group_sizes)[groups].sum(axis=1)
                counts.update(group_papers=group_sizes, group_net_complete=net.tolist(),
                              group_bootstrap_interval_pp=np.quantile(estimates, [.025, .975]).tolist(),
                              bootstrap_draws=len(estimates), bootstrap_seed=20261214)
        results[population] = counts
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference_csv", type=Path)
    parser.add_argument("--pilot", type=Path, default=Path("output/agreement/enriched_pilot"))
    parser.add_argument("--wgnd-consensus", action="store_true", help="Apply the 20-observation, 95 percent, three-country rule to mixed WGND codes")
    parser.add_argument("--paired-report", type=Path, help="Write aggregate changes against the single-label, no-dissent baseline")
    args = parser.parse_args()
    if args.paired_report and not args.wgnd_consensus:
        parser.error("--paired-report requires --wgnd-consensus")
    print("reference_sha256", hashlib.sha256(args.reference_csv.read_bytes()).hexdigest(), file=sys.stderr)
    reference, truth, reference_mixed = benchmark(args.reference_csv)
    sample, owners, papers, sample_mixed = pilot(args.pilot)
    if args.wgnd_consensus:
        if args.paired_report:
            before = reference.copy(), sample.copy()
        candidates = set(reference_mixed + sample_mixed) - {None}
        counts = _load_counts(Path("data/wgnd.parquet"), set(), all_country_names=candidates)
        by_name = defaultdict(dict)
        for (name, country), observations in counts.items():
            by_name[name][country] = observations
        labels = {name: CODES[consensus_label(countries, 20, 0.95, 3)[0]] for name, countries in by_name.items()}
        for matrix, names in ((reference, reference_mixed), (sample, sample_mixed)):
            for i, name in enumerate(names):
                if name is not None:
                    matrix[i, 0] = labels.get(name, 0)
        if args.paired_report:
            metadata = pq.read_metadata(args.pilot / "citations.parquet")
            provenance = json.loads((metadata.metadata or {}).get(b"enriched_agreement_sample_audit", b"{}"))
            group_sizes = None
            if len(provenance.get("source_row_groups", [])) == metadata.num_row_groups:
                group_sizes = [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)]
            paired = paired_changes(before, (reference, sample), truth, owners, papers, group_sizes)
            paired["leave_one_method_out"] = {}
            for i, method in enumerate(METHODS):
                without_method = (np.delete(reference, i, axis=1), np.delete(sample, i, axis=1))
                paired["leave_one_method_out"][method] = paired_changes(
                    without_method, (reference, sample), truth, owners, papers
                )
            args.paired_report.write_text(json.dumps(paired, indent=2) + "\n", encoding="utf-8")
    sizes = np.bincount(owners, minlength=papers)
    writer = csv.writer(sys.stdout)
    writer.writerow(["methods", "rule", "minimum_support", "pilot_positions", "pilot_covered", "pilot_dois",
                     "pilot_complete", "reference_known", "reference_covered", "reference_errors",
                     "reference_unknown", "assigned_among_reference_unknown"])
    for length in range(1, len(METHODS) + 1):
        for cols in combinations(range(len(METHODS)), length):
            selected = np.vstack((reference[:, cols], sample[:, cols]))
            female = (selected == 1).sum(axis=1)
            male = (selected == -1).sum(axis=1)
            for rule in ("unanimous", "majority"):
                for minimum in range(1, length + 1):
                    resolved = (female != male) & (np.maximum(female, male) >= minimum)
                    if rule == "unanimous":
                        resolved &= (female == 0) | (male == 0)
                    classified = resolved[:len(truth)] & (truth != 0)
                    errors = classified & (np.sign((female - male)[:len(truth)]) != truth)
                    covered = resolved[len(truth):]
                    complete = (sizes > 0) & (np.bincount(owners[covered], minlength=papers) == sizes)
                    writer.writerow(["+".join(METHODS[i] for i in cols), rule, minimum, len(sample), covered.sum(),
                                     papers, complete.sum(), (truth != 0).sum(), classified.sum(), errors.sum(),
                                     (truth == 0).sum(), (resolved[:len(truth)] & (truth == 0)).sum()])


if __name__ == "__main__":
    main()
