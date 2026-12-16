"""Exploratory, aggregate-only check. From the repo root run
poetry run python -B output/agreement/gender_evidence/compare_support.py > output/agreement/gender_evidence/support.json
Requires the local pilot and reference files listed in docs/methods.md.
Genni abstains for the clinical cohorts because surnames are absent.
Every multi-method rule abstains on any dissent. WGND alone uses the
cross-country extension. The exception for a lone WGND label rechecks
national evidence for all WGND matches, including originally unmixed keys.
"""
import csv
import hashlib
import json
import platform
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.ethnea_pilot import classify_position, load_lookup, name_key, undotted_initial
from diversity_research.gender_evidence import CODES, METHODS, pilot
from diversity_research.gender_trialist_validation import hemonc_frequencies, physician_frequencies
from diversity_research.lib import classify_name, decode_authors, given_name_query, load_wgnd_lookup
from diversity_research.wgnd_ambiguity_pilot import _load_counts, consensus_label

HOME = Path(__file__).parent
REF = HOME / "reference"
PILOT = HOME.parent / "enriched_pilot"
WGND = Path("data/wgnd.parquet")
AUTHORITY = Path("data/genni_ethnea.parquet")
OBSERVATIONS, SHARE, COUNTRIES = 20, 0.95, 3


def records():
    with (REF / "all.csv").open(encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            if row["gender"] not in ("m", "f", "u"):
                raise ValueError("Unexpected annotation")
            given = " ".join(filter(None, (row["first_name"], row["middle_name"])))
            yield "academic", {"given": given, "family": row["last_name"]}, int(row["gender"]=="m"), int(row["gender"]=="f")
    for cohort, frequencies in (("trialists", hemonc_frequencies(REF / "hemonc.tab")),
                                ("physicians", physician_frequencies(REF / "physicians.dta"))):
        for given, (m, f) in frequencies.items():
            yield cohort, {"given": given}, m, f


def inputs():
    inputs = [REF / "all.csv", REF / "hemonc.tab", REF / "physicians.dta", WGND, AUTHORITY,
              *(PILOT / name for name in ("citations.parquet", "authority.parquet", "wgnd.parquet"))]
    hashes = {}
    for path in inputs:
        with path.open("rb") as stream:
            hashes[str(path)] = hashlib.file_digest(stream, "sha256").hexdigest()
    return hashes


def evidence():
    rows = list(records())
    original, owner, papers, _ = pilot(PILOT)
    citations = pq.read_table(PILOT / "citations.parquet", columns=["authors"]).to_pylist()
    bylines = [decode_authors(row["authors"])[1] for row in citations]
    index = pq.read_table(PILOT / "wgnd.parquet", columns=["author_index"])["author_index"].to_pylist()
    if not np.array_equal(np.bincount(owner, minlength=papers), list(map(len, bylines))):
        raise ValueError("Missing pilot authorships")
    authors = [row[1] for row in rows] + [bylines[p][i] for p, i in zip(owner, index, strict=True)]
    queries = [given_name_query(a) for a in authors]
    keys = {k for q in queries for k in q.candidates}
    wgnd = load_wgnd_lookup(WGND, keys)
    matches = [classify_name(q, wgnd) for q in queries]
    matched = [q.candidates[0 if m.method=="exact" else 1] if m.status in ("classified", "ambiguous") else None
               for q, m in zip(queries, matches, strict=True)]
    groups = defaultdict(dict)
    for (name, country), counts in _load_counts(WGND, set(), all_country_names=set(matched)-{None}).items():
        groups[name][country] = counts
    national = {key: CODES[consensus_label(group, OBSERVATIONS, SHARE, COUNTRIES)[0]]
                for key, group in groups.items()}
    strong = np.array([national.get(key,0) for key in matched])
    pairs = [name_key(row[1]) for row in rows]
    pair_keys = {k for key,_ in pairs if key for k in (key, undotted_initial(key)) if k}
    ref_keys = {k for q in queries[:len(rows)] for k in q.candidates}
    with pq.ParquetFile(AUTHORITY) as source:
        by_pair, by_given, _ = load_lookup(source, pair_keys, given_candidates=ref_keys)
    votes = np.zeros((len(authors), 4), dtype=int)
    for i, (key, status) in enumerate(pairs):
        result = classify_position(key, status, queries[i], by_pair, by_given)
        votes[i,1:] = [CODES[result[m]["association"]] for m in METHODS[1:]]
    votes[len(rows):] = original
    strict = np.array([CODES[m.association] for m in matches])
    assert np.array_equal(strict[len(rows):], original[:,0])
    assert not (strict*strong < 0).any()
    votes[:,0] = np.where(strict != 0, strict, strong)
    cohort = np.array([row[0] for row in rows])
    assert not votes[:len(rows),1][cohort!="academic"].any()
    counts = np.array([row[2:] for row in rows])
    return votes, strong, cohort, counts, owner, papers


def policies(votes, strong):
    total = votes.sum(axis=1)
    n = np.abs(votes).sum(axis=1)
    label = np.where(np.abs(total)==n, np.sign(total), 0)
    return {
        "WGND alone": votes[:,0],
        "at least three": np.where(n>=3, label, 0),
        "at least two": np.where(n>=2, label, 0),
        "at least two or WGND with country support": np.where((n>=2)|(strong!=0), label, 0),
        "at least two or WGND": np.where((n>=2)|(votes[:,0]!=0), label, 0),
        "at least one": label,
    }


def compare():
    votes, strong, cohort, counts, owner, papers = evidence()
    rules = policies(votes, strong)
    sizes = np.bincount(owner, minlength=papers)
    results = {}
    for name, labels in rules.items():
        ref, sample = np.split(labels, [len(cohort)])
        complete = (sizes>0) & (np.bincount(owner[sample!=0], minlength=papers)==sizes)
        result = {"positions": int((sample!=0).sum()), "bylines": int(complete.sum())}
        for group in ("academic", "trialists", "physicians"):
            assigned = (cohort==group)&(ref!=0)
            errors = np.where(ref==1, counts[:,0], counts[:,1])
            result[group] = {"assigned": int(counts[assigned].sum()), "mismatch": int(errors[assigned].sum())}
        results[name] = result
    for name, expect in (("at least one", (7050,992,5031,115,30398,294,5786,66)),
                         ("at least two", (5675,700,4340,31,27967,142,4773,28))):
        r = results[name]
        actual = (r["positions"], r["bylines"], *(v for group in ("academic","trialists","physicians")
                                                   for v in r[group].values()))
        assert actual == expect, (name, actual)
    return dict(positions=len(owner), papers=papers,
                annotated={g: int(counts[cohort==g].sum()) for g in sorted(set(cohort))},
                minimum_country_observations=OBSERVATIONS, minimum_share=SHARE,
                minimum_countries=COUNTRIES, rules=results,
                versions=dict(python=platform.python_version(), numpy=np.__version__, pandas=pd.__version__, pyarrow=pa.__version__),
                sha256=inputs())


if __name__ == "__main__":
    print(json.dumps(compare(), indent=2))
