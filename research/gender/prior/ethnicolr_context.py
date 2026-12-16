"""Diagnostic only. Run from the repository root after compare_support.py.
OMP_NUM_THREADS=2 MKL_NUM_THREADS=2 poetry run python -B output/agreement/gender_evidence/ethnicolr_context.py > output/agreement/gender_evidence/ethnicolr_context.json

Compare each extension of the existing two-method or strong WGND proposal
on unresolved positions only. Never override dissent. The mappings below
select reference tables for a sensitivity check and do not identify an
author's country. The clinical benchmarks have no surnames.
"""
from collections import defaultdict
import csv
import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

from compare_support import PILOT, REF, WGND, OBSERVATIONS, SHARE, COUNTRIES, policies
from diversity_research.ethnicolr_pilot import _name_key, _score, _FULL_NAME, _sha256
from diversity_research.gender_evidence import benchmark, CODES, pilot
from diversity_research.lib import given_name_query, decode_authors, classify_name, load_wgnd_lookup
from diversity_research.wgnd_ambiguity_pilot import _load_counts, consensus_label

SOURCES = {"British": ["GB"], "French": ["FR"], "Nordic": ["DK", "NO", "SE"]}
HOME = Path(__file__).resolve().parent


def main():
    with (REF / "all.csv").open(encoding="utf-8", newline="") as stream:
        academic = [{"given": " ".join(filter(None, [r["first_name"], r["middle_name"]])),
                     "family": r["last_name"]} for r in csv.DictReader(stream)]
    model_keys = [_name_key(a, _FULL_NAME)[0] for a in academic]
    scores, audit = _score(sorted(set(model_keys)-{None}), _FULL_NAME, Path("data/ethnicolr"))
    eth = pq.read_table(PILOT / "ethnicolr.parquet")
    key_columns = ["doi", "author_index"]
    assert eth.select(key_columns).equals(pq.read_table(PILOT / "wgnd.parquet", columns=key_columns))
    labels = [scores[k].top_label if k else None for k in model_keys] + eth["top_label"].to_pylist()
    sets = [scores[k].prediction_set if k else None for k in model_keys] + eth["prediction_set"].to_pylist()
    group = np.array([label.split(",")[-1] if label else "unscored" for label in labels])
    set_size = np.array([len(s or []) for s in sets])
    ref, truth, ref_mixed = benchmark(REF / "all.csv")
    sample, owner, papers, sample_mixed = pilot(PILOT)
    votes = np.vstack((ref, sample))
    n = len(truth)
    assert len(group) == len(votes)
    sizes = np.bincount(owner, minlength=papers)
    bylines = [decode_authors(row["authors"])[1] for row in
               pq.read_table(PILOT / "citations.parquet", columns=["authors"]).to_pylist()]
    assert np.array_equal(sizes, list(map(len, bylines)))
    authors = academic + [bylines[p][i] for p,i in zip(owner, eth["author_index"].to_pylist(), strict=True)]
    queries = [given_name_query(a) for a in authors]
    lookup = load_wgnd_lookup(WGND, {k for q in queries for k in q.candidates})
    matches = [classify_name(q, lookup) for q in queries]
    assert np.array_equal(votes[:,0], [CODES[m.association] for m in matches])
    keys = [q.candidates[0 if m.method=="exact" else 1] if m.status in ("classified", "ambiguous")
            else None for q,m in zip(queries, matches, strict=True)]
    mixed = np.array([k is not None for k in ref_mixed + sample_mixed])
    countries = defaultdict(dict)
    for (k,c), counts in _load_counts(WGND,set(),all_country_names=set(keys)-{None}).items():
        countries[k][c] = counts
    strong = np.array([CODES[consensus_label(countries[k], OBSERVATIONS, SHARE, COUNTRIES)[0]] for k in keys])
    votes[mixed,0] = strong[mixed]
    rules = policies(votes, strong)
    base = rules["at least two or WGND with country support"]
    available = rules["at least one"]
    candidates = (base==0) & mixed & (votes[:,0]==0)
    extra = np.zeros(len(base), dtype=int)
    relaxed = np.zeros(len(base), dtype=int)
    for i in np.flatnonzero(candidates):
        tables = {c: countries[keys[i]][c] for c in SOURCES.get(group[i], []) if c in countries[keys[i]]}
        extra[i] = CODES[consensus_label(tables, OBSERVATIONS, SHARE, 1)[0]]
        # Same minimum of one qualifying country, without restricting the pool by Ethnicolr.
        relaxed[i] = CODES[consensus_label(countries[keys[i]], OBSERVATIONS, SHARE, 1)[0]]
    # Accept supplementary WGND evidence if backed by an unopposed other method.
    # Also check a more permissive variant with all other methods silent.
    corroborated = (extra!=0) & (available==extra)
    alone = (extra!=0) & (votes==0).all(axis=1)
    single = set_size==1

    def measure(result):
        known = (truth!=0) & (result[:n]!=0)
        covered = result[n:]!=0
        complete = (sizes>0) & (np.bincount(owner[covered], minlength=papers)==sizes)
        return dict(positions=int(covered.sum()), bylines=int(complete.sum()),
                    academic_assigned=int(known.sum()), academic_mismatch=int((known&(truth!=result[:n])).sum()))

    baseline = measure(base)
    assert tuple(baseline.values()) == (5885,760,4459,32)
    def changes(add):
        assert not ((base!=0)&(add!=0)).any()
        result = measure(base + add)
        return {k:v-baseline[k] for k,v in result.items()}

    out = {"pilot_positions":len(sample), "pilot_papers":papers, "reference_known":int((truth!=0).sum()),
           "baseline":baseline, "exploratory_tables":SOURCES, "country_min_n":OBSERVATIONS, "min_share":SHARE,
           "baseline_min_countries":COUNTRIES, "eligible_within_selected_tables_min_countries":1,
           "additional_counts":{}, "pilot_by_ethnicolr_top_label":{}, "model":audit}
    for tag, mask in (("top_label", np.ones(len(base),dtype=bool)), ("one_in_set", single)):
        for variant, eligible in (("other_method_agrees", corroborated), ("allow_no_other_label", corroborated|alone)):
            out["additional_counts"][tag+"_"+variant] = changes(np.where(mask&eligible,extra,0))
    for variant, allowed in (("other_method_agrees", available==relaxed),
                             ("allow_no_other_label", (available==relaxed)|(votes==0).all(axis=1))):
        out["additional_counts"]["no_ethnicolr_relax_minimum_"+variant] = changes(np.where(allowed,relaxed,0))
    assert not ((extra*relaxed)<0).any()
    out["additional_counts"]["top_label_other_method_agrees_beyond_relaxing_minimum"] = changes(
        np.where(corroborated&(relaxed==0),extra,0))
    out["additional_counts"]["accept_lone_gender_label_if_ethnicolr_set_size_one"] = changes(
        np.where((base==0)&single,available,0))
    for g in sorted(set(group)):
        rows = group[n:]==g
        out["pilot_by_ethnicolr_top_label"][g] = [int(rows.sum()), int((rows&(base[n:]!=0)).sum())]
    out["unresolved_pilot_set_size"] = {str(i):int(((base[n:]==0)&(set_size[n:]==i)).sum()) for i in range(14)}
    out["inputs_sha256"] = {str(p):_sha256(p) for p in (REF/"all.csv", WGND, Path("data/genni_ethnea.parquet"),
                           *(PILOT/f for f in ("citations.parquet","authority.parquet","wgnd.parquet","ethnicolr.parquet")))}
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
