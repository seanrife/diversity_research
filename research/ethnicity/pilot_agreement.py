"""Exploratory agreement of broad name associations on the matched enriched pilot."""
from collections import Counter
import json
from pathlib import Path

import pyarrow.parquet as pq

PILOT = Path("output/agreement/enriched_pilot")
GROUPS = {
    # A shared label is used only where the comparison has an interpretable counterpart.
    # Muslim and Jewish are intentionally omitted alongside unmatched regional categories.
    "European": (
        "BALTIC DUTCH ENGLISH FRENCH GERMAN GREEK HUNGARIAN ITALIAN NORDIC ROMANIAN SLAV",
        "ENG FRN GER ITA RUS",
        "British EastEuropean French Germanic Italian Nordic",
    ),
    "Asian": (
        "CHINESE INDIAN INDONESIAN JAPANESE KOREAN MONGOLIAN THAI VIETNAMESE",
        "CHI IND JAP KOR VIE",
        "EastAsian IndianSubContinent Japanese",
    ),
    "Hispanic/Spanish": ("HISPANIC", "SPA", "Hispanic"),
    "African": ("AFRICAN", "", "Africans"),
}


def evaluate(method, other, models):
    native_pairs = Counter()
    shared = Counter()
    reference_sets = Counter()
    singletons = Counter()
    for label, (top, candidates) in zip(other, models, strict=True):
        if label is None or top is None:
            continue
        native_pairs[label, top] += 1
        left, right = method.get(label), ETHNICOLR.get(top)
        if left is None or right is None:
            continue
        shared[left, right] += 1
        reference_sets["evaluated"] += 1
        reference_sets["contains_group"] += any(ETHNICOLR.get(v)==left for v in candidates)
        if len(candidates)==1:
            singletons[left, right] += 1

    def summarize(t):
        return dict(positions=t.total(), agree=sum(n for (a,b),n in t.items() if a==b),
                    cells=[(a,b,n) for (a,b),n in sorted(t.items())])

    return dict(jointly_labeled=native_pairs.total(), broad_top_label=summarize(shared),
                broad_singleton=summarize(singletons), mapped_prediction_set=dict(reference_sets))


def build_mapping(index):
    return {label: group for group, rules in GROUPS.items() for label in rules[index].split()}


ETHNICOLR = build_mapping(2)


if __name__ == "__main__":
    keys = ["doi", "author_index"]
    authority = pq.read_table(PILOT/"authority.parquet", columns=keys+["association","ethnicseer"])
    ethnicolr = pq.read_table(PILOT/"ethnicolr.parquet", columns=keys+["status","top_label","prediction_set"])
    if not authority.select(keys).equals(ethnicolr.select(keys)):
        raise ValueError("Pilot author positions differ between methods")
    if len(set(zip(*(authority[k].to_pylist() for k in keys), strict=True))) != len(authority):
        raise ValueError("Duplicate author positions")

    def leaf(value):
        return value.rsplit(",", 1)[-1]

    models = [
        (leaf(row["top_label"]), [leaf(v) for v in row["prediction_set"]])
        if row["status"]=="scored" else (None, [])
        for row in ethnicolr.select(["status","top_label","prediction_set"]).to_pylist()
    ]
    ethnea = authority["association"].to_pylist()
    ethnicseer = authority["ethnicseer"].combine_chunks().field("association").to_pylist()
    result = dict(pilot_positions=len(authority), groups=GROUPS,
                  ethnea=evaluate(build_mapping(0), ethnea, models),
                  ethnicseer=evaluate(build_mapping(1), ethnicseer, models))
    print(json.dumps(result, indent=2))
