"""Compare existing ethnicity exports by DOI and author index in bounded hash partitions."""

import argparse
from collections import Counter
import csv
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

from pilot_agreement import GROUPS, build_mapping

AUTHORITY = Path("output/ethnea/full_authority_enriched_by_doi")
ETHNICOLR = Path("output/ethnicolr/wikipedia-full-name-enriched.parquet")
PARTITIONS = 32


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def query(sql, scratch):
    settings = f"""
    SET threads=4;
    SET memory_limit='4GB';
    SET preserve_insertion_order=false;
    SET temp_directory={literal(scratch/'spill')};
    """
    proc = subprocess.run(["duckdb", "-no-agent", "-batch", "-bail", "-csv"],
                          input=settings+sql, text=True, stdout=subprocess.PIPE, check=True)
    return list(csv.DictReader(StringIO(proc.stdout)))


def partition(authority, ethnicolr, scratch, buckets):
    split = f"hash(doi) % {buckets} AS bucket"
    ethnicolr_groups = build_mapping(2)
    bits = {group: 1 << i for i, group in enumerate(GROUPS)}
    mask = "CASE string_split(v, ',')[-1] " + " ".join(
        f"WHEN {literal(label)} THEN {bits[group]}" for label,group in ethnicolr_groups.items()
    ) + " ELSE 0 END"
    query(f"""
    COPY (SELECT doi, author_index, association AS ethnea,
                 ethnicseer.association AS ethnicseer, {split}
          FROM read_parquet({literal(authority)}))
    TO {literal(scratch/'authority')} (FORMAT PARQUET, PARTITION_BY bucket);
    COPY (SELECT doi, author_index,
                 CASE WHEN status='scored' THEN string_split(top_label, ',')[-1] END AS top,
                 array_length(prediction_set)=1 AS singleton,
                 coalesce(list_reduce(list_transform(prediction_set, lambda v: {mask}), lambda a,b: a | b, 0),0) AS mask,
                 {split}
          FROM read_parquet({literal(ethnicolr)}))
    TO {literal(scratch/'ethnicolr')} (FORMAT PARQUET, PARTITION_BY bucket);
    """, scratch)
    return bits


def count_cells(scratch, buckets):
    cells = Counter()
    for bucket in range(buckets):
        a = scratch/"authority"/f"bucket={bucket}"
        e = scratch/"ethnicolr"/f"bucket={bucket}"
        if a.exists() != e.exists():
            raise ValueError(f"Different key support in bucket {bucket}")
        if not a.exists():
            continue
        rows = query(f"""
        SELECT ethnea, ethnicseer, top, singleton, mask,
               a.doi IS NULL OR a.author_index IS NULL OR
               e.doi IS NULL OR e.author_index IS NULL AS unmatched,
               count(*) AS positions
        FROM read_parquet({literal(a/'*.parquet')}) AS a
        FULL JOIN read_parquet({literal(e/'*.parquet')}) AS e USING (doi, author_index)
        GROUP BY ALL;
        """, scratch)
        for row in rows:
            if row["unmatched"]=="true":
                raise ValueError(f"Unmatched or null author key in bucket {bucket}")
            key = (*(row[key] if row[key] != "NULL" else None for key in ("ethnea","ethnicseer","top")), row["singleton"]=="true", int(row["mask"]))
            cells[key] += int(row["positions"])
        if (bucket+1)%4==0 or bucket+1==buckets:
            print(f"Compared {bucket+1}/{buckets} partitions, {cells.total():,} positions.",
                  file=sys.stderr, flush=True)
    return cells


def summarize(cells, bits, index):
    other = build_mapping(index)
    ethnicolr = build_mapping(2)
    native, top_label, singleton = Counter(), Counter(), Counter()
    set_matches = 0
    coverage = Counter()
    for row,n in cells.items():
        a, e, single, mask = row[index], *row[2:]
        coverage["both" if a and e else "other_only" if a else "ethnicolr_only" if e else "neither"] += n
        if not (a and e):
            continue
        native[a,e] += n
        a_group, e_group = other.get(a), ethnicolr.get(e)
        if not (a_group and e_group):
            continue
        top_label[a_group,e_group] += n
        if single:
            singleton[a_group,e_group] += n
        if mask & bits[a_group]:
            set_matches += n

    def report(table):
        agrees = sum(n for (a,b),n in table.items() if a==b)
        return dict(positions=table.total(), agree=agrees,
                    cells=[(a,b,n) for (a,b),n in sorted(table.items())])

    return dict(jointly_labeled=native.total(), coverage=dict(coverage),
                broad_top_label=report(top_label), broad_singleton=report(singleton),
                mapped_prediction_set=dict(evaluated=top_label.total(), contains_group=set_matches),
                native_cells=[(a,b,n) for (a,b),n in sorted(native.items())])


def run(output, pilot):
    if output.exists():
        raise FileExistsError(output)
    start = perf_counter()
    if pilot:
        base = Path("output/agreement/enriched_pilot")
        a, e = base/"authority.parquet", base/"ethnicolr.parquet"
        audits = None
    else:
        a, e = AUTHORITY/"*.parquet", ETHNICOLR
        if not e.is_file():
            raise FileNotFoundError(f"Merged Ethnicolr input not found: {e}")
        paths = [AUTHORITY/"_audit.json", ETHNICOLR.with_suffix("")/"_audit.json"]
        audits = [json.loads(path.read_text()) for path in paths]
        if audits[0]["citation_export_sha256"] != audits[1]["citations_sha256"]:
            raise ValueError("Source byline checksums differ")
    with TemporaryDirectory(dir="output", prefix=".ethnicity-agreement-") as directory:
        scratch = Path(directory)
        a_rows, e_rows = [int(query(f"SELECT count(*) AS n FROM read_parquet({literal(path)});", scratch)[0]["n"])
                          for path in (a,e)]
        if a_rows != e_rows or (audits and any(a_rows!=audit["author_positions"] for audit in audits)):
            raise ValueError("Input counts differ")
        buckets = 2 if pilot else PARTITIONS
        print(f"Partitioning labels and keys for {a_rows:,} positions per export.", file=sys.stderr, flush=True)
        bits = partition(a,e,scratch,buckets)
        cells = count_cells(scratch,buckets)
        if cells.total() != a_rows:
            raise ValueError("Join changed cardinality. Check for duplicate author keys.")
    result = dict(author_positions=a_rows, groups=GROUPS, ethnea=summarize(cells,bits,0),
                  ethnicseer=summarize(cells,bits,1), seconds=round(perf_counter()-start,2))
    if audits:
        ethnea, seer = (audits[0]["authority_status_counts"][name]["classified"] for name in ("ethnea","ethnicseer"))
        scored = audits[1]["status_counts"]["scored"]
        for name, count in (("ethnea",ethnea),("ethnicseer",seer)):
            cov = Counter(result[name]["coverage"])
            if cov["both"]+cov["other_only"] != count or cov["both"]+cov["ethnicolr_only"] != scored:
                raise ValueError("Resolved counts differ from source audits")
        result.update(citations_sha256=audits[1]["citations_sha256"],
                      input_audits={str(path):sha256(path.read_bytes()).hexdigest() for path in paths})
    with output.open("x", encoding="utf-8") as file:
        json.dump(result,file,indent=2)
        file.write("\n")


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--pilot", action="store_true")
    args = parser.parse_args()
    run(args.output,args.pilot)
