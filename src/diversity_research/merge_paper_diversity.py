"""Join name-association counts and observed pairwise diversity to enriched citations."""

import argparse
from collections import Counter
import csv
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter

import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256
from .merge_openalex_round2 import _quoted

CITATIONS = Path("output/citations_with_final_bylines.parquet")
GENDER = Path("output/nomquamgender/full_enriched_by_doi.parquet")
ETHNICITY = Path("output/ethnicolr/wikipedia-full-name-enriched.parquet")
OUTPUT = Path("output/citations_with_author_diversity")
RULES = ("gender", "ethnicity_top", "ethnicity_singleton")
CITATION_COLUMNS = "doi, year, supporting, contradicting, mentioning, total, author_count, field_id, field"


def sql(query, scratch):
    settings = f"""
        SET threads=4;
        SET memory_limit='4GB';
        SET preserve_insertion_order=false;
        SET partitioned_write_max_open_files=12;
        SET partitioned_write_flush_threshold=8192;
        SET temp_directory={_quoted(scratch/'spill')};
    """
    result = subprocess.run(["duckdb","-no-agent","-batch","-bail","-csv"], input=settings+query,
                            text=True, stdout=subprocess.PIPE, check=True)
    return list(csv.DictReader(StringIO(result.stdout)))


def partition(inputs, scratch, partitions):
    columns = {
        "papers": CITATION_COLUMNS,
        "gender": "doi, author_index, packaged_association AS label",
        "ethnicity": """doi, author_index, CASE WHEN status='scored' THEN top_label END AS label,
                        coalesce(status='scored' AND len(prediction_set)=1, false) AS singleton,
                        CASE WHEN status='scored'
                             THEN coalesce(NOT list_contains(prediction_set,top_label),true)
                             ELSE top_label IS NOT NULL OR coalesce(len(prediction_set),0)>0
                        END AS bad_prediction""",
    }
    for name,path in inputs.items():
        print(f"Partitioning {name}.",file=sys.stderr,flush=True)
        sql(f"""COPY (SELECT {columns[name]}, hash(doi) % {partitions} AS bucket
                      FROM read_parquet({_quoted(path)}))
                TO {_quoted(scratch/name)}
                (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY(bucket));""",scratch)


def aggregate(bucket, scratch, inputs, output):
    views = []
    for name,path in inputs.items():
        folder = scratch/name/f"bucket={bucket}"
        source = folder/"*.parquet" if folder.exists() else path
        condition = "" if folder.exists() else " LIMIT 0"
        columns = {
            "papers": CITATION_COLUMNS,
            "gender": "doi, author_index, NULL::VARCHAR AS label",
            "ethnicity": """doi, author_index, NULL::VARCHAR AS label,
                            false AS singleton, false AS bad_prediction""",
        }
        projection = "*" if folder.exists() else columns[name]
        views.append(f"CREATE TEMP VIEW {name} AS SELECT {projection} "
                     f"FROM read_parquet({_quoted(source)}, hive_partitioning=false){condition};")
    checks = ["CREATE TEMP TABLE check_papers AS SELECT CASE WHEN count(*)=count(DISTINCT doi) AND "
              "count(*) FILTER (WHERE trim(doi)='' OR author_count<0)=0 "
              "THEN 1 ELSE error('Invalid or duplicate citation DOI or author count') END FROM papers;"]
    for name in ("gender","ethnicity"):
        invalid = " OR bad_prediction" if name=="ethnicity" else " OR (label IS NOT NULL AND label NOT IN ('female','male'))"
        checks.append(f"""
        CREATE TEMP TABLE check_{name} AS
        WITH keys AS (
          SELECT doi, count(*) AS n, count(DISTINCT author_index) AS unique_n,
                 min(author_index) AS first, max(author_index) AS last,
                 count(*) FILTER (WHERE doi IS NULL OR trim(doi)='' {invalid}) AS invalid
          FROM {name} GROUP BY doi
        )
        SELECT CASE WHEN count(*) FILTER (
            WHERE papers.doi IS NULL OR coalesce(author_count,0)<>coalesce(n,0)
                  OR n<>unique_n OR first<>0 OR last<>n-1 OR invalid<>0
        )=0 THEN 1 ELSE error('Invalid {name} author positions or predictions') END
        FROM papers FULL JOIN keys USING (doi);
        """)
    metrics = {}
    for rule in RULES:
        table = "gender" if rule=="gender" else "ethnicity"
        condition = " AND singleton" if rule=="ethnicity_singleton" else ""
        metrics[rule] = f"""
        {rule}_hist AS (
            SELECT doi, label, count(*) AS n FROM {table}
            WHERE label IS NOT NULL {condition} GROUP BY doi,label
        ),
        {rule}_paper AS (
            SELECT doi, sum(n)::BIGINT AS classified, count(*) AS categories,
                   map_from_entries(list(struct_pack(key:=label, value:=n) ORDER BY label)) AS counts,
                   CASE WHEN sum(n)>=2
                        THEN (sum(n)*sum(n)-sum(n::HUGEINT*n))::DOUBLE/(sum(n)*(sum(n)-1))
                   END AS pairwise_diversity
            FROM {rule}_hist GROUP BY doi
        )
        """
    fields = []
    joins = []
    for rule in RULES:
        alias = rule+"_paper"
        fields.extend([
            f"coalesce({alias}.classified,0) AS {rule}_classified",
            f"coalesce({alias}.categories,0) AS {rule}_categories",
            f"coalesce({alias}.counts,map()::MAP(VARCHAR,BIGINT)) AS {rule}_counts",
            f"{alias}.pairwise_diversity AS {rule}_pairwise_diversity",
        ])
        joins.append(f"LEFT JOIN {alias} USING (doi)")
    summary = ["count(*) AS papers", "coalesce(sum(author_count),0) AS positions",
               "count(*) FILTER (WHERE author_count=0) AS empty_bylines",
               "count(*) FILTER (WHERE author_count IS NULL) AS unknown_bylines",
               "count(*) FILTER (WHERE author_count>=2) AS multi_author_papers",
               "count(*) FILTER (WHERE total=0) AS zero_total_papers",
               "count(*) FILTER (WHERE field_id IS NOT NULL) AS papers_with_field",
               "count(*) FILTER (WHERE gender_classified=0 AND ethnicity_top_classified=0) AS neither_classified"]
    for rule in RULES:
        n = rule+"_classified"
        summary.extend([
            f"coalesce(sum({n}),0) AS {rule}_positions",
            f"count(*) FILTER (WHERE {n}>0) AS {rule}_any_papers",
            f"count(*) FILTER (WHERE author_count>0 AND {n}=author_count) AS {rule}_complete_papers",
            f"count(*) FILTER (WHERE {n}>=2) AS {rule}_pairwise_papers",
        ])
    rows = sql("\n".join([*views,*checks])+f"""
        COPY (WITH {','.join(metrics.values())}
              SELECT papers.*, {','.join(fields)}
              FROM papers {' '.join(joins)})
        TO {_quoted(output)} (FORMAT PARQUET, COMPRESSION ZSTD);
        SELECT {','.join(summary)} FROM read_parquet({_quoted(output)});
    """,scratch)
    return {key:int(value) for key,value in rows[-1].items()}


def run(citations, gender, ethnicity, output, partitions=64):
    if partitions < 1:
        raise ValueError("Partitions must be positive")
    if os.path.lexists(output):
        raise FileExistsError(output)
    started = perf_counter()
    inputs = dict(papers=citations, gender=gender, ethnicity=ethnicity)
    audit_paths = [path.with_suffix("")/"_audit.json" for path in (gender, ethnicity)]
    fingerprints = {path:_fingerprint(path) for path in (*inputs.values(),*audit_paths)}
    g,e = [json.loads(path.read_text()) for path in audit_paths]
    citation_hash = _sha256(citations)
    if citation_hash!=g["citations_sha256"] or citation_hash!=e["citations_sha256"]:
        raise ValueError("Classifiers and citations use different byline snapshots")
    expected = dict(papers=g["papers"], positions=g["positions"],
                    gender_positions=g["methods"]["packaged"]["positions"]["count"],
                    gender_any_papers=g["methods"]["packaged"]["any_papers"]["count"],
                    gender_complete_papers=g["methods"]["packaged"]["complete"]["count"],
                    gender_pairwise_papers=g["methods"]["packaged"]["with_pair"]["count"],
                    ethnicity_top_positions=e["status_counts"]["scored"],
                    ethnicity_singleton_positions=e["status_counts"]["scored"]-e["multi_label_prediction_sets"])
    if (e["author_positions"]!=g["positions"] or e["citation_rows"]!=g["papers"]
            or pq.read_metadata(citations).num_rows!=g["papers"]
            or any(pq.read_metadata(path).num_rows!=g["positions"] for path in (gender,ethnicity))):
        raise ValueError("Source row counts differ from the classifier audits")
    output.parent.mkdir(parents=True,exist_ok=True)
    with TemporaryDirectory(dir=output.parent,prefix=".paper-diversity-") as work:
        scratch = Path(work)
        partition(inputs,scratch,partitions)
        staging = scratch/"dataset"
        staging.mkdir(mode=0o700)
        totals = Counter()
        for bucket in range(partitions):
            part = scratch/f"paper-{bucket:03d}.parquet"
            totals.update(aggregate(bucket,scratch,inputs,part))
            if (bucket+1)%8==0 or bucket+1==partitions:
                print(f"Summarized {bucket+1}/{partitions} partitions and {totals['papers']:,} DOIs.",
                      file=sys.stderr,flush=True)
        if any(totals[key]!=value for key,value in expected.items()):
            raise ValueError(f"Counts disagree with source audits: {dict(totals)}")
        target = staging/"papers.parquet"
        sql(f"""SET preserve_insertion_order=true;
                COPY (SELECT * FROM read_parquet({_quoted(scratch/'paper-*.parquet')}))
                TO {_quoted(target)} (FORMAT PARQUET, COMPRESSION ZSTD);""",scratch)
        target.chmod(0o600)
        if pq.read_metadata(target).num_rows!=totals["papers"]:
            raise ValueError("Merged file row count differs from verified partition totals")
        report = dict(counts=dict(totals), partitions=partitions,
                      citations_sha256=citation_hash,
                      classifier_inputs={str(path):_sha256(path) for path in (gender,ethnicity)},
                      classifier_audits={str(path):_sha256(path) for path in audit_paths},
                      duckdb=sql("SELECT version() AS version;",scratch)[0]["version"],
                      seconds=round(perf_counter()-started,2))
        if any(_fingerprint(path)!=stamp for path,stamp in fingerprints.items()):
            raise ValueError("Inputs changed during the run")
        audit = staging/"_audit.json"
        audit.write_text(json.dumps(report,indent=2)+"\n")
        audit.chmod(0o600)
        if os.path.lexists(output):
            raise FileExistsError(output)
        staging.rename(output)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name,default in (("citations",CITATIONS),("gender",GENDER),("ethnicity",ETHNICITY),("output",OUTPUT)):
        parser.add_argument("--"+name,type=Path,default=default)
    parser.add_argument("--partitions",type=int,default=64)
    print(json.dumps(run(**vars(parser.parse_args())),indent=2))


if __name__=="__main__":
    main()
