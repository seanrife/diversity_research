"""Export stratified exploratory, confirmatory, and holdout paper datasets."""

import argparse
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from .full_wgnd import _fingerprint, _sha256, verify_dois
from .merge_paper_diversity import CITATION_COLUMNS, OUTPUT, RULES, _quoted, sql

SOURCE = OUTPUT / "papers.parquet"
SPLITS = {"exploratory": (0,), "confirmatory": (1, 2), "holdout": (3, 4)}
GENDER_LABELS = {"female": "female", "male": "male"}
ETHNICITY_LABELS = {
    "africans": "GreaterAfrican,Africans",
    "muslim": "GreaterAfrican,Muslim",
    "british": "GreaterEuropean,British",
    "jewish": "GreaterEuropean,Jewish",
    "east_european": "GreaterEuropean,EastEuropean",
    "french": "GreaterEuropean,WestEuropean,French",
    "germanic": "GreaterEuropean,WestEuropean,Germanic",
    "hispanic": "GreaterEuropean,WestEuropean,Hispanic",
    "italian": "GreaterEuropean,WestEuropean,Italian",
    "nordic": "GreaterEuropean,WestEuropean,Nordic",
    "east_asian": "Asian,GreaterEastAsian,EastAsian",
    "japanese": "Asian,GreaterEastAsian,Japanese",
    "indian_subcontinent": "Asian,IndianSubContinent",
}
TEAM_SIZE_BAND = """
    CASE WHEN author_count IS NULL THEN 'missing'
         WHEN author_count <= 2 THEN author_count::VARCHAR
         WHEN author_count <= 5 THEN '3-5'
         WHEN author_count <= 10 THEN '6-10'
         WHEN author_count <= 20 THEN '11-20'
         ELSE '21+' END
"""


def analysis_columns():
    columns = [CITATION_COLUMNS, "team_size_band"]
    labels_by_column = {}
    checks = ["author_count < 0"]
    for rule in RULES:
        labels = GENDER_LABELS if rule == "gender" else ETHNICITY_LABELS
        map_column = f"{rule}_counts"
        keys = ", ".join(_quoted(label) for label in labels.values())
        checks.append(f"{map_column} IS NULL OR NOT list_has_all([{keys}], map_keys({map_column}))")
        columns.extend([
            f"{rule}_classified",
            f"{rule}_classified / nullif(author_count, 0) AS {rule}_coverage",
            f"{rule}_pairwise_diversity",
            f"{rule}_categories",
        ])
        for name, label in labels.items():
            column = f"{rule}_count_{name}"
            columns.append(f"coalesce({map_column}[{_quoted(label)}], 0) AS {column}")
            labels_by_column[column] = label
    return ",\n".join(columns), " OR ".join(checks), labels_by_column


def run(source, output, seed):
    if os.path.lexists(output):
        raise FileExistsError(output)
    source_stamp = _fingerprint(source)
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent, prefix=".paper-analysis-") as work:
        scratch = Path(work)
        staging = scratch / "dataset"
        staging.mkdir(mode=0o700)
        source_rows = verify_dois(source, scratch)
        source_hash = _sha256(source)
        columns, invalid, labels = analysis_columns()
        assigned = scratch / "assigned.parquet"
        sql(f"""
            COPY (
                WITH papers AS (
                    SELECT *, {TEAM_SIZE_BAND} AS team_size_band
                    FROM read_parquet({_quoted(source)})
                )
                SELECT {columns},
                    CASE WHEN {invalid} THEN error('Invalid team size or unrecognized category map')
                         ELSE (
                             row_number() OVER (
                                 PARTITION BY year, field_id, team_size_band
                                 ORDER BY md5({_quoted(f'{seed}:doi:')} || doi), doi
                             ) - 1
                             + md5_number_lower({_quoted(f'{seed}:stratum:')} ||
                                 to_json(list_value(year::VARCHAR, field_id::VARCHAR, team_size_band))) % 5
                         ) % 5
                    END AS slot
                FROM papers
            ) TO {_quoted(assigned)} (FORMAT PARQUET, COMPRESSION ZSTD);
        """, scratch)
        rows = {}
        for name, slots in SPLITS.items():
            destination = staging / f"{name}.parquet"
            allowed = ", ".join(map(str, slots))
            sql(f"""
                COPY (SELECT * EXCLUDE (slot) FROM read_parquet({_quoted(assigned)})
                      WHERE slot IN ({allowed}))
                TO {_quoted(destination)} (FORMAT PARQUET, COMPRESSION ZSTD);
            """, scratch)
            destination.chmod(0o600)
            rows[name] = pq.read_metadata(destination).num_rows
        if sum(rows.values()) != source_rows:
            raise ValueError("Split row counts do not reconcile to the input DOI count")
        if _fingerprint(source) != source_stamp:
            raise ValueError("Input changed during the export")
        report = {
            "source": str(source),
            "source_sha256": source_hash,
            "source_rows": source_rows,
            "seed": seed,
            "strata": ["year", "field_id", "team_size_band"],
            "team_size_bands": ["missing", "0", "1", "2", "3-5", "6-10", "11-20", "21+"],
            "assignment": "Seeded MD5 DOI order in each stratum, cycling through five slots with a seeded stratum offset",
            "split_slots": SPLITS,
            "rows": rows,
            "validated": ["unique nonblank source DOIs", "disjoint split slots", "row totals reconcile"],
            "category_count_labels": labels,
            "duckdb": sql("SELECT version() AS version;", scratch)[0]["version"],
        }
        manifest = staging / "manifest.json"
        manifest.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        manifest.chmod(0o600)
        if os.path.lexists(output):
            raise FileExistsError(output)
        staging.rename(output)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=SOURCE)
    parser.add_argument("--output", type=Path, default=Path("output/analysis"))
    parser.add_argument("--seed", type=int, default=20261217)
    report = run(**vars(parser.parse_args()))
    print(json.dumps(report["rows"], indent=2))


if __name__ == "__main__":
    main()
