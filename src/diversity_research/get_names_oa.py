import duckdb
from pathlib import Path

con = duckdb.connect("openalex.duckdb")

con.execute("INSTALL httpfs")
con.execute("LOAD httpfs")
con.execute("SET memory_limit = '12GB'")
con.execute("SET threads = 8")
con.execute("SET preserve_insertion_order = false")

print("Loading target DOIs...", flush=True)

con.execute("""
    CREATE TABLE IF NOT EXISTS target_dois AS
    SELECT DISTINCT
        'https://doi.org/' ||
        lower(trim(replace(doi, 'https://doi.org/', ''))) AS doi
    FROM read_csv(
        'target_dois.csv',
        columns = {'doi': 'VARCHAR'},
        delim = '\\t',
        header = true
    )
    WHERE doi IS NOT NULL
""")

n = con.execute("SELECT count(*) FROM target_dois").fetchone()[0]

print(f"Loaded {n:,} unique target DOIs", flush=True)
output = Path("doi_authors_parts")
output.mkdir(exist_ok=True)

files = Path("works_files.txt").read_text().splitlines()

for i, source in enumerate(files):
    dest = output / f"part_{i:06d}.parquet"
    temp = dest.with_suffix(".partial")

    if dest.exists():
        continue

    print(f"Processing {i+1}/{len(files)}", flush=True)

    con.execute("""
        COPY (
            SELECT
                replace(w.doi, 'https://doi.org/', '') AS doi,
                list_transform(
                    w.authorships,
                    lambda a: try_cast(
                        replace(a.author.id,
                            'https://openalex.org/A', '')
                        AS UBIGINT
                    )
                ) AS author_ids
            FROM read_parquet(?) AS w
            SEMI JOIN target_dois AS t
                ON w.doi = t.doi
        )
        TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
    """, [source, str(temp)])

    temp.replace(dest)

    print(f"Written: {dest.stat().st_size:,} bytes",
          flush=True)