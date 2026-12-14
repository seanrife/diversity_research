#!/usr/bin/env python3
"""Extract OpenAlex raw bylines in resumable batches using DuckDB.

Install: python -m pip install duckdb
Run:     python extract_raw_bylines.py --help
Use a dedicated output directory and only one process per directory.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
import time

import duckdb

SOURCE = 's3://openalex/data/parquet/works/*/*.parquet'
TARGET_SQL = """
CREATE TEMP TABLE targets AS
SELECT 'https://doi.org/' || doi AS url
FROM read_parquet({target})
WHERE doi IS NOT NULL
""".strip()
SELECT_SQL = """
SELECT replace(w.doi, 'https://doi.org/', '') AS doi,
       w.id AS work_id,
       list_transform(w.authorships, lambda a: {
           'author_id': try_cast(regexp_extract(a.author.id, '/A([0-9]+)$', 1) AS UBIGINT),
           'raw_author_name': a.raw_author_name
       }) AS authorships
FROM read_parquet({files}) AS w
SEMI JOIN targets AS t ON w.doi = t.url
""".strip()
COPY_SQL = "COPY ({query}) TO {output} (FORMAT PARQUET, COMPRESSION ZSTD)"


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(8 * 1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def save_json(path, data):
    temporary = path.with_suffix('.json.incomplete')
    temporary.write_text(json.dumps(data, indent=2) + '\n', encoding='utf-8')
    temporary.replace(path)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def duration(seconds):
    seconds = int(max(0, seconds))
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    return f'{hours}h {minutes:02d}m {seconds:02d}s'


def log(message):
    print(f'[{datetime.now():%Y-%m-%d %H:%M:%S}] {message}', flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--targets', type=Path, default=Path('raw_byline_targets.parquet'))
    p.add_argument('--output', type=Path, default=Path('raw_bylines_parts_python'))
    p.add_argument('--source', default=SOURCE, help='Source Parquet glob (S3 or local)')
    p.add_argument('--batch-size', type=int, default=10)
    p.add_argument('--threads', type=int, default=4)
    p.add_argument('--memory-limit', default=None, help='Optional, e.g. 8GiB')
    p.add_argument('--temp-limit', default='20GiB')
    p.add_argument('--temp-dir', type=Path, default=None)
    args = p.parse_args()
    if args.batch_size < 1 or args.threads < 1:
        p.error('batch-size and threads must be positive')

    target = args.targets.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    temp = (args.temp_dir or (output / 'duckdb_temp')).resolve()
    temp.mkdir(parents=True, exist_ok=True)
    manifest_path = output / 'manifest.json'

    log('Calculating target file SHA-256 ...')
    specification = {
        'target_sha256': sha256(target),
        'source_glob': args.source,
        'batch_size': args.batch_size,
        'duckdb_version': duckdb.__version__,
        'target_sql': TARGET_SQL,
        'select_sql': SELECT_SQL,
        'copy_sql': COPY_SQL,
    }
    manifest = None
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        differences = [k for k, v in specification.items() if manifest.get(k) != v]
        if differences:
            raise RuntimeError('Manifest mismatch: ' + ', '.join(differences) +
                               '. Use the original settings/version or a new output directory.')
    elif any(output.glob('part_*.parquet')):
        raise RuntimeError('Existing parts without a manifest; use a new output directory.')

    con = duckdb.connect()
    try:
        con.execute(f'SET threads = {args.threads}')
        con.execute('SET preserve_insertion_order = false')
        con.execute(f'SET temp_directory = {sql_string(temp.as_posix())}')
        con.execute(f'SET max_temp_directory_size = {sql_string(args.temp_limit)}')
        if args.memory_limit:
            con.execute(f'SET memory_limit = {sql_string(args.memory_limit)}')
        if args.source.startswith(('s3://', 'http://', 'https://')):
            con.execute('INSTALL httpfs')
            con.execute('LOAD httpfs')
        memory = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        log(f'DuckDB {duckdb.__version__}; threads={args.threads}; memory={memory}; spill limit={args.temp_limit}')

        if manifest is None:
            log('Listing source files ...')
            files = [row[0] for row in con.execute(
                'SELECT DISTINCT file FROM glob(?) ORDER BY file', [args.source]
            ).fetchall()]
            if not files:
                raise RuntimeError('No source files matched the source glob.')
            batches = [files[i:i + args.batch_size] for i in range(0, len(files), args.batch_size)]
            manifest = {**specification, 'created_utc': utc_now(),
                        'target_path_at_creation': str(target), 'batches': batches}
            save_json(manifest_path, manifest)
            log(f'Saved manifest: {len(files):,} files in {len(batches):,} batches')
        else:
            log('Using existing source file manifest (no new S3 listing).')

        batches = manifest['batches']
        paths = [output / f'part_{i:06d}.parquet' for i in range(len(batches))]
        pending = [(i, files, path) for i, (files, path) in enumerate(zip(batches, paths))
                   if not path.exists()]
        total = len(batches)
        done = total - len(pending)
        log(f'{done:,}/{total:,} batches already complete; {len(pending):,} remaining.')
        if not pending:
            log('All batches complete.')
            return

        log('Loading target DOI table ...')
        con.execute(TARGET_SQL.format(target=sql_string(target.as_posix())))
        n_targets = con.execute('SELECT count(*) FROM targets').fetchone()[0]
        log(f'{n_targets:,} target DOI rows loaded.')
        start = time.monotonic()
        completed_this_run = 0
        rows_this_run = 0
        for i, files, final_path in pending:
            partial = final_path.with_suffix('.parquet.incomplete')
            partial.unlink(missing_ok=True)
            log(f'Batch {i + 1:,}/{total:,} | {len(files)} source files | starting')
            batch_start = time.monotonic()
            file_list = '[' + ', '.join(sql_string(f) for f in files) + ']'
            query = SELECT_SQL.replace('{files}', file_list)
            statement = COPY_SQL.format(query=query, output=sql_string(partial.as_posix()))
            try:
                result = con.execute(statement).fetchone()
                # Publish a completed file only after COPY returns successfully.
                partial.replace(final_path)
            except BaseException:
                log(f'Batch {i + 1:,} interrupted or failed; rerun to resume here.')
                raise
            rows = int(result[0]) if result else 0
            rows_this_run += rows
            completed_this_run += 1
            done += 1
            elapsed = time.monotonic() - start
            eta = elapsed / completed_this_run * (total - done)
            log(f'Completed {done:,}/{total:,} ({100 * done / total:.2f}%) | '
                f'{rows:,} rows | batch {duration(time.monotonic() - batch_start)} | '
                f'elapsed {duration(elapsed)} | rough ETA {duration(eta)}')

        log(f'Finished. {rows_this_run:,} output rows written this run. Output: {output}')
    finally:
        con.close()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        log('Stopped. Completed batches are preserved; rerun the same command.')
        sys.exit(130)
