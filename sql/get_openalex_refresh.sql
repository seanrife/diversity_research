INSTALL httpfs;
LOAD httpfs;

COPY (
    WITH profiles AS (
        SELECT try_cast(regexp_extract(id, '/A([0-9]+)$', 1) AS UBIGINT) AS author_id,
               display_name_alternatives
        FROM read_parquet('s3://openalex/data/parquet/authors/*/*.parquet')
    )
    SELECT p.author_id, p.display_name_alternatives
    FROM profiles AS p
    SEMI JOIN read_parquet('profile_ids.parquet') AS t USING (author_id)
)
TO 'author_name_variants.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);

COPY (
    WITH targets AS (
        SELECT 'https://doi.org/' || doi AS url
        FROM read_parquet('unresolved_dois.parquet')
        WHERE needs_raw_byline
    )
    SELECT replace(w.doi, 'https://doi.org/', '') AS doi, w.id AS work_id,
           list_transform(w.authorships, lambda a: {
               'author_id': try_cast(regexp_extract(a.author.id, '/A([0-9]+)$', 1) AS UBIGINT),
               'raw_author_name': a.raw_author_name
           }) AS authorships
    FROM read_parquet('s3://openalex/data/parquet/works/*/*.parquet') AS w
    SEMI JOIN targets AS t ON w.doi = t.url
)
TO 'work_raw_bylines.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
