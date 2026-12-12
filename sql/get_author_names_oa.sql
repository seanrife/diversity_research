COPY (
    WITH requested AS (
        SELECT DISTINCT unnest(author_ids) AS author_id
        FROM read_parquet('data/doi_authors*.parquet')
    ), profiles AS (
        SELECT try_cast(regexp_extract(id, '/A([0-9]+)$', 1) AS UBIGINT) AS author_id,
               display_name, orcid, display_name_alternatives
        FROM read_parquet('s3://openalex/data/parquet/authors/*/*.parquet')
    )
    SELECT p.author_id, p.display_name, p.orcid, p.display_name_alternatives
    FROM profiles AS p
    SEMI JOIN requested AS r USING (author_id)
)
TO 'data/openalex_author_names.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
