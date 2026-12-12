COPY (
             SELECT
                 replace(w.doi, 'https://doi.org/', '') AS doi,
                 list_transform(
                     w.authorships,
                     lambda a: try_cast(
                         replace(a.author.id, 'https://openalex.org/A', '')
                         AS UBIGINT
                     )
                 ) AS author_ids,
                 list_transform(w.authorships, lambda a: a.raw_author_name) AS raw_author_names
             FROM read_parquet(
                 's3://openalex/data/parquet/works/*/*.parquet'
             ) AS w
             SEMI JOIN target_dois AS t
                 ON w.doi = t.doi
         )
         TO 'doi_authors.parquet'
         (FORMAT PARQUET, COMPRESSION ZSTD);
