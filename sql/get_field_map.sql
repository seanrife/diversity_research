COPY (
             SELECT
                 replace(lower(doi), 'https://doi.org/', '') AS doi,
                 CAST(
                     regexp_extract(primary_topic.field.id, '[0-9]+$')
                     AS UTINYINT
                 ) AS field_id
             FROM read_parquet(
                 's3://openalex/data/parquet/works/*/*.parquet'
             )
             WHERE doi IS NOT NULL
               AND primary_topic.field.id IS NOT NULL
         )
         TO 'doi_field_map.parquet'
         (FORMAT PARQUET, COMPRESSION ZSTD);