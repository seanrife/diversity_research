COPY (
             SELECT
                 CAST(regexp_extract(f.id, '[0-9]+$') AS UTINYINT)
                     AS field_id,
                 f.display_name AS field_name,
                 f.domain.display_name AS domain_name
             FROM (
                 SELECT unnest(results) AS f
                 FROM read_json_auto(
                     'https://api.openalex.org/fields?per_page=50'
                 )
             )
             ORDER BY field_id
         )
         TO 'openalex_fields.csv'
         (HEADER, DELIMITER ',');