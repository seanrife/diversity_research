SELECT work.work_key AS doi,
       work.author_payload AS authors,
       work.publication_year AS year,
       summary.support_count AS supporting,
       summary.contrast_count AS contradicting,
       summary.mention_count AS mentioning,
       summary.statement_count AS total
FROM work_identifiers AS work
INNER JOIN statement_summaries AS summary
    ON summary.work_key = work.work_key
WHERE work.source_provider = 'crossref';
