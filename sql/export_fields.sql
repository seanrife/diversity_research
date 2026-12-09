SELECT assignment.work_key AS doi,
       category.topic_label AS display_name,
       assignment.relevance AS score
FROM work_topic_assignments AS assignment
INNER JOIN work_identifiers AS work
    ON work.work_key = assignment.work_key
INNER JOIN topic_catalog AS category
    ON category.category_key = assignment.category_key
WHERE category.taxonomy_depth = 0
  AND work.source_provider = 'crossref';
