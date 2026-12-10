CREATE TABLE target_dois AS
SELECT DISTINCT
    'https://doi.org/' ||
    lower(trim(replace(doi, 'https://doi.org/', ''))) AS doi
FROM read_csv(
    './data/target_dois.csv',
    columns = {'doi': 'VARCHAR'},
    delim = '\t',
    header = true
)
WHERE doi IS NOT NULL;