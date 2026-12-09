import sqlite3
import unittest
from contextlib import closing
from pathlib import Path


class CitationExportTests(unittest.TestCase):
    def test_keeps_matching_crossref_rows_and_stored_counts(self):
        adapter = """
        WITH work_identifiers (work_key, source_provider, author_payload, publication_year) AS (
            VALUES ('10.1/a', 'crossref', '[{"given":"Ada"}]', 2018),
                   ('10.1/b', 'crossref', NULL, 2019), ('10.1/c', 'other', '[]', 2020),
                   ('10.1/d', NULL, '[]', 2020), ('10.1/e', 'crossref', '[]', 2020),
                   ('10.1/f', 'crossref', '[]', NULL)
        ), statement_summaries (work_key, support_count, contrast_count, mention_count, statement_count) AS (
            VALUES ('10.1/a', 2, 1, 3, 9), ('10.1/b', 0, 0, 0, 0), ('10.1/c', 1, 1, 1, 3),
                   ('10.1/d', 1, 1, 1, 3), ('10.1/f', NULL, 0, 1, NULL), ('10.1/g', 1, 0, 1, 2)
        )
        """
        query = Path(__file__).resolve().parents[1] / "sql/export_citations.sql"
        with closing(sqlite3.connect(":memory:")) as connection:
            result = connection.execute(adapter + query.read_text(encoding="utf-8"))
            self.assertEqual([column[0] for column in result.description],
                             ["doi", "authors", "year", "supporting", "contradicting", "mentioning", "total"])
            self.assertCountEqual(result.fetchall(), [
                ("10.1/a", '[{"given":"Ada"}]', 2018, 2, 1, 3, 9),
                ("10.1/b", None, 2019, 0, 0, 0, 0),
                ("10.1/f", "[]", None, None, 0, 1, None),
            ])


if __name__ == "__main__":
    unittest.main()
