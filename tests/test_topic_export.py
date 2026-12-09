import sqlite3
import unittest
from contextlib import closing
from pathlib import Path


class TopicExportTests(unittest.TestCase):
    def test_filters_sources_and_levels_and_preserves_matches(self):
        adapter = """
        WITH work_identifiers (work_key, source_provider) AS (
            VALUES ('10.1/a', 'crossref'), ('10.1/a', 'crossref'),
                   ('10.1/b', 'other'), ('10.1/c', NULL)
        ), work_topic_assignments (work_key, category_key, relevance) AS (
            VALUES ('10.1/a', 1, 0.8), ('10.1/a', 2, 0.3), ('10.1/a', 3, 0.9),
                   ('10.1/a', 9, 1.0), ('10.1/b', 1, 0.4), ('10.1/c', 1, 0.7),
                   ('10.1/d', 1, 0.6)
        ), topic_catalog (category_key, topic_label, taxonomy_depth) AS (
            VALUES (1, 'Biology', 0), (2, 'Chemistry', 0), (3, 'Subtopic', 1)
        )
        """
        query = Path(__file__).resolve().parents[1] / "sql/export_fields.sql"
        with closing(sqlite3.connect(":memory:")) as connection:
            result = connection.execute(adapter + query.read_text(encoding="utf-8"))
            self.assertEqual([description[0] for description in result.description],
                             ["doi", "display_name", "score"])
            self.assertCountEqual(result.fetchall(), [
                ("10.1/a", "Biology", 0.8), ("10.1/a", "Biology", 0.8),
                ("10.1/a", "Chemistry", 0.3), ("10.1/a", "Chemistry", 0.3),
            ])


if __name__ == "__main__":
    unittest.main()
