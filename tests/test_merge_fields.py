import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.merge_fields import merge_fields
from diversity_research.minify_diversity import minify_diversity


class MergeFieldsTests(unittest.TestCase):
    def test_rank_topics_and_keep_citation_rows(self):
        citations = pa.table({
            "doi": ["10.1/b", "10.1/a", "10.1/c", "10.1/unscored", None],
            "authors": ["[]"] * 5,
            "total": [0, 9, 0, 2, 0],
            "male_count": [1, 0, 0, 1, 0],
            "female_count": [0, 1, 0, 0, 0],
            "ethnea_classified_count": [0, 0, 0, 0, 0],
        })
        fields = pa.table({
            "doi": ["10.1/a", "10.1/b", "10.1/a", "10.1/b", "10.1/b", "10.1/b",
                    "10.1/a", "10.1/unscored", None, "10.1/extra"],
            "display_name": ["Biology", "History", "Art", "Chemistry", "Chemistry", " ",
                             "Invalid", "Unscored", "Missing DOI", "Extra"],
            "score": [0.4, 0.9, 0.7, 0.9, 0.9, 0.99, float("inf"), None, 0.6, 0.75],
        })
        with TemporaryDirectory() as directory:
            path = Path(directory)
            base = path / "citations.parquet"
            topics = path / "fields.parquet"
            output = path / "merged.parquet"
            minified = path / "minified.parquet"
            upstream = {b"wgnd_merge_audit": b"{}", b"ethnea_merge_audit": b"{}"}
            with pq.ParquetWriter(base, citations.schema) as writer:
                writer.write_table(citations, row_group_size=2)
                writer.add_key_value_metadata(upstream)
            pq.write_table(fields, topics, row_group_size=2)

            audit = merge_fields(base, topics, output)
            merged = pq.read_table(output)
            self.assertTrue(merged.select(citations.column_names).equals(citations))
            self.assertEqual(merged["field"].to_pylist(), ["Chemistry", "Art", None, None, None])
            self.assertEqual(merged["field_score"].to_pylist(), [0.9, 0.7, None, None, None])
            self.assertEqual(audit["matched_papers"], 2)
            self.assertEqual(audit["unmatched_papers"], 3)
            self.assertEqual(audit["invalid_field_rows"], 4)
            metadata = pq.read_metadata(output)
            self.assertEqual(metadata.num_row_groups, 3)
            self.assertEqual(json.loads(metadata.metadata[b"fields_merge_audit"]), audit)
            for key, value in upstream.items():
                self.assertEqual(metadata.metadata[key], value)

            self.assertEqual(minify_diversity(output, minified), 3)
            self.assertEqual(pq.read_table(minified)["field"].to_pylist(), ["Chemistry", "Art", None])
            self.assertEqual(pq.read_metadata(minified).metadata[b"fields_merge_audit"],
                             metadata.metadata[b"fields_merge_audit"])

    def test_reject_duplicate_citation_dois_without_publishing(self):
        with TemporaryDirectory() as directory:
            path = Path(directory)
            base, topics, output = (path / f"{name}.parquet" for name in ("base", "topics", "output"))
            pq.write_table(pa.table({"doi": ["10.1/a", "10.1/a"]}), base, row_group_size=1)
            pq.write_table(pa.table({"doi": ["10.1/a"], "display_name": ["Art"], "score": [0.0]}), topics)
            with self.assertRaisesRegex(ValueError, "duplicate DOI"):
                merge_fields(base, topics, output)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
