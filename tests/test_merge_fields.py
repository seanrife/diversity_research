import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.merge_fields import merge_fields
from diversity_research.minify_diversity import minify_diversity


class MergeFieldsTests(unittest.TestCase):
    def test_join_openalex_fields_and_keep_citation_rows(self):
        citations = pa.table({
            "doi": ["10.1/b", "10.1/a", "10.1/conflict", "10.1/unknown", None],
            "authors": ["[]"] * 5,
            "total": [0, 9, 0, 2, 0],
            "male_count": [1, 0, 0, 1, 0],
            "female_count": [0, 1, 0, 0, 0],
            "ethnea_classified_count": [0, 0, 0, 0, 0],
        })
        fields = pa.table({
            "doi": ["10.1/a", "10.1/b", "10.1/b", "10.1/conflict", "10.1/conflict",
                    "10.1/a", "10.1/unknown", None, " ", "10.1/extra"],
            "field_id": pa.array([13, 16, 16, 13, 16, None, 255, 13, 16, 13], type=pa.uint8()),
        })
        with TemporaryDirectory() as directory:
            path = Path(directory)
            base = path / "citations.parquet"
            field_map = path / "doi_field_map.parquet"
            catalog = path / "openalex_fields.csv"
            output = path / "merged.parquet"
            minified = path / "minified.parquet"
            upstream = {b"wgnd_merge_audit": b"{}", b"ethnea_merge_audit": b"{}"}
            with pq.ParquetWriter(base, citations.schema) as writer:
                writer.write_table(citations, row_group_size=2)
                writer.add_key_value_metadata(upstream)
            pq.write_table(fields, field_map, row_group_size=2)
            catalog.write_text('field_id,field_name,domain_name\n'
                               '13,"Biochemistry, Genetics and Molecular Biology",Life Sciences\n'
                               '16,Chemistry,Physical Sciences\n', encoding="utf-8")

            audit = merge_fields(base, field_map, output, field_catalog=catalog)
            merged = pq.read_table(output)
            self.assertTrue(merged.select(citations.column_names).equals(citations))
            self.assertEqual(merged["field"].to_pylist(),
                             ["Chemistry", "Biochemistry, Genetics and Molecular Biology", None, None, None])
            self.assertEqual(merged["field_id"].to_pylist(), [16, 13, None, None, None])
            self.assertEqual(merged["field_id"].type, pa.uint8())
            self.assertEqual(audit["matched_papers"], 2)
            self.assertEqual(audit["unmatched_papers"], 3)
            self.assertEqual(audit["ambiguous_papers"], 1)
            self.assertEqual(audit["invalid_field_rows"], 4)
            self.assertEqual(audit["matched_papers_by_field_id"], {"13": 1, "16": 1})
            metadata = pq.read_metadata(output)
            self.assertEqual(metadata.num_row_groups, 3)
            self.assertEqual(json.loads(metadata.metadata[b"fields_merge_audit"]), audit)
            for key, value in upstream.items():
                self.assertEqual(metadata.metadata[key], value)

            self.assertEqual(minify_diversity(output, minified), 3)
            self.assertEqual(pq.read_table(minified)["field_id"].to_pylist(), [16, 13, None])
            self.assertEqual(pq.read_metadata(minified).metadata[b"fields_merge_audit"],
                             metadata.metadata[b"fields_merge_audit"])

    def test_reject_duplicate_citation_dois_without_publishing(self):
        with TemporaryDirectory() as directory:
            path = Path(directory)
            base, field_map, output = (path / f"{name}.parquet" for name in ("base", "fields", "output"))
            catalog = path / "fields.csv"
            catalog.write_text("field_id,field_name\n12,Arts and Humanities\n", encoding="utf-8")
            pq.write_table(pa.table({"doi": ["10.1/a", "10.1/a"]}), base, row_group_size=1)
            pq.write_table(pa.table({"doi": ["10.1/a"], "field_id": pa.array([12], type=pa.uint8())}), field_map)
            with self.assertRaisesRegex(ValueError, "duplicate DOI"):
                merge_fields(base, field_map, output, field_catalog=catalog)
            self.assertFalse(output.exists())

    def test_refresh_previously_enriched_citations(self):
        with TemporaryDirectory() as directory:
            path = Path(directory)
            base, field_map, output = (path / f"{name}.parquet" for name in ("base", "fields", "output"))
            catalog = path / "fields.csv"
            catalog.write_text("field_id,field_name\n16,Chemistry\n", encoding="utf-8")
            old = pa.table({"doi": ["10.1/a", "10.1/b"], "field": ["Art", "Art"], "field_score": [0.8, 0.7]})
            pq.write_table(old.replace_schema_metadata({b"fields_merge_audit": b"{}"}), base)
            pq.write_table(pa.table({"doi": ["10.1/a"], "field_id": pa.array([16], type=pa.uint8())}), field_map)

            audit = merge_fields(base, field_map, output, field_catalog=catalog)
            refreshed = pq.read_table(output)
            self.assertEqual(refreshed.to_pydict(), {
                "doi": ["10.1/a", "10.1/b"], "field": ["Chemistry", None], "field_id": [16, None],
            })
            self.assertEqual(json.loads(pq.read_metadata(output).metadata[b"fields_merge_audit"]), audit)
            self.assertNotIn(b"fields_merge_audit", refreshed.schema.metadata or {})
            self.assertTrue(pq.read_table(base).equals(old))

    def test_reject_duplicate_catalog_ids(self):
        with TemporaryDirectory() as directory:
            path = Path(directory)
            base, field_map, output = (path / f"{name}.parquet" for name in ("base", "fields", "output"))
            catalog = path / "fields.csv"
            catalog.write_text("field_id,field_name\n12,Arts and Humanities\n12,Chemistry\n", encoding="utf-8")
            pq.write_table(pa.table({"doi": ["10.1/a"]}), base)
            pq.write_table(pa.table({"doi": ["10.1/a"], "field_id": pa.array([12], type=pa.uint8())}), field_map)
            with self.assertRaisesRegex(ValueError, "duplicate field ID 12"):
                merge_fields(base, field_map, output, field_catalog=catalog)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
