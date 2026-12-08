import hashlib
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.merge_wgnd import count_source_authors, merge_citations, summarize_group


def author_positions(dois, indices, associations):
    return pa.table({
        "doi": pa.array(dois, type=pa.string()),
        "author_index": pa.array(indices, type=pa.int64()),
        "association": pa.array(associations, type=pa.string()),
    })


class WGNDMergeTests(unittest.TestCase):
    def test_paper_counts_flags_and_source_fields(self):
        papers = pa.table({
            "doi": ["mixed", "single", "unknown-edge", "no-authors"],
            "authors": ["[{}, {}, {}]", "[{}]", "[{}, {}]", "[]"],
            "year": [2020, None, 2015, 2022],
            "total": [0, 4, 3, None],
        })
        authors = author_positions(
            ["mixed", "mixed", "mixed", "single", "unknown-edge", "unknown-edge"],
            [0, 1, 2, 0, 0, 1], ["male", "female", "female", "female", "female", None],
        )
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.parquet"
            associations = root / "parts"
            output = root / "merged.parquet"
            associations.mkdir()
            pq.write_table(papers, source, row_group_size=2)
            pq.write_table(authors.slice(0, 4), associations / "part-00000.parquet")
            pq.write_table(authors.slice(4), associations / "part-00001.parquet")
            (associations / "_audit.json").write_text(json.dumps({
                "citations_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
                "wgnd_sha256": "fixture",
                "citation_rows": 4,
                "unique_dois": 4,
                "source_row_groups": 2,
                "author_payload_counts": {"authors_present": 3, "empty_authors": 1},
                "output_rows": 6,
                "association_counts": {"male": 1, "female": 4},
            }), encoding="utf-8")

            audit = merge_citations(source, associations, output)
            saved = pq.read_table(output)
            self.assertTrue(saved.select(papers.column_names).equals(papers))
            self.assertEqual(saved["author_count"].to_pylist(), [3, 1, 2, 0])
            self.assertEqual(saved["male_count"].to_pylist(), [1, 0, 0, 0])
            self.assertEqual(saved["female_count"].to_pylist(), [2, 1, 1, 0])
            self.assertEqual(saved["female_first_author"].to_pylist(), [False, True, True, None])
            self.assertEqual(saved["female_last_author"].to_pylist(), [True, True, None, None])
            self.assertEqual(audit["citation_rows"], 4)
            self.assertEqual(audit["papers_without_author_positions"], 1)
            self.assertEqual(audit["source_author_total"], 6)
            self.assertEqual(audit["null_author_counts"], 0)
            self.assertEqual(json.loads(pq.read_metadata(output).metadata[b"wgnd_merge_audit"]), audit)
            with self.assertRaises(FileExistsError):
                merge_citations(source, associations, output)

    def test_invalid_position_keys_fail(self):
        papers = pa.table({"doi": ["a", "b"]})
        cases = [
            (["x"], [0], "absent"),
            (["a"], [1], "start at zero"),
            (["a", "a"], [0, 0], "consecutive"),
            (["a", "a"], [0, 2], "consecutive"),
            (["b", "a"], [0, 0], "source DOI order"),
        ]
        for dois, indices, error in cases:
            with self.subTest(dois=dois, indices=indices):
                with self.assertRaisesRegex(ValueError, error):
                    summarize_group(papers, author_positions(dois, indices, [None] * len(dois)),
                                    pa.array([0, 0], type=pa.int64()))

    def test_empty_author_part_keeps_all_papers(self):
        papers = pa.table({"doi": ["a", "b"]})
        merged, stats = summarize_group(papers, author_positions([], [], []), pa.array([0, None], type=pa.int64()))
        self.assertEqual(merged["author_count"].to_pylist(), [0, None])
        self.assertEqual(merged["male_count"].to_pylist(), [0, 0])
        self.assertEqual(merged["female_count"].to_pylist(), [0, 0])
        self.assertEqual(merged["female_first_author"].to_pylist(), [None, None])
        self.assertEqual(merged["female_last_author"].to_pylist(), [None, None])
        self.assertEqual(stats["papers_with_author_positions"], 0)

    def test_counts_source_entries_without_deduplication(self):
        payloads = pa.chunked_array([['[{"given":"Alex"},{"given":"Alex"},{}]', "[]"],
                                     [None, "null", "{}", "["]], type=pa.string())
        self.assertEqual(count_source_authors(payloads).to_pylist(), [3, 0, None, None, None, None])

    def test_counts_must_agree_for_each_doi(self):
        papers = pa.table({"doi": ["a", "b"]})
        authors = author_positions(["a", "b"], [0, 0], ["male", None])
        with self.assertRaisesRegex(ValueError, "differs from the source authors array"):
            summarize_group(papers, authors, pa.array([2, 0], type=pa.int64()))


if __name__ == "__main__":
    unittest.main()
