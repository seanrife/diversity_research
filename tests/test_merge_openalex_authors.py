import json
import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.merge_openalex_authors import merge_authors


class OpenAlexAuthorMergeTests(unittest.TestCase):
    def test_preserves_citation_rows_and_resolves_only_supported_name_parts(self):
        rows = [
            ("10.1/a", [{"given": "M.-J.", "family": "de la Cruz", "affiliation": "University"},
                        {"given": "Ken", "family": "Tanaka"}]),
            ("10.1/b", []),
            ("10.1/c", [{"given": "J.", "family": "Smith"}]),
            ("10.1/d", [{"given": "J.", "family": "Smith"}, {"given": "J.", "family": "Smith"}]),
            ("10.1/e", [{"given": "J.", "family": "Smith", "orcid": "https://orcid.org/0000-0002-1825-0097"}]),
            ("10.1/f", [{"given": "J.", "family": "Smith"}]),
            ("10.1/g", [{"given": "Ken", "family": "Tanaka"}]),
            ("10.1/h", [{"given": "Ken", "family": None}]),
            ("10.1/i", [{"given": "M.", "family": "de la Cruz"}]),
        ]
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations, works, second, names, output = (root / f"{name}.parquet" for name in (
                "citations", "works", "second", "names", "merged",
            ))
            originals = [json.dumps(authors) for _, authors in rows]
            pq.write_table(pa.table({"doi": [doi for doi, _ in rows], "authors": originals,
                                     "total": [0, None, 2, 3, 4, 5, 6, 7, 8]}), citations, row_group_size=3)
            pq.write_table(pa.table({
                "doi": ["https://doi.org/10.1/A", "10.1/b", "10.1/c", "10.1/d", "10.1/e", "10.1/f", "10.1/h", "10.1/i"],
                "author_ids": pa.array([[1, 2], [2, None], [3, 2], [3, 4], [3], [3], [2], [5]], type=pa.list_(pa.uint64())),
            }), works)
            pq.write_table(pa.table({"doi": ["10.1/a", "10.1/f"], "author_ids": [[1, 2], [4]]}), second)
            pq.write_table(pa.table({
                "author_id": ["https://openalex.org/A1", "2", "A3", "4", "5", "A5"],
                "display_name": ["María-José de la Cruz", "Ken Tanaka", "John Smith", "James Smith", "Maria X", "Maria Y"],
                "orcid": [None, None, "0000-0001-5109-3700", None, None, None],
            }), names)

            audit = merge_authors(citations, [works, second], [names], output)
            table = pq.read_table(output)
            self.assertTrue(table.select(["doi", "total"]).equals(pq.read_table(citations, columns=["doi", "total"])))
            self.assertEqual(pq.read_metadata(output).num_row_groups, 3)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)
            self.assertEqual(table["openalex_name_status"].to_pylist(), [
                "supplemented", "citation_byline_unavailable", "author_count_mismatch", "ambiguous_author_match",
                "no_verified_replacement", "conflicting_openalex_bylines", "no_openalex_work", "supplemented",
                "no_verified_replacement",
            ])
            merged = table["authors"].to_pylist()
            self.assertEqual(json.loads(merged[0])[0], {"given": "María-José", "family": "de la Cruz", "affiliation": "University"})
            self.assertEqual(merged[1:7], originals[1:7])
            self.assertEqual(json.loads(merged[7])[0], {"given": "Ken", "family": "Tanaka"})
            self.assertEqual(table["authors_original"].to_pylist(), [originals[0], *[None] * 6, originals[7], None])
            self.assertEqual(table["openalex_authors"][1].as_py(), [
                {"author_id": "A2", "display_name": "Ken Tanaka", "orcid": None},
                {"author_id": None, "display_name": None, "orcid": None},
            ])
            self.assertEqual(table["openalex_authors"][8].as_py()[0]["display_name"], None)
            self.assertEqual(audit["lookup_counts"]["author_positions_supplemented"], 2)
            self.assertEqual(audit["lookup_counts"]["works_conflicting_keys"], 1)
            self.assertEqual(audit["lookup_counts"]["profiles_conflicting_keys"], 1)
            self.assertEqual(json.loads(pq.read_metadata(output).metadata[b"openalex_author_merge_audit"]), audit)
            with self.assertRaises(FileExistsError):
                merge_authors(citations, [works], [names], output)
