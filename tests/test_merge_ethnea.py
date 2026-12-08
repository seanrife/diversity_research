import hashlib
import json
import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.ethnea_pilot import run_pilot
from diversity_research.merge_ethnea import AUDIT_KEY, merge_ethnea


class MergeEthneaTests(unittest.TestCase):
    def test_merge_matches_pilot_and_preserves_papers(self):
        with TemporaryDirectory() as folder:
            path = Path(folder)
            citations = path / "citations.parquet"
            wgnd = path / "wgnd.parquet"
            ethnea = path / "ethnea.parquet"
            output = path / "merged.parquet"
            authors = [
                {"given": "Mari\u0301a", "family": "De la Cruz"},
                {"given": "J.", "family": "Martin"},
                {"given": "Luca", "family": "Rossi"},
                {"given": "Ana", "family": "Martin"},
                {"given": "a", "family": "b"},
            ]
            papers = pa.table({
                "doi": ["single", "mixed", "homogeneous", "empty", "missing"],
                "authors": [json.dumps(authors[:1]), json.dumps(authors),
                            json.dumps(authors[:1] * 2), "[]", None],
                "total": [0, 5, 2, 0, None],
            })
            pq.write_table(papers, citations, row_group_size=2)
            upstream = {
                "citation_rows": 5,
                "source_row_groups": 3,
                "source_author_total": 8,
                "citations_sha256": hashlib.sha256(citations.read_bytes()).hexdigest(),
            }
            wgnd_papers = papers.append_column("author_count", pa.array([1, 5, 2, 0, None]))
            wgnd_papers = wgnd_papers.append_column("female_count", pa.array([1, 2, 2, 0, 0]))
            with pq.ParquetWriter(wgnd, wgnd_papers.schema) as writer:
                writer.write_table(wgnd_papers, row_group_size=2)
                writer.add_key_value_metadata({"wgnd_merge_audit": json.dumps(upstream)})
            pq.write_table(pa.table({
                "firstname": ["María", "mari\u0301a", "j", "luca", "luca", "ana", "a"],
                "lastname": ["de la cruz", "de la cruz", "martin", "rossi", "rossi", "martin", "b"],
                "Ethnea": ["HISPANIC", "HISPANIC", "FRENCH", "ITALIAN-SLAV", "SLAV-ITALIAN",
                           "FRENCH-HISPANIC", "TOOSHORT-ERROR"],
            }), ethnea, row_group_size=4)

            result = merge_ethnea(citations, wgnd, ethnea, output, workers=2)
            _, pilot_audit = run_pilot(citations, ethnea, 3, 2, 1)
            self.assertEqual(result["status_counts"], pilot_audit["status_counts"])
            self.assertEqual(result["classified_by_method"], pilot_audit["classified_by_method"])
            self.assertEqual(result["author_positions"], 8)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)
            with pq.ParquetFile(output) as file:
                actual = file.read()
                self.assertEqual(file.num_row_groups, 3)
                self.assertEqual(json.loads(file.metadata.metadata[AUDIT_KEY]), result)
                self.assertEqual(json.loads(file.metadata.metadata[b"wgnd_merge_audit"]), upstream)
            self.assertTrue(actual.select(wgnd_papers.column_names).equals(wgnd_papers))
            self.assertEqual(actual["ethnea_counts"].to_pylist(), [
                [("HISPANIC", 1)], [("FRENCH", 1), ("HISPANIC", 1)],
                [("HISPANIC", 2)], [], None,
            ])
            self.assertEqual(actual["ethnea_classified_count"].to_pylist(), [1, 2, 2, 0, None])
            self.assertEqual(actual["ethnea_ambiguous_count"].to_pylist(), [0, 2, 0, 0, None])
            with self.assertRaises(FileExistsError):
                merge_ethnea(citations, wgnd, ethnea, output, workers=2)


if __name__ == "__main__":
    unittest.main()
