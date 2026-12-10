import json
import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.ethnea_pilot import run_pilot
from diversity_research.full_authority import run_full


class FullAuthorityTests(unittest.TestCase):
    def test_full_export_matches_the_pilot_and_reconciles_positions(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "authority.parquet"
            citations = root / "citations.parquet"
            output = root / "export"
            pq.write_table(pa.table({
                "firstname": ["Ana", "Ana"], "lastname": ["Garcia", None],
                "Ethnea": ["HISPANIC", "UNKNOWN"], "Genni": ["F", "-"], "SexMac": ["female", "female"],
                "SSNgender": ["F", "F"], "EthnicSeer": ["SPA", "XXX"],
                "name": ["Ana Garcia", "Ana"], "prop": [0.9, 0.2],
            }), source)
            papers = pa.table({
                "doi": ["10.1/a", "10.1/b", "10.1/c", "10.1/d"],
                "authors": [json.dumps([{"given": "Ana", "family": "Garcia"}, {"given": "Ana"}]),
                            "[]", "invalid", json.dumps([None])],
                "author_count": [2, 0, None, 1], "total": [0, 1, None, 2],
                "field_id": pa.array([12, 12, 16, None], type=pa.uint8()),
            })
            pq.write_table(papers, citations, row_group_size=2)

            pilot, pilot_audit = run_pilot(citations, source, 2, 2, 17, include_authority_methods=True)
            audit = run_full(citations, source, output, workers=2)
            self.assertEqual(audit["unique_dois"], 4)
            self.assertEqual(audit["zero_total_rows"], 1)
            self.assertEqual(audit["author_positions"], 3)
            self.assertEqual(audit["authority_status_counts_by_field_id"], pilot_audit["authority_status_counts_by_field_id"])
            self.assertTrue(pq.read_table(output).equals(pilot))
            self.assertEqual(len(list(output.glob("part-*.parquet"))), 2)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o700)
            self.assertTrue(all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in output.iterdir()))

            bad_citations = root / "bad_citations.parquet"
            pq.write_table(papers.set_column(2, "author_count", pa.array([1, 0, None, 1])), bad_citations)
            bad_output = root / "bad_export"
            with self.assertRaisesRegex(ValueError, "Author count disagrees"):
                run_full(bad_citations, source, bad_output, workers=1)
            self.assertFalse(bad_output.exists())


if __name__ == "__main__":
    unittest.main()
