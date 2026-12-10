import csv
import json
import stat
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.target_dois import export_target_dois


class TargetDoisTests(unittest.TestCase):
    def test_cli_selects_incomplete_and_unavailable_author_records(self):
        complete = {"given": " María José ", "family": "de la Cruz"}
        inputs = [
            ("10.1/complete", json.dumps([complete])),
            ("10.1/initial,compound", json.dumps([complete, {"given": "J. Marie", "family": "Lee"}, None])),
            ("10.1/empty", "[]"),
            ("10.1/null", None),
            ("10.1/json-null", "null"),
            ("10.1/malformed", "{"),
            ("10.1/invalid-array", "{}"),
            ("10.1/missing-family", json.dumps([{"given": "Min", "family": " \t "}])),
            ("10.1/invalid-given", json.dumps([{"given": 7, "family": "Lee"}])),
            ("10.1/missing-given", json.dumps([{"family": "Lee"}])),
            ("10.1/invalid-entry", "[null]"),
        ]
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            output = root / "out/target_dois.csv"
            dois, payloads = zip(*inputs, strict=True)
            pq.write_table(pa.table({"doi": dois, "authors": payloads}), citations, row_group_size=3)

            result = subprocess.run(
                [sys.executable, "-m", "diversity_research.target_dois", "--citations", str(citations),
                 "--output", str(output)], check=True, capture_output=True, text=True,
            )
            with output.open(encoding="utf-8", newline="") as stream:
                self.assertEqual(list(csv.reader(stream)), [["doi"], *[[doi] for doi in dois[1:]]])
            self.assertEqual(json.loads(result.stdout), {
                "citation_rows": 11, "target_dois": 10, "paper_status_counts": {
                    "complete": 1, "incomplete_author": 5, "empty_authors": 1, "missing_authors": 2,
                    "invalid_json": 1, "invalid_authors": 1,
                },
            })
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)
            with self.assertRaises(FileExistsError):
                export_target_dois(citations, output)

    def test_duplicate_dois_prevent_publication(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            output = root / "target_dois.csv"
            pq.write_table(pa.table({"doi": ["10.1/a", "10.1/A"], "authors": ["[]", "[]"]}),
                           citations, row_group_size=1)

            with self.assertRaisesRegex(ValueError, "1 repeated"):
                export_target_dois(citations, output)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
