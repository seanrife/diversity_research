import json
import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.ethnicolr_pilot import Estimate, _name_key, _score, run_pilot, write_results


class EthnicolrPilotTests(unittest.TestCase):
    def test_keeps_positions_and_deduplicates_model_inputs(self):
        key = ("María José", "de la Cruz")
        unsupported = ("山田", "太郎")
        authors = [
            {"given": "  Mari\u0301a\tJosé ", "family": "de la Cruz"},
            {"given": "María José", "family": "de la  Cruz"},
            {"given": "J.P.", "family": "Martin"},
            {"given": "Alex", "family": " "},
            {"given": unsupported[0], "family": unsupported[1]},
            None,
        ]
        estimates = {
            key: Estimate("scored", "first", 0.7, [("first", 0.7), ("second", 0.3)], ["first", "second"]),
            unsupported: Estimate("unsupported-script"),
        }
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations, output = root / "citations.parquet", root / "pilot.parquet"
            pq.write_table(pa.table({
                "doi": ["10.1/a", "10.1/b", "10.1/c"],
                "authors": [json.dumps(authors), None, "[]"],
                "total": [0, None, 1],
                "field": ["Biology", None, "Medicine"],
            }), citations, row_group_size=1)

            with patch("diversity_research.ethnicolr_pilot._score", return_value=(estimates, {})) as score:
                results, audit = run_pilot(citations, root, 3, 1, 17, device="cuda")
            score.assert_called_once_with([key, unsupported], "wikipedia-full-name", root, device="cuda")
            self.assertEqual(results["doi"].to_pylist(), ["10.1/a"] * 6)
            self.assertEqual(results["author_index"].to_pylist(), list(range(6)))
            self.assertEqual(results["status"].to_pylist(), [
                "scored", "scored", "leading_initial", "missing_family", "unsupported-script", "invalid_author",
            ])
            self.assertEqual(results["top_label"].to_pylist(), ["first", "first", None, None, None, None])
            self.assertEqual(results["class_scores"].to_pylist()[:2], [estimates[key].class_scores] * 2)
            self.assertEqual(results["prediction_set"].to_pylist()[:2], [["first", "second"]] * 2)
            self.assertEqual(audit["sampled_rows_with_zero_total"], 1)
            self.assertEqual(audit["author_positions"], audit["output_rows"])
            self.assertEqual(audit["coverage_by_field"], [{
                "field": "Biology", "author_positions": 6, "scored": 2, "multi_label_prediction_sets": 2,
            }])
            self.assertEqual(audit["author_payload_counts"], {
                "authors_present": 1, "missing_authors": 1, "empty_authors": 1,
            })
            write_results(output, results, audit)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)
            saved = pq.read_table(output)
            self.assertTrue(saved.equals(results))
            self.assertEqual(json.loads(saved.schema.metadata[b"ethnicolr_pilot_audit"]), audit)
            with self.assertRaises(FileExistsError):
                write_results(output, results, audit)

    def test_surname_only_and_invalid_name_parts(self):
        self.assertEqual(_name_key({"family": "Núñez"}, "wikipedia-surname"), (("", "Núñez"), "eligible"))
        self.assertEqual(_name_key({"family": "Núñez"}, "wikipedia-full-name"), (None, "missing_given"))
        self.assertEqual(_name_key({"family": 42}, "wikipedia-surname"), (None, "invalid_family"))

    def test_requires_pinned_local_weights(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(FileNotFoundError, "Missing local model weight"):
                _score([], "wikipedia-full-name", root)
            weight = root / "wiki/lstm/wiki_name_lstm_pt.pt"
            weight.parent.mkdir(parents=True)
            weight.write_bytes(b"different model")
            with self.assertRaisesRegex(ValueError, "SHA-256 differs"):
                _score([], "wikipedia-full-name", root)


if __name__ == "__main__":
    unittest.main()
