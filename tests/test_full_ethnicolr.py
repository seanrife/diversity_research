import json
import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.ethnicolr_pilot import Estimate
from diversity_research.full_ethnicolr import run_full


class FullEthnicolrTests(unittest.TestCase):
    def test_scores_distinct_names_and_joins_all_author_positions(self):
        names_seen = []
        scored = Estimate("scored", "first", 0.7, [("first", 0.7), ("second", 0.3)], ["first", "second"])
        decisions = {
            ("María José", "de la Cruz"): scored,
            ("山田", "太郎"): Estimate("unsupported-script"),
        }

        def score(keys, model, model_dir, *, device):
            names_seen.extend(keys)
            return {key: decisions[key] for key in keys}, {"model": model, "device": device}

        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations, output = root / "citations.parquet", root / "output"
            authors = [
                [{"given": "María  José", "family": "de la Cruz"}, None],
                [{"given": "Mari\u0301a José", "family": "de la Cruz"}, {"given": "山田", "family": "太郎"}],
                [{"given": "J.", "family": "Martin"}, {"given": "Alex"}],
            ]
            pq.write_table(pa.table({
                "doi": ["10.1/a", "10.1/b", "10.1/c", "10.1/d"],
                "authors": [*(json.dumps(row) for row in authors), "[]"],
                "total": [0, 1, 2, 3],
            }), citations, row_group_size=1)

            with patch("diversity_research.full_ethnicolr._score", side_effect=score):
                audit = run_full(citations, root, output, device="cuda")
            self.assertCountEqual(names_seen, list(decisions))
            self.assertEqual(audit["output_rows"], 6)
            self.assertEqual(audit["unique_candidate_names"], 2)
            self.assertEqual(audit["eligible_positions"], 3)
            self.assertEqual(audit["zero_total_rows"], 1)
            self.assertEqual(audit["multi_label_prediction_sets"], 2)
            self.assertEqual(audit["device"], "cuda")

            rows = pq.read_table(output).sort_by([("doi", "ascending"), ("author_index", "ascending")]).to_pylist()
            self.assertEqual([(row["doi"], row["author_index"], row["status"]) for row in rows], [
                ("10.1/a", 0, "scored"), ("10.1/a", 1, "invalid_author"),
                ("10.1/b", 0, "scored"), ("10.1/b", 1, "unsupported-script"),
                ("10.1/c", 0, "leading_initial"), ("10.1/c", 1, "missing_family"),
            ])
            self.assertEqual(rows[0]["class_scores"], scored.class_scores)
            self.assertEqual(rows[0]["prediction_set"], scored.prediction_set)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o700)
            self.assertTrue(all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in output.iterdir()))
            self.assertEqual(json.loads((output / "_audit.json").read_text()), audit)
            with self.assertRaises(FileExistsError):
                run_full(citations, root, output)

    def test_empty_authors_preserve_paper_denominator(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations, output = root / "citations.parquet", root / "output"
            pq.write_table(pa.table({"doi": ["10.1/a"], "authors": ["[]"], "total": [0]}), citations)
            with patch("diversity_research.full_ethnicolr._score", return_value=({}, {})) as score:
                audit = run_full(citations, root, output)
            score.assert_called_once_with([], "wikipedia-full-name", root, device="cpu")
            self.assertEqual(audit["citation_rows"], 1)
            self.assertEqual(audit["author_payload_counts"], {"empty_authors": 1})
            self.assertEqual(pq.read_table(output).num_rows, 0)


if __name__ == "__main__":
    unittest.main()
