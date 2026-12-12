import csv
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.prepare_openalex_refresh import prepare_refresh


class PrepareOpenAlexRefreshTests(unittest.TestCase):
    def test_targets_only_remaining_author_positions_and_handles_mixed_evidence(self):
        complete = {"given": "María José", "family": "de la Cruz"}
        incomplete = {"given": "M.", "family": "de la Cruz"}
        found = {"author_id": "A17", "display_name": "María José de la Cruz", "orcid": None}
        missing = {"author_id": None, "display_name": None, "orcid": None}
        rows = [
            ("10.1/untargeted", [complete], None),
            ("10.1/already-complete", [complete], [found]),
            ("10.1/recovered", [], [found]),
            ("10.1/variants", [incomplete], [found]),
            ("10.1/mixed,byline", [incomplete, {"given": "R.", "family": "Ali"}], [found, missing]),
            ("10.1/no-byline", [], None),
            ("10.1/repeated-profile", [incomplete, incomplete], [found, found]),
            ("10.1/unequal-counts", [incomplete, complete], [found]),
        ]
        with TemporaryDirectory() as directory:
            root = Path(directory)
            merged = root / "merged.parquet"
            overlay = root / "overlay.parquet"
            targets = root / "target_dois.csv"
            output = root / "round2"
            pq.write_table(pa.table({"doi": [doi for doi, _, _ in rows],
                                     "authors": [json.dumps(authors) for _, authors, _ in rows],
                                     "openalex_authors": [profiles for _, _, profiles in rows]}),
                           merged, row_group_size=2)
            sha256 = hashlib.sha256(merged.read_bytes()).hexdigest()
            recovered = pa.table({"doi": ["10.1/recovered"], "authors": [json.dumps([complete])]})
            pq.write_table(recovered.replace_schema_metadata({
                "openalex_byline_recovery_audit": json.dumps({"source_sha256": sha256}),
            }), overlay)
            with targets.open("w", encoding="utf-8", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(["doi"])
                writer.writerows([doi] for doi, _, _ in rows[1:])

            result = prepare_refresh(merged, overlay, targets, output)
            self.assertEqual(result["counts"], {
                "original_targets_checked": 7, "already_complete_dois": 1, "already_recovered_dois": 1,
                "remaining_dois": 5, "initial_raw_byline_dois": 4, "dois_with_profile_targets": 2,
                "row_groups_selected": 4, "distinct_profile_ids": 1,
            })
            self.assertEqual(pq.read_table(output / "profile_ids.parquet")["author_id"].to_pylist(), [17])
            self.assertEqual(pq.read_table(output / "unresolved_dois.parquet").to_pylist(), [
                {"doi": doi, "needs_raw_byline": i > 0} for i, (doi, _, _) in enumerate(rows[3:])
            ])
            pilot = prepare_refresh(merged, overlay, targets, root / "pilot", max_row_groups=2)
            self.assertEqual(pilot["counts"]["remaining_dois"], 1)
            self.assertEqual(pilot["input_sha256"], {})
            with self.assertRaises(FileExistsError):
                prepare_refresh(merged, overlay, targets, output)
            targets.write_text("doi\n10.1/unequal-counts\n10.1/variants\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "does not reconcile"):
                prepare_refresh(merged, overlay, targets, root / "wrong-order")
            self.assertFalse((root / "wrong-order").exists())
