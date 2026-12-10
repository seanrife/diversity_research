import csv
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.agreement_pilot import run_pilot


def _write_input(path, audit_key, cohort, associations, *, method=None):
    audit = {**cohort, "model": method, "class_labels": ["British", "French"]} if method else cohort
    table = pa.Table.from_pylist(associations).replace_schema_metadata({audit_key: json.dumps(audit)})
    pq.write_table(table, path)


class AgreementPilotTests(unittest.TestCase):
    def test_aligns_positions_and_compares_only_shared_label_sets(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations, wgnd, authority, full_name, surname = [root / f"{name}.parquet" for name in (
                "citations", "wgnd", "authority", "full_name", "surname",
            )]
            output = root / "report"
            pq.write_table(pa.table({
                "doi": ["a", "b", "empty"], "authors": ["[{}, {}]", "[{}]", "[]"],
                "field_id": [16, None, 16], "field": ["Chemistry", None, "Chemistry"],
            }), citations)
            cohort = {"seed": 7, "requested_row_groups": 1, "rows_per_group": 3, "sampled_row_groups": [0],
                      "sampled_citation_rows": 3, "author_positions": 3}
            keys = [dict(doi="a", author_index=0), dict(doi="a", author_index=1), dict(doi="b", author_index=0)]
            female = {"association": "female", "status": "classified"}
            male = {"association": "male", "status": "classified"}
            missing = {"association": None, "status": "unmatched"}
            wgnd_rows = [{**key, **result} for key, result in zip(keys, (female, male, missing), strict=True)]
            _write_input(wgnd, "wgnd_pilot_audit", cohort, wgnd_rows[::-1])
            authority_rows = [
                {**key, "association": "ENGLISH", "status": "classified", "genni": genni, "sexmac": female,
                 "ssngender": missing, "ethnicseer": {"association": "ENG", "status": "classified"}}
                for key, genni in zip(keys, (female, female, male), strict=True)
            ]
            _write_input(authority, "ethnea_pilot_audit", cohort, authority_rows)
            for path, model, records in (
                (full_name, "wikipedia-full-name", [("British", ["British"]), ("British", ["British", "French"]), (None, None)]),
                (surname, "wikipedia-surname", [("British", ["British"]), ("French", ["French"]), (None, None)]),
            ):
                rows = [{**key, "status": "scored" if label else "unsupported-script", "top_label": label,
                         "prediction_set": candidates} for key, (label, candidates) in zip(keys, records, strict=True)]
                _write_input(path, "ethnicolr_pilot_audit", cohort, rows, method=model)

            audit = run_pilot(citations, wgnd, authority, full_name, surname, output,
                              group_count=1, rows_per_group=3, seed=7)
            self.assertEqual(audit["author_payload_counts"], {"authors_present": 2, "empty_authors": 1})
            with (output / "pairwise_agreement.csv").open(encoding="utf-8", newline="") as stream:
                rows = list(csv.DictReader(stream))
            all_positions = {(row["method_a"], row["method_b"], row["comparison"]): row
                             for row in rows if row["scope"] == "all"}
            gender = all_positions["wgnd", "genni", "gender"]
            self.assertEqual([gender[key] for key in ("both_resolved", "a_only", "b_only", "neither")], ["2", "0", "1", "0"])
            self.assertEqual(gender["agreement"], "0.5")
            self.assertEqual(gender["cohens_kappa"], "0.0")
            self.assertEqual(all_positions["ethnea", "ethnicseer", "ethnicity_native_labels"]["agreement"], "")
            top_label = all_positions["ethnicolr_full_name", "ethnicolr_surname", "ethnicolr_top_label"]
            singleton = all_positions["ethnicolr_full_name", "ethnicolr_surname", "ethnicolr_singleton"]
            self.assertEqual((top_label["both_resolved"], top_label["agreement"]), ("2", "0.5"))
            self.assertEqual((singleton["both_resolved"], singleton["agreement"], singleton["cohens_kappa"]), ("1", "1.0", ""))
            self.assertTrue(any(row["scope"] == "field" and not row["field_id"] for row in rows))

            full_name_only = root / "full_name_only"
            selected = run_pilot(citations, wgnd, authority, full_name, None, full_name_only,
                                 group_count=1, rows_per_group=3, seed=7)
            self.assertEqual(set(selected["pilots"]), {"wgnd", "authority", "ethnicolr_full_name"})
            with (full_name_only / "pairwise_agreement.csv").open(encoding="utf-8", newline="") as stream:
                selected_rows = list(csv.DictReader(stream))
            self.assertEqual(selected_rows, [row for row in rows if row["method_b"] != "ethnicolr_surname"])

            _write_input(wgnd, "wgnd_pilot_audit", cohort, [wgnd_rows[0], *wgnd_rows[:2]])
            rejected = root / "bad-report"
            with self.assertRaisesRegex(ValueError, "Duplicate"):
                run_pilot(citations, wgnd, authority, full_name, surname, rejected,
                          group_count=1, rows_per_group=3, seed=7)
            self.assertFalse(rejected.exists())


if __name__ == "__main__":
    unittest.main()
