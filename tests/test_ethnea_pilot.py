import json
import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.ethnea_pilot import run_pilot, write_results


class EthneaPilotTests(unittest.TestCase):
    def test_lookup_preserves_author_positions_and_unresolved_evidence(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            ethnea = root / "ethnea.parquet"
            output = root / "pilot.parquet"
            names = [
                ("MARÍA JOSÉ", "DE LA CRUZ", "HISPANIC"),
                ("mari\u0301a   josé", "de la cruz", "HISPANIC"),
                ("maria jose", "de la cruz", "ENGLISH"),
                ("j", "martin", "FRENCH"),
                ("j.", "smith", "UNKNOWN"),
                ("j", "smith", "ENGLISH"),
                ("luca", "rossi", "ITALIAN"),
                ("luca", "rossi", "SLAV"),
                ("ana", "martin", "FRENCH-HISPANIC"),
                ("t", "x", "TOOSHORT"),
                ("pat", "lane", "ERROR"),
                ("alex", "ray", None),
            ]
            given, family, codes = zip(*names, strict=True)
            pq.write_table(pa.table({"firstname": given, "lastname": family, "Ethnea": codes}),
                           ethnea, row_group_size=7)
            author_pairs = [
                ("  Mari\u0301a\tJOSÉ ", "de la CRUZ"), ("J.", "Martin"), ("J.", "Smith"),
                ("Luca", "Rossi"), ("Ana", "Martin"), ("T", "X"), ("Pat", "Lane"),
                ("Alex", "Ray"), ("J.P.", "Martin"), ("Maria", "de la Cruz"),
                ("Ana", None), (None, "Martin"), (27, "Martin"),
            ]
            authors = [{"given": given, "family": family} for given, family in author_pairs]
            pq.write_table(pa.table({
                "doi": ["one", "many", "empty", "missing", "bad"],
                "authors": [json.dumps(authors[:1]), json.dumps(authors[1:] + [authors[0], None]),
                            "[]", None, "{"],
                "total": [0, 1, 0, None, 1],
            }), citations, row_group_size=2)

            table, audit = run_pilot(citations, ethnea, 3, 2, 17)
            rows = table.to_pylist()
            self.assertEqual([(row["doi"], row["author_index"]) for row in rows],
                             [("one", 0)] + [("many", index) for index in range(14)])
            self.assertEqual([(row["status"], row["association"], row["match_method"]) for row in rows], [
                ("classified", "HISPANIC", "exact"),
                ("classified", "FRENCH", "undotted_initial"),
                ("ethnea_unknown", None, "exact"),
                ("conflicting_codes", None, "exact"),
                ("dual_code", None, "exact"),
                ("ethnea_too_short", None, "exact"),
                ("ethnea_error", None, "exact"),
                ("missing_ethnea_code", None, "exact"),
                ("unmatched", None, None),
                ("unmatched", None, None),
                ("missing_family", None, None),
                ("missing_given", None, None),
                ("invalid_given", None, None),
                ("classified", "HISPANIC", "exact"),
                ("invalid_author", None, None),
            ])
            self.assertEqual(rows[0]["ethnea_codes"], ["HISPANIC"])
            self.assertEqual(rows[3]["ethnea_codes"], ["ITALIAN", "SLAV"])
            self.assertEqual(rows[4]["ethnea_codes"], ["FRENCH-HISPANIC"])
            self.assertEqual(rows[7]["ethnea_codes"], [None])
            self.assertEqual(audit["sampled_unique_dois"], 5)
            self.assertEqual(audit["sampled_rows_with_zero_total"], 2)
            self.assertEqual(audit["author_positions"], 15)
            self.assertEqual(audit["output_rows"], 15)
            self.assertEqual(audit["classified_by_method"], {"exact": 2, "undotted_initial": 1})
            self.assertEqual(audit["author_payload_counts"], {
                "authors_present": 2, "empty_authors": 1, "missing_authors": 1, "invalid_json": 1,
            })

            write_results(output, table, audit)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)
            saved = pq.read_table(output)
            self.assertEqual(saved.to_pylist(), rows)
            self.assertEqual(json.loads(saved.schema.metadata[b"ethnea_pilot_audit"]), audit)
            with self.assertRaises(FileExistsError):
                write_results(output, table, audit)

    def test_invalid_paper_keys_stop_before_dictionary_lookup(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            pq.write_table(pa.table({
                "doi": ["10.1/a", "  10.1/A ", None, " "],
                "authors": ["[]"] * 4,
                "total": [0, 1, 1, 1],
            }), citations, row_group_size=2)
            with self.assertRaisesRegex(ValueError, "2 missing or blank and 1 repeated"):
                run_pilot(citations, root / "unused.parquet", 2, 2, 17)


if __name__ == "__main__":
    unittest.main()
