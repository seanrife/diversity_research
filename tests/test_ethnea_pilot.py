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

    def test_authority_methods_keep_conflicting_and_unaligned_source_evidence(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            source = root / "authority.parquet"
            pq.write_table(pa.table({
                "name": ["ANA DE LA CRUZ", "Ana de la Cruz", "A de la Cruz", "Pat Lane", "Pat Lane",
                         "J Martin", "Joe Smith", "J Smith"],
                "EthnicSeer": ["SPA", "SPA", "ENG", "FRN", "ENG", "XXX", "ENG", "ENG"],
                "prop": [0.7, 0.8, 0.9, 0.8, 0.6, 0.3, 0.9, 0.8],
                "firstname": ["Ana"] * 3 + ["Pat", "Pat", "J", "J.", "J"],
                "lastname": ["de la Cruz"] * 3 + ["Lane", "Lane", "Martin", "Smith", "Smith"],
                "Ethnea": ["HISPANIC"] * 3 + ["FRENCH", "ENGLISH", "FRENCH", "UNKNOWN", "ENGLISH"],
                "Genni": ["F", "F", "F", "F", "M", "M", "-", "M"],
                "SexMac": ["mostly_female"] * 3 + ["female", "andy", "male", None, "male"],
                "SSNgender": ["-", "-", "-", "M", "-", "M", "-", "M"],
            }), source, row_group_size=3)
            pq.write_table(pa.table({
                "doi": ["10.1/a", "10.1/b"],
                "authors": [json.dumps([{"given": "ANA", "family": "de la Cruz"}]), json.dumps([
                    {"given": "Pat", "family": "Lane"}, {"given": "J.", "family": "Martin"},
                    {"given": "J.", "family": "Smith"}, {"given": None, "family": "Smith"},
                ])],
                "total": [0, 1],
                "field_id": [12, None],
            }), citations)

            results, audit = run_pilot(citations, source, 1, 2, 17, include_authority_methods=True)
            baseline, _ = run_pilot(citations, source, 1, 2, 17)
            self.assertTrue(results.select(baseline.column_names).equals(baseline))
            rows = results.to_pylist()
            self.assertEqual(rows[0]["genni"], {"association": "female", "status": "classified", "source_codes": ["F"]})
            self.assertEqual(rows[0]["ssngender"], {"association": None, "status": "no_prediction", "source_codes": ["-"],
                                                    "match_method": "exact"})
            self.assertEqual(rows[0]["sexmac"], {"association": None, "status": "ambiguous_code",
                                                 "source_codes": ["mostly_female"], "match_method": "exact"})
            self.assertEqual(rows[0]["ethnicseer"], {
                "association": "SPA", "status": "classified", "source_codes": ["SPA"],
                "evidence": [
                    {"code": "SPA", "prop": 0.7, "input_name_matches": True},
                    {"code": "SPA", "prop": 0.8, "input_name_matches": True},
                    {"code": "ENG", "prop": 0.9, "input_name_matches": False},
                ],
            })
            self.assertEqual(rows[1]["genni"]["status"], "conflicting_codes")
            self.assertIsNone(rows[1]["genni"]["association"])
            self.assertEqual(rows[1]["ssngender"]["status"], "mixed_source_codes")
            self.assertEqual(rows[1]["ethnicseer"]["status"], "conflicting_codes")
            self.assertEqual(rows[2]["match_method"], "undotted_initial")
            self.assertEqual(rows[2]["ethnicseer"]["status"], "no_prediction")
            self.assertEqual(rows[3]["match_method"], "exact")
            self.assertEqual(rows[3]["genni"]["status"], "no_prediction")
            self.assertEqual(rows[3]["sexmac"]["status"], "leading_initial")
            self.assertEqual(rows[3]["ethnicseer"]["status"], "input_name_mismatch")
            self.assertEqual(rows[4]["ethnicseer"]["status"], "missing_given")
            self.assertEqual(rows[4]["ethnicseer"]["evidence"], [])
            self.assertEqual(audit["author_positions"], 5)
            self.assertEqual(audit["sampled_rows_with_zero_total"], 1)
            self.assertEqual(audit["authority_status_counts"]["genni"], {
                "classified": 2, "conflicting_codes": 1, "no_prediction": 1, "missing_given": 1,
            })
            self.assertEqual(audit["authority_status_counts_by_field_id"]["12"]["genni"], {"classified": 1})
            self.assertEqual(audit["authority_status_counts_by_field_id"]["missing"]["ethnicseer"], {
                "conflicting_codes": 1, "no_prediction": 1, "input_name_mismatch": 1, "missing_given": 1,
            })

    def test_given_name_methods_pool_surnames_and_follow_wgnd_lookup_order(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            source = root / "authority.parquet"
            pq.write_table(pa.table({
                "firstname": ["ZOE\u0308", "Kim", "Kim", "Jo", "Jo Marie"],
                "lastname": [None, "Lane", "Chen", "Lee", "Ng"],
                "Ethnea": ["UNKNOWN", "ENGLISH", "CHINESE", "ENGLISH", "UNKNOWN"],
                "Genni": ["-", "F", "M", "F", "-"],
                "SexMac": ["female", "female", "male", "female", "andy"],
                "SSNgender": ["F", "F", "F", "F", "-"],
                "EthnicSeer": ["XXX", "ENG", "CHI", "ENG", "XXX"],
                "name": ["Zoë", "Kim Lane", "Kim Chen", "Jo Lee", "Jo Marie Ng"],
                "prop": [0.2, 0.8, 0.9, 0.8, 0.2],
            }), source)
            pq.write_table(pa.table({
                "doi": ["10.1/a"], "total": [0],
                "authors": [json.dumps([
                    {"given": "  Zoë  ", "family": None}, {"given": "Kim", "family": "Lane"},
                    {"given": "Kim", "family": "Different"}, {"given": "Jo Anne", "family": "Black"},
                    {"given": "Jo Marie", "family": "Different"}, {"given": "J. Anne", "family": "Black"},
                ])],
            }), citations)

            results, audit = run_pilot(citations, source, 1, 1, 17, include_authority_methods=True)
            rows = results.to_pylist()
            self.assertEqual(rows[0]["ssngender"]["association"], "female")
            self.assertEqual(rows[0]["genni"]["status"], "missing_family")
            self.assertEqual(rows[1]["sexmac"], rows[2]["sexmac"])
            self.assertEqual(rows[1]["sexmac"]["status"], "conflicting_codes")
            self.assertEqual(rows[1]["ssngender"]["association"], "female")
            self.assertEqual(rows[1]["genni"]["association"], "female")
            self.assertEqual(rows[2]["genni"]["status"], "unmatched")
            self.assertEqual(rows[3]["sexmac"]["match_method"], "first_token")
            self.assertEqual(rows[3]["sexmac"]["association"], "female")
            self.assertEqual(rows[4]["sexmac"]["match_method"], "exact")
            self.assertEqual(rows[4]["sexmac"]["status"], "ambiguous_code")
            self.assertEqual(rows[4]["ssngender"]["status"], "no_prediction")
            self.assertIsNone(rows[5]["sexmac"]["match_method"])
            self.assertEqual(rows[5]["sexmac"]["status"], "leading_initial")
            self.assertEqual(audit["authority_name_keys"]["sexmac"], "given_name")


if __name__ == "__main__":
    unittest.main()
