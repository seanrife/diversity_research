import json
import stat
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.full_wgnd import run_full, verify_dois
from diversity_research.lib import classify_name, given_name_query, load_wgnd_lookup
from diversity_research.wgnd_pilot import run_pilot, write_results


class LookupTests(unittest.TestCase):
    def test_preserves_unicode_and_compound_names(self):
        lookup = {"maría josé": {"F"}, "maría": {"M"}, "jean-marc": {"M"}, "明": {"F"}}
        for given, expected in ((" MARI\u0301A\tJOSÉ ", "female"),
                                ("Jean-Marc", "male"), ("明", "female")):
            with self.subTest(given=given):
                result = classify_name(given_name_query({"given": given}), lookup)
                self.assertEqual((result.association, result.method), (expected, "exact"))
        self.assertEqual(classify_name(given_name_query({"given": "Maria"}), lookup).status,
                         "unmatched")

    def test_fallback_requires_an_unmatched_full_name(self):
        lookup = {"maria": {"F"}, "maria jo": {"F", "M"}, "maria kay": {"?"}}
        match = classify_name(given_name_query({"given": "Maria Rose"}), lookup)
        self.assertEqual((match.association, match.method), ("female", "first_token"))
        for given, expected in (("Maria Jo", "ambiguous"), ("Maria Kay", "wgnd_unknown")):
            with self.subTest(given=given):
                match = classify_name(given_name_query({"given": given}), lookup)
                self.assertEqual((match.status, match.method), (expected, "exact"))
                self.assertIsNone(match.association)

    def test_leading_initial_and_invalid_entries_are_unresolved(self):
        lookup = {"a": {"F"}, "a. maria": {"F"}, "maria": {"F"}}
        entries = [({"given": "A. Maria"}, "leading_initial"),
                   ({"given": "J.-P."}, "leading_initial"),
                   ({"given": None, "family": "Maria"}, "missing_given"),
                   ({"given": " "}, "missing_given"),
                   ({"given": 23}, "invalid_given"),
                   (None, "invalid_author")]
        for author, status in entries:
            with self.subTest(author=author):
                result = classify_name(given_name_query(author), lookup)
                self.assertEqual(result.status, status)
                self.assertIsNone(result.association)

    def test_conflicting_country_and_source_codes_collapse_per_name(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "wgnd.parquet"
            pq.write_table(pa.table({
                "name": ["Andrea", "andrea", "ANDREA", "Pat", "pat", None, "other"],
                "code": ["IT", "ES", "ES", "IN", "US", "US", "US"],
                "gender": ["M", "F", "F", "?", "M", "F", "M"],
            }), path)
            lookup = load_wgnd_lookup(path, {"andrea", "pat"})
            self.assertEqual(lookup, {"andrea": {"F", "M"}, "pat": {"?", "M"}})
            for name in lookup:
                match = classify_name(given_name_query({"given": name}), lookup)
                self.assertEqual(match.status, "ambiguous")
                self.assertIsNone(match.association)


class PilotTests(unittest.TestCase):
    def test_retains_author_positions_and_counts_missing_payloads(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            wgnd = root / "wgnd.parquet"
            output = root / "results.parquet"
            pq.write_table(pa.table({"name": ["sofia", "luca"], "gender": ["F", "M"]}), wgnd)
            sofia = {"given": "Sofia"}
            luca = {"given": "Luca"}
            pq.write_table(pa.table({
                "doi": ["single", "mixed", "same-author", "empty", "other", "bad", "missing"],
                "authors": [json.dumps([sofia]), json.dumps([sofia, luca]),
                            json.dumps([luca, luca]), "[]", "{}", "{", None],
                "total": [0, 2, 2, 0, 1, 1, 0],
            }), citations, row_group_size=2)

            table, audit = run_pilot(citations, wgnd, group_count=4, rows_per_group=2, seed=17)
            self.assertEqual(table.select(["doi", "author_index", "association"]).to_pylist(), [
                {"doi": "single", "author_index": 0, "association": "female"},
                {"doi": "mixed", "author_index": 0, "association": "female"},
                {"doi": "mixed", "author_index": 1, "association": "male"},
                {"doi": "same-author", "author_index": 0, "association": "male"},
                {"doi": "same-author", "author_index": 1, "association": "male"},
            ])
            self.assertEqual(audit["sampled_rows_with_duplicate_doi"], 0)
            self.assertEqual(audit["sampled_rows_with_missing_doi"], 0)
            self.assertEqual(audit["sampled_rows_with_zero_total"], 3)
            self.assertEqual(audit["author_positions"], audit["output_rows"])
            self.assertEqual(audit["author_payload_counts"], {
                "authors_present": 3, "empty_authors": 1, "invalid_authors": 1,
                "invalid_json": 1, "missing_authors": 1,
            })

            write_results(output, table, audit)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)
            saved = pq.read_table(output)
            self.assertEqual(saved.to_pylist(), table.to_pylist())
            self.assertEqual(json.loads(saved.schema.metadata[b"wgnd_pilot_audit"]), audit)
            with self.assertRaises(FileExistsError):
                write_results(output, table, audit)

    def test_rejects_missing_or_repeated_dois(self):
        cases = [
            (["10.1234/a", None, " "], "2 missing or blank and 0 repeated"),
            (["10.1234/a", " 10.1234/A ", "10.1234/a"], "0 missing or blank and 2 repeated"),
        ]
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            for dois, message in cases:
                with self.subTest(dois=dois):
                    pq.write_table(pa.table({
                        "doi": dois,
                        "authors": ["[]"] * 3,
                        "total": [0, 1, 1],
                    }), citations, row_group_size=1)
                    with self.assertRaisesRegex(ValueError, message):
                        run_pilot(citations, root / "unused.parquet", 3, 1, 17)

    def test_empty_citations_file(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            wgnd = root / "wgnd.parquet"
            pq.write_table(pa.table({
                "doi": pa.array([], type=pa.string()),
                "authors": pa.array([], type=pa.string()),
                "total": pa.array([], type=pa.int64()),
            }), citations)
            pq.write_table(pa.table({"name": ["sofia"], "gender": ["F"]}), wgnd)

            table, audit = run_pilot(citations, wgnd, group_count=1, rows_per_group=1, seed=17)
            self.assertEqual(table.num_rows, 0)
            self.assertEqual(audit["sampled_citation_rows"], 0)


class FullRunTests(unittest.TestCase):
    def test_all_row_groups_match_pilot_and_report_empty_payloads(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            wgnd = root / "wgnd.parquet"
            output = root / "full"
            pq.write_table(pa.table({"name": ["luca", "sofia", "sofia"],
                                     "gender": ["M", "F", "M"]}), wgnd)
            pq.write_table(pa.table({
                "doi": ["10.1/a", "10.1/b", "10.1/c"],
                "authors": ['[{"given":"Luca"},{"given":"Luca"},null]', "[]", '[{"given":"Sofia"}]'],
                "total": [0, 2, 3],
            }), citations, row_group_size=1)

            audit = run_full(citations, wgnd, output, workers=2)
            pilot, _ = run_pilot(citations, wgnd, group_count=3, rows_per_group=1, seed=17)
            self.assertEqual(pq.read_table(output).to_pylist(), pilot.to_pylist())
            self.assertEqual(audit["citation_rows"], audit["unique_dois"])
            self.assertEqual(audit["author_positions"], audit["output_rows"])
            self.assertEqual(audit["output_rows"], 4)
            self.assertEqual(audit["zero_total_rows"], 1)
            self.assertEqual(audit["author_payload_counts"], {"authors_present": 2, "empty_authors": 1})
            self.assertEqual(len(list(output.glob("part-*.parquet"))), 3)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o700)
            self.assertEqual(json.loads((output / "_audit.json").read_text()), audit)
            with self.assertRaises(FileExistsError):
                run_full(citations, wgnd, output, workers=1)

    def test_full_doi_check_detects_cross_group_conflicts(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            pq.write_table(pa.table({"doi": ["10.1/a", " 10.1/A ", None]}),
                           citations, row_group_size=1)
            with self.assertRaisesRegex(ValueError, "1 missing or blank and 1 repeated"):
                verify_dois(citations, root)


if __name__ == "__main__":
    unittest.main()
