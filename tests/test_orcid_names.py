import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.fetch_orcid_bigquery import DEFAULT_SNAPSHOT, _query, _save_results, fetch
from diversity_research.full_wgnd import _sha256
from diversity_research.orcid_names import apply_names, prepare, valid_orcid


_A = "0000-0002-1825-0097"
_B = "0000-0001-5109-3700"


def _profile(author_id, name, key):
    return {"author_id": author_id, "display_name": name, "orcid": key}


class OrcidNamesTests(unittest.TestCase):
    def test_prepare_and_apply_orcid_names(self):
        initial = {"given": "J.", "family": "Smith", "orcid": f"https://orcid.org/{_A}", "affiliation": "University"}
        another_initial = {"given": "R.", "family": "de la Cruz"}
        aligned = _profile("A20", "R. de la Cruz", _B)
        rows = [
            ("10.1/already-complete", [{"given": "Jane", "family": "Smith"}], None),
            ("10.1/direct", [initial], None),
            ("10.1/aligned", [another_initial], [aligned]),
            ("10.1/partial", [initial, another_initial], None),
            ("10.1/missing-byline", [], [_profile("A19", "J. Smith", _A), aligned]),
            ("10.1/conflicting-id", [initial], [_profile("A19", "J. Smith", _B)]),
            ("10.1/conflicting-name", [{**initial, "family": "Jones"}], None),
            ("10.1/duplicate", [initial, initial], None),
            ("10.1/invalid", [{**initial, "orcid": _A[:-1] + "0"}], None),
        ]
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "citations.parquet"
            targets = root / "targets.parquet"
            pq.write_table(pa.table({"doi": [doi for doi, _, _ in rows],
                                     "authors": [json.dumps(authors) for _, authors, _ in rows],
                                     "openalex_authors": [profiles for _, _, profiles in rows]}),
                           source, row_group_size=3)
            pq.write_table(pa.table({"doi": [doi for doi, _, _ in rows]}), targets)
            prepared = root / "prepared"
            audit = prepare(source, targets, prepared)
            self.assertEqual(audit["counts"]["dois_with_links"], 5)
            self.assertEqual(audit["counts"]["already_complete_dois"], 1)
            self.assertEqual((prepared / "orcid_ids.csv").read_text(), f"orcid\n{_B}\n{_A}\n")
            names = root / "orcid_names.csv"
            names.write_text(f"orcid,given,family\n{_A},Jane,Smith\n{_B},Rita María,de la Cruz\n", encoding="utf-8")
            out = root / "enriched.parquet"
            result = apply_names(prepared, names, out)
            self.assertEqual(result["counts"]["newly_complete_dois"], 3)
            self.assertEqual(result["counts"]["papers_changed"], 4)
            self.assertEqual(result["counts"]["positions_changed"], 5)
            changed = {r["doi"]: r for r in pq.read_table(out).to_pylist()}
            self.assertEqual(json.loads(changed["10.1/direct"]["authors"]), [{**initial, "given": "Jane"}])
            self.assertEqual(json.loads(changed["10.1/partial"]["authors"])[1], another_initial)
            self.assertEqual([a["orcid"] for a in json.loads(changed["10.1/missing-byline"]["authors"])], [_A, _B])
            self.assertEqual(valid_orcid("0000-0002-1694-233x"), "0000-0002-1694-233X")
            self.assertIsNone(valid_orcid(_A[:-1] + "0"))
            with self.assertRaises(FileExistsError):
                apply_names(prepared, names, out)

    def test_round2_names_remove_completed_positions_from_orcid_targets(self):
        third = "0000-0002-1694-233X"
        originals = [
            [{"given": "J.", "family": "Smith", "orcid": _A}],
            [{"given": "R.", "family": "Patel", "orcid": _B},
             {"given": "M.", "family": "de la Cruz", "orcid": third}],
        ]
        updated = [[{**originals[0][0], "given": "Jane"}],
                   [{**originals[1][0], "given": "Rita"}, originals[1][1]]]
        dois = ["10.1/completed", "10.1/partially-completed"]
        original_payloads = [json.dumps(byline) for byline in originals]
        with TemporaryDirectory() as folder:
            root = Path(folder)
            source, targets, round2 = (root / f"{name}.parquet" for name in ("citations", "targets", "updates"))
            pq.write_table(pa.table({"doi": dois, "authors": original_payloads, "openalex_authors": [None, None]}), source)
            pq.write_table(pa.table({"doi": dois}), targets)
            updates = pa.table({"doi": dois, "authors_original": original_payloads,
                                "authors": [json.dumps(byline) for byline in updated]})
            audit = {"pilot_groups": None, "counts": {"papers_changed": 2},
                     "input_sha256": {str(p): _sha256(p) for p in (source, targets)}}
            pq.write_table(updates.replace_schema_metadata({"openalex_round2_audit": json.dumps(audit)}), round2)

            result = prepare(source, targets, root / "prepared", round2_updates=round2)
            self.assertEqual(result["counts"]["round2_updates_applied"], 2)
            self.assertEqual(result["counts"]["already_complete_dois"], 1)
            self.assertEqual((root / "prepared/orcid_ids.csv").read_text(), f"orcid\n{third}\n")
            row, = pq.read_table(root / "prepared/orcid_plan.parquet").to_pylist()
            self.assertEqual(json.loads(row["authors"]), updated[1])
            self.assertEqual([item["author_index"] for item in row["positions"]], [1])


def _schema():
    def field(name, *children):
        return {"name": name, "type": "RECORD", "fields": children} if children else {"name": name, "type": "STRING"}
    return [field("orcid_identifier", field("path")), field("person", field("name", field("visibility"),
            field("given_names", field("content")), field("family_name")))]


class BigQueryOrcidTests(unittest.TestCase):
    def test_query_uses_discovered_schema_and_limits_to_public_names(self):
        sql = _query(_schema(), DEFAULT_SNAPSHOT, "project-a.orcid_temp.target_ids")
        self.assertIn("p.`person`.`name`.`given_names`.`content`", sql)
        self.assertIn("p.`person`.`name`.`family_name`", sql)
        self.assertIn("LOWER(p.`person`.`name`.`visibility`) = 'public'", sql)
        self.assertIn("p.`orcid_identifier`.`path` = t.orcid", sql)
        self.assertIn("HAVING COUNT(DISTINCT TO_JSON_STRING(STRUCT(c.given AS given, c.family AS family))) = 1", sql)
        self.assertIn("COUNT(*) OVER () AS total_rows", sql)
        with self.assertRaisesRegex(ValueError, "visibility"):
            no_visibility = _schema()
            no_visibility[1]["fields"][0]["fields"] = no_visibility[1]["fields"][0]["fields"][1:]
            _query(no_visibility, DEFAULT_SNAPSHOT, "project-a.orcid_temp.target_ids")

    def test_fetch_uploads_id_only_csv_and_checks_result_cardinality(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            ids = root / "orcid_ids.csv"
            ids.write_text(f"orcid\n{_A}\n{_B}\n", encoding="utf-8")
            (root / "target_audit.json").write_text(json.dumps({"orcid_ids_sha256": _sha256(ids)}), encoding="utf-8")
            output = root / "results"

            def run_command(command, **kwargs):
                if "query" in command:
                    self.assertIn("--maximum_bytes_billed=1000", command)
                    kwargs["stdout"].write(f"orcid,given,family,total_rows\n{_A},Jane,Smith,1\n".encode())
                elif "load" in command:
                    self.assertEqual(Path(command[-1]), ids)

            with (patch("diversity_research.fetch_orcid_bigquery.shutil.which", return_value="bq"),
                  patch("diversity_research.fetch_orcid_bigquery.subprocess.check_output", side_effect=[
                      '{"location":"US"}', '{"location":"US"}', json.dumps({"schema": {"fields": _schema()}})]),
                  patch("diversity_research.fetch_orcid_bigquery.subprocess.run", side_effect=run_command) as bq):
                audit = fetch(root, output, "project-a", "private_orcid_stage", DEFAULT_SNAPSHOT, 1000, False)
            self.assertEqual(audit["matched_ids"], 1)
            self.assertEqual(bq.call_count, 4)
            with (output / "orcid_names.csv").open(newline="") as stream:
                self.assertEqual(list(csv.reader(stream)), [["orcid", "given", "family"], [_A, "Jane", "Smith"]])
            raw = root / "truncated.csv"
            raw.write_text(f"orcid,given,family,total_rows\n{_A},Jane,Smith,2\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "incomplete"):
                _save_results(raw, root / "incomplete.csv", {_A, _B})
