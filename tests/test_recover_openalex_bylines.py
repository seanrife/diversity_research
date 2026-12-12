import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.recover_openalex_bylines import recover_bylines


class RecoverOpenAlexBylinesTests(unittest.TestCase):
    def test_uses_corroborated_splits_and_original_scite_evidence(self):
        def profile(id_, display, orcid=None):
            return {"author_id": id_, "display_name": display, "orcid": orcid}

        def author(given, family, orcid=None):
            return {"given": given, "family": family, "orcid": orcid}

        first = profile("A1", "de la Cruz, María José")
        second = profile("A2", "Chen Wei")
        conflict = profile("A3", "Lucas Vela Ramos")
        initial = profile("A4", "Jan Nowak")
        orcid = profile("A5", "Alex Smith", "0000-0002-1825-0097")
        rows = [
            ([], None, [second, first]), ([], None, [conflict]), ([], None, [initial]),
            ([], None, [orcid]), ([], None, [profile("A6", None)]),
            ([author("María José", "de la Cruz"), author("Chen", "Wei")], None, [first, second]),
            ([author("Lucas", "Vela Ramos")], None, [conflict]),
            ([author("Lucas Vela", "Ramos")], None, [conflict]),
            ([author("Jan", "Nowak")], [author("J.", "Nowak")], [initial]),
            ([author("Alex", "Smith", "0000-0001-5109-3700")], None, [orcid]),
        ]
        with TemporaryDirectory() as directory:
            source = Path(directory) / "source.parquet"
            output = Path(directory) / "output.parquet"
            pq.write_table(pa.table({
                "doi": [f"10.1/{i}" for i in range(len(rows))],
                "authors": [json.dumps(names) for names, _, _ in rows],
                "authors_original": [json.dumps(original) if original else None for _, original, _ in rows],
                "openalex_authors": [profiles for _, _, profiles in rows],
                "openalex_name_status": ["no_verified_replacement" if names else "citation_byline_unavailable"
                                         for names, _, _ in rows],
            }), source, row_group_size=2)
            self.assertEqual(recover_bylines(source, None, pilot_groups=1)["row_groups_checked"], 1)
            audit = recover_bylines(source, output)
            self.assertEqual(audit["papers_with_all_openalex_display_names"], 4)
            self.assertEqual(audit["papers_recovered"], 1)
            self.assertEqual(audit["conflicting_profile_splits"], 1)
            row, = pq.read_table(output).to_pylist()
            self.assertEqual(row["doi"], "10.1/0")
            self.assertEqual(row["authors_original"], "[]")
            self.assertEqual(row["openalex_name_status"], "openalex_byline_recovered")
            self.assertEqual(json.loads(row["authors"]), [author("Chen", "Wei"), author("María José", "de la Cruz")])
            with self.assertRaises(FileExistsError):
                recover_bylines(source, output)
