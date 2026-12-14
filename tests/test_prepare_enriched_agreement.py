import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.prepare_enriched_agreement import prepare


class EnrichedAgreementInputTests(unittest.TestCase):
    def test_applies_updates_in_order_and_retains_the_sample_and_fields(self):
        first, second = "10.5555/first", "10.5555/second"
        blank = "[]"
        initial = json.dumps([{"given": "E.", "family": "Wong"}])
        complete = json.dumps([{"given": "Emily", "family": "Wong"}])
        with TemporaryDirectory() as directory:
            paths = [Path(directory) / f"{name}.parquet" for name in
                     ("fields", "canonical", "recovery", "round2", "orcid", "sample")]
            fields, canonical, recovery, round2, orcid, output = paths
            pq.write_table(pa.table({"doi": [first, second], "authors": [blank, initial], "year": [2001, 2010],
                                     "supporting": [1, 0], "contradicting": [0, 0], "mentioning": [1, 1],
                                     "total": [2, 1], "field_id": [17, None], "field": ["Example", None]}), fields)
            pq.write_table(pa.table({"doi": [first, second], "authors": [blank, initial],
                                     "authors_original": pa.array([None, None], type=pa.string())}), canonical)
            pq.write_table(pa.table({"doi": [first], "authors": [complete], "authors_original": [blank]}), recovery)
            intermediate = json.dumps([{"given": "E.", "family": "Wong", "affiliation": "Example"}])
            pq.write_table(pa.table({"doi": [second], "authors": [intermediate], "authors_original": [initial]}), round2)
            final = json.dumps([{"given": "Emily", "family": "Wong", "affiliation": "Example"}])
            pq.write_table(pa.table({"doi": [second], "authors": [final], "authors_original": [intermediate]}), orcid)
            audit = prepare(output, group_count=1, rows_per_group=2, citations=canonical, fields=fields,
                            updates=(recovery, round2, orcid))
            sample = pq.read_table(output)
            self.assertEqual(sample["doi"].to_pylist(), [first, second])
            self.assertEqual(sample["authors"].to_pylist(), [complete, final])
            self.assertEqual(sample["field_id"].to_pylist(), [17, None])
            self.assertEqual(sample["total"].to_pylist(), [2, 1])
            self.assertEqual(audit["counts"]["original_positions"], 1)
            self.assertEqual(audit["counts"]["enriched_positions"], 2)
            self.assertEqual(audit["counts"]["enriched_complete_bylines"], 2)
