from collections import Counter
import json
import unittest

import pyarrow as pa

from diversity_research.prepare_final_citations import _apply_group


class FinalBylineInputTests(unittest.TestCase):
    def setUp(self):
        self.dois = ["10.5555/a", "10.5555/b", "10.5555/c"]
        self.initial = json.dumps([{"given": "E.", "family": "Wong"}])
        self.openalex = json.dumps([{"given": "Emily", "family": "Wong"}])
        self.orcid = json.dumps([{"given": "Emily Jane", "family": "Wong"}])
        self.base = pa.table({"doi": self.dois, "authors": [self.initial, "[]", self.openalex], "total": [1, 2, 3]})
        self.fields = pa.table({"doi": self.dois, "author_count": [1, 0, 1],
                                "field_id": pa.array([17, None, 13], type=pa.uint8()),
                                "field": ["Example", None, "Example field"]})

    def test_merges_updates_in_order_and_preserves_citation_and_field_rows(self):
        records = iter([
            {"row_index": 8, "doi": self.dois[0], "stage": 1, "authors_original": self.initial,
             "authors": self.openalex, "author_count": 1},
            {"row_index": 8, "doi": self.dois[0], "stage": 2, "authors_original": self.openalex,
             "authors": self.orcid, "author_count": 1},
            {"row_index": 9, "doi": self.dois[1], "stage": 0, "authors_original": "[]",
             "authors": self.openalex, "author_count": 1},
            {"row_index": 11},
        ])
        counts = Counter()
        rows, next_update, updated_dois = _apply_group(self.base, self.fields, 8, next(records), records, counts)
        self.assertEqual(rows["authors"].to_pylist(), [self.orcid, self.openalex, self.openalex])
        self.assertEqual(rows["author_count"].to_pylist(), [1, 1, 1])
        self.assertEqual(rows["doi"].to_pylist(), self.dois)
        self.assertEqual(rows["total"].to_pylist(), [1, 2, 3])
        self.assertEqual(rows["field_id"].to_pylist(), [17, None, 13])
        self.assertEqual(next_update, {"row_index": 11})
        self.assertEqual(updated_dois, 2)
        self.assertEqual(counts, {0: 1, 1: 1, 2: 1})

    def test_rejects_a_stale_prior_byline_and_a_changed_existing_author_count(self):
        update = {"row_index": 0, "doi": self.dois[0], "stage": 1, "authors_original": "[]",
                  "authors": self.openalex, "author_count": 1}
        with self.assertRaisesRegex(ValueError, "preceding byline"):
            _apply_group(self.base, self.fields, 0, update, iter(()), Counter())
        update.update(authors_original=self.initial, author_count=2)
        with self.assertRaisesRegex(ValueError, "number of positions"):
            _apply_group(self.base, self.fields, 0, update, iter(()), Counter())
