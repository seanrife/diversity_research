import json
import unittest

from diversity_research.openalex_byline_pilot import apply_work


class OpenAlexWorkNameTests(unittest.TestCase):
    def setUp(self):
        self.first = {"given": "M.", "family": "García del Río", "affiliation": "Example University"}
        self.second = {"given": "Camille", "family": "Dubois"}
        self.row = {"doi": "10.5555/example", "gaps": [0],
                    "authors": json.dumps([self.first, self.second]),
                    "openalex_authors": [{"author_id": "A123", "orcid": None},
                                         {"author_id": "A456", "orcid": None}]}
        self.work = {"doi": "https://doi.org/10.5555/example", "authorships": [
            {"author": {"id": "https://openalex.org/A123"}, "raw_author_name": "María García del Río"},
            {"author": {"id": "https://openalex.org/A456"}, "raw_author_name": "Camille Dubois"},
        ]}

    def test_fills_compatible_initials_at_same_position(self):
        authors, outcomes, evidence = apply_work(self.row, self.work)
        self.assertEqual(authors, [{**self.first, "given": "María"}, self.second])
        self.assertEqual(outcomes, {0: "newly_usable"})
        self.assertEqual(evidence[0]["previous"], self.first)
        self.assertEqual(evidence[0]["author_index"], 0)

    def test_rejects_same_name_with_different_openalex_id(self):
        self.work["authorships"][0]["author"]["id"] = "https://openalex.org/A789"
        authors, outcomes, evidence = apply_work(self.row, self.work)
        self.assertEqual(authors, [self.first, self.second])
        self.assertEqual(outcomes, {0: "author_id_mismatch"})
        self.assertEqual(evidence, [])

    def test_rejects_conflicting_orcid(self):
        self.row["openalex_authors"][0]["orcid"] = "0000-0002-1825-0097"
        self.work["authorships"][0]["raw_orcid"] = "https://orcid.org/0000-0002-1694-233X"
        _, outcomes, evidence = apply_work(self.row, self.work)
        self.assertEqual(outcomes, {0: "orcid_conflict"})
        self.assertEqual(evidence, [])

    def test_rejects_order_and_count_mismatches(self):
        self.work["authorships"].reverse()
        _, outcomes, _ = apply_work(self.row, self.work)
        self.assertEqual(outcomes, {0: "author_id_mismatch"})
        self.work["authorships"].pop()
        _, outcomes, _ = apply_work(self.row, self.work)
        self.assertEqual(outcomes, {0: "author_count_mismatch_or_truncated"})

    def test_keeps_initials_unresolved(self):
        self.work["authorships"][0]["raw_author_name"] = "M. García del Río"
        _, outcomes, evidence = apply_work(self.row, self.work)
        self.assertEqual(outcomes, {0: "no_usable_name_part"})
        self.assertEqual(evidence, [])
