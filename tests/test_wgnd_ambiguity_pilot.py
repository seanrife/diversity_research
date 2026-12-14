from collections import Counter
import unittest

from diversity_research.wgnd_ambiguity_pilot import affiliation_countries, weighted_label


class WGNDAmbiguityPilotTests(unittest.TestCase):
    def test_small_minority_code_can_be_allowed_at_a_fixed_threshold(self):
        self.assertEqual(weighted_label(Counter(F=95, M=5), 20, 0.95), ("female", "added"))
        self.assertEqual(weighted_label(Counter(M=94, F=6), 20, 0.95), (None, "below_minimum_share"))

    def test_unknown_counts_remain_in_the_denominator(self):
        self.assertEqual(weighted_label(Counter({"M": 94, "?": 6}), 20, 0.95),
                         (None, "below_minimum_share"))
        self.assertEqual(weighted_label(Counter(M=19), 20, 0.95), (None, "insufficient_observations"))

    def test_country_requires_a_unique_compatible_author_at_the_same_position(self):
        authors = [{"given": "Jean", "family": "Roy"}, {"given": "Andrea", "family": "Rossi"}]
        row = {"doi": "10.5555/sample", "openalex_authors": [
            {"author_id": "A123", "display_name": "Jean Roy", "orcid": None},
            {"author_id": "A456", "display_name": "Andrea Rossi", "orcid": None}]}
        work = {"doi": "https://doi.org/10.5555/sample", "authorships": [
            {"author": {"id": "https://openalex.org/A123"}, "countries": ["FR"]},
            {"author": {"id": "https://openalex.org/A456"}, "countries": ["IT", "FR"]}]}
        self.assertEqual(affiliation_countries(row, work, authors), [("FR",), ("FR", "IT")])
        authors[1]["family"] = "Rossi-Bianchi"
        self.assertEqual(affiliation_countries(row, work, authors), [("FR",), ()])
        work["authorships"].reverse()
        self.assertEqual(affiliation_countries(row, work, authors), [(), ()])
