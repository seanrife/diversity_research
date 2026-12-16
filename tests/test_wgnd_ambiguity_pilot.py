from collections import Counter
import unittest

from diversity_research.wgnd_ambiguity_pilot import affiliation_countries, consensus_label, weighted_label


class WGNDAmbiguityPilotTests(unittest.TestCase):
    def test_small_minority_code_can_be_allowed_at_a_fixed_threshold(self):
        self.assertEqual(weighted_label(Counter(F=95, M=5), 20, 0.95), ("female", "added"))
        self.assertEqual(weighted_label(Counter(M=94, F=6), 20, 0.95), (None, "below_minimum_share"))

    def test_unknown_counts_remain_in_the_denominator(self):
        self.assertEqual(weighted_label(Counter({"M": 94, "?": 6}), 20, 0.95),
                         (None, "below_minimum_share"))
        self.assertEqual(weighted_label(Counter(M=19), 20, 0.95), (None, "insufficient_observations"))

    def test_consensus_requires_three_supported_countries_at_the_threshold(self):
        counts = {"US": Counter(M=99, F=1), "GB": Counter(M=100), "CA": Counter(M=19, F=1),
                  "FR": Counter(F=19)}
        label, outcome, evidence = consensus_label(counts, 20, 0.95, 3)
        self.assertEqual((label, outcome), ("male", "added"))
        self.assertEqual(evidence, {"supporting_countries": ["CA", "GB", "US"], "weakest_share": 0.95})
        counts.pop("CA")
        self.assertEqual(consensus_label(counts, 20, 0.95, 3), (None, "insufficient_countries", None))

    def test_consensus_gives_each_eligible_country_a_veto(self):
        counts = {"US": Counter(M=100000), "GB": Counter(M=100), "CA": Counter(M=20), "FR": Counter(F=20)}
        self.assertEqual(consensus_label(counts, 20, 0.95, 3), (None, "no_consensus", None))
        counts["FR"] = Counter({"M": 18, "?": 2})
        self.assertEqual(consensus_label(counts, 20, 0.95, 3), (None, "no_consensus", None))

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
