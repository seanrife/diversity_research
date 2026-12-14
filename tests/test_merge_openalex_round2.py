import unittest

from diversity_research.merge_openalex_round2 import _apply


def _profile(i, name, orcid=None):
    return {"author_id": f"A{i}", "display_name": name, "orcid": orcid}


def _raw(i, name):
    return {"author_id": i, "raw_author_name": name}


class OpenAlexRound2Tests(unittest.TestCase):
    def test_printed_names_and_unique_variants_preserve_surnames_and_order(self):
        authors = [{"given": "M.", "family": "de la Cruz", "affiliation": "University"},
                   {"given": "R.", "family": "Patel"}, {"given": "Mei", "family": "Lin"}]
        profiles = [_profile(1, "M. de la Cruz"), _profile(2, "R. Patel"), _profile(3, "Mei Lin")]
        raw = [_raw(1, "de la Cruz, María"), _raw(2, "R. Patel"), _raw(3, "Mei Lin")]
        changed, evidence = _apply(authors, profiles, raw, {1: ["Marta de la Cruz"], 2: ["Ravi Patel"]}, {})
        self.assertEqual(changed, [{**authors[0], "given": "María"}, {**authors[1], "given": "Ravi"}, authors[2]])
        self.assertEqual([item["source"] for item in evidence], ["raw_byline", "profile_alternate"])

    def test_conflicting_ids_and_alternate_names_keep_initials(self):
        authors = [{"given": "J.", "family": "Smith"}]
        profiles = [_profile(1, "J. Smith")]
        self.assertEqual(_apply(authors, profiles, [], {1: ["Jane Smith", "John Smith"]}, {}), (authors, []))
        self.assertEqual(_apply(authors, profiles, [_raw(2, "Jane Smith")], {}, {}), (authors, []))

    def test_unequal_lengths_require_a_unique_two_way_match(self):
        authors = [{"given": "J.", "family": "Smith"}, {"given": "Rita", "family": "Lee"}]
        changed, evidence = _apply(authors, [], [_raw(None, "Jane Smith")], {}, {})
        self.assertEqual(changed, [{"given": "Jane", "family": "Smith"}, authors[1]])
        self.assertEqual(evidence[0]["author_index"], 0)
        repeated = [authors[0], authors[0]]
        self.assertEqual(_apply(repeated, [], [_raw(None, "Jane Smith")], {}, {}), (repeated, []))

    def test_a_missing_byline_requires_corroboration_of_every_position(self):
        raw = [_raw(1, "Jane Smith"), _raw(2, "de la Cruz, María")]
        known = {("A1", "jane smith"): ("Jane", "Smith")}
        self.assertEqual(_apply([], [], raw, {}, known), ([], []))
        known[("A2", "de la cruz, maría")] = ("María", "de la Cruz")
        recovered, evidence = _apply([], [], raw, {}, known)
        self.assertEqual(recovered, [{"given": "Jane", "family": "Smith"},
                                     {"given": "María", "family": "de la Cruz"}])
        self.assertEqual([item["source"] for item in evidence], ["corroborated_raw_byline"] * 2)
