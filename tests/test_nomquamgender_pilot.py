import unittest

import numpy as np

from diversity_research.lib import name_query
from diversity_research.nomquamgender_pilot import classify, coverage, restricted_entry, unanimous


class NomquamgenderTests(unittest.TestCase):
    def test_unmatched_and_initials(self):
        for given in (None, "", "J. Alan"):
            self.assertIsNone(classify(name_query(given), {"j.": (2, 1.)}, 1)[0])

    def test_exact_before_fallback_and_cutoffs(self):
        query = name_query("Éva Rose")
        data = {"eva": (2, .90)}
        self.assertEqual(classify(query, data, 2)[:3], ("female", "classified", "first_token"))
        data["eva rose"] = (1, .10)
        self.assertEqual(classify(query, data, 1)[0], "male")
        self.assertEqual(classify(query, data, 2)[1], "insufficient_sources")
        data["eva rose"] = (3, .5)
        self.assertEqual(classify(query, data, 2)[1], "ambiguous")

    def test_source_filter_and_equal_weight(self):
        sources = {"1": {"f": 100, "m": 0}, "34": {"f": 4, "m": 1},
                   "36": {"f": 0, "m": 1000}}
        self.assertEqual(restricted_entry(sources), (2, .9))
        self.assertIsNone(restricted_entry({"26": sources["1"]}))

    def test_dissent_empty_and_single_author(self):
        votes = np.array([[1, -1], [0, 1], [-1, 0]])
        after = unanimous(votes)
        np.testing.assert_array_equal(after, [0, 1, -1])
        report = coverage(after, np.array([1,2,2]), np.array([0,1,2]), votes[:,0])
        self.assertEqual(report["complete"], dict(count=1, gained=1, lost=1))
        self.assertEqual(report["with_pair"]["count"], 1)
