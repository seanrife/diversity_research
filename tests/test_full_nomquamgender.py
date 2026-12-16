import json
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa

from diversity_research.full_nomquamgender import OTHER, VARIANTS, _batch, _report, classify, run


def predict(query):
    data = {"élise": (2, 1.), "elise": (2, 1.), "alex": (1, 0.)}
    return [classify(query, data, minimum) for _, minimum in VARIANTS]


def inputs():
    papers = pa.record_batch({
        "doi": ["a", "b", "c", "d"], "authors": ["[]", None,
            json.dumps([{"given":"Élise"}, {"given":"Alex"}]), '[{"given":"J."}]'],
        "author_count": [0, None, 2, 1]})
    keys = dict(doi=["c","c","d"], author_index=[0,1,0])
    w = pa.table(dict(keys, association=[None, "female", None],
                      status=["ambiguous","classified","leading_initial"],
                      match_method=["exact","exact",None]))
    a = pa.table(dict(keys, **{name:[{"association":None}]*3 for name in OTHER}))
    return papers, w, a


class FullNomquamgenderTests(unittest.TestCase):
    def test_fifth_vote_and_empty_papers(self):
        table, totals = _batch(*inputs(), {"élise":1}, predict)
        self.assertEqual(table["four_association"].to_pylist(), ["female","female",None])
        self.assertEqual(table["four_plus_packaged_association"].to_pylist(), ["female",None,None])
        self.assertEqual(table["four_plus_restricted_two_association"].to_pylist(), ["female","female",None])
        report = _report(totals)
        self.assertEqual((report["empty"],report["papers"],report["multi"]), (2,4,1))
        self.assertEqual(report["methods"]["four_plus_packaged"]["complete"]["lost"],1)
        self.assertEqual(report["methods"]["packaged"]["with_pair"]["count"],1)

    def test_zero_positions(self):
        papers,w,a = inputs()
        t, counts = _batch(papers.slice(0,2),w.slice(0,0),a.slice(0,0),{},predict)
        self.assertEqual(len(t),0)
        self.assertEqual(_report(counts)["methods"]["four"]["complete"]["count"],0)

    def test_position_integrity(self):
        papers,w,a = inputs()
        shifted = w.set_column(1,"author_index",pa.array([0,2,0]))
        with self.assertRaisesRegex(ValueError, "author_index"):
            _batch(papers,shifted,a,{},predict)
        with self.assertRaisesRegex(ValueError, "doi"):
            _batch(papers,w,a.set_column(0,"doi",pa.array(["c","d","d"])),{},predict)
        with self.assertRaisesRegex(ValueError, "author count"):
            _batch(papers.set_column(2,"author_count",pa.array([0,None,3,1])),w,a,{},predict)

    def test_no_overwrite(self):
        with tempfile.TemporaryDirectory() as dest:
            with self.assertRaises(FileExistsError):
                run(output=Path(dest))
        with self.assertRaises(ValueError):
            run(workers=0)
