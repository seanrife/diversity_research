import unittest

import numpy as np

from diversity_research.gender_evidence import paired_changes


class PairedEvidenceTests(unittest.TestCase):
    def test_additional_votes_cover_names_and_expose_disagreements(self):
        original = np.array([[0, 0], [0, -1], [0, 1], [0, 0]])
        updated = np.array([[1, 0], [1, -1], [1, 1], [-1, 0]])
        result = paired_changes((original, original), (updated, updated),
                                np.array([1, 1, 1, 0]), np.array([0, 1, 1, 2]), 4)
        self.assertEqual(result["reference"], {"gained": 1, "lost": 1, "gained_errors": 0, "lost_errors": 1})
        self.assertEqual(result["pilot"], {"gained": 2, "lost": 1, "gained_complete": 2, "lost_complete": 1})

    def test_group_interval_resamples_paired_papers(self):
        original = np.zeros((4, 1), dtype=int)
        updated = np.array([[1], [0], [-1], [0]])
        result = paired_changes((original, original), (updated, updated), np.ones(4),
                                np.arange(4), 4, group_sizes=[2, 2])
        self.assertEqual(result["pilot"]["group_net_complete"], [1, 1])
        self.assertEqual(result["pilot"]["group_bootstrap_interval_pp"], [50., 50.])

    def test_full_scan_keeps_keys_and_counts_disagreements_and_empty_papers(self):
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        import pyarrow as pa
        import pyarrow.parquet as pq
        from diversity_research import full_gender_evidence as full

        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            wgnd, authority = root / "wgnd", root / "authority"
            wgnd.mkdir()
            authority.mkdir()
            citations = root / "papers.parquet"
            pq.write_table(pa.table({"doi": ["one", "two", "empty"], "author_count": [2, 1, 0],
                                     "authors": ['[{"given":"Jane A."},{"given":"Bob"}]',
                                                 '[{"given":"Jane"}]', '[]']}), citations)
            keys = {"doi": ["one", "one", "two"], "author_index": [0, 1, 0]}
            pq.write_table(pa.table({**keys, "association": [None, "male", None],
                                     "status": ["ambiguous", "classified", "ambiguous"],
                                     "match_method": ["first_token", "exact", "exact"]}), wgnd / "part-00000.parquet")
            methods = {m: [{"association": v} for v in [None, "male", "male"]]
                       for m in ("genni", "sexmac", "ssngender")}
            pq.write_table(pa.table({**keys, **methods}), authority / "part-00000.parquet")
            with patch.multiple(full, CITATIONS=citations, WGND=wgnd, AUTHORITY=authority):
                full.init_worker({"jane": 1})
                try:
                    result = full.measure_group(0)
                finally:
                    full._citations.close()
                    full.lookup.cache_clear()
            self.assertEqual([result[k] for k in ("papers", "empty", "positions", "wgnd_votes_added")], [3, 1, 3, 2])
            self.assertEqual([result[k] for k in ("gained", "lost", "gained_complete", "lost_complete")], [1, 1, 1, 1])
