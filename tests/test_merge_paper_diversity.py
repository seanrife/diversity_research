import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.full_wgnd import _sha256
from diversity_research.merge_paper_diversity import run


@unittest.skipUnless(shutil.which("duckdb"), "DuckDB CLI is required")
class PaperDiversityTests(unittest.TestCase):
    def fixture(self, root, duplicate=False):
        citations = root/"citations.parquet"
        gender = root/"gender.parquet"
        ethnicity = root/"ethnicity.parquet"
        pq.write_table(pa.table(dict(doi=list("abcde"), year=[2020]*5, total=[0,7,3,None,1],
            supporting=[0]*5, contradicting=[0]*5, mentioning=[0]*5, author_count=[0,3,2,1,None],
            field_id=[None,11,11,11,11],field=[None,"field","field","field","field"])),citations)
        keys = dict(doi=["b","b","b","c","c","d"], author_index=[0,1,2,0,1,0])
        pq.write_table(pa.table(dict(keys,packaged_association=["female","male",None,"female","female",None])),gender)
        if duplicate:
            keys["author_index"]=[0,1,2,0,0,0]
        pq.write_table(pa.table(dict(keys, status=["scored"]*5+["unmatched"],
            top_label=["X","Y","X","X","X",None],
            prediction_set=[["X"],["Y","X"],["X"],["X"],["X"],None])).take([5,0,3,4,1,2]),ethnicity)
        sha = _sha256(citations)
        reports = [
            dict(citations_sha256=sha, papers=5, positions=6, methods={"packaged":{
                "positions":{"count":4},"any_papers":{"count":2},
                "complete":{"count":1},"with_pair":{"count":2}}}),
            dict(citations_sha256=sha,citation_rows=5,author_positions=6,
                 status_counts={"scored":5},multi_label_prediction_sets=1),
        ]
        for path,report in zip((gender,ethnicity),reports,strict=True):
            folder=path.with_suffix("")
            folder.mkdir()
            (folder/"_audit.json").write_text(json.dumps(report))
        return citations,gender,ethnicity

    def test_counts_and_missingness(self):
        with TemporaryDirectory() as directory:
            root=Path(directory)
            report=run(*self.fixture(root), root/"out", partitions=4)
            table=pq.read_table(root/"out"/"papers.parquet")
            rows={r["doi"]:r for r in table.to_pylist()}
            self.assertEqual(table.num_rows,5)
            self.assertEqual(report["counts"]["zero_total_papers"],1)
            self.assertEqual(rows["a"]["total"],0)
            self.assertEqual(rows["a"]["gender_counts"],[])
            self.assertIsNone(rows["a"]["gender_pairwise_diversity"])
            self.assertEqual(rows["b"]["gender_counts"],[("female",1),("male",1)])
            self.assertEqual(rows["b"]["gender_pairwise_diversity"],1)
            self.assertAlmostEqual(rows["b"]["ethnicity_top_pairwise_diversity"],2/3)
            self.assertEqual(rows["b"]["ethnicity_singleton_pairwise_diversity"],0)
            self.assertEqual(rows["c"]["gender_pairwise_diversity"],0)
            self.assertIsNone(rows["d"]["total"])
            self.assertIsNone(rows["d"]["ethnicity_top_pairwise_diversity"])
            self.assertIsNone(rows["e"]["author_count"])

    def test_duplicate_positions_abort(self):
        import subprocess
        with TemporaryDirectory() as directory:
            root=Path(directory)
            with self.assertRaises(subprocess.CalledProcessError):
                run(*self.fixture(root,duplicate=True),root/"out",partitions=2)
            self.assertFalse((root/"out").exists())
