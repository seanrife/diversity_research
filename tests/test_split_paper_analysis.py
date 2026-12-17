from collections import Counter
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.split_paper_analysis import SPLITS, run


@unittest.skipUnless(shutil.which("duckdb"), "DuckDB CLI is required")
class PaperAnalysisSplitTests(unittest.TestCase):
    def test_stratified_split_is_reproducible_and_preserves_coverage(self):
        papers = []
        for year, field, size in [(2020, 4, 2), (2020, 4, 0), (None, None, None)]:
            for _ in range(10):
                classified = int(size == 2)
                papers.append({
                    "doi": f"10.1234/{len(papers)}",
                    "year": year, "field_id": field, "field": "Field" if field else None,
                    "author_count": size, "supporting": 0, "contradicting": 0,
                    "mentioning": 0, "total": 0,
                    "gender_classified": classified, "gender_categories": classified,
                    "gender_pairwise_diversity": None,
                })
        table = pa.Table.from_pylist(papers)
        map_type = pa.map_(pa.string(), pa.int64())
        table = table.append_column(
            "gender_counts",
            pa.array([[("female", 1)] if paper["gender_classified"] else [] for paper in papers], type=map_type),
        )
        for rule in ("ethnicity_top", "ethnicity_singleton"):
            table = table.append_column(f"{rule}_counts", pa.array([[]] * len(papers), type=map_type))
            table = table.append_column(f"{rule}_classified", pa.array([0] * len(papers)))
            table = table.append_column(f"{rule}_categories", pa.array([0] * len(papers)))
            table = table.append_column(f"{rule}_pairwise_diversity", pa.nulls(len(papers), type=pa.float64()))

        with TemporaryDirectory() as work:
            base = Path(work)
            source = base / "source.parquet"
            reversed_source = base / "reversed.parquet"
            pq.write_table(table, source)
            pq.write_table(table.take(list(reversed(range(len(papers))))), reversed_source)
            first, repeat = base / "first", base / "repeat"
            run(source, first, seed=42)
            run(reversed_source, repeat, seed=42)
            seen = set()
            for name, slots in SPLITS.items():
                output = pq.read_table(first / f"{name}.parquet").to_pylist()
                dois = {row["doi"] for row in output}
                repeated = pq.read_table(repeat / f"{name}.parquet", columns=["doi"])
                self.assertEqual(dois, set(repeated["doi"].to_pylist()))
                self.assertTrue(seen.isdisjoint(dois))
                seen.update(dois)
                self.assertEqual(Counter(row["team_size_band"] for row in output),
                                 {band: 2 * len(slots) for band in ("0", "2", "missing")})
                for row in output:
                    self.assertEqual(row["gender_coverage"], 0.5 if row["author_count"] == 2 else None)
                    self.assertEqual(row["gender_count_female"], row["gender_classified"])
                    self.assertIsNone(row["gender_pairwise_diversity"])
                    self.assertEqual(row["total"], 0)
            self.assertEqual(seen, {paper["doi"] for paper in papers})
