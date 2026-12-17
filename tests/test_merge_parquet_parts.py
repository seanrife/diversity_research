from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.merge_parquet_parts import merge_parquet_parts


class MergeParquetPartsTests(unittest.TestCase):
    def test_preserves_order_nulls_and_nested_values(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            table = pa.table({
                "doi": ["10.0/a", "10.0/a", "10.0/b"],
                "labels": [["A", "B"], [], None],
                "scores": pa.array([[("A", 0.5)], [], None], type=pa.map_(pa.string(), pa.float64())),
            })
            pq.write_table(table.slice(2).replace_schema_metadata({"part":"last"}),
                           directory/"part-unresolved.parquet")
            pq.write_table(table.slice(0, 2).replace_schema_metadata({"part":"first"}),
                           directory/"part-0000.parquet")
            pq.write_table(table, directory/"other.parquet")
            output = directory/"merged.parquet"
            self.assertEqual(merge_parquet_parts(directory, output), (2, 3))
            self.assertEqual(pq.read_table(output).to_pylist(), table.to_pylist())
            self.assertIsNone(pq.read_schema(output).metadata)
            with self.assertRaises(FileExistsError):
                merge_parquet_parts(directory, output)
            self.assertEqual(pq.read_metadata(output).num_rows, 3)

    def test_incompatible_shard_leaves_no_output(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            pq.write_table(pa.table({"id": [1]}), directory/"part-0000.parquet")
            pq.write_table(pa.table({"id": ["two"]}), directory/"part-0001.parquet")
            output = directory/"merged.parquet"
            with self.assertRaisesRegex(ValueError, "Schema differs"):
                merge_parquet_parts(directory, output)
            self.assertFalse(output.exists())
            self.assertEqual(len(list(directory.iterdir())), 2)

    def test_empty_directory_and_empty_parquet_shard(self):
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            output = directory/"merged.parquet"
            with self.assertRaises(FileNotFoundError):
                merge_parquet_parts(directory, output)
            pq.write_table(pa.table({"id": pa.array([], type=pa.int64())}),
                           directory/"part-0000.parquet")
            self.assertEqual(merge_parquet_parts(directory, output), (1, 0))
            self.assertEqual(pq.read_schema(output).field("id").type, pa.int64())
