import hashlib
import json
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.workflow import run_workflow


def _write_inputs(root):
    citations = pa.table({
        "doi": ["10.1/a", "10.1/b", "10.1/c", "10.1/d", "10.1/e"],
        "authors": [
            '[{"given":"Alice","family":"Lane"}]',
            '[{"given":"Unresolved","family":"Lane"}]',
            '[{"given":"Paz","family":"Lee"}]',
            '[{"given":"Bob","family":"Lane"}]',
            None,
        ],
        "total": [0, 8, 2, 1, None],
    })
    tables = {
        "citations": citations,
        "wgnd": pa.table({"name": ["alice", "bob"], "gender": ["F", "M"]}),
        "ethnea": pa.table({"firstname": ["paz"], "lastname": ["lee"], "Ethnea": ["HISPANIC"]}),
        "fields": pa.table({
            "doi": ["10.1/a", "10.1/a", "10.1/b", "10.1/c"],
            "field_id": pa.array([16, 16, 33, 12], type=pa.uint8()),
        }),
    }
    manifest = root / "inputs.toml"
    entries = []
    for name, table in tables.items():
        path = root / f"{name}.parquet"
        pq.write_table(table, path, row_group_size=2)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        schema = ", ".join(f"{json.dumps(col.name)} = {json.dumps(str(col.type))}" for col in table.schema)
        entries.extend([
            f"[inputs.{name}]",
            f"path = {json.dumps(str(path))}",
            f"sha256 = {json.dumps(digest)}",
            f"rows = {table.num_rows}",
            f"row_groups = {pq.read_metadata(path).num_row_groups}",
            f"schema = {{ {schema} }}",
            "",
        ])
    catalog = root / "openalex_fields.csv"
    catalog.write_text("field_id,field_name,domain_name\n12,Arts and Humanities,Social Sciences\n"
                       "16,Chemistry,Physical Sciences\n33,Social Sciences,Social Sciences\n", encoding="utf-8")
    entries.extend([
        "[inputs.field_catalog]",
        f"path = {json.dumps(str(catalog))}",
        f"sha256 = {json.dumps(hashlib.sha256(catalog.read_bytes()).hexdigest())}",
        "rows = 3",
    ])
    manifest.write_text("\n".join(entries) + "\n", encoding="utf-8")
    config = root / "run.toml"
    config.write_text(
        '[workers]\nfull_wgnd = 1\nmerge_wgnd = 1\nmerge_ethnea = 1\n'
        '[minification]\nrule = "any_resolved_name_association"\n'
        '[expected]\ncitation_rows = 5\nfield_matches = 3\n',
        encoding="utf-8",
    )
    return manifest, config, citations


class WorkflowTests(unittest.TestCase):
    def test_cli_runs_all_stages_on_synthetic_inputs(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            manifest, config, citations = _write_inputs(root)
            output = root / "run"
            result = subprocess.run([
                sys.executable, "-B", "-m", "diversity_research.workflow", "run",
                "--inputs", str(manifest), "--config", str(config), "--output", str(output),
            ], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            audit = json.loads((output / "run_audit.json").read_text(encoding="utf-8"))
            self.assertEqual(json.loads(result.stdout), audit)

            joined = pq.read_table(output / "citations_with_wgnd_ethnea_fields.parquet")
            self.assertTrue(joined.select(citations.column_names).equals(citations))
            self.assertEqual(joined["field"].to_pylist(),
                             ["Chemistry", "Social Sciences", "Arts and Humanities", None, None])
            self.assertEqual(joined["field_id"].to_pylist(), [16, 33, 12, None, None])
            self.assertEqual(audit["field_merge"]["matched_papers"], 3)
            self.assertEqual(audit["field_merge"]["field_catalog_sha256"], audit["inputs"]["field_catalog"]["sha256"])

            minified = pq.read_table(output / "diversity_minified_with_fields.parquet")
            self.assertEqual(minified["total"].to_pylist(), [0, 2, 1])
            self.assertEqual(minified["field"].to_pylist(), ["Chemistry", "Arts and Humanities", None])
            self.assertFalse(set(minified.column_names) & {"doi", "authors", "ethnea_counts"})
            self.assertEqual(audit["minification"], {"input_rows": 5, "retained_rows": 3, "excluded_rows": 2})

    def test_rejects_changed_input_before_creating_a_run(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            manifest, config, citations = _write_inputs(root)
            updated = citations.set_column(citations.schema.get_field_index("total"), "total",
                                           pa.array([1, 8, 2, 1, None]))
            pq.write_table(updated, root / "citations.parquet", row_group_size=2)
            output = root / "output" / "run"
            with self.assertRaisesRegex(ValueError, "SHA-256 differs"):
                run_workflow(manifest, config, output)
            self.assertFalse(output.parent.exists())

    def test_rejects_changed_field_catalog_before_creating_a_run(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            manifest, config, _ = _write_inputs(root)
            catalog = root / "openalex_fields.csv"
            catalog.write_text(catalog.read_text(encoding="utf-8").replace("Chemistry", "Biology"), encoding="utf-8")
            output = root / "output" / "run"
            with self.assertRaisesRegex(ValueError, "SHA-256 differs.*openalex_fields.csv"):
                run_workflow(manifest, config, output)
            self.assertFalse(output.parent.exists())


if __name__ == "__main__":
    unittest.main()
