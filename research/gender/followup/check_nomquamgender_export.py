"""Run the full export on two temporary pilot shards and compare with the pilot command."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from diversity_research.full_nomquamgender import DICTIONARY, INPUTS, run
from diversity_research.lib import decode_authors
from diversity_research.nomquamgender_pilot import digest, run as run_pilot


def check(root):
    base = Path("output/agreement/enriched_pilot")
    expected = run_pilot(base, INPUTS, root/"pilot.parquet")
    source = root/"papers.parquet"
    papers = pq.read_table(base/"citations.parquet")
    counts = [len(decode_authors(raw)[1]) for raw in papers["authors"].to_pylist()]
    papers = papers.append_column("author_count", pa.array(counts))
    pq.write_table(papers, source, row_group_size=1024)
    checksum = digest(source)
    audit = dict(citations_sha256=checksum, citation_export_sha256=checksum,
                 wgnd_sha256=digest(DICTIONARY), citation_rows=len(papers),
                 unique_dois=len(set(papers["doi"].to_pylist())), source_row_groups=2,
                 author_positions=sum(counts), output_rows=sum(counts))
    for name in ("wgnd", "authority"):
        folder = root/name
        folder.mkdir()
        t = pq.read_table(base/(name+".parquet"))
        for group in range(2):
            offset = group*1024
            part = t.slice(sum(counts[:offset]), sum(counts[offset:offset+1024]))
            pq.write_table(part, folder/f"part-{group:05d}.parquet")
        (folder/"_audit.json").write_text(json.dumps(audit))
    actual = run(source, root/"wgnd", root/"authority", INPUTS, root/"out", 2)
    if actual["methods"] != expected["methods"]:
        raise ValueError("Coverage differs from pilot")
    old = pq.read_table(root/"pilot.parquet")
    new = pq.read_table(root/"out")
    for key in old.column_names:
        if not old[key].equals(new[key]):
            raise ValueError(f"Different values in {key}")
    print(f"Pilot matched across {len(new):,} positions and all seven coverage comparisons.")


if __name__ == "__main__":
    with TemporaryDirectory() as work:
        check(Path(work))
