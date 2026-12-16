"""Freeze a development choice and code. Only evaluate a matching, previously sealed study."""
import argparse
import csv
from datetime import datetime, timezone
import json
import os
from pathlib import Path

from inputs import DIR, digest
from round2 import compare
from diagnostics import diagnostics, frontier
from evaluate import export

SEAL = DIR/"lock.json"


def inventory(root):
    deps = [Path("src/diversity_research")/(name+".py") for name in
            ("lib","ethnea_pilot","wgnd_ambiguity_pilot","gender_evidence","gender_trialist_validation")]
    deps += [*DIR.glob("*.py"), DIR/"selection.R", DIR/"inputs.json", DIR/"extra.json",
             DIR/"protocol.md", DIR/"protocol.sha256", Path("poetry.lock"), Path("pyproject.toml")]
    with (root/"round3/screen.csv").open() as file:
        top = next(csv.DictReader(file))
    choice = (root/"round3/choice.txt").read_text().strip()
    if choice!=(top["method"] if int(top["passes"]) else "hybrid"):
        raise ValueError("Inconsistent development choice")
    results = [p for stage in ("round1","round2","checks","round3") for p in (root/stage).iterdir()
               if p.suffix in (".csv",".txt")]
    return dict(choice=choice, files={str(p.resolve().relative_to(Path.cwd())):digest(p) for p in sorted(deps)},
                development={str(p.relative_to(root)):digest(p) for p in sorted(results)})


def verify_lock(root):
    expected = json.loads(SEAL.read_text())["inventory"]
    if expected!=inventory(root):
        raise ValueError("Frozen inputs, code or development results changed. Do not use this as a fresh holdout.")


def verdict(out,choice):
    with (out/"decisions.csv").open() as file:
        rows = [r for r in csv.DictReader(file) if r["method"]==choice]
    all_person = ("paris","paris/novel","nobel","nobel/novel")
    people = {r["panel"]:r for r in rows if r["panel"] in all_person}
    delegations = [r for r in rows if r["panel"].startswith("paris/group/")]
    if set(people)!=set(all_person) or not delegations:
        raise ValueError("Missing external panels")
    def meets(r,metric,threshold):
        return bool(r["coverage"] and r[metric] and float(r["coverage"])>=.5 and float(r[metric])<=threshold)
    return dict(method=choice,
                person_screens={name:meets(r,"upper95",.02) for name,r in people.items()},
                delegations=len(delegations),
                below_coverage=sum(float(r["coverage"])<.50 for r in delegations),
                above_risk=sum(bool(r["risk"]) and float(r["risk"])>.05 for r in delegations),
                failing_groups=[r["panel"] for r in delegations if not meets(r,"risk",.05)],
                representative_author_validation=False)


def validate(root,seal=False):
    if (root/"external").exists():
        raise FileExistsError("Preserving external evaluation")
    if seal:
        data = dict(frozen_utc=datetime.now(timezone.utc).isoformat(),inventory=inventory(root))
        with SEAL.open("x") as f:
            json.dump(data,f,indent=2)
            f.write("\n")
        return
    verify_lock(root)
    out,choice,hard,soft,sub,y,keys,cohort,meta,owner,records,runtime,x = compare(True,root)
    export(out/"development_frontier.csv",frontier(root/"round3"))
    (out/"runtime.json").write_text(json.dumps(runtime,indent=2)+"\n")
    diagnostics(out,choice,hard,soft,sub,y,keys,cohort,meta,owner,records,x,True)
    (out/"verdict.json").write_text(json.dumps(verdict(out,choice),indent=2)+"\n")


if __name__=="__main__":
    os.umask(0o077)
    ap = argparse.ArgumentParser()
    ap.add_argument("--root",type=Path,default=DIR/"results")
    ap.add_argument("--seal",action="store_true",help="Create the original study seal once, before validation")
    flags = ap.parse_args()
    validate(flags.root,flags.seal)
