"""Development lock, paired challenges, and one external evaluation using the frozen choice."""
import argparse
import json
import os
from pathlib import Path
from time import perf_counter

import numpy as np

from inputs import DIR, verify, papers, development, external, cluster
from features import extract
from challenge import isolate, revised
from models import PRIOR
from spelling import extend
from evaluate import export, shortlist, teams, references
from study import panels, profile


def prepare(hold=False):
    verify()
    sample,meta,owner=papers()
    records=list(development())+sample
    x,prof=extract(records,"dev")
    if hold:
        verify(True)
        test=list(external())
        x2,prof=extract(test,"external")
        records.extend(test)
        x={k:np.concatenate([a,x2[k]]) for k,a in x.items()}
    keys=np.array([cluster(r.given) for r in records])
    start=perf_counter()
    x=isolate(records,x)
    prof["isolated_tables_seconds"]=round(perf_counter()-start,3)
    subsets,cohort,y=panels(records,x,keys)
    return records,meta,owner,x,keys,prof,subsets,cohort,y


def compare(hold=False, root=DIR/"results", extended=False):
    if hold:
        from validate import verify_lock
        verify_lock(root)
        extended=True
    out=root/("external" if hold else "round3" if extended else "round2")
    if out.exists():
        raise FileExistsError(f"Preserving existing run {out}")
    start=perf_counter()
    records,meta,owner,x,keys,prof,subsets,cohort,y=prepare(hold)
    parsing=perf_counter()-start
    train=(cohort=="academic")&(y>=0)
    # Pass only training labels to the fitting code.
    t=perf_counter()
    hard,soft=revised(x,keys,train,np.where(train,y,-1))
    if extended:
        extend(hard,soft,x,keys,train,np.where(train,y,-1))
    training=perf_counter()-t
    out.mkdir(parents=True)
    focus=("paris","nobel","lexicon") if hold else ("academic","physicians","trialists")
    sub={k:v for k,v in subsets.items() if k.split("/")[0] in focus}
    rows=references(out,hard,soft,sub,y,keys)
    if not hold:
        byline=teams(out,{k:v[cohort=="pilot"] for k,v in hard.items()},meta,owner,
                     np.array([r.group for r in records if r.cohort=="pilot"]))
        # Wiki may have used biographical data for the actual people. Kept only for diagnostics.
        board=shortlist([r for r in rows if r["method"]!="wiki_audit"],byline)
        export(out/"screen.csv",board)
        choice=board[0]["method"] if board[0]["passes"] else PRIOR
        (out/"choice.txt").write_text(choice+"\n")
    else:
        choice=(root/"round3"/"choice.txt").read_text().strip()
    print(out,choice,len(hard),len(soft),flush=True)
    return out,choice,hard,soft,sub,y,keys,cohort,meta,owner,records,profile(start,parsing,training,prof),x


if __name__=="__main__":
    os.umask(0o077)
    ap=argparse.ArgumentParser()
    ap.add_argument("--root",type=Path,default=DIR/"results")
    ap.add_argument("--extended",action="store_true")
    args=ap.parse_args()
    data=compare(root=args.root,extended=args.extended)
    (data[0]/"runtime.json").write_text(json.dumps(data[-2],indent=2)+"\n")
