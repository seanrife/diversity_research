"""Run new candidates on development data. See protocol and log."""
import json
import os
import platform
import resource
import sys
from time import perf_counter
import unicodedata
from importlib.metadata import version

import numpy as np
import inputs
from inputs import DIR, SEED, cluster
from features import extract
from models import candidates, PRIOR
from evaluate import references, teams, shortlist, export


def profile(start,parsing,training,feat):
    return dict(seed=SEED,python=platform.python_version(),platform=platform.platform(),
        unicode=unicodedata.unidata_version,packages={p:version(p) for p in ("pandas","pyarrow","numpy","Unidecode")},
        run_seconds=round(perf_counter()-start,3),input_seconds=round(parsing,3),
        predictions_seconds=round(training,3),lookup_on_cache_creation=feat,
        peak_process_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def panels(records, x, keys):
    cohort,groups,y=[np.array([getattr(r,k) for r in records]) for k in ("cohort","group","truth")]
    seen=set(keys[np.isin(cohort,["academic","trialists","physicians","pilot"])])
    unseen=np.array([s not in seen and s!="_" for s in keys])
    slices={}
    for c in sorted(set(cohort)-{"pilot"}):
        mask=cohort==c
        slices[c]=mask
        slices[c+"/no_pair"]=mask&(x["pair_match"]==0)
        if c in ("paris","nobel","lexicon"):
            parsed=mask&np.array([bool(r.given) for r in records])
            slices[c+"/parsed"]=parsed
            slices[c+"/novel"]=parsed&unseen&(x["pair_match"]==0)
        if c in ("academic","paris","nobel","lexicon"):
            for g in sorted(set(groups[mask])):
                part=mask&(groups==g)
                if c!="paris" or part.sum()>=100:
                    slices[c+"/group/"+g]=part
            form=np.array(["absent" if not r.given else "nonASCII" if not r.given.isascii()
                           else "compound" if (" " in r.given or "-" in r.given) else "simple" for r in records])
            for v in sorted(set(form[mask])):
                slices[c+"/form/"+v]=mask&(form==v)
    return slices,cohort,y


def run(stage):
    os.umask(0o077)
    start=perf_counter()
    out=DIR/"results"/stage
    if out.exists():
        raise FileExistsError(f"Preserving results in {out}. Choose a fresh reproduction directory.")
    inputs.verify()
    sample,meta,owners=inputs.papers()
    dev=list(inputs.development())+sample
    keys=np.array([cluster(r.given) for r in dev])
    x,prof=extract(dev,"dev")
    records=dev
    parsing=perf_counter()-start
    subsets,cohort,y=panels(records,x,keys)
    train=(cohort=="academic")&(y>=0)
    t=perf_counter()
    hard,soft=candidates(x,keys,train,y)
    predtime=perf_counter()-t
    out.mkdir(parents=True)
    rows=references(out,hard,soft,subsets,y,keys)
    byline=teams(out,{k:v[cohort=="pilot"] for k,v in hard.items()},meta,owners,np.array([r.group for r in sample]))
    board=shortlist(rows,byline)
    export(out/"screen.csv",board)
    choice=board[0]["method"] if board[0]["passes"] else PRIOR
    print(stage,choice,len(hard),len(soft),flush=True)
    profile_doc=profile(start,parsing,predtime,prof)
    (out/"runtime.json").write_text(json.dumps(profile_doc,indent=2)+"\n")
    return choice


if __name__=="__main__":
    run(sys.argv[1])
