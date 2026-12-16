"""Source isolation experiments. Neither the public score nor its source count may reach the models."""
import json
import subprocess
from collections import defaultdict
import numpy as np
from unidecode import unidecode

from inputs import DATA, DIR, digest
from features import select, code, BASE
from models import candidates, vote, decide
from diversity_research.lib import name_query, normalize_name

CIVIL=frozenset(range(1,22))
RESTRICTED=CIVIL|{22,23,24,33,34}


def verify_extra(fetch=False):
    for name,info in json.loads((DIR/"extra.json").read_text()).items():
        p=DATA/name
        if fetch and not p.exists():
            with p.open("xb") as f:
                subprocess.run(["curl","-fsSL","--max-time","180",info["url"]],stdout=f,check=True)
        if digest(p)!=info["sha256"]:
            raise ValueError(f"Changed input {name}")


def source_mean(values,allowed):
    shares=[]
    for s in sorted(values,key=int):
        if int(s) not in allowed:
            continue
        m,f=values[s]["m"],values[s]["f"]
        if min(m,f)<0 or not (m+f)>0:
            raise ValueError("Invalid source mass")
        shares.append(f/(m+f))
    return (round(sum(shares)/len(shares),3),len(shares)) if shares else None


def isolate(records,original):
    verify_extra()
    x={k:v for k,v in original.items() if not k.startswith("nom")}
    tokens=[tuple(unidecode(k).lower().strip() for k in name_query(r.given).candidates) for r in records]
    wanted={v for q in tokens for v in q}
    source=json.loads((DATA/"nom_sources.json").read_text())
    for key,group in [("nom",RESTRICTED),("national",CIVIL)]:
        # Filter before choosing a key as well as before averaging. An excluded row cannot block fallback.
        lookup={s:v for s in sorted(wanted) if s in source and (v:=source_mean(source[s],group))}
        match=np.array([select(lookup,c) or (np.nan,0) for c in tokens])
        x[key],x[key+"_sources"]=match.T
    del source
    wiki=defaultdict(set)
    with (DATA/"wiki_NamesOut.txt").open() as f:
        for line in f:
            name,label=line.rstrip("\r\n").split("\t")
            key=normalize_name(name)
            if key in wanted:
                wiki[key].add(label)
    x["wiki"]=np.array([code(select(wiki,c) or set()) for c in tokens])
    return x


def mean_available(*scores):
    x=np.stack(scores)
    n=np.isfinite(x).sum(axis=0)
    return np.divide(np.nansum(x,axis=0),n,out=np.full(len(n),np.nan),where=n>0)


def revised(x,keys,train,y):
    hard,soft=candidates(x,keys,train,y)
    hard["wiki_audit"]=x["wiki"]
    # Independent ablations. National data may overlap WGND. Treat agreement as dependent.
    cols=[x[k] for k in BASE]
    soft["national"]=x["national"]
    soft["multiple_lists"]=np.where(x["nom_sources"]>=2,x["nom"],np.nan)
    soft["gov_blend"]=mean_available(x["national"],x["gov_equal"])
    soft["no_vote"]=mean_available(x["nom"],x["gov_equal"])
    soft["no_nom"]=mean_available(soft["vote_fraction"],x["gov_equal"])
    soft["no_Genni"]=mean_available(x["nom"],x["gov_equal"],
        np.where(vote([cols[0],*cols[2:]])==0,np.nan,(vote([cols[0],*cols[2:]])+1)/2))
    for k in ("national","multiple_lists","gov_blend","no_vote","no_nom","no_Genni"):
        for q in (90,95,99):
            hard[f"{k}_{q}"]=decide(soft[k],q/100)
    for q in (90,95,99):
        hard[f"no_dissent_{q}"]=np.where(
            (np.stack(cols).max(axis=0)>0)&(np.stack(cols).min(axis=0)<0),0,hard[f"pooled_scores_{q}"])
        hard[f"listed_pair_{q}"]=vote([hard[f"nom_{q}"], x["genni"]])
        hard[f"gov_pair_{q}"]=vote([hard[f"national_{q}"],x["genni"]])
    return hard,soft
