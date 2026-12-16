"""Pre-specified uncertainty, selection and source-dependence checks. No model selection."""
import argparse
import csv
import json
import os
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
from unidecode import unidecode

from inputs import DIR, DATA, PILOT, SEED
from challenge import RESTRICTED, CIVIL, revised, source_mean
from models import decide
from evaluate import export, confusion, paired, reliability, team_arrays
from round2 import prepare
from diversity_research.lib import name_query

COMPARATORS = ("hybrid", "stack_95", "WGMS-u1", "WGMS-u2", "nom_90", "multiple_lists_95")
SCORES = ("multiple_lists", "nom", "nom_cal", "stack", "gov_pool", "ssa",
          "vote_fraction", "pooled_scores", "prevalence")


def leave_out(records, baseline, cohort, y, keys, owner, n):
    """Drop inputs before key selection. A single remaining source remains a reason to abstain."""
    queries = [tuple(unidecode(k).lower().strip() for k in name_query(r.given).candidates)
               for r in records]
    wanted = {k for q in queries for k in q}
    table = json.loads((DATA/"nom_sources.json").read_text())
    data = {s:table[s] for s in sorted(wanted) if s in table}
    del table
    options = [("none", set()), ("lists", RESTRICTED-CIVIL), ("UK", {14,15,16}),
               ("Spain", {19,20}), ("SSA_Michael", {1,22})]
    options.extend((str(i), {i}) for i in sorted(RESTRICTED))
    ix = cohort=="academic"
    _, groups = np.unique(keys[ix], return_inverse=True)
    for name, removed in options:
        allowed = RESTRICTED-removed
        lookup = {k:v for k,d in data.items() if (v:=source_mean(d,allowed))}
        matched = [next((lookup[k] for k in q if k in lookup), (np.nan,0)) for q in queries]
        preds = decide(np.array([p if num>=2 else np.nan for p,num in matched]), .90)
        if name=="none" and not np.array_equal(preds,baseline):
            raise ValueError("Source reconstruction failed")
        p = preds[cohort=="pilot"]
        size,f,m = team_arrays(p,owner,n)
        before = baseline[cohort=="pilot"]
        yield dict(removed=name, pilot_assigned=(p!=0).sum(), complete=((size>0)&(f+m==size)).sum(),
                   lost=((before!=0)&(p==0)).sum(), gained=((before==0)&(p!=0)).sum(),
                   reversed=(p*before<0).sum(), **confusion(preds[ix],y[ix],groups))


def complete(p, owner, n):
    size,f,m = team_arrays(p,owner,n)
    return (size>0)&(f+m==size)


def paper_pairs(hard, choice, mask, owner, n):
    a = complete(hard[choice][mask],owner,n)
    pf = pq.ParquetFile(PILOT/"citations.parquet")
    sizes = [pf.metadata.row_group(i).num_rows for i in range(pf.num_row_groups)]
    pf.close()
    if sum(sizes)!=n:
        raise ValueError("Paper counts")
    group = np.repeat(np.arange(len(sizes)), sizes)
    take = np.random.default_rng(SEED).integers(len(sizes),size=(10000,len(sizes)))
    for k in COMPARATORS:
        b = complete(hard[k][mask],owner,n)
        delta = np.bincount(group,weights=a.astype(int)-b.astype(int))
        boot = delta[take].sum(axis=1)/np.asarray(sizes)[take].sum(axis=1)
        lo,hi = np.quantile(boot,[.025,.975])
        yield dict(candidate=choice, comparator=k, papers=n, blocks=len(sizes), draws=len(take),
                   gain=(a&~b).sum(), loss=(b&~a).sum(), delta=delta.sum()/n, lo=lo, hi=hi)


def composition(p):
    """Expected mixed indicator and unequal unordered pair fraction under independence."""
    n = np.isfinite(p).sum(axis=1)
    f = np.nansum(p,axis=1)
    m = n-f
    # Subtract same-position products to retain only distinct pairs.
    cross = f*m-np.nansum(p*(1-p),axis=1)
    unequal = np.divide(2*cross,n*(n-1),out=np.full(len(n),np.nan),where=n>1)
    mixed = 1-np.nanprod(p,axis=1)-np.nanprod(1-p,axis=1)
    return n,np.where(n>1,mixed,np.nan),unequal


def simulate(tag, ids, hard, soft, choice, y, groups):
    """Same team draws for all methods. Independent names and within-source/delegation draws."""
    rng = np.random.default_rng(SEED)
    ix = np.flatnonzero(ids&(y>=0))
    strata, counts = np.unique(groups[ix],return_counts=True)
    for design in ("independent","within_group"):
        for k in (2,5,10):
            if design=="independent":
                sample = rng.choice(ix,size=(10000,k))
            else:
                sizes = rng.multinomial(10000,counts/len(ix))
                sample = np.vstack([rng.choice(ix[groups[ix]==g],size=(s,k))
                                    for g,s in zip(strata,sizes,strict=True)])
            _,truth_m,truth_d = composition(y[sample].astype(float))
            methods = {s:np.where(hard[s]!=0,(hard[s]+1)/2,np.nan)
                       for s in (choice,*COMPARATORS)}
            methods.update({s:soft[s] for s in SCORES})
            for method, pred in methods.items():
                n,m,d = composition(pred[sample])
                is_hard = method in hard
                for policy,use in (("complete",n==k),("available",n>=2)):
                    def avg(a):
                        return a[use].mean() if use.any() else np.nan
                    yield dict(panel=tag, design=design, size=k, draws=len(n), method=method,
                               policy=policy, used=use.sum(), full_mixed=truth_m.mean(),
                               retained_mixed=avg(truth_m), estimated_mixed=avg(m),
                               full_pairs=truth_d.mean(), retained_pairs=avg(truth_d), estimated_pairs=avg(d),
                               low_mixed=(m>0).mean() if is_hard else np.nan,
                               high_mixed=((m>0)|(n<k)).mean() if is_hard else np.nan)


def diagnostics(out, choice, hard, soft, sub, y, keys, cohort, meta, owner, records, x, hold):
    groups = np.array([r.group for r in records])
    tags = ("paris","paris/novel","nobel","nobel/novel") if hold else ("academic","trialists","physicians")
    intervals, calibration, overlap, teams = [], [], [], []
    for tag in tags:
        ix = sub[tag]
        for k in COMPARATORS:
            intervals.append(dict(panel=tag, candidate=choice, comparator=k,
                                  **paired(hard[choice][ix],hard[k][ix],y[ix],keys[ix])))
        common = ix & np.all([np.isfinite(soft[k]) for k in SCORES],axis=0)
        for k in SCORES:
            metrics,_ = reliability(soft[k][common],y[common])
            calibration.append(dict(panel=tag, method=k, **metrics))
        if tag in ("academic","paris","nobel"):
            teams.extend(simulate(tag,ix,hard,soft,choice,y,groups))
    seen = set(keys[np.isin(cohort,["academic","trialists","physicians","pilot"])])
    if hold:
        for tag in ("paris","nobel","lexicon"):
            ix = sub[tag]
            parsed = sub[tag+"/parsed"]
            seen_key = np.isin(keys,list(seen))&(keys!="_")&parsed
            matched = (x["pair_match"]>0)&ix
            overlap.append(dict(panel=tag,records=ix.sum(),parsed=parsed.sum(),
                                unknown=(ix&(y<0)).sum(),prior_keys=seen_key.sum(),
                                authority_pair=matched.sum(),both=(matched&seen_key).sum(),
                                novel=sub[tag+"/novel"].sum()))
        export(out/"overlap.csv",overlap)
    else:
        export(out/"paired_papers.csv",paper_pairs(hard,choice,cohort=="pilot",owner,len(meta)))
        export(out/"source_removal.csv",leave_out(records,hard[choice],cohort,y,keys,owner,len(meta)))
    export(out/"paired.csv",intervals)
    export(out/"shared_scores.csv",calibration)
    export(out/"simulation.csv",teams)


def frontier(source):
    with (source/"screen.csv").open() as file:
        rows = list(csv.DictReader(file))
    # Minimize mismatch and maximize complete papers and benchmark coverage, allowing ties.
    points = np.array([[float(r["risk"] or "nan"),-int(r["complete"]),-float(r["coverage"])] for r in rows])
    for r,p in zip(rows,points,strict=True):
        if np.isfinite(p).all() and not ((points<=p).all(axis=1)&(points<p).any(axis=1)).any():
            yield r


def development_checks(root):
    out = root/"checks"
    if out.exists():
        raise FileExistsError(out)
    choice = (root/"round2/choice.txt").read_text().strip()
    records,meta,owner,x,keys,_,sub,cohort,y = prepare()
    train = (cohort=="academic")&(y>=0)
    hard,soft = revised(x,keys,train,np.where(train,y,-1))
    out.mkdir()
    export(out/"frontier.csv",frontier(root/"round2"))
    diagnostics(out,choice,hard,soft,sub,y,keys,cohort,meta,owner,records,x,False)


if __name__=="__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--root",type=Path,default=DIR/"results")
    development_checks(parser.parse_args().root)
