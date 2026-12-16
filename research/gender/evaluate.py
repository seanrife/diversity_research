"""Denominators, paired uncertainty and paper-level measurement diagnostics."""
import csv
from pathlib import Path

import numpy as np
from inputs import SEED


def export(file, rows):
    rows = list(rows)
    if not rows:
        return
    with Path(file).open("w",encoding="utf8",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({k:round(float(v),9) if isinstance(v,(np.floating,float)) and np.isfinite(v)
                             else "" if isinstance(v,(np.floating,float)) else v for k,v in row.items()})


def ratio(x,n):
    return float(x/n) if n else np.nan


def wilson(p,n):
    if not n:
        return np.nan
    z=1.6448536269514722
    return (p+z*z/(2*n)+z*np.sqrt(p*(1-p)/n+z*z/(4*n*n)))/(1+z*z/n)


def confusion(pred,y,groups):
    valid=y>=0
    assigned=pred!=0
    use=valid&assigned
    err=use&(pred!=2*y-1)
    nc=np.bincount(groups[use])
    n=use.sum()
    neff=ratio(n*n,nc@nc) if n else 0.
    risk=ratio(err.sum(),n)
    result=dict(records=len(y),known=valid.sum(),assigned=n,unknown_assigned=(~valid&assigned).sum(),
                mismatches=err.sum(),coverage=ratio(n,valid.sum()),risk=risk,
                failure=ratio(valid.sum()-n+err.sum(),valid.sum()),
                effective_n=neff,upper95=wilson(risk,neff))
    for code,label in enumerate(("M","F")):
        src=(y==code)
        n0=(src&use).sum()
        result.update({label+"_known":src.sum(),label+"_assigned":n0,
                       label+"_wrong":(err&src).sum(),label+"_risk":ratio((err&src).sum(),n0),
                       label+"_coverage":ratio(n0,src.sum())})
    return result


def reliability(prob,y):
    scored=(y>=0)&np.isfinite(prob)
    p=prob[scored]
    t=y[scored]
    if ((p<0)|(p>1)).any():
        raise ValueError("Bad score")
    bins=np.minimum((p*10).astype(int),9)
    loss=gap=0.
    table=[]
    for i in range(10):
        ids=bins==i
        n=ids.sum()
        if n:
            gap+=abs(p[ids].sum()-t[ids].sum())
            table.append(dict(bin=i,n=n,score=p[ids].mean(),observed=t[ids].mean()))
    c=np.clip(p,1e-6,1-1e-6)
    loss=-(t*np.log(c)+(1-t)*np.log1p(-c)).sum()
    return dict(known=(y>=0).sum(),scored=len(p),coverage=ratio(len(p),(y>=0).sum()),
                brier=ratio(((p-t)**2).sum(),len(p)),logloss=ratio(loss,len(p)),
                ece=ratio(gap,len(p)),mean_p=ratio(p.sum(),len(p)),observed=ratio(t.sum(),len(p))),table


def references(out,hard,soft,subsets,y,keys):
    counts,metrics,bins=[],[],[]
    for tag,idx in subsets.items():
        ix=np.flatnonzero(idx)
        _,groups=np.unique(keys[ix],return_inverse=True)
        for k,p in hard.items():
            counts.append(dict(panel=tag,method=k,**confusion(p[ix],y[ix],groups)))
        common=ix.copy()
        for k in ("gov_pool","nom","stack","vote_fraction","ssa"):
            common=common[np.isfinite(soft[k][common])]
        for support,ss in (("own",ix),("shared",common)):
            for k,prob in soft.items():
                if support=="shared" and k not in ("prevalence","gov_pool","nom","stack","vote_fraction",
                                                   "ssa","nom_cal","gov_cal","pooled_scores"):
                    continue
                meta=dict(panel=tag,method=k,support=support)
                r,t=reliability(prob[ss],y[ss])
                metrics.append(dict(**meta,**r))
                bins.extend(dict(**meta,**b) for b in t)
    export(out/"decisions.csv",counts)
    export(out/"calibration.csv",metrics)
    export(out/"bins.csv",bins)
    return counts


def paired(a,b,y,keys,draws=2000):
    # Same clusters for both rules. Delta = candidate minus comparator, including different supports.
    keep=y>=0
    a,b,y=a[keep],b[keep],y[keep]
    groups,idx=np.unique(keys[keep],return_inverse=True)
    if not len(groups):
        return {}
    def count(mask):
        return np.bincount(idx,weights=mask,minlength=len(groups))
    t=2*y-1
    raw=np.stack([count(np.ones(len(t))),count(a!=0),count((a!=0)&(a!=t)),
                  count(b!=0),count((b!=0)&(b!=t))],axis=1)
    rng=np.random.default_rng(SEED)
    boot=[]
    for _ in range(draws//50):
        take=rng.integers(len(groups),size=(50,len(groups)))
        boot.append(raw[take].sum(axis=1))
    n,na,ea,nb,eb=np.vstack(boot).T
    result={"clusters":len(groups),"draws":len(n)}
    with np.errstate(divide="ignore",invalid="ignore"):
        for metric,values in [("coverage",(na-nb)/n),("risk",ea/na-eb/nb)]:
            values=values[np.isfinite(values)]
            lo,hi=np.quantile(values,[.025,.975]) if len(values) else [np.nan,np.nan]
            result.update({metric+"_valid":len(values),metric+"_lo":lo,metric+"_hi":hi})
    for tag,mask in [("gain",(a!=0)&(b==0)),("loss",(a==0)&(b!=0)),("flip",a*b<0)]:
        result[tag]=mask.sum()
        result[tag+"_wrong"]=(mask&((b if tag=="loss" else a)!=t)).sum()
    return result


def team_arrays(pred,owners,n):
    counts=np.bincount(owners,minlength=n)
    f=np.bincount(owners[pred==1],minlength=n)
    m=np.bincount(owners[pred==-1],minlength=n)
    return counts,f,m


def teams(out,hard,meta,owners,origin):
    n=len(meta)
    sizes=np.bincount(owners,minlength=n)
    def team_size(k):
        return str(k) if k<3 else "3-5" if k<=5 else "6-10" if k<=10 else "11+"
    def era(y):
        return "missing" if y is None else "pre-2000" if y<2000 else "2000-09" if y<2010 else "2010-19" if y<2020 else "2020+"
    t=np.array([r["total"] if r["total"] is not None else np.nan for r in meta])
    strata={"all":np.repeat("all",n),"size":np.array(list(map(team_size,sizes))),
            "era":np.array([era(r["year"]) for r in meta]),
            "field":np.array([r["field"] or "missing" for r in meta])}
    masks=[(k,v,np.flatnonzero(g==v)) for k,g in strata.items() for v in sorted(set(g))]
    byline,coverage=[],[]
    for label,p in hard.items():
        size,f,m=team_arrays(p,owners,n)
        complete=((f+m)==size)&(size>0)
        mixed=(f*m)>0
        possible=(size>1)&(~complete|mixed)
        for category,g,ix in masks:
            done=complete[ix]
            total=t[ix]
            cov=(f+m)[ix]
            byline.append(dict(method=label,dimension=category,level=g,papers=len(ix),
                positions=size[ix].sum(),assigned=cov.sum(),complete=done.sum(),any=(cov>0).sum(),
                multi=(size[ix]>1).sum(),complete_multi=(done&(size[ix]>1)).sum(),
                mixed_seen=mixed[ix].sum(),mixed_complete=(done&mixed[ix]).sum(),
                mixed_possible=possible[ix].sum(),zeros=(total==0).sum(),missing_total=np.isnan(total).sum(),
                total_n=np.isfinite(total).sum(),total_sum=np.nansum(total),
                complete_total_n=np.isfinite(total[done]).sum(),complete_total_sum=np.nansum(total[done]),
                complete_positions=size[ix][done].sum(),female=f[ix].sum()))
        for group in sorted(set(origin)):
            mask=origin==group
            coverage.append(dict(method=label,group=group,positions=mask.sum(),assigned=(mask&(p!=0)).sum()))
    export(out/"papers.csv",byline)
    export(out/"pilot_origin.csv",coverage)
    return {r["method"]:r for r in byline if r["dimension"]=="all"}


def shortlist(rows,byline):
    pool=[]
    for r in rows:
        if r["panel"]!="academic":
            continue
        k=r["method"]
        candidate=byline[k]
        ok=(r["upper95"]<=.02 and r["coverage"]>=.50)
        pool.append(dict(method=k,passes=int(ok),complete=candidate["complete"],
                         assigned=candidate["assigned"],risk=r["risk"],upper=r["upper95"],coverage=r["coverage"]))
    return sorted(pool,key=lambda r:(-r["passes"],-r["complete"],-r["assigned"],
                                    r["risk"] if np.isfinite(r["risk"]) else 1,r["method"]))
