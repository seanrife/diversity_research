"""Fixed candidates and cross-fitted score models. Positive hard code means F, zero abstains."""
from collections import Counter
from itertools import combinations

import numpy as np
from inputs import fold
from features import BASE

PRIOR = "hybrid"
RAW = ("gov_pool","gov_equal","gov_us","ssa","ssa_mid","nom","pinyin","han")
HARD = (*BASE,"strict","strong","web_strict","gov_strict","gov1","gov2","gov3_90",
        "gov3_99","gov3_noUS","michael","michael_mostly","sexmac_mostly")


def decide(p, level=.95):
    return np.where(p>=level, 1, np.where(p<=1-level+1e-12,-1,0))


def vote(columns, minimum=1, majority=False):
    plus = sum((c>0).astype(int) for c in columns)
    minus = sum((c<0).astype(int) for c in columns)
    ok = (np.maximum(plus,minus)>=minimum) & (majority | (np.minimum(plus,minus)==0))
    return np.where(ok,np.sign(plus-minus),0)


def static_methods(x):
    hard={k:x[k].astype(int) for k in HARD}
    cols=[hard[k] for k in BASE]
    hard[PRIOR]=np.where((sum(map(np.abs,cols))>=2)|(hard["strong"]!=0),vote(cols),0)
    hard["no_web_hybrid"]=np.where((hard["strong"]!=0) |
        (sum(map(np.abs,[hard["gov_strict"],*cols[1:]]))>=2),
        vote([np.where(hard["strong"]!=0,hard["strong"],hard["gov_strict"]),*cols[1:]]),0)
    for mode,first in (("W",cols[0]),("T",hard["strict"])):
        for n in range(2,5):
            for indexes in combinations(range(4),n):
                if mode=="T" and 0 not in indexes:
                    continue
                tag="".join((mode+"GMS")[i] for i in indexes)
                group=[[first,*cols[1:]][i] for i in indexes]
                for minimum in range(1,n+1):
                    hard[f"{tag}-u{minimum}"]=vote(group,minimum)
                    if n>2 and minimum<n:
                        hard[f"{tag}-m{minimum}"]=vote(group,minimum,True)
    return hard


def logistic(z):
    return 1/(1+np.exp(-np.clip(z,-32,32)))


def fit_logistic(x,y,weight=4):
    """Fixed L2 penalty. No penalty on intercept."""
    beta=np.zeros(x.shape[1])
    penalty=np.eye(len(beta))*weight
    penalty[0,0]=0
    for _ in range(40):
        p=logistic(x@beta)
        step=np.linalg.solve(x.T@((p*(1-p))[:,None]*x)+penalty,x.T@(p-y)+penalty@beta)
        beta-=step
        if abs(step).max()<1e-8:
            return beta
    raise ValueError("Fit did not converge")


def char_fit(keys,y):
    """Smoothed suffix and bigram count ratios with a fixed shrinkage factor."""
    def grams(s):
        return {"end:"+s[-n:] for n in (1,2,3)} | {"pair:"+s[i:i+2] for i in range(len(s)-1)}
    counts=[Counter(),Counter()]
    for k,t in zip(keys,y,strict=True):
        if k!="_":
            counts[t].update(grams(k))
    def predict(s):
        if s=="_" or len(s)<2:
            return np.nan
        g=grams(s)
        values=[np.log((counts[1][t]+2)/(counts[0][t]+2)) for t in g]
        return sum(sorted(values))/np.sqrt(len(values))
    return predict


def numeric(p):
    return [np.nan_to_num(2*p-1),np.isfinite(p).astype(float)]


def design(x):
    votes=np.stack([x[m] for m in BASE])
    cols=[np.ones(len(x["wgnd"]))]
    for k in (*BASE,"strong","gov1","michael"):
        cols.extend([x[k],np.abs(x[k])])
    for k in ("nom","gov_pool","gov_equal","ssa","pinyin","han"):
        cols.extend(numeric(x[k]))
    cols.extend([x["only_web"],x["mixed"],x["only_web"]*x["strict"],
                 np.sign(votes.sum(axis=0))*((votes>0).any(axis=0)&(votes<0).any(axis=0))])
    valid=(np.abs(votes).sum(axis=0)>0)|np.isfinite(x["nom"])|np.isfinite(x["gov_pool"])|np.isfinite(x["ssa"])|np.isfinite(x["pinyin"])|np.isfinite(x["han"])|(x["michael"]!=0)
    return np.column_stack(cols),valid


def scores(x,clusters,training,y):
    """Use only rows selected by training. Eval and pilot rows are scored from the full training set."""
    n=len(clusters)
    stack,valid=design(x)
    z={k:x[k] for k in RAW}
    for k in ("prevalence","characters","stack","nom_cal","gov_cal","vote_fraction","pooled_scores"):
        z[k]=np.full(n,np.nan)
    votes=np.stack([x[k] for k in BASE])
    nvote=np.abs(votes).sum(axis=0)
    np.divide((votes>0).sum(axis=0),nvote,out=z["vote_fraction"],where=nvote!=0)
    table=np.stack([z[k] for k in ("vote_fraction","nom","gov_equal")])
    cnt=np.isfinite(table).sum(axis=0)
    np.divide(np.nansum(table,axis=0),cnt,out=z["pooled_scores"],where=cnt>0)
    buckets=np.array([fold(k) for k in clusters])
    if np.any(training & ~np.isin(y,[0,1])):
        raise ValueError("Unknown labels entered training")
    for i in range(6):
        train=training & (buckets!=i)
        test=(training & (buckets==i)) if i<5 else ~training
        if i<5 and set(clusters[train])&set(clusters[test]):
            raise ValueError("Fold leakage")
        z["prevalence"][test]=np.mean(y[train])
        fn=char_fit(clusters[train],y[train])
        z["characters"][test]=logistic(np.array([fn(k) for k in clusters[test]]))
        for name,mat,ok in [("stack",stack,valid),
                ("nom_cal",np.stack([np.ones(n),*numeric(x["nom"])[:1]],axis=1),np.isfinite(x["nom"])),
                ("gov_cal",np.stack([np.ones(n),*numeric(x["gov_pool"])[:1]],axis=1),np.isfinite(x["gov_pool"]))]:
            coef=fit_logistic(mat[train&ok],y[train&ok])
            z[name][test&ok]=logistic(mat[test&ok]@coef)
    return z


def candidates(x,clusters,train,y):
    hard=static_methods(x)
    z=scores(x,clusters,train,y)
    for model,score in z.items():
        if model!="prevalence":
            for percent in (90,95,99):
                hard[f"{model}_{percent}"]=decide(score,percent/100)
    return hard,z
