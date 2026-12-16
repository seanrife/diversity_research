"""Exploratory team coverage from the original development inputs only.

Run from the repository root with PYTHONPATH=research/gender. Output is
aggregate JSON on stdout. No new fitting, external scores or citation outcomes.
"""
import json
import os

import numpy as np

from evaluate import confusion, team_arrays
from inputs import DIR
from models import decide, static_methods, vote
from round2 import prepare
from validate import verify_lock


def pair_diversity(f, m):
    n = f + m
    return np.divide(2*f*m, n*(n-1), out=np.full(len(n), np.nan), where=n>=2)


def mean(values):
    return float(values.mean()) if values.size else None


def team_stats(p, owner, papers):
    n, f, m = team_arrays(p, owner, papers)
    k = f + m
    multi = n >= 2
    paired = k >= 2
    complete = (k == n) & multi
    mixed = (f > 0) & (m > 0)
    # At the endpoints all missing take one code. The maximum is nearest balance.
    missing = n-k
    low = np.minimum(pair_diversity(f+missing,m), pair_diversity(f,m+missing))
    balanced_f = np.clip(n//2, f, f+missing)
    high = pair_diversity(balanced_f,n-balanced_f)
    observed = pair_diversity(f,m)
    if not (np.all(low[multi]<=high[multi]) and np.allclose(low[complete],high[complete])):
        raise ValueError("Inconsistent missing-position bounds")
    fraction = np.divide(k*(k-1), n*(n-1), out=np.zeros(papers), where=multi)
    return dict(positions=len(p), assigned=np.count_nonzero(p), papers=papers,
                complete_papers=((k==n)&(n>0)).sum(), multi=multi.sum(),
                complete_multi=complete.sum(), with_pair=paired.sum(),
                with_pair_at_least_half=(paired&(k*2>=n)).sum(),
                pair_fraction_mean_per_multi=mean(fraction[multi]),
                observed_pair_diversity_mean=mean(observed[paired]),
                lower_all_multi=mean(low[multi]), upper_all_multi=mean(high[multi]),
                mixed_observed=mixed.sum(), complete_single_code=(complete&~mixed).sum(),
                unresolved_mixed=(multi&~complete&~mixed).sum())


def compare_teams(first, second, owner, papers):
    """Separate changes on the same papers from changes in the set of papers."""
    _, f, m = team_arrays(first, owner, papers)
    _, g, h = team_arrays(second, owner, papers)
    left = pair_diversity(f, m)
    right = pair_diversity(g, h)
    shared = np.isfinite(left) & np.isfinite(right)
    delta = right[shared]-left[shared]
    return dict(shared=shared.sum(), lost=(np.isfinite(left)&~shared).sum(),
                added=(np.isfinite(right)&~shared).sum(),
                changed=(delta!=0).sum(), mean_change=mean(delta),
                mean_absolute_change=mean(np.abs(delta)))


def main():
    verify_lock(DIR/"results")
    _,meta,owner,x,keys,_,sub,cohort,y = prepare(hold=False)
    hard = static_methods(x)
    a = decide(np.where(x["nom_sources"]>=2,x["nom"],np.nan),.90)
    b = hard["hybrid"]
    both = vote([a,b],minimum=2)
    either = vote([a,b])
    only_a = np.where(b==0,a,0)
    only_b = np.where(a==0,b,0)
    if not np.array_equal(both+only_a+only_b,either):
        raise ValueError("Invalid partition")
    pilot = cohort=="pilot"
    academic = sub["academic"]
    _,groups = np.unique(keys[academic],return_inverse=True)
    results = {}
    for name,p in [("both_agree",both),("multiple_lists_90",a),("hybrid",b),
                   ("either_unopposed",either),("WGMS-u1",hard["WGMS-u1"]),
                   ("lists_only_additions",only_a),("hybrid_only_additions",only_b)]:
        results[name] = dict(academic=confusion(p[academic],y[academic],groups),
                             pilot=team_stats(p[pilot],owner,len(meta)))
    results["conflicting_positions"] = dict(pilot=((a*b<0)&pilot).sum(),
                                             academic_known=((a*b<0)&academic&(y>=0)).sum())
    results["paired_papers"] = {
        label:compare_teams(first[pilot], second[pilot], owner, len(meta))
        for label, first, second in [("both_to_lists", both, a), ("lists_to_hybrid", a, b),
                                     ("lists_to_either", a, either), ("both_to_either", both, either)]
    }
    print(json.dumps(results,indent=2,default=int,allow_nan=False))


if __name__=="__main__":
    os.umask(0o077)
    main()
