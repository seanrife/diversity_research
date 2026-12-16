"""Last development challenge. Learn spelling features jointly with a single class intercept."""
from collections import Counter
from functools import lru_cache

import numpy as np

from inputs import fold
from models import decide, design, fit_logistic, logistic


@lru_cache(maxsize=None)
def grams(key):
    if len(key)<2:
        return frozenset()
    return frozenset({"^"+key[:n] for n in (1,2,3)} |
                     {key[-n:]+"$" for n in (1,2,3)} |
                     {key[i:i+2] for i in range(len(key)-1)})


def extend(hard,soft,x,keys,training,y):
    stack,valid = design(x)
    buckets = np.array([fold(k) for k in keys])
    token_sets = [grams(k) for k in keys]
    has_form = np.array([bool(s) for s in token_sets])
    for name in ("spelling","stack_spelling"):
        soft[name] = np.full(len(y),np.nan)
    for i in range(6):
        train = training & (buckets!=i)
        test = (training & (buckets==i)) if i<5 else ~training
        counts = Counter(g for j in np.flatnonzero(train) for g in token_sets[j])
        index = {k:j for j,k in enumerate(sorted(k for k,n in counts.items() if n>=50))}
        ids = np.flatnonzero(train|test)
        z = np.zeros((len(ids),len(index)))
        for row,j in enumerate(ids):
            for g in token_sets[j]:
                if g in index:
                    z[row,index[g]] = 1
        for name,base,ok in (("spelling",stack[ids,:1],has_form),
                             ("stack_spelling",stack[ids],valid|has_form)):
            mat = np.column_stack([base,z])
            use = (train&ok)[ids]
            score = (test&ok)[ids]
            coef = fit_logistic(mat[use],y[ids[use]])
            soft[name][ids[score]] = logistic(mat[score]@coef)
    for name in ("spelling","stack_spelling"):
        for percent in (90,95,99):
            hard[f"{name}_{percent}"] = decide(soft[name],percent/100)
