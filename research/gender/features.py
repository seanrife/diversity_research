"""Name-only inputs. No training labels, fields, citations or nationality enter these lookups."""
import ast
from collections import defaultdict, Counter
import csv
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import tarfile
from time import perf_counter
from zipfile import ZipFile

import numpy as np
import pyarrow.parquet as pq
from unidecode import unidecode

from inputs import ROOT, DIR, DATA, PILOT, digest
from diversity_research.lib import name_query, normalize_name
from diversity_research.ethnea_pilot import classify_position, load_lookup, name_key, undotted_initial
from diversity_research.wgnd_ambiguity_pilot import consensus_label

SIGN = {"female":1, "male":-1, None:0}
SEX = {"F":1, "M":-1}
BASE = ("wgnd", "genni", "sexmac", "ssngender")


def code(codes):
    return SEX.get(next(iter(codes)),0) if len(codes)==1 else 0


def select(table, candidates):
    return next((table[k] for k in candidates if k in table), None)


def wgnd_index(keys):
    combined, web, official = (defaultdict(set) for _ in range(3))
    countries = defaultdict(lambda:defaultdict(Counter))
    with pq.ParquetFile("data/wgnd.parquet") as source:
        for b in source.iter_batches(columns=["name","code","gender","src","nobs"]):
            for n, c, g, s, count in zip(*(col.to_pylist() for col in b.columns),strict=True):
                if not n or (k:=normalize_name(n)) not in keys:
                    continue
                if g not in ("F","M","?"):
                    raise ValueError("WGND code")
                combined[k].add(g)
                if s.endswith("_web"):
                    web[k].add(g)
                if c and s==f"{c}_gov":
                    if count is None or count<0 or not np.isfinite(count):
                        raise ValueError("Non-finite WGND count")
                    official[k].add(g)
                    countries[k][c][g] += count
    return combined,web,official,countries


def country_score(groups, minimum, share=.95):
    return SIGN[consensus_label(groups,20,share,minimum)[0]]


def proportion(counts, minimum=20):
    if not counts or sum(counts.values()) < minimum or not counts['M']+counts['F']:
        return np.nan
    return counts['F']/(counts['M']+counts['F'])


def wgnd(candidates, tables):
    combined, web, official, by_key = tables
    key = next((k for k in candidates if k in combined),None)
    codes = combined.get(key,set())
    strict = code(codes)
    country = by_key.get(key,{})
    strong = country_score(country,3)
    ex_us = {c:v for c,v in country.items() if c!="US"}
    eligible = [v for v in country.values() if v.total()>=20]
    pooled = sum(country.values(),Counter())
    return dict(strict=strict, wgnd=strict or (strong if len(codes)>1 else 0), strong=strong,
                gov_strict=code(official.get(key,set())), web_strict=code(web.get(key,set())),
                only_web=int(bool(codes) and key not in official), mixed=int(len(codes)>1),
                gov1=country_score(country,1),gov2=country_score(country,2),
                gov3_90=country_score(country,3,.90),gov3_99=country_score(country,3,.99),
                gov3_noUS=country_score(ex_us,3), countries=len(eligible), n=pooled.total(),
                gov_us=proportion(country.get("US")), gov_pool=proportion(pooled),
                gov_equal=np.mean([proportion(v) for v in eligible]) if eligible else np.nan)


def direct_dictionary(keys):
    # Independent reader for Michael's dictionary. Preserve abstentions on exact ties.
    table = defaultdict(dict)
    with tarfile.open(DATA/"sexmachine.tar.gz") as archive:
        def read(name):
            return archive.extractfile("SexMachine-0.1.1/sexmachine/"+name).read()
        substitutions = ast.literal_eval(ast.parse(read("mapping.py")).body[0].value)
        for line in read("data/nam_dict.txt").decode("latin1").splitlines():
            if not line or line.startswith(("#","=")):
                continue
            if any(128<ord(c)<160 for c in line):
                line=line.encode("latin1").decode("cp1252")
            gender,key = line.split()[:2]
            if "<" in key:
                for number, patterns in substitutions:
                    for pattern in patterns:
                        key=key.replace(pattern,chr(number))
            freqs = line[30:-1].replace(" ","")
            for variant in {normalize_name(key.replace("+",sep)) for sep in ("","-"," ")} & keys:
                table[variant][gender.replace("1","?")] = (len(freqs), sum(int(v,16) for v in freqs))
    result = {}
    for key, options in table.items():
        best = max(options.values())
        labels = [k for k,v in options.items() if v==best and v[0]>0]
        result[key] = labels[0] if len(labels)==1 else "?"
    return result


def supplementary(keys):
    with ZipFile(DATA/"nom.whl") as z:
        raw=json.loads(z.read("nomquamgender/name_data.json"))
        nom={k:raw[k][:3] for k in {unidecode(s).lower().strip() for s in keys} if k in raw}
        del raw
    ssa, recent = defaultdict(Counter), defaultdict(Counter)
    with (DATA/"ssa.txt").open() as stream:
        for name,gender,count,year in csv.reader(stream):
            key=name.casefold()
            if key in keys:
                ssa[key][gender]+=int(count)
                if 1950<=int(year)<=2000:
                    recent[key][gender]+=int(count)
    chinesetables=[]
    for file in ("pinyin.txt","chinese.txt"):
        names=defaultdict(Counter)
        with (DATA/file).open(encoding="utf8") as stream:
            rdr=csv.reader(stream,delimiter="\t")
            next(rdr)
            for name,m,f,_ in rdr:
                key=name.casefold().strip()
                if key in keys:
                    names[key].update({"M":float(m),"F":float(f)})
        chinesetables.append(names)
    return nom,ssa,recent,*chinesetables


def enrich(candidates, sex, other):
    nom,ssa,recent,pinyin,han=other
    alt = tuple(unidecode(s).lower().strip() for s in candidates)
    score = select(nom,alt)
    label = select(sex,candidates)
    return dict(nom=score[2] if score else np.nan, nom_sources=score[0] if score else 0,
                ssa=proportion(select(ssa,candidates)),ssa_mid=proportion(select(recent,candidates)),
                pinyin=proportion(select(pinyin,candidates)), han=proportion(select(han,candidates)),
                michael=SEX.get(label,0), michael_mostly=SEX.get((label or "").lstrip("?"),0))


def build(names):
    queries = [name_query(g) for g,f in names]
    keys = {k for q in queries for k in q.candidates}
    pairs = [name_key({"given":g,"family":f}) for g,f in names]
    wanted = {k for pair,_ in pairs if pair for k in (pair,undotted_initial(pair)) if k}
    times = {}
    def timed(key,fn,*args):
        start=perf_counter()
        result=fn(*args)
        times[key]=round(perf_counter()-start,3)
        return result
    wg = timed("WGND",wgnd_index,keys)
    direct = timed("Michael",direct_dictionary,keys)
    sup = timed("nom_SSA_Chinese",supplementary,keys)
    with pq.ParquetFile("data/genni_ethnea.parquet") as source:
        start=perf_counter()
        full, first, _=load_lookup(source,wanted,given_candidates=keys)
        times["Author-ity"]=round(perf_counter()-start,3)

    @lru_cache(maxsize=None)
    def given(candidates):
        return {**wgnd(candidates,wg),**enrich(candidates,direct,sup)}

    start=perf_counter()
    features=defaultdict(list)
    for query,(key,status) in zip(queries,pairs,strict=True):
        pred=classify_position(key,status,query,full,first)
        for k,v in given(query.candidates).items():
            features[k].append(v)
        for method in BASE[1:]:
            features[method].append(SIGN[pred[method]["association"]])
        features["pair_match"].append(int(pred["match_method"] is not None))
        sx=pred["sexmac"]
        features["sexmac_mostly"].append(SIGN[sx["association"]] or
            ({"mostly_male":-1,"mostly_female":1}.get(sx["source_codes"][0],0)
             if len(sx["source_codes"])==1 else 0))
    times["matching"]=round(perf_counter()-start,3)
    times["unique_queries"]=given.cache_info().currsize
    times["records"]=len(names)
    return {k:np.asarray(v,dtype=float) for k,v in features.items()},times


def extract(records,stage):
    names=[(r.given,r.family) for r in records]
    dependencies=[DIR/"features.py",DIR/"inputs.json",
                  *(Path("src/diversity_research")/(n+".py") for n in ("lib","ethnea_pilot","wgnd_ambiguity_pilot"))]
    signature=hashlib.sha256(json.dumps([list(map(digest,dependencies)),names]).encode()).hexdigest()
    cache=ROOT/(stage+"-"+signature+".npz")
    if not cache.exists():
        f,profile=build(names)
        with cache.open("xb") as stream:
            np.savez_compressed(stream,profile=json.dumps(profile),**f)
    with np.load(cache,allow_pickle=False) as blob:
        features={k:blob[k] for k in blob.files if k!="profile"}
        profile=json.loads(str(blob['profile']))
    if any(len(a)!=len(records) for a in features.values()):
        raise ValueError("Feature mismatch")
    if stage=="dev":
        pilot=np.array([r.cohort=="pilot" for r in records])
        for name in ("wgnd","authority"):
            t=pq.read_table(PILOT/f"{name}.parquet")
            for k in (["strict"] if name=="wgnd" else BASE[1:]):
                codes=t["association"] if k=="strict" else t[k].combine_chunks().field("association")
                if not np.array_equal(features[k][pilot],[SIGN[c] for c in codes.to_pylist()]):
                    raise ValueError(f"Pilot {k} differs from existing export")
    return features,profile
