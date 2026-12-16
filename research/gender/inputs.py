"""Study inputs. Only aggregate tables may leave private storage."""
import ast
import csv
from dataclasses import dataclass
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from zipfile import ZipFile

import numpy as np
import pyarrow.parquet as pq
from unidecode import unidecode
from diversity_research.lib import decode_authors, normalize_name
from diversity_research.gender_trialist_validation import hemonc_frequencies, physician_frequencies

DIR = Path(__file__).resolve().parent
ROOT = Path("output/gender_study")
DATA = ROOT / "inputs"
PILOT = Path("output/agreement/enriched_pilot")
REF = Path("output/agreement/gender_evidence/reference")
SEED = 20261214


def digest(p):
    with Path(p).open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def verify(external=False, fetch=False):
    expected = (DIR / "protocol.sha256").read_text().split()[0]
    if digest(DIR / "protocol.md") != expected:
        raise ValueError("Study protocol changed")
    for filename, info in json.loads((DIR / "inputs.json").read_text()).items():
        if info["external"] != external:
            continue
        p = Path(filename)
        if fetch and not p.exists() and info['url'].startswith('https://'):
            p.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
            with p.open("xb") as f:
                subprocess.run(["curl","-fsSL","--max-time","90","--max-filesize","60000000",info["url"]],
                               stdout=f, check=True)
        if not p.is_file() or digest(p) != info["sha256"]:
            raise ValueError(f"Missing or changed snapshot {filename}. Restore matching input before analysis.")


def cluster(given):
    # Keep aliases including accented and unaccented tokens together for fitting and inference.
    token = normalize_name(given).partition(" ")[0]
    return re.sub("[^a-z0-9]", "", unidecode(token).lower()) or "_"


def fold(key):
    return int(sha256(f"{SEED}|{key}".encode()).hexdigest(), 16) % 5


@dataclass(frozen=True)
class Record:
    cohort: str
    given: str
    family: str
    truth: int  # 1 F, 0 M, -1 unknown or unlabelled
    group: str


def development():
    with (REF/"all.csv").open(encoding="utf8", newline="") as f:
        for r in csv.DictReader(f):
            given = " ".join(filter(None, (r["first_name"],r["middle_name"])))
            yield Record("academic", given, r["last_name"], {"f":1,"m":0,"u":-1}[r["gender"]], r["origin"])
    for study, freq in [("trialists",hemonc_frequencies(REF/"hemonc.tab")),
                        ("physicians",physician_frequencies(REF/"physicians.dta"))]:
        for k, by_sex in freq.items():
            for code, n in enumerate(by_sex):
                yield from [Record(study,k,"",code,study)] * n


def papers():
    source = pq.read_table(PILOT/"citations.parquet")
    records = source.to_pylist()
    owners, keys, authors = [], [], []
    for i, p in enumerate(records):
        for j, author in enumerate(decode_authors(p.pop("authors"))[1]):
            keys.append((p["doi"], j))
            owners.append(i)
            a = author if isinstance(author,dict) else {}
            authors.append((a.get("given") or "", a.get("family") or ""))
    if len({p["doi"] for p in records}) != len(records) or any(not p["doi"] for p in records):
        raise ValueError("Invalid DOI frame")
    for name in ("ethnicolr","wgnd","authority"):
        t = pq.read_table(PILOT/f"{name}.parquet")
        if list(zip(t["doi"].to_pylist(),t["author_index"].to_pylist())) != keys:
            raise ValueError("Unaligned positions")
        if name=="ethnicolr":
            group = [(label or "unscored").split(",")[-1] for label in t["top_label"].to_pylist()]
    sample = [Record("pilot",g,f,-1,k) for (g,f),k in zip(authors,group,strict=True)]
    return sample, records, np.asarray(owners)


def parse_roster(name):
    tokens = name.split()
    i = 0
    while i < len(tokens) and tokens[i].isupper():
        i += 1
    if i == 0 or i == len(tokens) or any(t.isupper() or not t.isalpha() and
            not any(c.isalpha() for c in t) for t in tokens[i:]):
        return "", ""
    return " ".join(tokens[i:]), " ".join(tokens[:i])


def language_lists():
    # Static literal lists only. No imported provider or synthetic people.
    with ZipFile(DATA/"faker.whl") as z:
        for locale in ("en_GB","de_DE","fr_FR","it_IT","pt_BR","ru_RU","el_GR","tr_TR",
                       "hi_IN","en_IN","ta_IN","fa_IR","yo_NG","vi_VN","zh_CN","zh_TW"):
            tree = ast.parse(z.read(f"faker/providers/person/{locale}/__init__.py"))
            pools = {}
            for cls in tree.body:
                if isinstance(cls,ast.ClassDef):
                    for node in cls.body:
                        if isinstance(node,ast.Assign) and isinstance(node.value,(ast.Tuple,ast.List)):
                            name = getattr(node.targets[0],"id","")
                            if name in ("first_names_male","first_names_female"):
                                pools[name] = {normalize_name(t) for t in ast.literal_eval(node.value)}
            if len(pools)!=2:
                raise ValueError(f"Missing literal lists {locale}")
            m,f = pools["first_names_male"],pools["first_names_female"]
            for given in sorted(m|f):
                yield Record("lexicon", given, "", -1 if given in m&f else int(given in f), locale)


def external():
    seen = set()
    with (DATA/"paris.csv").open(encoding="utf-8-sig",newline="") as f:
        for r in csv.DictReader(f, delimiter=";"):
            link = r["Lien vers la source"]
            if not link or link in seen:
                raise ValueError("Repeated athlete")
            seen.add(link)
            yield Record("paris", *parse_roster(r["nom"]), {"Femme":1,"Homme":0}[r["Genre"]], r['Pays'])
    seen = set()
    for r in json.loads((DATA/"nobel.json").read_text())["laureates"]:
        prizes = [p for p in r['nobelPrizes'] if p['category']['en'] in
                  ('Physics','Chemistry','Physiology or Medicine','Economic Sciences')]
        if not prizes or 'orgName' in r:
            continue
        if r["id"] in seen:
            raise ValueError("Repeated laureate")
        seen.add(r["id"])
        yield Record("nobel",r.get("givenName",{}).get("en",""),r.get("familyName",{}).get("en",""),
                     {"male":0,"female":1}.get(r.get("gender"),-1),prizes[0]["category"]["en"])
    yield from language_lists()


if __name__=="__main__":
    os.umask(0o077)
    for ext in (False, True):
        verify(ext, fetch="--fetch" in sys.argv)
