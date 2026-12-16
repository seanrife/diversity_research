"""Validate aggregates without accessing names. Run from the repository root."""
import csv
import json
from math import isclose
from pathlib import Path

HERE = Path(__file__).resolve().parent
RESULTS = HERE.parent/"results"


def rows(path):
    with path.open(newline="",encoding="utf8") as file:
        yield from csv.DictReader(file)


def check(condition, issue):
    if not condition:
        raise ValueError(issue)


def decisions(stage):
    seen = set()
    for r in rows(RESULTS/stage/"decisions.csv"):
        key = (r["panel"],r["method"])
        check(key not in seen,key)
        seen.add(key)
        for col in ("known","assigned","mismatches"):
            field = "wrong" if col=="mismatches" else col
            check(int(r[col])==int(r["M_"+field])+int(r["F_"+field]),(key,col))
        n,k,a,u,e = [int(r[c]) for c in ("records","known","assigned","unknown_assigned","mismatches")]
        check(0<=e<=a<=k<=n and 0<=u<=n-k,key)
        for col,numer,denom in (("risk",e,a),("coverage",a,k),("failure",k-a+e,k)):
            check(isclose(float(r[col]),numer/denom,abs_tol=1e-9) if denom else r[col]=="",(key,col))
    return len(seen)


def papers(stage):
    seen = set()
    totals = {}
    for r in rows(RESULTS/stage/"papers.csv"):
        key = (r["method"],r["dimension"],r["level"])
        check(key not in seen,key)
        seen.add(key)
        n,pos,a,c,any_p,m,cm,lo,known,hi = [
            int(r[col]) for col in ("papers","positions","assigned","complete","any","multi",
                                    "complete_multi","mixed_seen","mixed_complete","mixed_possible")]
        check(0<=c<=any_p<=n and any_p<=a<=pos,key)
        check(0<=known<=lo<=hi<=m<=n and known<=cm<=c and hi==m-cm+known,key)
        total = totals.setdefault(key[:2],[0,0,0,0])
        for j,num in enumerate([n,pos,a,c]):
            total[j] += num
    for (method,_),v in totals.items():
        check(v[:2]==[2048,10336] and v==totals[method,"all"],method)
    return len(seen)


def check_selection():
    screen = list(rows(RESULTS/"round3/screen.csv"))
    eligible = {r["method"] for r in screen}
    choice = (RESULTS/"round3/choice.txt").read_text().strip()
    verdict = json.loads((RESULTS/"external/verdict.json").read_text())
    check(len(eligible)==160 and "wiki_audit" not in eligible,"candidate roster")
    check(choice==screen[0]["method"]==verdict["method"],"choice")
    for r in rows(HERE/"screens.csv"):
        panel = r["cohort"]
        stage = "round3" if panel in {"academic","trialists","physicians"} else "external"
        cohort = [v for v in rows(RESULTS/stage/"decisions.csv")
                  if v["panel"]==panel and v["method"] in eligible]
        passed = [v for v in cohort if v["upper95"] and float(v["upper95"])<=.02
                  and float(v["coverage"])>=.5]
        check(len(cohort)==160 and len(passed)==int(r["passed"]),panel)
        if panel in verdict["person_screens"]:
            check((choice in {v["method"] for v in passed})==verdict["person_screens"][panel],panel)
    failed = [r["panel"] for r in rows(HERE/"delegations.csv")
              if float(r["coverage"])<.5 or not r["risk"] or float(r["risk"])>.05]
    check(sorted(failed)==sorted(verdict["failing_groups"]),"geographic screen")


if __name__=="__main__":
    for stage in ("round1","round2","round3","external"):
        print(stage,decisions(stage),"decision rows",papers(stage) if stage!="external" else 0,"paper rows")
    check_selection()
    print("All denominators, partitions, screen counts and the locked verdict reconcile.")
