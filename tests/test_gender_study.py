"""Small synthetic checks for the frozen name association comparison."""
from collections import Counter
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"research/gender"))
import challenge
from diagnostics import composition, complete
from evaluate import confusion, paired, reliability, shortlist, teams
from features import code, country_score, select
from inputs import Record, cluster, fold, parse_roster
from models import decide, vote, scores, RAW, HARD
from study import panels
from spelling import extend
from diversity_research.lib import name_query
sys.path.pop(0)


class TestGenderStudy(unittest.TestCase):
    def test_name_keys(self):
        self.assertEqual(fold(cluster("Éva Marie")), fold(cluster("Eva")))
        self.assertEqual(cluster("Zoë-Marie"), "zoemarie")
        self.assertFalse(name_query("J. Alberto").candidates)
        self.assertFalse(name_query("").candidates)
        self.assertEqual(select({"anna":1,"anna maria":2},name_query("Anna Maria").candidates),2)
        self.assertEqual(parse_roster("VAN DYKE Anne-Marie"),("Anne-Marie","VAN DYKE"))
        for bad in ("", "LI WEI", "Given Surname", "ABC Ella DE"):
            self.assertEqual(parse_roster(bad),("",""))

    def test_conflicts_and_support(self):
        self.assertEqual(code({"F","?"}),0)
        groups = {"A":Counter(F=19,M=1),"B":Counter(F=20),"C":Counter(F=30)}
        self.assertEqual(country_score(groups,3),1)
        groups["D"] = Counter(M=19)
        self.assertEqual(country_score(groups,3),1)
        groups["D"] = Counter(M=20)
        self.assertEqual(country_score(groups,3),0)
        a,b,c = map(np.array,([1,1,0,-1],[1,-1,0,0],[-1,0,0,0]))
        np.testing.assert_equal(vote([a,b,c]),[0,0,0,-1])
        np.testing.assert_equal(vote([a,b,c],2,True),[1,0,0,0])
        np.testing.assert_equal(decide(np.array([.9,.1,.5,np.nan]),.9),[1,-1,0,0])

    def test_known_overlap_eliminated_before_fallback(self):
        self.assertFalse(challenge.RESTRICTED.intersection({25,26,27,28,29,30,31,32,35,36}))
        data = {"anna maria":{"36":{"m":100,"f":0}},
                "anna":{"1":{"f":95,"m":5},"22":{"f":1,"m":0},"27":{"m":2000,"f":0}}}
        import json
        with TemporaryDirectory() as tmp, patch.object(challenge,"DATA",Path(tmp)), patch.object(challenge,"verify_extra"):
            Path(tmp,"nom_sources.json").write_text(json.dumps(data))
            Path(tmp,"wiki_NamesOut.txt").write_text("")
            v = challenge.isolate([Record("academic","Anna Maria","",1,"")],
                                  {"nom":np.array([0]),"nom_sources":np.array([39])})
            self.assertEqual(v["nom"][0],.975)
            self.assertEqual(v["nom_sources"][0],2)
            self.assertEqual(v["national"][0],.95)

    def test_disjoint_novel_panel(self):
        recs = [Record("pilot","René","",-1,""),Record("nobel","Rene","",0,""),
                Record("nobel","Eva","",1,""),Record("nobel","Lucy","",1,""),Record("nobel","","",0,"")]
        slices,_,_ = panels(recs,{"pair_match":np.array([0,0,1,0,0])},np.array([cluster(r.given) for r in recs]))
        np.testing.assert_equal(slices["nobel/novel"],[False,False,False,True,False])

    def test_no_external_labels_in_fit(self):
        rng = np.random.default_rng(1)
        keys = np.array([f"key{i//2}" for i in range(120)])
        train = np.arange(len(keys))<100
        y = np.arange(len(keys))%2
        x = {k:rng.choice([-1,0,1],120) for k in HARD}
        x.update({k:rng.random(120) for k in RAW})
        x.update(only_web=np.zeros(120), mixed=np.zeros(120))
        before = scores(x,keys,train,y)
        after = scores(x,keys,train,np.where(train,y,1-y))
        extend({},before,x,keys,train,y)
        extend({},after,x,keys,train,np.where(train,y,1-y))
        for key in before:
            np.testing.assert_equal(before[key],after[key])
        with self.assertRaises(ValueError):
            scores(x,keys,train,np.full(120,-1))

    def test_metrics(self):
        y = np.array([0,1,1,-1])
        a = np.array([-1,0,-1,1])
        m = confusion(a,y,np.array([0,0,0,1]))
        self.assertEqual((m["assigned"],m["mismatches"],m["unknown_assigned"]),(2,1,1))
        self.assertEqual(m["effective_n"],1)
        self.assertTrue(np.isnan(confusion(np.zeros(4),y,np.arange(4))["risk"]))
        r,_ = reliability(np.array([0.,1.,np.nan,.5]),y)
        self.assertEqual((r["scored"],r["brier"],r["ece"]),(2,0,0))
        p = paired(a,a,y,np.arange(4),draws=100)
        self.assertEqual(p["risk_hi"],0)
        self.assertEqual(p["coverage_lo"],0)

    def test_papers(self):
        preds = np.array([-1,1,-1,1,0,1,1])
        owner = np.array([1,2,2,3,3,4,4])
        np.testing.assert_equal(complete(preds,owner,5),[False,True,True,False,True])
        meta = [dict(year=None,field=None,total=t) for t in (0,0,2,3,None)]
        with TemporaryDirectory() as tmp:
            r = teams(Path(tmp),{"m":preds},meta,owner,np.repeat("a",len(preds)))["m"]
        self.assertEqual((r["complete"],r["mixed_seen"],r["mixed_possible"]),(3,1,2))
        self.assertEqual((r["zeros"],r["missing_total"]),(2,1))

    def test_under_independence(self):
        n,m,d = composition(np.array([[0,1,np.nan],[.5,.5,.5],[1,np.nan,np.nan],[1,1,0]]))
        np.testing.assert_equal(n,[2,3,1,3])
        np.testing.assert_allclose(m,[1,.75,np.nan,1])
        np.testing.assert_allclose(d,[1,.5,np.nan,2/3])

    def test_screen(self):
        cases = [dict(panel="academic",method=k,coverage=c,risk=.01,upper95=u)
                 for k,c,u in [("a",.49,.01),("b",.5,.02),("c",.99,.021),("d",.8,.009)]]
        byline = {k:dict(assigned=n,complete=n) for k,n in zip("abcd",[10,9,10,8])}
        self.assertEqual(shortlist(cases,byline)[0]["method"],"b")
