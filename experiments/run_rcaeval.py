"""External check on a real multimodal benchmark: RCAEval RE2, Online Boutique (90 fault-injection cases)."""

import glob
import re
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
from common import OUT, ROOT
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import GroupKFold, train_test_split

warnings.filterwarnings("ignore")
BASE = ROOT / "data" / "rcaeval" / "RE2-OB_raw" / "RE2-OB"
BIN, INJ, BASELINE, POST = 15, 720, 300, 300
CACHE = OUT / "rcaeval_cache.pkl"
SEEDS = range(5)


def service_of(col):
    return col.split("_", 1)[0]


def load_case(d):
    start = None
    m = pd.read_csv(d / "metrics.csv").dropna(subset=["time"])
    start = int(m.time.min())
    m["bin"] = ((m.time - start) // BIN).astype(int)
    cols = [c for c in m.columns if c not in ("time", "bin")]
    counters = [c for c in cols if "total" in c]
    rates = m[cols].copy()
    rates[counters] = rates[counters].diff().clip(lower=0)
    raw = m.groupby("bin")[cols].mean()
    met = rates.assign(bin=m.bin).groupby("bin")[cols].mean()

    lg = pd.read_csv(d / "logs.csv", usecols=["timestamp", "container_name", "message", "error"]).dropna(subset=["timestamp", "container_name"])
    lg["bin"] = ((lg.timestamp // 1_000_000_000 - start) // BIN).astype(int)
    msg = (lg.message.astype(str).str.replace(r"[0-9a-fA-F]{8}-[0-9a-fA-F-]{27,}", "<ID>", regex=True)
           .str.replace(r"\b[0-9a-fA-F]{12,}\b", "<HEX>", regex=True).str.replace(r"\"[^\"]*\"", "<STR>", regex=True)
           .str.replace(r"\d+(\.\d+)?", "<N>", regex=True).str.slice(0, 80))
    lg["key"] = "log:" + lg.container_name + ":" + msg
    logs = lg.groupby(["bin", "key"]).size().unstack(fill_value=0)
    logsvc = lg.groupby(["bin", "container_name"]).size().unstack(fill_value=0).add_prefix("logsvc:")
    logerr = lg[lg.error.notna()].groupby(["bin", "container_name"]).size().unstack(fill_value=0).add_prefix("logerr:")

    tr = []
    for kind in ("lat", "err"):
        t = pd.read_csv(d / f"tracets_{kind}.csv").dropna(subset=["time"])
        t["bin"] = ((t.time - start) // BIN).astype(int)
        tr.append(t.drop(columns="time").groupby("bin").mean().add_prefix(f"tr{kind}:"))
    tra = pd.concat(tr, axis=1)
    nb = int((m.time.max() - start) // BIN) + 1
    idx = pd.Index(range(nb), name="bin")
    return {"raw": raw.reindex(idx), "M": met.reindex(idx), "L": pd.concat([logs, logsvc, logerr], axis=1).reindex(idx).fillna(0),
            "T": tra.reindex(idx)}


def build():
    cases = []
    for d in sorted(Path(p) for p in glob.glob(str(BASE / "*_*" / "[123]"))):
        svc, fault = d.parent.name.split("_", 1)
        assert int(open(d / "inject_time.txt").read()) - int(pd.read_csv(d / "metrics.csv", usecols=["time"]).time.dropna().min()) == INJ
        cases.append({"case": f"{d.parent.name}/{d.name}", "service": svc, "fault": fault, "rep": int(d.name), **load_case(d)})
        print("loaded", cases[-1]["case"], {k: cases[-1][k].shape for k in ("M", "L", "T")}, flush=True)
    pd.to_pickle(cases, CACHE)
    return cases


cases = pd.read_pickle(CACHE) if CACHE.exists() else build()
cols = {}
for k in ("raw", "M", "L", "T"):
    cnt = pd.Series([c for cs in cases for c in cs[k].columns]).value_counts()
    cols[k] = sorted(cnt[cnt >= (len(cases) if k in ("raw", "M") else len(cases) / 3)].index)


def zscore(df, k):
    x = df.reindex(columns=cols[k]).astype(float)
    base = x.iloc[: BASELINE // BIN]
    return ((x - base.mean()) / (base.std().fillna(0) + 1e-6)).fillna(0).clip(-50, 50)


W = []
for i, c in enumerate(cases):
    Z = {k: zscore(c[k], k) for k in ("M", "L", "T")}
    R = c["raw"].reindex(columns=cols["raw"]).astype(float).fillna(0)
    nb = len(Z["M"])
    for b in range(nb):
        W.append({"case": i, "bin": b, "y": int(b * BIN >= INJ), "offset": b * BIN,
                  "M": Z["M"].values[b], "L": Z["L"].values[b], "T": Z["T"].values[b], "raw": R.values[b]})
y = np.array([w["y"] for w in W])
grp = np.array([w["case"] for w in W])
F = {"time-only": np.array([[w["offset"]] for w in W], dtype=float),
     "M, raw counters (no normalization)": np.stack([w["raw"] for w in W])}
for k in ("M", "L", "T"):
    F[k] = np.stack([w[k] for w in W])
for combo in ("M+L", "M+T", "L+T", "M+L+T"):
    F[combo] = np.hstack([F[k] for k in combo.split("+")])
print("windows", len(y), "anomalous share", y.mean().round(3), {k: v.shape[1] for k, v in F.items()}, flush=True)

rows = []
for name, X in F.items():
    for seed in SEEDS:
        tr, te = train_test_split(np.arange(len(y)), test_size=0.2, random_state=seed, stratify=y)
        rf = RandomForestClassifier(n_estimators=200, n_jobs=-1, random_state=seed).fit(X[tr], y[tr])
        rows.append({"features": name, "protocol": "random windows", "seed": seed, "f1": f1_score(y[te], rf.predict(X[te]))})
    gkf = GroupKFold(n_splits=5)
    pred = np.zeros_like(y)
    for tr, te in gkf.split(X, y, grp):
        pred[te] = RandomForestClassifier(n_estimators=200, n_jobs=-1, random_state=0).fit(X[tr], y[tr]).predict(X[te])
    for f, (_, te) in enumerate(gkf.split(X, y, grp)):
        rows.append({"features": name, "protocol": "unseen cases", "seed": f, "f1": f1_score(y[te], pred[te])})
    print(name, pd.DataFrame(rows).query("features == @name").groupby("protocol").f1.mean().round(3).to_dict(), flush=True)
    pd.DataFrame(rows).to_csv(OUT / "rcaeval_detection.csv", index=False)

def change(c, k):
    z = zscore(c[k], k)
    post = z.iloc[INJ // BIN:(INJ + POST) // BIN]
    return post.abs().max().values


C = {k: np.stack([change(c, k) for c in cases]) for k in ("M", "L", "T")}
for combo in ("M+L", "M+T", "L+T", "M+L+T"):
    C[combo] = np.hstack([C[k] for k in combo.split("+")])
svc = np.array([c["service"] for c in cases])
fault = np.array([c["fault"] for c in cases])
rep = np.array([c["rep"] for c in cases])
diag = []


def evaluate(X, lab, folds, seed):
    pred = np.empty(len(lab), dtype=object)
    top3 = np.zeros(len(lab), dtype=bool)
    for te in folds:
        tr = ~te
        rf = RandomForestClassifier(n_estimators=300, n_jobs=-1, random_state=seed).fit(X[tr], lab[tr])
        pred[te] = rf.predict(X[te])
        top3[te] = [l in rf.classes_[np.argsort(-p)[:3]] for l, p in zip(lab[te], rf.predict_proba(X[te]))]
    return accuracy_score(lab, pred), f1_score(lab, pred, average="macro"), top3.mean()


rep_folds = [rep == r for r in (1, 2, 3)]
fault_folds = [fault == f for f in sorted(set(fault))]
for name, X in C.items():
    for task, lab, protocol, folds in (("root-cause service", svc, "unseen repetition", rep_folds),
                                       ("fault type", fault, "unseen repetition", rep_folds),
                                       ("root-cause service", svc, "unseen fault type", fault_folds)):
        for seed in SEEDS:
            acc, mf1, t3 = evaluate(X, lab, folds, seed)
            diag.append({"features": name, "task": task, "protocol": protocol, "seed": seed, "accuracy": acc, "macro_f1": mf1, "top3": t3})
    print(name, pd.DataFrame(diag).query("features == @name").groupby(["task", "protocol"]).accuracy.mean().round(3).to_dict(), flush=True)

allm = sorted(set(c for cs in cases for c in cs["M"].columns))
P = np.array([[float(c in cs["M"].columns) for c in allm] for cs in cases])
for seed in SEEDS:
    acc, mf1, t3 = evaluate(P, svc, rep_folds, seed)
    diag.append({"features": "metric-column presence only", "task": "root-cause service", "protocol": "unseen repetition",
                 "seed": seed, "accuracy": acc, "macro_f1": mf1, "top3": t3})
print("presence only", np.mean([d["accuracy"] for d in diag if d["features"].startswith("metric-column")]), flush=True)

cand = sorted(set(svc))
for k in ("M", "M+L+T"):
    names = sum((cols[m] for m in k.split("+")), [])
    owner = np.array([service_of(re.sub(r"^(log|logsvc|logerr|trlat|trerr):", "", n).split(":")[0]).replace("frontendservice", "frontend")
                      for n in names])
    pred = []
    for x in C[k]:
        s = {cs: (x[owner == cs].max() if (owner == cs).any() else -1) for cs in cand}
        pred.append(max(s, key=s.get))
    diag.append({"features": f"largest deviation ({k}), unsupervised", "task": "root-cause service", "protocol": "no training", "seed": 0,
                 "accuracy": accuracy_score(svc, pred), "macro_f1": f1_score(svc, pred, average="macro"), "top3": np.nan})
    print(diag[-1], flush=True)
pd.DataFrame(diag).to_csv(OUT / "rcaeval_diagnosis.csv", index=False)
print(pd.DataFrame(rows).groupby(["features", "protocol"]).f1.agg(["mean", "std"]).round(3))
pd.set_option("display.width", 200)
print(pd.DataFrame(diag).groupby(["task", "protocol", "features"])[["accuracy", "macro_f1", "top3"]].agg(["mean", "std"]).round(3))
