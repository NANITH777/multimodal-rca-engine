"""RCAEval negative control: do the window features encode elapsed time even when no fault is present?"""

import numpy as np
import pandas as pd
from common import OUT
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import f1_score
from sklearn.model_selection import GroupKFold

BIN, INJ, BASELINE = 15, 720, 300
cases = pd.read_pickle(OUT / "rcaeval_cache.pkl")
cols = {}
for k in ("raw", "M", "L", "T"):
    cnt = pd.Series([c for cs in cases for c in cs[k].columns]).value_counts()
    cols[k] = sorted(cnt[cnt >= (len(cases) if k in ("raw", "M") else len(cases) / 3)].index)


def zscore(df, k):
    x = df.reindex(columns=cols[k]).astype(float)
    base = x.iloc[: BASELINE // BIN]
    return ((x - base.mean()) / (base.std().fillna(0) + 1e-6)).fillna(0).clip(-50, 50)


F = {k: [] for k in ("time-only", "raw", "M", "L", "T")}
yA, yP, gA, gP, keepP = [], [], [], [], []
for i, c in enumerate(cases):
    Z = {k: zscore(c[k], k).values for k in ("M", "L", "T")}
    R = c["raw"].reindex(columns=cols["raw"]).astype(float).fillna(0).values
    for b in range(len(Z["M"])):
        F["time-only"].append([b * BIN]); F["raw"].append(R[b])
        for k in ("M", "L", "T"):
            F[k].append(Z[k][b])
        yA.append(int(b * BIN >= INJ)); gA.append(i)
F = {k: np.array(v, dtype=float) for k, v in F.items()}
yA, gA = np.array(yA), np.array(gA)
off = F["time-only"][:, 0]
pre = (off >= BASELINE) & (off < INJ)
yP = (off[pre] >= (BASELINE + INJ) / 2).astype(int)
rows = []
for name in ("time-only", "raw", "M", "L", "T"):
    X = F[name][pre]
    pred = np.zeros_like(yP)
    for tr, te in GroupKFold(5).split(X, yP, gA[pre]):
        pred[te] = RandomForestClassifier(n_estimators=200, n_jobs=-1, random_state=0).fit(X[tr], yP[tr]).predict(X[te])
    rows.append({"features": name, "task": "fault-free 300-510 s vs 510-720 s (unseen cases)", "f1": f1_score(yP, pred)})
    print(rows[-1], flush=True)
pd.DataFrame(rows).to_csv(OUT / "rcaeval_time_control.csv", index=False)

rf = RandomForestClassifier(n_estimators=300, n_jobs=-1, random_state=0).fit(F["M"], yA)
imp = pd.Series(rf.feature_importances_, index=cols["M"]).sort_values(ascending=False).head(15)
imp.to_csv(OUT / "rcaeval_top_metric_features.csv")
print(imp.round(4))
