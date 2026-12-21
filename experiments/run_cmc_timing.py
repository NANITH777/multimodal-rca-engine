"""Training time and single-window inference latency of the detectors, with the exact configurations of
run_detector_details.py, on the 70% training split of M+L. Run alone on an idle machine.
"""

import time
import warnings

import numpy as np
import pandas as pd
from common import OUT, SEEDS, load_features, make_tfidf, strip_tags
from lightgbm import LGBMClassifier
from sklearn.ensemble import GradientBoostingClassifier, RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import train_test_split
from sklearn.neighbors import KNeighborsClassifier
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

warnings.filterwarnings("ignore")
d = load_features()
Xm, Xl, y = d["X_metrics"], d["X_logs"], d["y_anomaly"]
clean = [strip_tags(str(t)) for t in d["text"]]

MODELS = {
    "Random Forest": lambda s: RandomForestClassifier(200, n_jobs=-1, random_state=s),
    "XGBoost": lambda s: XGBClassifier(n_estimators=200, max_depth=8, learning_rate=0.1, subsample=0.8,
                                       colsample_bytree=0.8, n_jobs=-1, random_state=s, eval_metric="logloss"),
    "XGBoost, regularised": lambda s: XGBClassifier(n_estimators=500, max_depth=5, learning_rate=.1, subsample=.8,
                                                    colsample_bytree=.8, gamma=1.0, reg_alpha=.1, reg_lambda=2.0,
                                                    min_child_weight=5, n_jobs=-1, random_state=s, eval_metric="logloss"),
    "LightGBM": lambda s: LGBMClassifier(n_estimators=200, n_jobs=-1, random_state=s, verbose=-1),
    "Gradient Boosting": lambda s: GradientBoostingClassifier(n_estimators=100, max_depth=5, random_state=s),
    "MLP": lambda s: make_pipeline(StandardScaler(), MLPClassifier((128, 64), max_iter=300, random_state=s)),
    "KNN (k=5)": lambda s: make_pipeline(StandardScaler(), KNeighborsClassifier(5, n_jobs=-1)),
    "Logistic Regression": lambda s: make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000, random_state=s)),
}
rows = []
for s in SEEDS[:3]:
    idx = np.arange(len(y))
    trv, te = train_test_split(idx, test_size=.2, random_state=s, stratify=y)
    tr, _ = train_test_split(trv, test_size=.125, random_state=s, stratify=y[trv])
    v = make_tfidf().fit([clean[i] for i in tr])
    t0 = time.perf_counter()
    for i in te[:200]:
        v.transform([clean[i]])
    tfidf_ms = (time.perf_counter() - t0) / 200 * 1e3
    A = np.hstack([Xm[tr], Xl[tr], v.transform([clean[i] for i in tr]).toarray()])
    B = np.hstack([Xm[te], Xl[te], v.transform([clean[i] for i in te]).toarray()])
    for name, make in MODELS.items():
        t0 = time.perf_counter(); m = make(s).fit(A, y[tr]); train_s = time.perf_counter() - t0
        lat = []
        for i in range(100):
            t0 = time.perf_counter(); m.predict_proba(B[i:i + 1]); lat.append((time.perf_counter() - t0) * 1e3)
        rows.append({"seed": s, "model": name, "n_train": len(tr), "train_s": train_s,
                     "single_ms_median": float(np.median(lat)), "tfidf_ms": tfidf_ms})
        print(rows[-1], flush=True)
df = pd.DataFrame(rows)
df.to_csv(OUT / "cmc_timing_exact.csv", index=False)
print(df.groupby("model")[["train_s", "single_ms_median", "tfidf_ms"]].mean().round(2))
