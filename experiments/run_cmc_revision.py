"""Clean-statistics ablation, end-to-end detection and classification, and timing on the synthetic corpus."""

import time
import warnings

import lightgbm as lgb
import numpy as np
import pandas as pd
import torch
from common import OUT, ROOT, SEEDS, binary_metrics, load_features, make_tfidf, mcnemar_exact, paired_bootstrap_f1, strip_tags
from models.data_loader import MultimodalDataLoader
from run_visual import PIX, best_weights, train_cnn
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from torch import nn
from xgboost import XGBClassifier

warnings.filterwarnings("ignore")
LEN, CH = 60, 8

d = load_features()
y, Xm, Xl = d["y_anomaly"], d["X_metrics"], d["X_logs"]
ids = [str(s) for s in d["ids"]]
clean = [strip_tags(str(t)) for t in d["text"]]
Xc = MultimodalDataLoader(noise_level=0.0, feature_dropout=0.0, seed=42).build_feature_matrix(include_tfidf=False)["X_metrics"].values
pix = np.load(PIX, mmap_mode="r")
y_scen = np.array([str(s) for s in d["y_scenario"]])
y_layer = np.array([str(s) for s in d["y_layer"]])
print("scenario labels of normals:", sorted(set(y_scen[y == 0]))[:3], "layer labels of normals:", sorted(set(y_layer[y == 0]))[:3], flush=True)


def read_series(sid):
    df = pd.read_csv(ROOT / "data" / "multimodal_dataset" / "metrics" / f"{sid}.csv")
    out = np.zeros((CH, LEN), dtype=np.float32)
    for i, col in enumerate([k for k in df.columns if k != "timestamp"][:CH]):
        v = df[col].values.astype(float)[:LEN]
        rng = v.max() - v.min()
        out[i, :len(v)] = (v - v.min()) / rng if rng > 0 else 0
    return out


def cnn1d(x_tr, y_tr, x_va, y_va, x_te, seed, epochs=25):
    """Same 1-D network as the series control."""
    torch.manual_seed(seed)
    net = nn.Sequential(
        nn.Conv1d(CH, 16, 5, padding=2), nn.BatchNorm1d(16), nn.ReLU(), nn.MaxPool1d(2),
        nn.Conv1d(16, 32, 5, padding=2), nn.BatchNorm1d(32), nn.ReLU(), nn.MaxPool1d(2),
        nn.Conv1d(32, 64, 3, padding=1), nn.BatchNorm1d(64), nn.ReLU(), nn.MaxPool1d(2),
        nn.AdaptiveAvgPool1d(5), nn.Flatten(), nn.Dropout(0.3), nn.Linear(320, 1))
    opt = torch.optim.Adam(net.parameters(), 1e-3, weight_decay=1e-4)
    X, Y, Xv, Xt = map(torch.from_numpy, (x_tr, y_tr.astype(np.float32), x_va, x_te))

    def predict(t):
        net.eval()
        with torch.no_grad():
            return torch.sigmoid(net(t)).squeeze(1).numpy()

    best, state, wait = 1e9, None, 0
    gen = torch.Generator().manual_seed(seed)
    for _ in range(epochs):
        net.train()
        perm = torch.randperm(len(X), generator=gen)
        for i in range(0, len(X), 64):
            b = perm[i:i + 64]
            opt.zero_grad()
            nn.functional.binary_cross_entropy_with_logits(net(X[b]).squeeze(1), Y[b]).backward()
            opt.step()
        pv = np.clip(predict(Xv), 1e-6, 1 - 1e-6)
        loss = -np.mean(y_va * np.log(pv) + (1 - y_va) * np.log(1 - pv))
        if loss < best:
            best, wait, state = loss, 0, {k: v.clone() for k, v in net.state_dict().items()}
        else:
            wait += 1
            if wait >= 5:
                break
    net.load_state_dict(state)
    return predict(Xv), predict(Xt)


S = np.stack([read_series(s) for s in ids])
abl, tests, e2e, timing = [], [], [], []
for seed in SEEDS:
    trv, te = train_test_split(np.arange(len(y)), test_size=0.2, random_state=seed, stratify=y)
    tr, va = train_test_split(trv, test_size=0.125, random_state=seed, stratify=y[trv])
    v = make_tfidf().fit([clean[i] for i in tr])
    T = lambda ii: v.transform([clean[i] for i in ii]).toarray()
    Lb = {k: np.hstack([Xl[ii], T(ii)]) for k, ii in (("tr", tr), ("va", va), ("te", te))}
    rf = lambda: RandomForestClassifier(n_estimators=200, n_jobs=-1, random_state=seed)

    P = {}
    A = rf().fit(Xc[tr], y[tr]); P["Mc"] = (A.predict_proba(Xc[va])[:, 1], A.predict_proba(Xc[te])[:, 1])
    A = rf().fit(Lb["tr"], y[tr]); P["L"] = (A.predict_proba(Lb["va"])[:, 1], A.predict_proba(Lb["te"])[:, 1])
    t0 = time.time()
    P["V"] = train_cnn(np.asarray(pix[tr]), y[tr], np.asarray(pix[va]), y[va], np.asarray(pix[te]), seed)
    timing.append({"seed": seed, "model": "2-D CNN (image V)", "train_s": time.time() - t0})
    t0 = time.time()
    P["S"] = cnn1d(S[tr], y[tr], S[va], y[va], S[te], seed)
    timing.append({"seed": seed, "model": "1-D CNN (series S)", "train_s": time.time() - t0})
    preds = {}
    for combo in ["Mc", "Mc+V", "Mc+S", "Mc+L", "Mc+L+V", "Mc+L+S"]:
        mods = combo.split("+")
        w = best_weights([P[m][0] for m in mods], y[va]) if len(mods) > 1 else np.array([1.0])
        p = sum(a * P[m][1] for a, m in zip(w, mods))
        preds[combo] = (p >= 0.5).astype(int)
        abl.append({"seed": seed, "combination": combo, "weights": "/".join(f"{a:.1f}" for a in w), **binary_metrics(y[te], p)})
        print(abl[-1], flush=True)
    for a, b in [("Mc+V", "Mc"), ("Mc+S", "Mc"), ("Mc+L+V", "Mc+L"), ("Mc+L+S", "Mc+L")]:
        bb, cc, pv = mcnemar_exact(y[te], preds[a], preds[b])
        lo, hi = paired_bootstrap_f1(y[te], preds[a], preds[b], seed=seed)
        tests.append({"seed": seed, "comparison": f"{a} vs {b}", "a_only_correct": bb, "b_only_correct": cc,
                      "mcnemar_p": pv, "df1_low": lo, "df1_high": hi})

    Xf = {k: np.hstack([Xm[ii], Lb[k]]) for k, ii in (("tr", tr), ("te", te))}
    det = rf().fit(Xf["tr"], y[tr])
    flag = det.predict(Xf["te"]).astype(bool)
    an_tr = y[tr] == 1
    for task, lab in (("scenario", y_scen), ("layer", y_layer)):
        c2 = rf().fit(Xf["tr"][an_tr], lab[tr][an_tr])
        truth = np.where(y[te] == 1, lab[te], "normal")
        pred = np.full(len(te), "normal", dtype=object)
        pred[flag] = c2.predict(Xf["te"][flag])
        true_an = y[te] == 1
        oracle = c2.predict(Xf["te"][true_an])
        e2e.append({"seed": seed, "task": task, "classes": len(set(truth)),
                    "e2e_accuracy": accuracy_score(truth, pred), "e2e_macro_f1": f1_score(truth, pred, average="macro"),
                    "e2e_weighted_f1": f1_score(truth, pred, average="weighted"),
                    "stage2_only_accuracy": accuracy_score(lab[te][true_an], oracle),
                    "missed_anomalies": int((true_an & ~flag).sum()), "false_alarms": int((~true_an & flag).sum()),
                    "flagged_but_wrong_class": int((true_an & flag & (pred != truth)).sum())})
        print(e2e[-1], flush=True)

    models = {"Random Forest": rf,
              "XGBoost": lambda: XGBClassifier(n_estimators=200, max_depth=6, n_jobs=-1, random_state=seed, eval_metric="logloss"),
              "LightGBM": lambda: lgb.LGBMClassifier(n_estimators=200, random_state=seed, verbose=-1)}
    for name, mk in models.items():
        t0 = time.time(); m = mk().fit(Xf["tr"], y[tr]); tt = time.time() - t0
        t0 = time.time(); m.predict_proba(Xf["te"]); batch = (time.time() - t0) / len(te)
        one = []
        for i in range(50):
            t0 = time.perf_counter(); m.predict_proba(Xf["te"][i:i + 1]); one.append(time.perf_counter() - t0)
        timing.append({"seed": seed, "model": name, "train_s": tt, "batch_ms_per_sample": 1000 * batch,
                       "single_ms": 1000 * float(np.median(one))})
    t0 = time.perf_counter()
    for i in range(50):
        v.transform([clean[te[i]]])
    timing.append({"seed": seed, "model": "TF-IDF transform", "single_ms": 1000 * (time.perf_counter() - t0) / 50})
    print(timing[-4:], flush=True)

    pd.DataFrame(abl).to_csv(OUT / "cmc_clean_ablation_runs.csv", index=False)
    pd.DataFrame(tests).to_csv(OUT / "cmc_clean_ablation_tests.csv", index=False)
    pd.DataFrame(e2e).to_csv(OUT / "cmc_end_to_end.csv", index=False)
    pd.DataFrame(timing).to_csv(OUT / "cmc_timing.csv", index=False)

print(pd.DataFrame(abl).groupby("combination").f1.agg(["mean", "std"]))
print(pd.DataFrame(tests).groupby("comparison")[["mcnemar_p", "df1_low", "df1_high"]].agg(["mean", "max"]))
print(pd.DataFrame(e2e).groupby("task").mean(numeric_only=True))
print(pd.DataFrame(timing).groupby("model").mean(numeric_only=True))
