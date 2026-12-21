"""BGL with several chronological splits: expanding-window and sliding-window forward evaluation."""

import numpy as np
import pandas as pd
from common import OUT, ROOT
from drain3 import TemplateMiner
from drain3.masking import MaskingInstruction
from drain3.template_miner_config import TemplateMinerConfig
from sklearn.metrics import f1_score
from sklearn.model_selection import train_test_split
from xgboost import XGBClassifier

CACHE = OUT / "bgl_template_ids.npz"
if CACHE.exists():
    z = np.load(CACHE); ids, labels = z["ids"], z["labels"]
else:
    cfg = TemplateMinerConfig()
    cfg.drain_sim_th, cfg.drain_depth, cfg.profiling_enabled = 0.5, 4, False
    cfg.masking_instructions = [MaskingInstruction(r"\b\d+\.\d+\.\d+\.\d+(:\d+)?\b", "IP"),
                                MaskingInstruction(r"\b[0-9a-fA-F]{8,}\b", "HEX"), MaskingInstruction(r"\b\d+\b", "NUM")]
    m, ids, labels = TemplateMiner(config=cfg), [], []
    with open(ROOT / "data" / "raw" / "BGL.log", encoding="utf8", errors="replace") as f:
        for line in f:
            tag, _, rest = line.partition(" ")
            p = rest.split(" ", 8)
            ids.append(m.add_log_message((p[8] if len(p) > 8 else rest).strip())["cluster_id"] - 1)
            labels.append(tag != "-")
    ids, labels = np.array(ids), np.array(labels).astype(int)
    np.savez_compressed(CACHE, ids=ids, labels=labels)
nt = ids.max() + 1
print("lines", len(ids), "templates", nt, flush=True)


def clf(y):
    return XGBClassifier(n_estimators=200, max_depth=8, learning_rate=0.1, subsample=0.8, colsample_bytree=0.8, n_jobs=-1,
                         random_state=0, eval_metric="logloss", scale_pos_weight=(y == 0).sum() / max(1, y.sum()))


def fit_score(Xtr, ytr, Xte, yte):
    if ytr.sum() == 0 or yte.sum() == 0:
        return np.nan
    return f1_score(yte, clf(ytr).fit(Xtr, ytr).predict(Xte))


rows = []
for w in (20, 100):
    n = len(ids) // w
    X = np.zeros((n, nt), dtype=np.float32)
    for i in range(n):
        np.add.at(X[i], ids[i * w:(i + 1) * w], 1)
    y = np.array([labels[i * w:(i + 1) * w].max() for i in range(n)])
    b = np.linspace(0, n, 11).astype(int)
    for k in range(5, 10):
        te = slice(b[k], b[k + 1])
        for scheme, start in (("expanding", 0), ("sliding", b[k - 4])):
            tr = slice(start, b[k])
            rows.append({"unit": f"{w}-line window", "scheme": scheme, "test_block": k, "n_train": b[k] - start,
                         "train_rate": y[tr].mean(), "test_rate": y[te].mean(), "f1": fit_score(X[tr], y[tr], X[te], y[te])})
            print(rows[-1], flush=True)
    for seed in range(5):
        tr, te = train_test_split(np.arange(n), test_size=.2, random_state=seed, stratify=y)
        rows.append({"unit": f"{w}-line window", "scheme": "random", "test_block": seed, "n_train": len(tr),
                     "train_rate": y[tr].mean(), "test_rate": y[te].mean(), "f1": fit_score(X[tr], y[tr], X[te], y[te])})
        print(rows[-1], flush=True)
    pd.DataFrame(rows).to_csv(OUT / "bgl_rolling.csv", index=False)
print(pd.DataFrame(rows).groupby(["unit", "scheme"]).f1.agg(["mean", "std", "min", "max", "count"]))
