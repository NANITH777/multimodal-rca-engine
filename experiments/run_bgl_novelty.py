"""Explains the BGL forward-in-time results: share of anomalous test windows whose alert template never alerted in training."""

import numpy as np
import pandas as pd
from common import OUT

z = np.load(OUT / "bgl_template_ids.npz")
ids, lab = z["ids"], z["labels"]
rows = []
for w in (20, 100):
    n = len(ids) // w
    I, Y = ids[:n * w].reshape(n, w), lab[:n * w].reshape(n, w)
    y = Y.max(1)
    b = np.linspace(0, n, 11).astype(int)
    for k in range(5, 10):
        alerted = set(np.unique(I[:b[k]][Y[:b[k]] == 1]))
        te = slice(b[k], b[k + 1])
        an = y[te] == 1
        new = np.mean([len(set(r[l == 1]) - alerted) > 0 for r, l in zip(I[te][an], Y[te][an])])
        rows.append({"unit": f"{w}-line window", "test_block": k, "test_rate": y[te].mean(), "new_alert_template_share": new})
pd.DataFrame(rows).to_csv(OUT / "bgl_novelty.csv", index=False)
print(pd.DataFrame(rows).round(3))
