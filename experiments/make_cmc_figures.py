"""Builds the figures of the paper (vector PDF for plots, 600 dpi for the dashboard images)."""

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from common import OUT, ROOT
from PIL import Image

FIG = ROOT / "paper" / "cmc" / "revised" / "figures"
FIG.mkdir(parents=True, exist_ok=True)
BLUE, ORANGE, GREEN, INK, MUTED, GRID = "#2a78d6", "#eb6834", "#1baf7a", "#0b0b0b", "#52514e", "#e4e3df"
plt.rcParams.update({"font.family": "serif", "font.size": 9, "axes.edgecolor": MUTED, "axes.labelcolor": INK,
                     "xtick.color": MUTED, "ytick.color": INK, "axes.spines.top": False, "axes.spines.right": False,
                     "pdf.fonttype": 42})

sh = pd.read_csv(OUT / "shap_importance.csv").head(20)[::-1]
fam = {"levels": BLUE, "metrics": ORANGE, "templates": GREEN}
fig, ax = plt.subplots(figsize=(3.5, 3.6))
ax.barh(range(len(sh)), sh.mean_abs_shap, color=[fam[f] for f in sh.family], height=.72)
ax.set_yticks(range(len(sh))); ax.set_yticklabels(sh.feature, fontsize=6.5, family="monospace")
ax.set_xlabel("Mean $|$SHAP$|$ (log-odds)"); ax.set_xscale("log")
ax.grid(axis="x", color=GRID, lw=.6); ax.set_axisbelow(True)
for k, lab in (("levels", "Log levels"), ("metrics", "Metric statistics"), ("templates", "TF-IDF terms")):
    ax.barh([0], [0], color=fam[k], label=lab)
ax.legend(frameon=False, fontsize=7, loc="lower right")
fig.savefig(FIG / "shap.pdf", bbox_inches="tight"); plt.close(fig)

noisy = pd.read_csv(OUT / "ablation_runs.csv").pivot(index="seed", columns="combination", values="f1")
ser = pd.read_csv(OUT / "series_control_runs.csv").pivot(index="seed", columns="combination", values="f1")
for c in ser.columns:
    if c not in noisy:
        noisy[c] = ser[c]
clean_file = OUT / "cmc_clean_ablation_runs.csv"
clean = pd.read_csv(clean_file).pivot(index="seed", columns="combination", values="f1") if clean_file.exists() else None
panels = [("Noisy metric statistics", noisy, ["M", "V", "S", "M+V", "M+S", "L", "L+V", "L+S", "M+L", "M+L+V"])]
if clean is not None:
    clean.columns = [c.replace("Mc", "M") for c in clean.columns]
    panels.append(("Clean metric statistics", clean, [c for c in ["M", "M+V", "M+S", "M+L", "M+L+V", "M+L+S"] if c in clean]))
fig, axes = plt.subplots(1, len(panels), figsize=(3.5 * len(panels), 2.8), sharex=True)
axes = np.atleast_1d(axes)
for ax, (title, piv, order) in zip(axes, panels):
    order = [c for c in order if c in piv]
    for i, c in enumerate(order[::-1]):
        v = piv[c]
        col = ORANGE if "S" in c else BLUE
        ax.plot([v.min(), v.max()], [i, i], color=col, lw=2, solid_capstyle="round")
        ax.plot(v.mean(), i, "o", ms=6, color=col, mec="white", mew=1)
        ax.text(1.003, i, f"{v.mean():.3f}", va="center", ha="left", fontsize=8, color=INK, clip_on=False)
    ax.set_yticks(range(len(order))); ax.set_yticklabels([f"${c}$" for c in order[::-1]])
    ax.set_xlim(0.90, 1.0); ax.set_title(title, fontsize=9, color=INK)
    ax.grid(axis="x", color=GRID, lw=.6); ax.set_axisbelow(True)
    ax.set_xlabel("$F_1$, mean and range over 5 seeds")
axes[0].plot([], [], "o-", color=BLUE, label="Tabular or image input")
axes[0].plot([], [], "o-", color=ORANGE, label="Image replaced by raw series")
fig.legend(frameon=False, fontsize=7, loc="upper center", bbox_to_anchor=(.5, 1.06), ncol=2)
fig.tight_layout(w_pad=4)
fig.savefig(FIG / "ablation.pdf", bbox_inches="tight"); plt.close(fig)

r = pd.read_csv(OUT / "bgl_rolling.csv")
fig, axes = plt.subplots(1, 2, figsize=(7, 2.3), sharey=True)
for ax, unit in zip(axes, ["20-line window", "100-line window"]):
    u = r[r.unit == unit]
    rnd = u[u.scheme == "random"].f1
    ax.axhspan(rnd.min(), rnd.max(), color=BLUE, alpha=.25, lw=0)
    ax.axhline(rnd.mean(), color=BLUE, lw=1.2, label="Random split (5 seeds)")
    for scheme, col, mk in (("expanding", ORANGE, "o"), ("sliding", GREEN, "s")):
        s = u[u.scheme == scheme].sort_values("test_block")
        ax.plot(s.test_block, s.f1, marker=mk, color=col, lw=1.2, ms=5, label=f"Chronological, {scheme} window")
    ax.set_title(unit, fontsize=9, color=INK); ax.set_xlabel("Test block (tenth of the log, in time order)")
    ax.set_xticks(range(5, 10)); ax.set_ylim(0, 1.05)
    ax.grid(axis="y", color=GRID, lw=.6); ax.set_axisbelow(True)
axes[0].set_ylabel("XGBoost $F_1$")
h, l = axes[0].get_legend_handles_labels()
fig.legend(h, l, frameon=False, fontsize=7, loc="upper center", bbox_to_anchor=(.5, 1.08), ncol=3)
fig.tight_layout()
fig.savefig(FIG / "bgl.pdf", bbox_inches="tight"); plt.close(fig)

sid = "sample_009464"
orig = next(p for p in (ROOT / "data/multimodal_dataset/dashboards").glob(f"{sid}*"))
fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.2))
for ax, p, title in zip(axes, (orig, ROOT / "data/dashboards_sanitized" / f"{sid}.png"),
                        ("(a) Generated dashboard, which displays the label", "(b) Sanitized dashboard, pixels of the series only")):
    ax.imshow(Image.open(p), interpolation="lanczos"); ax.set_axis_off(); ax.set_title(title, fontsize=8, color=INK)
fig.tight_layout()
fig.savefig(FIG / "dashboards.png", dpi=600, bbox_inches="tight"); plt.close(fig)
print("figures written to", FIG)
