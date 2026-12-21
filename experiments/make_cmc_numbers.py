"""Prints the numbers and LaTeX table rows of the paper from results/revision."""

import json
import re

import numpy as np
import pandas as pd
import yaml
from common import OUT, ROOT

pd.set_option("display.width", 220)
pd.set_option("display.max_columns", 30)


def pm(m, s, d=4):
    return f"{m:.{d}f} $\\pm$ {s:.{d}f}"


p = OUT / "cmc_clean_ablation_runs.csv"
if p.exists():
    a = pd.read_csv(p)
    g = a.groupby("combination").f1.agg(["mean", "std", "count"])
    print("\n== clean ablation (F1)\n", g.round(4))
    t = pd.read_csv(OUT / "cmc_clean_ablation_tests.csv")
    base = a.pivot(index="seed", columns="combination", values="f1")
    for comp in t.comparison.unique():
        x = t[t.comparison == comp]
        l, r = comp.split(" vs ")
        d = base[l] - base[r]
        print(f"{comp}: mean dF1 {d.mean():+.4f} range [{d.min():+.4f}, {d.max():+.4f}] only-correct "
              f"{x.a_only_correct.mean():.1f} / {x.b_only_correct.mean():.1f} seeds p<.05 {int((x.mcnemar_p < .05).sum())}/{len(x)}")

p = OUT / "cmc_end_to_end.csv"
if p.exists():
    e = pd.read_csv(p)
    print("\n== end to end\n", e.groupby("task").agg(["mean", "std"]).round(4).T)

p = OUT / "cmc_timing.csv"
if p.exists():
    print("\n== timing\n", pd.read_csv(p).groupby("model").agg(["mean", "std"]).round(3))

p = OUT / "llm_benchmark_v2.csv"
if p.exists():
    l = pd.read_csv(p)
    STOP = set("the a an of on in to and or for with from by if is are check apply trigger increase send alerts".split())
    tok = lambda s: {w for w in re.findall(r"[a-z]{3,}", str(s).lower()) if w not in STOP}
    layers = yaml.safe_load(open(ROOT / "configs" / "anomaly_scenarios.yaml", encoding="utf8"))["layers"]
    gold = {s["id"]: tok(" ".join(s["remediation"])) for v in layers.values() for s in v["scenarios"]}

    def steps(raw):
        try:
            o = json.loads(raw)
        except Exception:
            m = re.search(r"\{.*\}", str(raw), re.S)
            try:
                o = json.loads(m.group(0)) if m else {}
            except Exception:
                o = {}
        st = o.get("remediation_steps", []) if isinstance(o, dict) else []
        return " ".join(x if isinstance(x, str) else json.dumps(x) for x in st) if isinstance(st, list) else str(st)

    l["coverage"] = [len(gold[s] & tok(steps(r))) / max(1, len(gold[s])) for s, r in zip(l.scenario, l.raw)]
    l["top1"] = l.semantic_rank == 1
    l["parsed"] = l.parse_level > 0
    l["ro_share"] = np.where(l.n_commands > 0, l.n_read_only / l.n_commands.clip(lower=1), np.nan)
    l["has_cmd"] = l.n_commands > 0
    cols = ["latency_s", "parsed", "category_ok", "coverage", "semantic_sim", "semantic_sim_other", "top1", "risky", "ro_share", "has_cmd"]
    g = l.groupby(["model", "prompt"])[cols].mean()
    print("\n== LLM benchmark v2 (n per row)", l.groupby(["model", "prompt"]).size().to_dict(), "\n", g.round(3))
    print("seed spread of category accuracy\n", l.groupby(["model", "prompt", "seed"]).category_ok.mean().groupby(["model", "prompt"]).agg(["min", "max"]).round(2))
    print("predicted categories\n", l.groupby(["model", "prompt"]).category.value_counts().unstack(fill_value=0))
    for (m, pr), x in l.groupby(["model", "prompt"]):
        print(f"\\texttt{{{m}}} & {pr} & {x.latency_s.mean():.1f} & {x.parsed.mean():.2f} & {x.category_ok.mean():.2f} & "
              f"{x.coverage.mean():.2f} & {x.semantic_sim.mean():.2f} & {x.top1.mean():.2f} & {x.risky.mean():.2f} & {x.ro_share.mean():.2f} \\\\")

p = OUT / "rcaeval_detection.csv"
if p.exists():
    d = pd.read_csv(p)
    print("\n== RCAEval detection\n", d.groupby(["features", "protocol"]).f1.agg(["mean", "std"]).unstack().round(3))
p = OUT / "rcaeval_diagnosis.csv"
if p.exists():
    d = pd.read_csv(p)
    print("\n== RCAEval diagnosis\n", d.groupby(["task", "protocol", "features"])[["accuracy", "macro_f1", "top3"]].agg(["mean", "std"]).round(3))
p = OUT / "rcaeval_time_control.csv"
if p.exists():
    print("\n== RCAEval time control\n", pd.read_csv(p).round(3))
