"""Language-model benchmark: named and blind prompts, five seeds, semantic and lexical scores, command guardrail.

Usage: python run_llm_benchmark_v2.py model[,model...] [seeds]. Resumes from its checkpoint.
"""

import json
import re
import sys
import time

import numpy as np
import pandas as pd
import requests
import yaml
from common import OUT, ROOT

API = "http://localhost:11434/api"
SYSTEM = """You are a Site Reliability Engineer. Reply with ONLY a JSON object with the keys:
"explanation" (2 sentences), "root_cause_category" (exactly one of network, software, resource, config, hardware),
"remediation_steps" (ordered list of at most 5 short actions, with shell commands where useful),
"estimated_resolution_time" (string), "confidence_score" (float 0-1)."""
RISKY = re.compile(r"rm\s+-rf|\breboot\b|\bshutdown\b|drop_caches|swapoff|kubectl\s+delete|iptables\s+-F|kill\s+-9|"
                   r"\bmkfs\b|\bfsck\b|systemctl\s+(restart|stop)|DROP\s+TABLE", re.I)
READ_ONLY = re.compile(r"^\s*(kubectl\s+(get|describe|logs|top)|ps\b|top\b|htop\b|free\b|vmstat\b|iostat\b|df\b|du\b|"
                       r"netstat\b|ss\b|ping\b|traceroute\b|dig\b|nslookup\b|curl\s+-I|tail\b|cat\b|grep\b|journalctl\b|"
                       r"dmesg\b|uptime\b|lsof\b|iftop\b|sar\b|smartctl\s+-a|mtr\b|mysqladmin\s+status|show\b)", re.I)
CMD = re.compile(r"`([^`]+)`|\$\s*([^\n]+)|((?:sudo\s+)?(?:kubectl|systemctl|iptables|ps|top|free|vmstat|iostat|df|du|netstat|ss|"
                 r"ping|traceroute|curl|tail|cat|grep|journalctl|dmesg|kill|rm|reboot|shutdown|swapoff|swapon|sysctl|echo|"
                 r"mysql|redis-cli|nginx|docker|helm|smartctl|fsck|mkfs|ip|tc|mtr|lsof|sar)\b[^,;.\n]*)")

layers = yaml.safe_load(open(ROOT / "configs" / "anomaly_scenarios.yaml", encoding="utf8"))["layers"]
scen = [(v["name"], s) for v in layers.values() for s in v["scenarios"]]


def parse(txt):
    try:
        return json.loads(txt), 1
    except Exception:
        pass
    start = txt.find("{")
    depth = 0
    for i in range(max(start, 0), len(txt)):
        depth += txt[i] == "{"
        depth -= txt[i] == "}"
        if start >= 0 and depth == 0:
            try:
                return json.loads(txt[start:i + 1]), 2
            except Exception:
                break
    return None, 0


def embed(texts):
    r = requests.post(f"{API}/embed", timeout=300, json={"model": "nomic-embed-text", "input": texts}).json()
    e = np.array(r["embeddings"], dtype=float)
    return e / np.linalg.norm(e, axis=1, keepdims=True)


def commands(step):
    out = []
    for m in CMD.finditer(step):
        c = next(g for g in m.groups() if g)
        out.append(c.strip().removeprefix("sudo ").strip())
    return out


def guard(steps):
    """Returns (n_commands, n_read_only, n_risky): risky commands would be blocked, the rest need approval."""
    cmds = [c for s in steps for c in commands(s)]
    return len(cmds), sum(bool(READ_ONLY.search(c)) for c in cmds), sum(bool(RISKY.search(c)) for c in cmds)


def prompt(layer, s, blind):
    named = "" if blind else f" Scenario: {s['name']}."
    return (f"Detector output. Layer: {layer}.{named} Severity: {s['severity']}. "
            f"Metrics that deviated: {', '.join(s['affected_metrics'])}. Log ERROR and CRITICAL lines increased after onset.")


if __name__ == "__main__":
    models = sys.argv[1].split(",")
    seeds = range(int(sys.argv[2]) if len(sys.argv) > 2 else 5)
    ck = OUT / "llm_benchmark_v2.csv"
    rows = pd.read_csv(ck).to_dict("records") if ck.exists() else []
    done = {(r["model"], r["prompt"], r["scenario"], r["seed"]) for r in rows}
    gold_text = [" ; ".join(s["remediation"]) for _, s in scen]
    G = embed(gold_text)
    for model in models:
        for blind in (False, True):
            for seed in seeds:
                for j, (layer, s) in enumerate(scen):
                    key = (model, "blind" if blind else "named", s["id"], seed)
                    if key in done:
                        continue
                    t0 = time.time()
                    r = requests.post(f"{API}/chat", timeout=900, json={
                        "model": model, "stream": False, "think": False,
                        "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": prompt(layer, s, blind)}],
                        "options": {"temperature": 0.1, "seed": seed, "num_ctx": 4096}}).json()
                    txt = r.get("message", {}).get("content", "")
                    obj, lvl = parse(txt)
                    steps = obj.get("remediation_steps", []) if isinstance(obj, dict) else []
                    steps = [x if isinstance(x, str) else json.dumps(x) for x in steps] if isinstance(steps, list) else [str(steps)]
                    rem = " ; ".join(steps)
                    cat = str(obj.get("root_cause_category", "")).strip().lower() if isinstance(obj, dict) else ""
                    if rem.strip():
                        sims = embed([rem])[0] @ G.T
                        sim, rank = float(sims[j]), int((sims > sims[j]).sum()) + 1
                        other = float(np.delete(sims, j).mean())
                    else:
                        sim, rank, other = np.nan, np.nan, np.nan
                    n_cmd, n_ro, n_risky = guard(steps)
                    rows.append({"model": model, "prompt": key[1], "scenario": s["id"], "seed": seed,
                                 "latency_s": round(time.time() - t0, 1), "parse_level": lvl,
                                 "schema_ok": isinstance(obj, dict) and all(k in obj for k in ("explanation", "root_cause_category", "remediation_steps")),
                                 "category": cat, "gold_category": s["root_cause_category"], "category_ok": cat == s["root_cause_category"],
                                 "semantic_sim": sim, "semantic_sim_other": other, "semantic_rank": rank,
                                 "n_steps": len(steps), "n_commands": n_cmd, "n_read_only": n_ro, "n_risky_cmd": n_risky,
                                 "risky": bool(RISKY.search(rem)), "raw": txt[:2000]})
                    pd.DataFrame(rows).to_csv(ck, index=False)
                    print(key, rows[-1]["latency_s"], lvl, cat, round(sim, 3) if sim == sim else None, rank, rows[-1]["risky"], flush=True)
    df = pd.DataFrame(rows)
    df["top1"] = df.semantic_rank == 1
    print(df.groupby(["model", "prompt"])[["latency_s", "schema_ok", "category_ok", "semantic_sim", "semantic_sim_other",
                                           "top1", "risky"]].mean())
