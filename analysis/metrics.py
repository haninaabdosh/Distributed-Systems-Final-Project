"""Per-run metrics + aggregate tables and plots. Run from the repo root: python analysis/metrics.py"""
import glob, json, re
from pathlib import Path
import numpy as np, pandas as pd
import yaml
from scipy.stats import bootstrap
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from theory import quorum_prob


def load_events(d):
    """All replica events of one run. Followers that never campaigned have empty logs, which is normal;
    a run where EVERY log is empty is not (a valid run must have elected a leader), so we warn about it."""
    frames = [pd.read_json(f, lines=True) for f in glob.glob(str(d / "logs" / "*.jsonl"))
              if Path(f).stat().st_size > 0]
    if frames:
        return pd.concat(frames)
    print(f"WARNING: {d.name} has no replica events (all logs empty)")
    return pd.DataFrame({"t": pd.Series(dtype=float), "id": pd.Series(dtype=str),
                         "ev": pd.Series(dtype=str), "term": pd.Series(dtype=float)})


def run_metrics(d):
    d = Path(d)
    meta, w = json.load(open(d / "meta.json")), pd.read_csv(d / "windows.csv")
    ok = w.dropna(subset=["ack"])
    lat = ok.ack - ok.close                                       # commit latency
    # Worst commit gap = longest wait between consecutive commit acknowledgements, from the first window
    # close to the last commit. The cooldown tail after the last window is NOT a gap. If some windows never
    # committed, the final wait lasted until the run ended, so the run end is added as an edge.
    edges = np.r_[w.close.min(), np.sort(ok.ack.values)]
    if len(ok) < len(w):
        edges = np.r_[edges, meta["t_end"]]
    worst_gap = np.diff(edges).max() if len(edges) > 1 else np.nan
    m = dict(run=d.name, liveness=len(ok) / len(w), lat_med=lat.median(), lat_p95=lat.quantile(.95),
             lat_p99=lat.quantile(.99), worst_gap=worst_gap,
             divergence=meta["divergence"], msgs_per_commit=meta["msgs"] / max(len(ok), 1))
    exc = w.dropna(subset=["exc"])
    ag = exc.ack.fillna(meta["t_end"]) - exc.exc                  # alert gap (uncommitted counted up to run end)
    m.update(alert_gap_mean=ag.mean(), alert_gap_max=ag.max(), alert_missed=int(exc.ack.isna().sum()))
    ev = load_events(d)
    m["elections_won"] = int(((ev.ev == "leader") & (ev.t >= meta["t0"])).sum())
    cfg = json.load(open(d / "run.json"))
    if "placement" in cfg:                                        # Stage 3 only
        sites = cfg["sites"]; n = len(sites)
        rows = [json.loads(l) for l in open(d / "faults.jsonl")][:-1]      # last row is the final heal
        # ground truth from the fault log: was a majority of replicas in up-sites during this epoch?
        has_q = np.array([sum(sites[r] not in row["sites"] for r in sites) > n / 2 for row in rows])
        longest = cur = 0
        for h in has_q:
            cur = 0 if h else cur + 1
            longest = max(longest, cur)
        m.update(quorum_avail=has_q.mean(), no_quorum_longest_s=longest * cfg["epoch_s"])
    if "part" in meta:                                            # Stage 1 only
        p = meta["part"]
        m.update(bumps=p["bumps"], expected=p["dur"] / 1.5)       # H2: duration / mean election timeout
        for line in map(json.loads, open(d / "status.jsonl")):
            s = line["s"]
            if (line["t"] >= p["t_heal"] and len({x["term"] for x in s}) == 1
                    and sum(x["role"] == "leader" for x in s) == 1 and all(x["commit"] >= p["H"] for x in s)):
                m["converge_s"] = line["t"] - p["t_heal"]         # post-heal convergence (0.25 s resolution)
                m["reelections"] = int(((ev.ev == "leader") & (ev.t >= p["t_heal"]) & (ev.t <= line["t"])).sum())
                break
    return m


def ci(x):
    """Bootstrap 95% CI of the mean (Efron 1979). Percentile method, since n=5 is small."""
    x = np.asarray(x, float); x = x[~np.isnan(x)]
    if len(x) == 0: return np.nan, np.nan
    if len(x) < 2 or np.ptp(x) == 0: return x.mean(), x.mean()
    r = bootstrap((x,), np.mean, confidence_level=.95, n_resamples=10000, method="percentile", random_state=0)
    return r.confidence_interval.low, r.confidence_interval.high


def table(df, keys, cols):
    rows = []
    for k, g in df.groupby(keys):
        row = dict(zip(keys, k if isinstance(k, tuple) else (k,)), runs=len(g))
        for c in cols:
            lo, hi = ci(g[c]); row[c] = f"{g[c].mean():.2f} [{lo:.2f}, {hi:.2f}]"
        rows.append(row)
    return pd.DataFrame(rows)


def stage3(df, cfg):
    """RQ3 / H3: placement and cluster size under site-level outages."""
    s3 = df[df.run.str.startswith("s3")].copy()
    if s3.empty:
        return
    out = Path("results")
    s3[["n", "kind"]] = s3.run.str.extract(r"s3_n(\d)_(conc|spread)_")
    s3["seed"] = s3.run.str.extract(r"seed(\d+)")[0].astype(int)
    t3 = table(s3, ["n", "kind"], ["quorum_avail", "liveness", "no_quorum_longest_s", "worst_gap",
                                   "alert_gap_mean", "alert_gap_max", "msgs_per_commit", "divergence"])
    print(t3.to_string(index=False)); t3.to_csv(out / "stage3_table.csv", index=False)

    c3 = cfg["stage3"]
    q_site = 1 - c3["availability"] ** (c3["kappa"] / 2)          # same formula as outage.schedule
    for nk, kinds in c3["placements"].items():
        for kind, pl in kinds.items():
            print(f"theory {nk} {kind:6s} {pl}: quorum availability = {quorum_prob(pl, q_site):.4f}")

    # H3 first clause: paired by seed (same seed = same site schedule for both placements)
    for col in ["quorum_avail", "alert_gap_mean", "worst_gap"]:
        pv = s3.pivot_table(index=["n", "seed"], columns="kind", values=col)
        pv["diff"] = pv.spread - pv.conc
        for n, g in pv.groupby("n"):
            lo, hi = ci(g["diff"])
            wins = (g["diff"] > 0).sum() if col == "quorum_avail" else (g["diff"] < 0).sum()
            print(f"H3 {col:15s} n={n}: spread - conc = {g['diff'].mean():+.3f}  95% CI [{lo:+.3f}, {hi:+.3f}]  spread better in {wins}/{len(g)} seeds")

    # H3 second clause uses Stage 2 data: does the worst case grow faster than the mean as site correlation rises?
    s2 = df[df.run.str.startswith("s2")].copy()
    if len(s2):
        s2[["cond", "avail"]] = s2.run.str.extract(r"s2_(independent|bursty|site_k05|site_k10)_a(\d+)_")
        r = s2.groupby(["avail", "cond"])[["alert_gap_mean", "alert_gap_max"]].mean()
        r["max_over_mean"] = r.alert_gap_max / r.alert_gap_mean
        print(r.round(2))

    # plots: quorum availability (black ticks = theory), mean alert gap, messages per commit
    ns = sorted(s3.n.unique())
    fig, axs = plt.subplots(1, 3, figsize=(12, 3.5))
    for ax, col, lab in zip(axs, ["quorum_avail", "alert_gap_mean", "msgs_per_commit"],
                            ["quorum availability", "mean alert gap (s)", "messages per commit"]):
        for j, kind in enumerate(["conc", "spread"]):
            g = [s3[(s3.n == n) & (s3.kind == kind)][col] for n in ns]
            means, cis = [x.mean() for x in g], [ci(x) for x in g]
            err = [[m - c[0] for m, c in zip(means, cis)], [c[1] - m for m, c in zip(means, cis)]]
            ax.bar(np.arange(len(ns)) + (j - .5) * .35, means, .35, yerr=err, capsize=3, label=kind)
        ax.set_xticks(range(len(ns))); ax.set_xticklabels([f"{n} replicas" for n in ns]); ax.set_ylabel(lab)
    for j, kind in enumerate(["conc", "spread"]):
        axs[0].plot(np.arange(len(ns)) + (j - .5) * .35,
                    [quorum_prob(c3["placements"][f"n{n}"][kind], q_site) for n in ns], "k_", ms=18)
    axs[0].legend(); fig.tight_layout(); fig.savefig(out / "stage3_placement.png", dpi=200)


def main():
    runs = [d for d in sorted(Path("results").glob("s[123]_*"))
            if (d / "meta.json").exists() and not re.search(r"_t\d$", d.name)]   # skip rejected attempts
    df = pd.DataFrame([run_metrics(d) for d in runs])
    if df.empty:
        print("No finished runs in results/ yet."); return
    out = Path("results"); out.mkdir(exist_ok=True)
    s1 = df[df.run.str.startswith("s1")].copy()
    if len(s1):
        s1[["raft", "dur"]] = s1.run.str.extract(r"s1_(baseline|prevote_cq)_d(\d+)_")
        s1["dur"] = s1.dur.astype(int)
        t1 = table(s1, ["raft", "dur"], ["bumps", "expected", "converge_s", "reelections", "divergence"])
        print(t1.to_string(index=False)); t1.to_csv(out / "stage1_table.csv", index=False)
        fig, ax = plt.subplots(figsize=(5, 3.5))
        for raft, g in s1.groupby("raft"):
            a = g.groupby("dur").bumps.agg(["mean"]).join(pd.DataFrame({d: ci(x.bumps) for d, x in g.groupby("dur")}, index=["lo", "hi"]).T)
            ax.errorbar(a.index, a["mean"], yerr=[a["mean"] - a.lo, a.hi - a["mean"]], marker="o", capsize=3, label=raft)
        xs = sorted(s1.dur.unique()); ax.plot(xs, [x / 1.5 for x in xs], "k--", label="duration / 1.5 s")
        ax.set(xlabel="partition duration (s)", ylabel="term increments (isolated replica)"); ax.legend()
        fig.tight_layout(); fig.savefig(out / "stage1_term_inflation.png", dpi=200)
    s2 = df[df.run.str.startswith("s2")].copy()
    if len(s2):
        s2[["cond", "avail"]] = s2.run.str.extract(r"s2_(independent|bursty|site_k05|site_k10)_a(\d+)_")
        t2 = table(s2, ["avail", "cond"], ["liveness", "lat_p99", "worst_gap", "alert_gap_mean", "alert_gap_max", "alert_missed", "divergence"])
        print(t2.to_string(index=False)); t2.to_csv(out / "stage2_table.csv", index=False)
        order = ["independent", "bursty", "site_k05", "site_k10"]
        fig, axs = plt.subplots(1, 2, figsize=(9, 3.5))
        for ax, col, lab in zip(axs, ["alert_gap_mean", "worst_gap"], ["mean alert gap (s)", "worst commit gap (s)"]):
            for av, g in s2.groupby("avail"):
                m = g.groupby("cond")[col].mean().reindex(order)
                ax.plot(order, m.values, marker="o", label=f"availability 0.{av}")
            ax.set(ylabel=lab); ax.tick_params(axis="x", rotation=20); ax.legend()
        fig.tight_layout(); fig.savefig(out / "stage2_outage_models.png", dpi=200)

    stage3(df, yaml.safe_load(open("configs/config.yaml")))

if __name__ == "__main__":
    main()