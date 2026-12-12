"""Host-side driver. Usage: python run_experiments.py <1|2|3> [--limit N]
Builds the grid for a stage, writes one compose file per run, runs 2 clusters in parallel,
and retries runs rejected by the jitter check (up to 3 attempts).
A Docker network-creation collision ("Pool overlaps") means the run never started, so it is retried
without using up an attempt."""
import json, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from queue import Queue
import yaml

CFG = yaml.safe_load(open("configs/config.yaml"))
RESULTS = Path("results").resolve()
RAFT = {"baseline": dict(PREVOTE="0", CHECKQUORUM="0"),
        "prevote_cq": dict(PREVOTE="1", CHECKQUORUM="1")}


def grid(stage):
    fx = CFG["fixed"]
    if stage == 1:
        s = CFG["stage1"]
        for raft in s["raft"]:
            for d in s["partition_s"]:
                for seed in fx["seeds"]:
                    yield dict(id=f"s1_{raft}_d{d}_seed{seed}", raft=raft, seed=seed,
                               part=dict(pre=s["pre_s"], dur=d), run_len=s["pre_s"] + d + s["post_s"])
    elif stage == 2:
        s = CFG["stage2"]
        for cond, p in s["conditions"].items():
            for a in s["availability"]:
                for seed in fx["seeds"]:
                    yield dict(id=f"s2_{cond}_a{int(a * 100)}_seed{seed}", raft=s["raft"], seed=seed,
                               outage=dict(avail=a, **p), run_len=s["run_s"])
    else:                                              # Stage 3: placement x cluster size, site-level outages
        s = CFG["stage3"]
        for nk, kinds in s["placements"].items():      # nk = "n3", "n5", "n7"
            for kind, placement in kinds.items():      # kind = "conc" | "spread"
                for seed in fx["seeds"]:
                    yield dict(id=f"s3_{nk}_{kind}_seed{seed}", raft=s["raft"], seed=seed,
                               placement=placement,    # replicas per site, e.g. [3, 1, 1]
                               outage=dict(avail=s["availability"], rho=s["rho"], kappa=s["kappa"]),
                               run_len=s["run_s"])


def build(run, slot, attempt):
    """Write run.json + compose.yml. `slot` (1 or 2) gives each parallel cluster its own subnets."""
    fx = CFG["fixed"]
    placement = run.get("placement") or [1] * fx["replicas"]       # Stage 1-2: one replica per site
    ids = [f"r{k + 1}" for k in range(sum(placement))]
    site_of, k = {}, 0
    for s, cnt in enumerate(placement):                            # r1..rc -> S1, next cnt -> S2, ...
        for _ in range(cnt):
            site_of[ids[k]] = f"S{s + 1}"
            k += 1
    proj = f"{run['id']}_t{attempt}"
    d = RESULTS / proj
    (d / "logs").mkdir(parents=True, exist_ok=True)
    core_ip = {i: f"10.77.{slot}.{11 + k}" for k, i in enumerate(ids)}   # Raft traffic (gets cut)
    ctl_ip = {i: f"10.78.{slot}.{11 + k}" for k, i in enumerate(ids)}    # harness control (never cut)
    cfg = dict(run, out="/results", ids=ids, sites=site_of,
               containers={i: f"{proj}_{i}" for i in ids}, core_ip=core_ip, ctl_ip=ctl_ip,
               core_net=f"{proj}_core", warm=fx["warmup_s"], cooldown=fx["cooldown_s"],
               window_s=fx["window_s"], epoch_s=fx["epoch_s"], sensors=fx["sensors"],
               exc_frac=fx["excursion_fraction"], max_lag=fx["validity"]["max_loop_lag_s"])
    (d / "run.json").write_text(json.dumps(cfg))
    host = d.as_posix()
    svc = {i: dict(image="raftlab", container_name=cfg["containers"][i], command=["python", "node.py"],
                   environment=dict(NODE_ID=i, LOG_DIR="/logs", **RAFT[run["raft"]],
                                    PEERS=",".join(f"{j}={core_ip[j]}:5000" for j in ids if j != i)),
                   cap_add=["NET_ADMIN"], cpus=0.5, mem_limit="256m",    # CPU cap protects laptop + timing
                   volumes=[f"{host}/logs:/logs"],
                   networks=dict(core=dict(ipv4_address=core_ip[i]), ctl=dict(ipv4_address=ctl_ip[i])))
           for i in ids}
    svc["harness"] = dict(image="raftlab", command=["python", "run.py", "/results/run.json"], depends_on=ids,
                          volumes=[f"{host}:/results", "/var/run/docker.sock:/var/run/docker.sock"],
                          networks=dict(ctl=dict(ipv4_address=f"10.78.{slot}.5")))
    nets = dict(core=dict(name=cfg["core_net"], ipam=dict(config=[dict(subnet=f"10.77.{slot}.0/24")])),
                ctl=dict(name=f"{proj}_ctl", ipam=dict(config=[dict(subnet=f"10.78.{slot}.0/24")])))
    (d / "compose.yml").write_text(yaml.safe_dump(dict(services=svc, networks=nets)))
    return d, proj


def execute(run, slot):
    attempt, net_retries = 0, 0
    while attempt < 3:                                  # up to 3 real attempts (jitter rejections or crashes)
        d, proj = build(run, slot, attempt)
        base = ["docker", "compose", "-f", str(d / "compose.yml"), "-p", proj]
        try:
            r = subprocess.run(base + ["up", "--abort-on-container-exit", "--exit-code-from", "harness"],
                               timeout=run["run_len"] + 240, capture_output=True, text=True, errors="replace")
            log = r.stdout + "\n" + r.stderr
        except subprocess.TimeoutExpired:
            log = "TIMEOUT: run took longer than expected\n"
        (d / "up.log").write_text(log, encoding="utf-8")                       # keep Docker's output for debugging
        subprocess.run(base + ["down", "-v", "--remove-orphans"], capture_output=True)
        if "Pool overlaps" in log and net_retries < 5:  # Docker could not create the networks: run never started
            net_retries += 1
            print(run["id"], f"network collision, retrying ({net_retries}/5)", flush=True)
            time.sleep(5)
            continue                                    # same attempt number: does not use up an attempt
        meta = json.loads((d / "meta.json").read_text()) if (d / "meta.json").exists() else {"valid": False}
        print(run["id"], f"attempt {attempt}", "valid" if meta["valid"] else "REJECTED",
              f"lag_max={meta.get('lag_max', 'n/a')}", flush=True)
        if meta["valid"]:
            d.rename(RESULTS / run["id"])               # final name; meta.json there = run is done
            return
        attempt += 1
    print("GAVE UP:", run["id"], flush=True)


if __name__ == "__main__":
    runs = [r for r in grid(int(sys.argv[1])) if not (RESULTS / r["id"] / "meta.json").exists()]  # resumable
    if "--limit" in sys.argv:
        runs = runs[:int(sys.argv[sys.argv.index("--limit") + 1])]
    slots = Queue()
    for k in (1, 2):
        slots.put(k)

    def job(r):
        k = slots.get()
        try:
            execute(r, k)
        finally:
            slots.put(k)
    with ThreadPoolExecutor(2) as ex:                   # 2 clusters at once (laptop limit)
        list(ex.map(job, runs))