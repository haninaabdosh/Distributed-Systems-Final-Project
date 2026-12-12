"""Runs ONE experiment inside the harness container (attached to the 'ctl' network, which is never cut).
Stage 1 = scripted partition of one follower; Stage 2 = seeded outage schedule."""
import asyncio, csv, json, random, sys, time
import docker, grpc
import raft_pb2 as pb, raft_pb2_grpc as rpc
from outage import schedule

cfg = json.load(open(sys.argv[1]))
ids, sites, OUT = cfg["ids"], cfg["sites"], cfg["out"]
WINDOW, EPOCH = cfg["window_s"], cfg["epoch_s"]
dock = docker.from_env()                               # talks to Docker via the mounted socket
core = dock.networks.get(cfg["core_net"])              # the network carrying Raft traffic
stubs = {}                                             # filled in main(): grpc.aio channels must be created inside the running event loop
T0M = T0W = 0.0                                        # run start: monotonic and wall clock (set in main)


async def admin(i, cmd="status"):
    r = await stubs[i].Admin(pb.AdminReq(cmd=cmd), timeout=1.0)
    return json.loads(r.json)


async def at(off):
    """Sleep until `off` seconds after the run started."""
    await asyncio.sleep(max(0.0, T0M + off - time.monotonic()))

# ---- fault primitives (blocking Docker SDK calls; always run via asyncio.to_thread) ----
def cut_site(i):                                       # whole replica/site loses the core network
    core.disconnect(cfg["containers"][i], force=True)

def heal_site(i):                                      # static IP so peers' addresses stay valid
    core.connect(cfg["containers"][i], ipv4_address=cfg["core_ip"][i])

def set_link(op, a, b):
    """op '-I' starts dropping, '-D' stops. Drops both directions (INPUT chain at both ends)."""
    for x, y in ((a, b), (b, a)):
        dock.containers.get(cfg["containers"][x]).exec_run(
            ["iptables", op, "INPUT", "-s", cfg["core_ip"][y], "-j", "DROP"])


async def poller(status, end):
    """Every 0.25 s: status of all replicas (terms, roles, commit, counters, loop lag)."""
    while time.monotonic() < T0M + end:
        try:
            s = await asyncio.gather(*(admin(i) for i in ids))
            status.append({"t": time.time(), "s": s})
        except grpc.aio.AioRpcError:
            pass
        await asyncio.sleep(0.25)


async def workload(rows, n_windows, end):
    """15 simulated fridge sensors -> one log entry per 5 s window, submitted at window close."""
    rng = random.Random(cfg["seed"])
    plan = []                                          # fixed by the seed, independent of timing
    for _ in range(n_windows):
        exc = rng.uniform(0, WINDOW) if rng.random() < cfg["exc_frac"] else None
        temps = [round(rng.gauss(5, 0.7), 2) for _ in range(cfg["sensors"])]
        if exc is not None:
            temps[rng.randrange(len(temps))] = 9.5     # excursion: outside 2-8 C
        plan.append((exc, temps))
    hint = [ids[0]]                                    # replica we believe is the leader

    def nxt(i):
        return ids[(ids.index(i) + 1) % len(ids)]

    async def submit(data):                            # retry until committed or the run ends
        while time.monotonic() < T0M + end:
            i = hint[0]
            try:
                r = await stubs[i].Submit(pb.SubmitReq(data=data), timeout=1.5)
                if r.ok:
                    return time.time()                 # commit acknowledgement time
                hint[0] = r.leader_hint if r.leader_hint in ids and r.leader_hint != i else nxt(i)
            except grpc.aio.AioRpcError:
                hint[0] = nxt(i)
            await asyncio.sleep(0.05)
        return None

    async def one(w):
        await at((w + 1) * WINDOW)                     # window closes
        exc, temps = plan[w]
        ack = await submit(json.dumps({"w": w, "alert": exc is not None, "temps": temps}))
        rows.append(dict(w=w, close=T0W + (w + 1) * WINDOW,
                         exc=None if exc is None else T0W + w * WINDOW + exc, ack=ack))
    await asyncio.gather(*(one(w) for w in range(n_windows)))


async def injector(flog, n_epochs):
    """Stage 2: apply the seeded schedule at each 2 s epoch boundary; heal everything after the last epoch."""
    links, site_down = schedule(cfg["seed"], n_epochs, sites, **cfg["outage"])
    by_site = {s: [i for i in ids if sites[i] == s] for s in set(sites.values())}
    cur_s, cur_l = set(), set()
    for e in range(n_epochs + 1):
        await at(e * EPOCH)
        live = e < n_epochs
        want_s = {s for s, d in site_down.items() if live and d[e]}
        want_l = {l for l, d in links.items() if live and d[e]}
        jobs = []
        for s in want_s - cur_s: jobs += [asyncio.to_thread(cut_site, i) for i in by_site[s]]
        for s in cur_s - want_s: jobs += [asyncio.to_thread(heal_site, i) for i in by_site[s]]
        for l in want_l - cur_l: jobs.append(asyncio.to_thread(set_link, "-I", *l))
        for l in cur_l - want_l: jobs.append(asyncio.to_thread(set_link, "-D", *l))
        await asyncio.gather(*jobs)
        cur_s, cur_l = want_s, want_l
        flog.append(dict(t=time.time(), epoch=e, sites=sorted(want_s), links=["-".join(l) for l in sorted(want_l)]))


async def partition(meta):
    """Stage 1: after `pre` s, cut one follower for `dur` s, then heal. Records term inflation."""
    pre, dur = cfg["part"]["pre"], cfg["part"]["dur"]
    await at(pre)
    st = await asyncio.gather(*(admin(i) for i in ids))
    leader = next((s["id"] for s in st if s["role"] == "leader"), ids[0])
    victim = random.Random(cfg["seed"]).choice([i for i in ids if i != leader])
    before = await admin(victim)
    t_cut = time.time()
    await asyncio.to_thread(cut_site, victim)
    await at(pre + dur)
    after = await admin(victim)
    others = await asyncio.gather(*(admin(i) for i in ids if i != victim))
    H = max(o["commit"] for o in others)               # what the cluster had committed at heal time
    t_heal = time.time()
    await asyncio.to_thread(heal_site, victim)
    meta["part"] = dict(victim=victim, leader=leader, dur=dur, t_cut=t_cut, t_heal=t_heal,
                        bumps=after["term_bumps"] - before["term_bumps"],
                        term_before=before["term"], term_after=after["term"], H=H)


async def main():
    global T0M, T0W
    stubs.update({i: rpc.RaftStub(grpc.aio.insecure_channel(f'{cfg["ctl_ip"][i]}:5000')) for i in ids})
    await asyncio.sleep(cfg["warm"])                   # warm-up (discarded): first election settles
    await asyncio.gather(*(admin(i) for i in ids))     # discard warm-up lag counters (a status call resets them)
    T0M, T0W = time.monotonic(), time.time()
    run_len, cool = cfg["run_len"], cfg["cooldown"]
    n_windows = int((run_len - cool) // WINDOW)
    rows, status, flog, meta = [], [], [], {}
    jobs = [poller(status, run_len), workload(rows, n_windows, run_len)]
    if cfg.get("outage"):
        jobs.append(injector(flog, int((run_len - cool) // EPOCH)))
    if cfg.get("part"):
        jobs.append(partition(meta))
    await asyncio.gather(*jobs)
    await at(run_len)

    # Safety check (H1): committed logs are append-only, so checking at the end covers the whole run.
    logs = {i: await admin(i, "committed") for i in ids}
    m = min(len(l) for l in logs.values())
    divergence = sum(len({tuple(logs[i][k]) for i in ids}) > 1 for k in range(m))

    snaps = [x for s in status for x in s["s"]]
    lag_max = max((x["lag_max"] for x in snaps), default=99.0)
    msgs = (sum(x["msgs"] for x in status[-1]["s"]) - sum(x["msgs"] for x in status[0]["s"])) if status else 0
    meta.update(id=cfg["id"], seed=cfg["seed"], t0=T0W, t_end=T0W + run_len, divergence=divergence,
                valid=bool(status) and lag_max <= cfg["max_lag"], lag_max=lag_max,
                lag_n=sum(x["lag_n"] for x in snaps), msgs=msgs)
    with open(f"{OUT}/windows.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, ["w", "close", "exc", "ack"]); wr.writeheader()
        for r in sorted(rows, key=lambda r: r["w"]):
            wr.writerow({k: ("" if v is None else v) for k, v in r.items()})
    with open(f"{OUT}/status.jsonl", "w") as f:
        f.writelines(json.dumps(s) + "\n" for s in status)
    with open(f"{OUT}/faults.jsonl", "w") as f:
        f.writelines(json.dumps(s) + "\n" for s in flog)
    json.dump(meta, open(f"{OUT}/meta.json", "w"))      # written last: its presence = run finished

asyncio.run(main())