"""Stage 1 demo (term inflation). One command does everything: python demo_stage1.py"""
import json, os, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import yaml

CLUSTERS = [  # title, compose project, subnet slot, PreVote/CheckQuorum flag
    ("BASELINE RAFT", "demo_base", 1, "0"),
    ("PREVOTE + CHECKQUORUM", "demo_fix", 2, "1"),
]
IDS = ("r1", "r2", "r3")
T_CUT, T_HEAL, T_END = 30, 60, 110      # seconds after you press Enter: cut, heal, finish
DIR = Path("demo")
DIR.mkdir(exist_ok=True)
os.system("")                            # lets Windows consoles show ANSI colours / clear screen

CODE = (
    "import asyncio,grpc,raft_pb2 as pb,raft_pb2_grpc as rpc\n"
    "async def m():\n"
    "    ch=grpc.aio.insecure_channel('localhost:5000')\n"
    "    r=await rpc.RaftStub(ch).Admin(pb.AdminReq(cmd='status'),timeout=1)\n"
    "    print(r.json)\n"
    "asyncio.run(m())\n"
)


def write_compose(proj, slot, flag):
    ip = {i: f"10.79.{slot}.{11 + k}" for k, i in enumerate(IDS)}
    svc = {}
    for i in IDS:
        svc[i] = dict(
            image="raftlab", container_name=f"{proj}_{i}", command=["python", "node.py"],
            environment=dict(NODE_ID=i, LOG_DIR="/tmp", PREVOTE=flag, CHECKQUORUM=flag,
                             PEERS=",".join(f"{j}={ip[j]}:5000" for j in IDS if j != i)),
            cpus=1.0, mem_limit="256m", networks=dict(core=dict(ipv4_address=ip[i])))
    nets = dict(core=dict(name=f"{proj}_core",
                          ipam=dict(config=[dict(subnet=f"10.79.{slot}.0/24")])))
    (DIR / f"{proj}.yml").write_text(yaml.safe_dump(dict(services=svc, networks=nets)))


def dc(proj, *args):
    return subprocess.run(["docker", "compose", "-f", str(DIR / f"{proj}.yml"), "-p", proj, *args],
                          capture_output=True, text=True)


def get(job):
    proj, i = job
    try:
        r = subprocess.run(["docker", "exec", f"{proj}_{i}", "python", "-c", CODE],
                           capture_output=True, text=True, timeout=5)
        return json.loads(r.stdout)
    except Exception:
        return None


POOL = ThreadPoolExecutor(6)


def snapshot():
    jobs = [(p, i) for _, p, _, _ in CLUSTERS for i in IDS]
    res = dict(zip(jobs, POOL.map(get, jobs)))
    return {p: {i: res[(p, i)] for i in IDS} for _, p, _, _ in CLUSTERS}


def render(snap, banner, victims):
    out = ["\033[2J\033[H", "STAGE 1 DEMO: one follower is cut off from the network", banner, ""]
    for title, proj, _, _ in CLUSTERS:
        out.append(f"=== {title} ===")
        out.append(f"{'node':<8}{'role':<11}{'term':<7}{'term_bumps':<12}{'stepdowns':<11}{'leader'}")
        for i in IDS:
            s = snap[proj][i]
            tag = " (CUT)" if victims.get(proj) == i else ""
            if s is None:
                out.append(f"{i + tag:<8}(not responding)")
            else:
                out.append(f"{i + tag:<8}{s['role']:<11}{s['term']:<7}{s['term_bumps']:<12}"
                           f"{s['stepdowns']:<11}{s['leader']}")
        out.append("")
    print("\n".join(out), flush=True)


def ready(snap):
    for _, p, _, _ in CLUSTERS:
        s = list(snap[p].values())
        if any(x is None for x in s):
            return False
        if sum(x["role"] == "leader" for x in s) != 1 or len({x["term"] for x in s}) != 1:
            return False
    return True


def sh(*a):
    subprocess.run(a, check=True, capture_output=True, text=True)


def main():
    for _, p, slot, flag in CLUSTERS:
        write_compose(p, slot, flag)
    print("Cleaning up any old demo containers...")
    for _, p, _, _ in CLUSTERS:
        dc(p, "down")
    try:
        print("Starting both clusters (about 15-25 s)...")
        for _, p, _, _ in CLUSTERS:
            r = dc(p, "up", "-d")
            if r.returncode:
                print(r.stderr)
                sys.exit("Could not start the clusters (is the 'raftlab' image built and Docker running?)")
        t = time.time()
        while time.time() - t < 90:
            snap = snapshot()
            if ready(snap):
                break
            time.sleep(1)
        else:
            sys.exit("Clusters did not settle on one leader within 90 s. Run again.")
        render(snap, "READY. Both clusters have one leader and one shared term.", {})
        input("\nPress Enter to start the demo...")

        t0 = time.time()
        victims, at_cut, at_heal = {}, {}, {}
        cut_done = heal_done = False
        while True:
            el = time.time() - t0
            if el >= T_END:
                break
            snap = snapshot()
            if not cut_done and el >= T_CUT:
                for _, p, _, _ in CLUSTERS:
                    v = next(i for i in IDS if snap[p][i] and snap[p][i]["role"] != "leader")
                    sh("docker", "network", "disconnect", "-f", f"{p}_core", f"{p}_{v}")
                    victims[p] = v
                    at_cut[p] = snap[p][v]["term_bumps"]
                cut_done = True
            if cut_done and not heal_done and el >= T_HEAL:
                for _, p, slot, _ in CLUSTERS:
                    v = victims[p]
                    at_heal[p] = snap[p][v]["term_bumps"]
                    sh("docker", "network", "connect", "--ip", f"10.79.{slot}.1{v[1]}", f"{p}_core", f"{p}_{v}")
                heal_done = True
            if el < T_CUT:
                banner = f"PHASE 1: healthy cluster. Follower is cut in {int(T_CUT - el)} s"
            elif el < T_HEAL:
                banner = f"PHASE 2: follower CUT OFF. Reconnecting in {int(T_HEAL - el)} s"
            else:
                banner = "PHASE 3: follower RECONNECTED. Watch the leader and the terms"
            render(snap, banner, victims if (cut_done and not heal_done) else {})
            time.sleep(0.5)

        snap = snapshot()
        render(snap, "DONE", {})
        print("RESULT (this live run, 30 s cut):")
        for title, p, _, _ in CLUSTERS:
            bumps = at_heal[p] - at_cut[p]
            stepdowns = sum(s["stepdowns"] for s in snap[p].values() if s)
            print(f"  {title:<24} cut follower raised its term {bumps:>2} times | leader stepdowns after heal: {stepdowns}")
        print("\nFrom the 30 full runs (30 s cut): baseline about 20 bumps and 1 re-election, "
              "PreVote + CheckQuorum 0 and 0.")
        input("\nPress Enter to shut the demo clusters down...")
    finally:
        print("Shutting down demo clusters...")
        for _, p, _, _ in CLUSTERS:
            dc(p, "down")


if __name__ == "__main__":
    main()