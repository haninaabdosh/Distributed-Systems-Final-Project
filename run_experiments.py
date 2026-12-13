# this file runs the experiments for each stage
# builds the experiment configurations, creates Docker compose files, runs the clusters
# runs 2 clusters in parallel and checks whether each experiment produced valid results
# rejected runs are retried up to 3 real attempts
# Docker "Pool overlaps" error means the network could not be created, so the experiment never started
# these network collisions are retried separately and do not count as real attempts

import json, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from queue import Queue
import yaml


# load experiment settings from config.yaml
# CFG stores all fixed settings and stage-specific experiment parameters
CFG = yaml.safe_load(open("configs/config.yaml"))

# define where experiment results will be stored
# resolve() converts this into an absolute path
RESULTS = Path("results").resolve()

# define the Raft configurations used in the experiments
# baseline = PreVote and CheckQuorum disabled
# prevote_cq = both PreVote and CheckQuorum enabled
# these values are passed to each Raft node as environment variables
RAFT = {"baseline": dict(PREVOTE="0", CHECKQUORUM="0"),
        "prevote_cq": dict(PREVOTE="1", CHECKQUORUM="1")}


# experiment grid
# generate all experiment runs for the requested stage
# yield means each run is produced one at a time instead of storing everything in memory
def grid(stage):
    fx = CFG["fixed"]  # settings shared across all experiment stages

    if stage == 1:
        # Stage 1: generate experiments for different Raft configurations and partition durations
        s = CFG["stage1"]

        # test each Raft configuration
        for raft in s["raft"]:

            # test each network partition duration
            for d in s["partition_s"]:

                # repeat each configuration using every random seed
                # seeds allow experiments to be repeated with different random conditions
                for seed in fx["seeds"]:

                    # create one experiment configuration
                    # part stores when the partition starts and how long it lasts
                    # run_len = total experiment duration (before + partition + after)
                    yield dict(id=f"s1_{raft}_d{d}_seed{seed}", raft=raft, seed=seed,
                               part=dict(pre=s["pre_s"], dur=d), run_len=s["pre_s"] + d + s["post_s"])

    elif stage == 2:
        # Stage 2: generate experiments for different availability conditions
        s = CFG["stage2"]

        # each condition has its own parameters
        # cond = condition name; p = parameters associated with that condition
        for cond, p in s["conditions"].items():

            # test different availability levels
            for a in s["availability"]:

                # repeat each condition and availability level with every seed
                for seed in fx["seeds"]:

                    # create one experiment configuration
                    # outage combines availability with the condition-specific parameters
                    yield dict(id=f"s2_{cond}_a{int(a * 100)}_seed{seed}", raft=s["raft"], seed=seed,
                               outage=dict(avail=a, **p), run_len=s["run_s"])

    else:  # Stage 3: placement x cluster size, site-level outages
        s = CFG["stage3"]

        # nk identifies the cluster size, e.g. "n3", "n5", "n7"
        # kinds contains the different placement strategies for that cluster size
        for nk, kinds in s["placements"].items():

            # kind = placement strategy, e.g. "conc" or "spread"
            # placement = how replicas are distributed across sites
            for kind, placement in kinds.items():

                # repeat each placement configuration using every random seed
                for seed in fx["seeds"]:

                    # create one experiment configuration
                    # placement stores the number of replicas assigned to each site, e.g. [3, 1, 1]
                    # outage stores the site-level failure settings for Stage 3
                    yield dict(id=f"s3_{nk}_{kind}_seed{seed}", raft=s["raft"], seed=seed,
                               placement=placement,
                               outage=dict(avail=s["availability"], rho=s["rho"], kappa=s["kappa"]),
                               run_len=s["run_s"])


# build experiment files
# create the files and Docker configuration needed for one experiment run
# slot identifies which parallel cluster is being built (1 or 2)
# attempt identifies which real attempt this is
def build(run, slot, attempt):
    fx = CFG["fixed"]  # retrieve shared experiment settings

    # use the experiment's placement if one is provided
    # Stage 1-2 do not specify placement, so use one replica per site
    placement = run.get("placement") or [1] * fx["replicas"]

    # create replica IDs: r1, r2, r3, ...
    # total number of replicas is the sum of replicas across all sites
    ids = [f"r{k + 1}" for k in range(sum(placement))]

    # create a dictionary mapping each replica to its site
    # k tracks which replica ID should be assigned next
    site_of, k = {}, 0

    # loop through each site and the number of replicas assigned to it
    # first group of replicas -> S1, next group -> S2, and so on
    for s, cnt in enumerate(placement):
        for _ in range(cnt):
            site_of[ids[k]] = f"S{s + 1}"
            k += 1

    # create a unique Docker project name for this run and attempt
    # adding attempt number prevents different attempts from using the same project name
    proj = f"{run['id']}_t{attempt}"

    # create the directory where this run's files and logs will be stored
    d = RESULTS / proj
    (d / "logs").mkdir(parents=True, exist_ok=True)

    # assign IP addresses to each replica on the Raft network
    # core network carries Raft traffic, which can be affected by network partitions
    # slot gives each parallel cluster its own subnet
    core_ip = {i: f"10.77.{slot}.{11 + k}" for k, i in enumerate(ids)}

    # assign IP addresses on the control network
    # control network is used by the experiment harness and is never cut
    # keeping control traffic separate allows the harness to communicate even during Raft partitions
    ctl_ip = {i: f"10.78.{slot}.{11 + k}" for k, i in enumerate(ids)}

    # combine the experiment settings with the information needed to run the cluster
    # ids = replica IDs; sites = replica-to-site mapping
    # containers = Docker container names
    # core_ip / ctl_ip = network addresses
    # warm / cooldown / window / epoch = experiment timing settings
    # sensors / exc_frac = sensor and excursion settings
    # max_lag = maximum allowed event-loop lag for a valid run
    cfg = dict(run, out="/results", ids=ids, sites=site_of,
               containers={i: f"{proj}_{i}" for i in ids}, core_ip=core_ip, ctl_ip=ctl_ip,
               core_net=f"{proj}_core", warm=fx["warmup_s"], cooldown=fx["cooldown_s"],
               window_s=fx["window_s"], epoch_s=fx["epoch_s"], sensors=fx["sensors"],
               exc_frac=fx["excursion_fraction"], max_lag=fx["validity"]["max_loop_lag_s"])

    # save experiment configuration as JSON
    # run.py inside the harness container will use this file
    (d / "run.json").write_text(json.dumps(cfg))

    # convert directory path to a format suitable for Docker volume paths
    host = d.as_posix()

    # create one Docker service for each Raft replica
    # each service runs node.py and gets its own ID, network addresses and peer list
    svc = {i: dict(image="raftlab", container_name=cfg["containers"][i], command=["python", "node.py"],

                   # environment variables passed into each Raft node
                   # NODE_ID = this node's identity
                   # LOG_DIR = where node logs are stored inside the container
                   # RAFT settings = whether PreVote and CheckQuorum are enabled
                   # PEERS = addresses of every other Raft node
                   environment=dict(NODE_ID=i, LOG_DIR="/logs", **RAFT[run["raft"]],
                                    PEERS=",".join(f"{j}={core_ip[j]}:5000" for j in ids if j != i)),

                   # allow network configuration changes using NET_ADMIN
                   # CPU and memory limits prevent containers from taking too many laptop resources
                   cap_add=["NET_ADMIN"], cpus=0.5, mem_limit="256m",

                   # connect the container's log folder to its host-side log directory
                   volumes=[f"{host}/logs:/logs"],

                   # each Raft node joins both networks
                   # core = Raft communication; ctl = experiment control communication
                   networks=dict(core=dict(ipv4_address=core_ip[i]), ctl=dict(ipv4_address=ctl_ip[i])))
           for i in ids}

    # create the experiment harness service
    # harness coordinates the experiment and collects results from the Raft cluster
    svc["harness"] = dict(image="raftlab", command=["python", "run.py", "/results/run.json"],

                          # wait for all Raft node containers to start before starting the harness
                          depends_on=ids,

                          # make experiment files available inside the harness
                          # Docker socket allows harness to interact with Docker on the host
                          volumes=[f"{host}:/results", "/var/run/docker.sock:/var/run/docker.sock"],

                          # harness only joins the control network
                          # this means it can still communicate with nodes when Raft traffic is partitioned
                          networks=dict(ctl=dict(ipv4_address=f"10.78.{slot}.5")))

    # define the two Docker networks and their IP address ranges
    # core network is unique to this experiment
    # ctl network is also unique to this experiment
    # each parallel slot gets a different subnet to avoid IP conflicts
    nets = dict(core=dict(name=cfg["core_net"], ipam=dict(config=[dict(subnet=f"10.77.{slot}.0/24")])),
                ctl=dict(name=f"{proj}_ctl", ipam=dict(config=[dict(subnet=f"10.78.{slot}.0/24")])))

    # write the Docker Compose configuration to a YAML file
    # this file defines all containers, networks, environment variables and volumes
    (d / "compose.yml").write_text(yaml.safe_dump(dict(services=svc, networks=nets)))

    # return experiment directory and Docker project name
    return d, proj


# execute experiment
# run one experiment, including Docker startup, cleanup and retry handling
def execute(run, slot):
    # attempt = number of real experiment attempts
    # net_retries = number of Docker network-creation retries
    # network retries are separate because the experiment has not started yet
    attempt, net_retries = 0, 0

    # allow up to 3 real attempts
    # a run can fail because of a jitter rejection, crash or other invalid result
    while attempt < 3:

        # build files for this particular attempt
        d, proj = build(run, slot, attempt)

        # base Docker Compose command
        # -f selects the compose file; -p assigns the project name
        base = ["docker", "compose", "-f", str(d / "compose.yml"), "-p", proj]

        try:
            # start the cluster and run the harness
            # abort-on-container-exit stops the other containers when one exits
            # exit-code-from harness makes the command return the harness's exit status
            # timeout = experiment duration + 240 seconds of extra time
            # capture_output stores Docker output so it can be saved for debugging
            r = subprocess.run(base + ["up", "--abort-on-container-exit", "--exit-code-from", "harness"],
                               timeout=run["run_len"] + 240, capture_output=True, text=True, errors="replace")

            # combine standard output and standard error into one log
            log = r.stdout + "\n" + r.stderr

        except subprocess.TimeoutExpired:
            # experiment exceeded the allowed execution time
            # save timeout message so it is visible in the run log
            log = "TIMEOUT: run took longer than expected\n"

        # save Docker output even if the run failed
        # useful for checking container crashes, network errors and other problems
        (d / "up.log").write_text(log, encoding="utf-8")

        # stop and remove containers, networks and volumes after the attempt
        # cleanup is important before starting another attempt
        subprocess.run(base + ["down", "-v", "--remove-orphans"], capture_output=True)

        # check whether Docker failed to create a network because its IP range overlaps
        # if this happens, the experiment never started, so do not increase attempt number
        # allow up to 5 network collision retries
        if "Pool overlaps" in log and net_retries < 5:
            net_retries += 1
            print(run["id"], f"network collision, retrying ({net_retries}/5)", flush=True)

            # wait briefly before trying to create the network again
            time.sleep(5)

            # continue the while loop with the same attempt number
            # network collision does not use up one of the 3 real attempts
            continue

        # load experiment metadata if the harness produced meta.json
        # meta.json contains whether the run passed the validity checks
        # if no metadata exists, treat the run as invalid
        meta = json.loads((d / "meta.json").read_text()) if (d / "meta.json").exists() else {"valid": False}

        # print attempt result and maximum observed event-loop lag
        # lag_max is useful for checking whether timing was reliable
        print(run["id"], f"attempt {attempt}", "valid" if meta["valid"] else "REJECTED",
              f"lag_max={meta.get('lag_max', 'n/a')}", flush=True)

        # if run passed validity checks, move its folder to the final experiment name
        if meta["valid"]:
            d.rename(RESULTS / run["id"])  # final name; meta.json there = run is done
            return  # stop retrying because this experiment is complete

        # invalid result - move to the next real attempt
        attempt += 1

    # reached 3 real attempts without a valid result
    print("GAVE UP:", run["id"], flush=True)


# main execution
if __name__ == "__main__":

    # generate experiment runs for the selected stage
    # skip runs that already have meta.json in their final result folder
    # this allows the experiment script to resume without repeating completed runs
    runs = [r for r in grid(int(sys.argv[1])) if not (RESULTS / r["id"] / "meta.json").exists()]

    # optional command-line argument to limit how many experiments are executed
    # example: python run_experiments.py 2 --limit 5
    if "--limit" in sys.argv:
        runs = runs[:int(sys.argv[sys.argv.index("--limit") + 1])]

    # create a queue to manage the two available parallel cluster slots
    # each slot has its own subnet, preventing network address collisions
    slots = Queue()

    # add slot 1 and slot 2 to the queue
    for k in (1, 2):
        slots.put(k)

    # function executed for each experiment run by the thread pool
    def job(r):
        # get an available slot
        # if both slots are occupied, this job waits until one becomes available
        k = slots.get()

        try:
            # execute experiment using the assigned slot
            execute(r, k)

        finally:
            # return slot to queue after experiment finishes
            # finally ensures slot is returned even if execution raises an error
            slots.put(k)

    # run experiments using a thread pool with 2 worker threads
    # this allows 2 Docker clusters to run at the same time
    # 2 clusters chosen to stay within laptop resource limits
    with ThreadPoolExecutor(2) as ex:
        # map assigns each experiment to a worker thread
        # list() waits for all submitted experiment jobs to finish
        list(ex.map(job, runs))