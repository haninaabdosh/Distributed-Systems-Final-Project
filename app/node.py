# This file implements a Raft consensus node using gRPC framework.


import asyncio, hashlib, json, os, random, time
import grpc
import raft_pb2 as pb
import raft_pb2_grpc as rpc

# the global configuration values - control how Raft node behaves

HB = 0.2                # heartbeat interval = every 0.2 s; leaders sends "alive" msgs
EL_MIN, EL_MAX = 1.0, 2.0       # min + mac election timeout; random
CQ_TIMEOUT = float(os.getenv("CQ_TIMEOUT", "2.0"))
PREVOTE = os.getenv("PREVOTE", "0") == "1"      # enable/disable PreVote
CHECKQUORUM = os.getenv("CHECKQUORUM", "0") == "1"
LOG_DIR = os.getenv("LOG_DIR", "/logs")     # where node writes in its log files

# gRPC connection configuration- controls how nodes maintain their network connections
# client-side options - will be passe to gRPC channels when node creates connections to its peers

CHAN_OPTS = [
    # keepalive - periodic pings to help detect wehther connection is still responsive
    ("grpc.keepalive_time_ms", 1000),       # sends keepalive ping every 1s when allowed
    ("grpc.keepalive_timeout_ms", 500),     # waits up to 500 ms for a keepalive response
    ("grpc.http2.max_pings_without_data", 0),       # allows keep alive pins without requiring intervening data msgs
    ("grpc.keepalive_permit_without_calls", 1),     # allows keepalive when no active RPC calls
    ("grpc.initial_reconnect_backoff_ms", 100),     # initial connection retry delay
   
    # backoff = controls how long a client waits before attempting to reconnect after a network failure
    ("grpc.min_reconnect_backoff_ms", 100),         # min reconnection backoff
    ("grpc.max_reconnect_backoff_ms", 300)          # max reconnection backoff
]

# server-side; node acts as both client (communicating w other nodes) + server (receiving requests from other nodes)
SRV_OPTS = [
    ("grpc.http2.min_ping_interval_without_data_ms", 500),
    ("grpc.http2.max_ping_strikes", 0),
    ("grpc.keepalive_permit_without_calls", 1)
]

class Node(rpc.RaftServicer):
    def __init__(self, nid, peers):
        # node identity, info abt other nodes, calc. total no. of nodes in a cluster
        self.id, self.peers, self.n = nid, peers, len(peers) + 1
        # current election generation + stores candidate the node voted for in current term
        self.term, self.voted_for = 0, None
        self.log = [pb.Entry(term=0, data="")]  # index 0 is a sentinel/placeholder; initializing log entry
        self.commit = 0     # commit index

        # initialize node role + current leader identity
        self.role, self.leader_id = "follower", None        # follower = starting state; receives requests from leader + responds to voting and replication requests
        # tracking leader communication + resetting electiom timers
        self.last_heard = time.monotonic()      # stores current monotonic clock reading
        self._reset_timer()
        # replication tracking dictionaries
        # track next log index leader should send to each follower; track highest log index that leader knows has been successfully replicated on each follower; track when each follower last ack comms from leader
        self.next_idx, self.match_idx, self.last_ack = {}, {}, {}       
        # next heartbeat time; track node election campaign; track peers undergoing replication RPCs
        self.next_hb, self.campaigning, self.busy = 0.0, False, set()
        # one async gRPC stubb per peer
        self.stubs = {p: rpc.RaftStub(grpc.aio.insecure_channel(a, options=CHAN_OPTS))  
              for p, a in peers.items()}
        # counters read by the experiment controller 
        self.stats = dict(term_bumps=0, elections=0, prevotes=0, leaders=0, stepdowns=0,
                  msgs=0, lag_max=0.0, lag_n=0)
        # create logging directory + opening log file
        self.f = open(f"{LOG_DIR}/{nid}.jsonl", "a", buffering=1)

    # helpers methods
    
    # records import. events to JSON files; timestamp + node recording the event + type + current raft term + extra info
    def _ev(self, kind, **kw):
        self.f.write(json.dumps(dict(t=time.time(), id=self.id, ev=kind, term=self.term, **kw)) + "\n")

    # reset election timer
    def _reset_timer(self):
        self.deadline = time.monotonic() + random.uniform(EL_MIN, EL_MAX)
    
    # changing a node into a follower + reset election timer
    def _become_follower(self, term, why):
        if term > self.term:                    # checking if incoming term is higher than current
            self.term, self.voted_for = term, None          # update term + clear prev vote
        if self.role == "leader":                           # checking if node was a leader
            self.stats["stepdowns"] += 1                    # increment stepdown counter- no. of times node has stepdown from leader
            self._ev("stepdown", why=why)                   # record stepdown evetn
        self.role = "follower"
        self._reset_timer()

    # checking ig candidate's log is up to date to receive vote - Election restriction
    def _log_ok(self, req):
        lt, li = self.log[-1].term, len(self.log) - 1       # log's last term and index
        return req.last_log_term > lt or (req.last_log_term == lt and req.last_log_index >= li)     # compare candidate's log with local log
    # last log term > local last log term - acceptable
    # last log term = local last log term but index as large - acceptable
    
    # becoming leader (recheck)
    def _become_leader(self):
        self.role, self.leader_id = "leader", self.id       # node becomes leader
        now = time.monotonic()
        for p in self.peers:        # loop for replication tracking- loop through every peer
            self.next_idx[p], self.match_idx[p], self.last_ack[p] = len(self.log), 0, now
        # no-op entry of the new term: lets older entries commit (Raft 5.4.2, current-term rule)
        self.log.append(pb.Entry(term=self.term, data="noop"))
        self.next_hb = 0.0
        self.stats["leaders"] += 1
        self._ev("leader")

    # determine whether leader can advance its commit index (recheck)
    def _advance_commit(self):
        for N in range(len(self.log) - 1, self.commit, -1):     # iterate thorugh log backwards
            if self.log[N].term != self.term:      # only current-term entries commit by counting
                break
            # retrieve -> check wether a follower has replicated at least through index N
            if 1 + sum(m >= N for m in self.match_idx.values()) > self.n / 2:
                self.commit = N
                break

    # ---------- RPC handlers ----------
    async def RequestVote(self, req, ctx):
        if req.pre_vote:
            # PreVote (thesis 9.6): "would you vote for me?" Changes NO state here.
            # Also refuse while a leader is alive (leader stickiness), which is what lets
            # PreVote protect a healthy cluster from a returning, lagging node.
            ok = (req.term >= self.term and self._log_ok(req) and self.role != "leader"
                  and time.monotonic() - self.last_heard >= EL_MIN)
            return pb.VoteResp(term=self.term, granted=ok)
        if req.term < self.term:
            return pb.VoteResp(term=self.term, granted=False)
        if req.term > self.term:
            self._become_follower(req.term, "higher_term_vote")
        ok = self.voted_for in (None, req.candidate_id) and self._log_ok(req)
        if ok:
            self.voted_for = req.candidate_id
            self._reset_timer()
        return pb.VoteResp(term=self.term, granted=ok)

    async def AppendEntries(self, req, ctx):
        if req.term < self.term:
            return pb.AppendResp(term=self.term, success=False, last_index=len(self.log) - 1)
        if req.term > self.term or self.role != "follower":
            self._become_follower(req.term, "append")
        self.leader_id, self.last_heard = req.leader_id, time.monotonic()
        self._reset_timer()
        if req.prev_index >= len(self.log) or self.log[req.prev_index].term != req.prev_term:
            return pb.AppendResp(term=self.term, success=False, last_index=len(self.log) - 1)
        for k, e in enumerate(req.entries):
            i = req.prev_index + 1 + k
            if i < len(self.log) and self.log[i].term != e.term:
                del self.log[i:]                   # conflict: drop it and everything after
            if i >= len(self.log):
                self.log.append(e)
        last_new = req.prev_index + len(req.entries)
        if req.leader_commit > self.commit:
            self.commit = min(req.leader_commit, last_new)
        return pb.AppendResp(term=self.term, success=True, match_index=last_new,
                             last_index=len(self.log) - 1)

    async def Submit(self, req, ctx):
        """Client entry point. Returns ok=True only after a majority has stored the entry."""
        if self.role != "leader":
            return pb.SubmitResp(ok=False, leader_hint=self.leader_id or "")
        term = self.term
        self.log.append(pb.Entry(term=term, data=req.data))
        idx = len(self.log) - 1
        self.next_hb = 0.0                         # replicate immediately
        end = time.monotonic() + 1.0
        while time.monotonic() < end:
            if self.role != "leader" or self.term != term or idx >= len(self.log):
                break
            if self.commit >= idx and self.log[idx].term == term:
                return pb.SubmitResp(ok=True)
            await asyncio.sleep(0.01)
        return pb.SubmitResp(ok=False, leader_hint=self.leader_id or "")

    async def Admin(self, req, ctx):
        if req.cmd == "committed":                 # [index, term, short hash] of every committed entry
            out = [[i, self.log[i].term, hashlib.sha1(self.log[i].data.encode()).hexdigest()[:8]]
                   for i in range(1, self.commit + 1)]
        else:
            out = dict(id=self.id, role=self.role, term=self.term, commit=self.commit,
                       last=len(self.log) - 1, leader=self.leader_id, **self.stats)
            self.stats["lag_max"], self.stats["lag_n"] = 0.0, 0   # lag counters reset per poll
        return pb.AdminResp(json=json.dumps(out))

    # ---------- leader side ----------
    async def _replicate(self, p):
        self.busy.add(p)
        try:
            term, ni = self.term, self.next_idx[p]
            prev = ni - 1
            req = pb.AppendReq(term=term, leader_id=self.id, prev_index=prev,
                               prev_term=self.log[prev].term, entries=self.log[ni:ni + 50],
                               leader_commit=self.commit)
            self.stats["msgs"] += 1
            try:
                r = await self.stubs[p].AppendEntries(req, timeout=HB)   # one try, no retry
            except grpc.aio.AioRpcError:
                return
            if self.role != "leader" or self.term != term:
                return
            if r.term > self.term:
                self._become_follower(r.term, "append_reply")
                return
            self.last_ack[p] = time.monotonic()
            if r.success:
                self.match_idx[p] = max(self.match_idx[p], r.match_index)
                self.next_idx[p] = self.match_idx[p] + 1
                self._advance_commit()
            else:                                  # jump back using the follower's hint
                self.next_idx[p] = max(1, min(prev, r.last_index + 1))
        finally:
            self.busy.discard(p)

    # ---------- candidate side ----------
    async def _ask_votes(self, term, pre):
        req = pb.VoteReq(term=term, candidate_id=self.id, last_log_index=len(self.log) - 1,
                         last_log_term=self.log[-1].term, pre_vote=pre)

        async def one(p):
            self.stats["msgs"] += 1
            try:
                return await self.stubs[p].RequestVote(req, timeout=HB)
            except grpc.aio.AioRpcError:
                return None
        votes = 1                                   # own vote
        for r in await asyncio.gather(*(one(p) for p in self.peers)):
            if r is None:
                continue
            if r.term > self.term:
                self._become_follower(r.term, "vote_reply")
                return False
            votes += r.granted
        return votes > self.n / 2

    async def _campaign(self):
        if self.campaigning or self.role == "leader":
            return
        self.campaigning = True
        try:
            if PREVOTE:
                self.stats["prevotes"] += 1
                if not await self._ask_votes(self.term + 1, pre=True):
                    return                          # lost the probe: term is NOT raised
                if time.monotonic() - self.last_heard < EL_MIN:
                    return                          # a leader showed up meanwhile
            self.term += 1
            self.voted_for, self.role = self.id, "candidate"
            self.stats["term_bumps"] += 1
            self.stats["elections"] += 1
            self._ev("election_start")
            term = self.term
            if await self._ask_votes(term, pre=False) and self.role == "candidate" and self.term == term:
                self._become_leader()
        finally:
            self.campaigning = False

    # ---------- main loop ----------
    async def run(self):
        expected = time.monotonic()
        while True:
            await asyncio.sleep(0.02)
            now = time.monotonic()
            lag = now - expected - 0.02             # event-loop lateness = jitter proxy
            expected = now
            self.stats["lag_max"] = max(self.stats["lag_max"], lag)
            self.stats["lag_n"] += lag > 0.05
            if self.role == "leader":
                # CheckQuorum (thesis 6.2): step down if no majority replied recently
                if CHECKQUORUM and 1 + sum(now - t < CQ_TIMEOUT for t in self.last_ack.values()) <= self.n / 2:
                    self._become_follower(self.term, "checkquorum")
                    continue
                if now >= self.next_hb:
                    self.next_hb = now + HB
                    for p in self.peers:
                        if p not in self.busy:
                            asyncio.create_task(self._replicate(p))
            elif now >= self.deadline:
                self._reset_timer()
                asyncio.create_task(self._campaign())


async def main():
    nid = os.environ["NODE_ID"]
    peers = dict(x.split("=") for x in os.environ["PEERS"].split(",") if x)   # "r2=10.77.1.12:5000,..."
    node = Node(nid, peers)
    server = grpc.aio.server(options=SRV_OPTS)
    rpc.add_RaftServicer_to_server(node, server)
    server.add_insecure_port("0.0.0.0:" + os.getenv("PORT", "5000"))
    await server.start()
    await node.run()

if __name__ == "__main__":
    asyncio.run(main())


