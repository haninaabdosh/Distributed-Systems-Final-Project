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
    # older term, or same term but shorter log - reject vote
    # this prevents a candidate with an outdated log from becoming leader


    # becoming leader
    def _become_leader(self):
        self.role, self.leader_id = "leader", self.id       # node becomes leader
        now = time.monotonic()      # curent time- used to track follower responses
        for p in self.peers:        # loop for replication tracking- loop through every peer
            self.next_idx[p], self.match_idx[p], self.last_ack[p] = len(self.log), 0, now
        # no-op entry of the new term: lets older entries commit (Raft 5.4.2, current-term rule)
        # next_idx = next log index that should be sent to this follower
        # match_idx = highest log index confirmed as replicated on this follower
        # last_ack = when this follower last responded to the leader
        
        # add a no-op entry for the new term
        # no-op has no client data, but is replicated like a normal log entry
        # once this current-term entry is committed, older entries can also be committed
        # this follows Raft's current-term commitment rule
        self.log.append(pb.Entry(term=self.term, data="noop"))
        self.next_hb = 0.0      # set heartbeat time to 0 so replication starts immediately
        self.stats["leaders"] += 1      # count how many times this node becomes leader
        self._ev("leader")              # record leader event in the event log          

    # determine whether leader can advance its commit index (recheck)
    def _advance_commit(self):

        # start from the latest log entry and move backwards
        # only check entries after the current commit index
        
        for N in range(len(self.log) - 1, self.commit, -1):     # only current-term entries can be committed by counting replicas
            if self.log[N].term != self.term:      # older-term entries cannot be committed directly using this majority check
                break
            # check how many followers have replicated at least up to index N
            # m >= N means follower has stored entry N and all previous entries
            # +1 includes the leader itself, because it already has the entry
            # if total is greater than half the cluster, a majority has replicated this entry
            if 1 + sum(m >= N for m in self.match_idx.values()) > self.n / 2:
                self.commit = N         # update commit index - everything up to N is now committed
                break         # start from the latest entry, so no need to check smaller indexes

    # RPC handlers
    
    # these methods handle requests received from other nodes or clients
    # RPC = remote procedure call; allows nodes to communicate over gRPC
    
    async def RequestVote(self, req, ctx):
        # handle PreVote first - this is only a check before starting a real election
        if req.pre_vote:
            # PreVote: asks if peers would vote for a replica. Changes no state here.
            # Also refuse while a leader is alive (leader stickiness), which is what lets
            # PreVote protect a healthy cluster from a returning, lagging node.
            
            # candidate's term must be at least as high as this node's term
            # candidate's log must be up to date
            # this node must not currently be the leader
            # enough time must have passed since hearing from the current leader
            ok = (req.term >= self.term and self._log_ok(req) and self.role != "leader"
                  and time.monotonic() - self.last_heard >= EL_MIN)
            return pb.VoteResp(term=self.term, granted=ok)      # send PreVote result without changing term or vote
        
        # reject vote request if candidate's term is older than this node's current term
        if req.term < self.term:
            return pb.VoteResp(term=self.term, granted=False)
        # candidate has a higher term - update own term and become follower
        if req.term > self.term:
            self._become_follower(req.term, "higher_term_vote")
        # can vote if this node has not voted in this term
        # or if it has already voted for this same candidate
        # candidate's log must also be up to date
        ok = self.voted_for in (None, req.candidate_id) and self._log_ok(req)
        
        if ok:
            self.voted_for = req.candidate_id       # remember which candidate this node voted for in this term
            self._reset_timer()                      # reset election timer because this node has participated in the election
        return pb.VoteResp(term=self.term, granted=ok)

    async def AppendEntries(self, req, ctx):
        # AppendEntries is sent by the leader to replicate log entries and send heartbeats
        # a heartbeat is simply an AppendEntries request with no new entries

        # reject request if the sender's term is older than this node's term

        if req.term < self.term:
            return pb.AppendResp(term=self.term, success=False, last_index=len(self.log) - 1)
        
        # higher term means a newer leader election has happened
        # if this node is not a follower, it steps down when receiving valid leader communication
        
        if req.term > self.term or self.role != "follower":
            self._become_follower(req.term, "append")
        
        # remember who the current leader is and when it was last heard from
        self.leader_id, self.last_heard = req.leader_id, time.monotonic()
        self._reset_timer()     # leader communication resets election timer- no election 
        
        # check whether this node's log matches the leader's log before adding anything
        # prev_index and prev_term identify the entry immediately before the new entries
        # if index does not exist, or term at that index is different, logs do not match
        if req.prev_index >= len(self.log) or self.log[req.prev_index].term != req.prev_term:
            return pb.AppendResp(term=self.term, success=False, last_index=len(self.log) - 1)
        
         # go through entries received from the leader one by one
        for k, e in enumerate(req.entries):
            i = req.prev_index + 1 + k         # calculate the actual log index for this entry
            
            # entry already exists at this index, but its term is different - log conflict
            if i < len(self.log) and self.log[i].term != e.term:
                del self.log[i:]                # remove conflicting entry and everything after it
            
            # if entry is not already in the log, add it
            if i >= len(self.log):
                self.log.append(e)
        
        # index of the last entry included in this AppendEntries request
        last_new = req.prev_index + len(req.entries)
        # update commit index if leader has committed more entries than this follower
        if req.leader_commit > self.commit:
            # follower cannot commit beyond the entries it has received from the leader
            self.commit = min(req.leader_commit, last_new)
        # tell leader replication was successful and report the indexes in this follower's log
        return pb.AppendResp(term=self.term, success=True, match_index=last_new,
                             last_index=len(self.log) - 1)

    async def Submit(self, req, ctx):
        """Client entry point. Returns ok=True only after a majority has stored the entry."""
        
        # only the leader can accept client submissions
        # if this node is a follower, tell the client which leader it knows about
        
        if self.role != "leader":
            return pb.SubmitResp(ok=False, leader_hint=self.leader_id or "")
        term = self.term        # remember the term in which this entry is submitted
        self.log.append(pb.Entry(term=term, data=req.data))
        idx = len(self.log) - 1     # get index of the newly added entry
        self.next_hb = 0.0          # replicate immediately isntead of waiting for the next
        # wait up to 1 second for the entry to become committed
        end = time.monotonic() + 1.0

        while time.monotonic() < end:
            
            # stop waiting if this node is no longer leader
            # also stop if term has changed or the entry is no longer in the log
            if self.role != "leader" or self.term != term or idx >= len(self.log):
                break
            
            # entry is committed when commit index has reached its position
            # also check that the entry still belongs to the term in which it was submitted
            if self.commit >= idx and self.log[idx].term == term:
                return pb.SubmitResp(ok=True)
            
            
            await asyncio.sleep(0.01)       # wait before chekcing again
        # timeout or leadership chang before entry committed
        return pb.SubmitResp(ok=False, leader_hint=self.leader_id or "")

    async def Admin(self, req, ctx):
        # admin request can ask for either the committed log or general node information

        if req.cmd == "committed":                 
            # return details for every committed entry
            # each item contains: log index, entry term, and a short hash of the entry's data
            # hash allows experiment to compare entries without returning full data
            
            out = [[i, self.log[i].term, hashlib.sha1(self.log[i].data.encode()).hexdigest()[:8]]
                   for i in range(1, self.commit + 1)]
        else:
            # return current node state and experiment statistics
            # id = node identity
            # role = follower / candidate / leader
            # term = current election term
            # commit = highest committed log index
            # last = latest index in the local log
            # leader = node currently believed to be the leader
            # **self.stats adds all tracked counters and measurements to this dictionary
            
            out = dict(id=self.id, role=self.role, term=self.term, commit=self.commit,
                       last=len(self.log) - 1, leader=self.leader_id, **self.stats)
            # reset lag counters after reporting them, so next poll measures a new interval
            self.stats["lag_max"], self.stats["lag_n"] = 0.0, 0   # lag counters reset per poll
        return pb.AdminResp(json=json.dumps(out))

    # leader side
    # these methods are used by the leader to send log entries to followers
    
    async def _replicate(self, p):
        self.busy.add(p)          # mark follower as busy, avoiding another replication request at the same time
        try:
            term, ni = self.term, self.next_idx[p]  # save current term and next index for this follower
            prev = ni - 1  # index of entry immediately before the entries being sent

            # build AppendEntries request for this follower
            # include previous entry's term/index so follower can check whether logs match
            # send up to 50 entries at a time, starting from next_idx
            # also tell follower the leader's current commit index
            req = pb.AppendReq(term=term, leader_id=self.id, prev_index=prev,
                               prev_term=self.log[prev].term, entries=self.log[ni:ni + 50],
                               leader_commit=self.commit)

            self.stats["msgs"] += 1  # count outgoing replication message

            try:
                r = await self.stubs[p].AppendEntries(req, timeout=HB)  # one try, no retry
            except grpc.aio.AioRpcError:
                return  # communication failed or timed out - try again during a later heartbeat

            # ignore response if this node is no longer leader or its term has changed
            if self.role != "leader" or self.term != term:
                return

            # follower reports a higher term - this node is no longer the most up-to-date leader
            if r.term > self.term:
                self._become_follower(r.term, "append_reply")
                return

            self.last_ack[p] = time.monotonic()  # record when follower last responded to replication request

            if r.success:
                # follower accepted the entries - update replication tracking
                # match_idx = highest index confirmed as stored on this follower
                self.match_idx[p] = max(self.match_idx[p], r.match_index)

                # next replication should continue after the highest confirmed index
                self.next_idx[p] = self.match_idx[p] + 1

                self._advance_commit()  # check whether new acknowledgements create a majority

            else:
                # logs did not match - move next_idx backwards using follower's last index as a hint
                # leader will retry with an earlier previous entry to find where logs match
                self.next_idx[p] = max(1, min(prev, r.last_index + 1))

        finally:
            # always mark follower as available again, even if request failed or returned early
            self.busy.discard(p)


    # candidate side
    # these methods are used when a follower starts an election and tries to collect votes

    async def _ask_votes(self, term, pre):
        # prepare vote request using this node's latest log information
        # candidate sends its last log index and term so voters can check whether its log is up to date
        # pre=True means PreVote check; pre=False means an actual election vote
        req = pb.VoteReq(term=term, candidate_id=self.id, last_log_index=len(self.log) - 1,
                         last_log_term=self.log[-1].term, pre_vote=pre)

        # send vote request to one peer
        async def one(p):
            self.stats["msgs"] += 1  # count outgoing vote request

            try:
                return await self.stubs[p].RequestVote(req, timeout=HB)
            except grpc.aio.AioRpcError:
                return None  # peer did not respond - it cannot contribute a vote

        votes = 1  # own vote - candidate votes for itself

        # send requests to all peers at the same time and wait for their responses
        for r in await asyncio.gather(*(one(p) for p in self.peers)):

            if r is None:
                continue  # no response, so move to the next peer

            # peer has a higher term - step down because another term is newer
            if r.term > self.term:
                self._become_follower(r.term, "vote_reply")
                return False

            votes += r.granted  # add 1 if peer granted the vote, otherwise add 0

        # election succeeds only if votes from this node + peers form a majority
        return votes > self.n / 2


    async def _campaign(self):
        # do not start another election if one is already running or this node is already leader
        if self.campaigning or self.role == "leader":
            return

        self.campaigning = True  # mark that an election campaign is in progress

        try:
            if PREVOTE:
                self.stats["prevotes"] += 1  # count PreVote attempts

                # first check whether this node could win an election without increasing its term
                if not await self._ask_votes(self.term + 1, pre=True):
                    return  # lost the probe: term is NOT raised

                # check that a leader has not contacted this node during the PreVote process
                if time.monotonic() - self.last_heard < EL_MIN:
                    return  # a leader showed up meanwhile

            # start the actual election - increase term and become candidate
            self.term += 1
            self.voted_for, self.role = self.id, "candidate"  # vote for itself and change role

            self.stats["term_bumps"] += 1  # count term increases
            self.stats["elections"] += 1  # count real election attempts
            self._ev("election_start")  # record that an election has started

            term = self.term  # save election term so responses from an older campaign can be ignored

            # ask peers for real votes
            # only become leader if majority granted votes
            # also check that this node is still a candidate in the same term
            if await self._ask_votes(term, pre=False) and self.role == "candidate" and self.term == term:
                self._become_leader()

        finally:
            self.campaigning = False  # clear campaign flag whether election succeeds, fails, or returns early


    # main loop
    # continuously checks node state and decides whether to send heartbeats or start an election

    async def run(self):
        expected = time.monotonic()  # expected time of the next loop iteration

        while True:
            await asyncio.sleep(0.02)  # small pause so loop does not run continuously without yielding

            now = time.monotonic()  # current time

            # calculate how late the event loop is compared with the expected timing
            # this is used as a rough measure of scheduling delay / jitter
            lag = now - expected - 0.02
            expected = now  # update expected time for the next iteration

            self.stats["lag_max"] = max(self.stats["lag_max"], lag)  # keep largest observed loop delay
            self.stats["lag_n"] += lag > 0.05  # count delays larger than 0.05 seconds

            if self.role == "leader":
                # CheckQuorum (thesis 6.2): step down if no majority replied recently
                # count leader itself (+1) and followers that acknowledged within CQ_TIMEOUT
                # if this total is not a majority, leader should stop acting as leader
                if CHECKQUORUM and 1 + sum(now - t < CQ_TIMEOUT for t in self.last_ack.values()) <= self.n / 2:
                    self._become_follower(self.term, "checkquorum")
                    continue

                # send periodic heartbeats / replication requests when heartbeat interval has passed
                if now >= self.next_hb:
                    self.next_hb = now + HB  # schedule next heartbeat

                    for p in self.peers:  # check every follower
                        if p not in self.busy:  # do not start another request if one is already running for this follower
                            asyncio.create_task(self._replicate(p))  # run replication in the background

            # if this node is not leader and election deadline has passed, start an election campaign
            elif now >= self.deadline:
                self._reset_timer()  # set a new deadline so another campaign is not started immediately
                asyncio.create_task(self._campaign())  # run election campaign in the background


async def main():
    # get this node's ID from environment variables
    nid = os.environ["NODE_ID"]

    # read peer addresses from environment, formatted like "r2=10.77.1.12:5000,..."
    # split each peer entry into its node ID and network address
    peers = dict(x.split("=") for x in os.environ["PEERS"].split(",") if x)

    node = Node(nid, peers)  # create Raft node with its ID and peer information

    # create asynchronous gRPC server and apply server connection options
    server = grpc.aio.server(options=SRV_OPTS)

    rpc.add_RaftServicer_to_server(node, server)  # register this node's Raft RPC handlers

    # listen on all network interfaces using configured port (5000 if PORT is not set)
    server.add_insecure_port("0.0.0.0:" + os.getenv("PORT", "5000"))

    await server.start()  # start accepting incoming RPC requests
    await node.run()  # start the node's main loop


if __name__ == "__main__":
    asyncio.run(main())  