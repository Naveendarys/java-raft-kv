# Raft KV: a distributed key-value store

A replicated, fault tolerant key-value store with the Raft consensus algorithm written from scratch in Java 21. No libraries. Raft is the algorithm behind etcd, the database inside Kubernetes.

## What it does
- Leader election with **PreVote** and leader step down
- Log replication with fast conflict backtracking
- **Crash safe storage:** fsync before replying, CRC per log record, torn writes are cut off
- **Log compaction** with snapshots, and snapshot transfer to nodes that fell behind
- Linearizable reads and writes (reads go through the log), compare and set, retry safe client sessions
- TCP between nodes, HTTP API for clients

## How it is tested
The algorithm has no threads, clock or sockets inside it, so a simulator can run a whole cluster deterministically.

- 2000 seeded chaos runs with crashes, partitions, message loss, duplication and reordering
- Every run checks: one leader per term, all nodes apply the same entries, replicas converge
- Client histories are checked for **linearizability** with a Wing and Gong style checker
- A targeted test for the commit rule in Figure 8 of the Raft paper
- Five deliberately planted bugs in the algorithm are each caught by the tests
- One end to end test over real TCP and HTTP that stops the leader

A failing seed replays exactly.

## Test
Windows: `test.bat`   Linux or macOS: `sh test.sh`

## Run a 3 node cluster
```
javac -d out src/raft/*.java
java -cp out raft.Server 1      # terminal 1
java -cp out raft.Server 2      # terminal 2
java -cp out raft.Server 3      # terminal 3
```
In a fourth terminal (on Windows PowerShell type `curl.exe`):
```
curl localhost:8001/status                       # shows which node is leader
curl -X PUT localhost:8001/kv/name -d naveen     # send to the leader
curl localhost:8001/kv/name
curl -X POST localhost:8001/kv/name -H "If-Match: naveen" -d kumar
```
Followers answer `421` with the leader's id. Stop the leader with Ctrl+C and the others elect a new one.

## Limitations
- Fixed cluster size, no membership changes
- Localhost only, with no TLS or authentication
- One request per log write, no batching across clients
- Snapshots are sent in one message and must be under 64 MB
- Tested by simulation, not proven correct, and not for production use

## Reference
Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm" (2014).
