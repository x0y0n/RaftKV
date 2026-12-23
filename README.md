# RaftKV

A replicated in-memory key-value store in Java 21. Three nodes keep the same data with the
[Raft](https://raft.github.io/raft.pdf) consensus algorithm. The cluster keeps working when one node fails.
No runtime dependencies.

**Status:** work in progress. Elections, replication, crash recovery, TTL, LRU eviction and exactly-once writes work.
Docker, a demo script and measured results are still missing. The design and its reasons are in [DESIGN.md](DESIGN.md).

## Quickstart

You need Java 21. Build and test:

```
./gradlew build
```

Start three nodes, each in its own terminal, with `--id 1`, `2` and `3` and `--client-port 7001`, `7002` and `7003`:

```
java -jar build/libs/raftkv.jar server --id 1 --client-port 7001 --nodes 1=localhost:8001,2=localhost:8002,3=localhost:8003
```

Send commands. The client finds the leader and repeats commands safely if a node fails:

```
java -jar build/libs/raftkv.jar cli 1=localhost:7001,2=localhost:7002,3=localhost:7003 PUT greeting "hello world" 60
java -jar build/libs/raftkv.jar cli 1=localhost:7001,2=localhost:7002,3=localhost:7003 GET greeting
```

| Command | Meaning |
|---|---|
| `PUT key value [ttlSeconds]` | Store a value, optionally with a time to live |
| `GET key` | Read a value |
| `DELETE key` | Remove a key |
| `STATUS` | Numbers of one node |

## What an acknowledged write means

**RaftKV is a cache with a maximum size.** Please read this before you store something you cannot lose.

- When a write is answered with `OK`, it is on the disks of a majority. **No crash of a minority of nodes can undo it.**
- **It can still be evicted later, on purpose.** Each node keeps at most `--max-entries` keys (default 10,000). A new key
  above this limit removes the least recently used one. A key with a TTL disappears when the TTL is over.
- **That is cache behavior, not data loss.** All nodes remove the same key at the same position of the log. The
  `evictions` and `expirations` fields of `STATUS` count how often it happened.
- If you never want an eviction, set `--max-entries` higher than the number of keys you will ever use.

## Limitations

- **The log grows without bound**, on disk and in memory, because there are no snapshots.
- **Client sessions grow without bound.** The last write of every client is remembered forever, so that a repeated write is
  recognised at any time.
- **TTL uses the clock of the leader.** If that clock is wrong, keys can expire too early or too late.
- `--max-entries` must be the same on all nodes. Nodes with different values ignore each other. To change it, stop all nodes first.
- The set of nodes is fixed.
- No TLS and no authentication. By default, a node only listens on `127.0.0.1`.
- Tested with simulated power failures, not with real ones.
