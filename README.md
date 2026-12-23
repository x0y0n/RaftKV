# RaftKV

A replicated in-memory key-value store in Java 21, written from scratch without runtime dependencies. Three nodes keep
the same data with the [Raft](https://raft.github.io/raft.pdf) consensus algorithm. When one node fails, the other two
carry on, and the crash loses no acknowledged write.

- **Raft:** elections, replication, crash recovery from a checksummed log with group fsync
- **Store:** `PUT`, `GET`, `DELETE`, TTL, LRU eviction with a hand-written O(1) cache
- **Guarantees:** linearizable reads and writes, repeated writes are executed exactly once

It is a learning project, not a production database. [DESIGN.md](DESIGN.md) explains every decision.

## Architecture

```
 client ---- text over TCP ----> leader <---- Raft messages over TCP ----> 2 followers
                                   |
                  +----------------v-----------------+
                  | event loop, 1 thread             |     fsync     +----------+
                  | Raft rules, data, open requests  | <-----------> | raft.log |
                  | no locks, no disk or network I/O |  log writer,  +----------+
                  +----------------------------------+  1 thread
```

A command is appended to the log of the leader, copied to the followers, committed when it is on the **disks** of a
majority, applied to the data and then answered.

## Quickstart

With Docker:

```
docker compose up --build
docker compose exec node1 /jre/bin/java -jar /raftkv.jar cli 1=node1:7000,2=node2:7000,3=node3:7000 PUT greeting "hello world"
docker compose exec node1 /jre/bin/java -jar /raftkv.jar cli 1=node1:7000,2=node2:7000,3=node3:7000 GET greeting
```

Without Docker you need Java 21. Build with `./gradlew build`, then start each node in its own terminal, with `--id 1`,
`2`, `3` and `--client-port 7001`, `7002`, `7003`:

```
java -jar build/libs/raftkv.jar server --id 1 --client-port 7001 --nodes 1=localhost:8001,2=localhost:8002,3=localhost:8003
java -jar build/libs/raftkv.jar cli 1=localhost:7001,2=localhost:7002,3=localhost:7003 PUT greeting "hello world" 60
```

Commands: `PUT key value [ttlSeconds]`, `GET key`, `DELETE key`, `STATUS`. The client finds the leader by itself.

## Demo

`./gradlew -q demo` works on Windows and Linux without Docker. It starts three Java processes, writes 1,000 keys, kills
the leader and reads everything from the new one:

```
Starting three nodes as separate Java processes ...
  node 1: FOLLOWER in term 1
  node 2: LEADER in term 1
  node 3: FOLLOWER in term 1

Wrote 1000 keys. Each one was acknowledged with OK.

Killed the leader, node 2.
Node 1 is the new leader. The next write was acknowledged 782 ms after the kill.
  node 1: LEADER in term 2
  node 2: down
  node 3: FOLLOWER in term 2

Read all 1000 keys from the new leader. Every value is correct.
```

## Design decisions

| Decision | Reason |
|---|---|
| One thread owns all Raft state | No data races and no locks. The same code runs in a simulator, where a seed repeats a failure exactly. |
| Every promise waits for the fsync | Votes, confirmations and replies leave a node only when they are on its disk. Heartbeats do not wait, so a slow disk causes no election. |
| Reads go through the log | A leader that is cut off cannot answer with old data. The price: a `GET` costs as much as a `PUT`. |
| Every write has a client id and a number | A client can repeat a write after a lost reply, and it is executed only once. |
| `UNKNOWN_OUTCOME` is its own error | After a timeout, the write may still happen. Reporting a failure would be wrong. |

## How it is tested

- **Simulation:** the real Raft, storage and client code runs with a simulated network, disk and clock. Seeded runs combine
  lost, late and duplicated messages, partitions, power failures and wrong clocks. Safety rules are checked after every step.
- **Linearizability:** a checker looks only at what the clients saw and searches for an order that explains it.
- **Real processes:** a test kills the leader while four clients write, restarts it and compares all three nodes.
- **Broken on purpose:** 48 rules were broken one at a time, for example "a leader answers `GET` from memory". Tests caught every
  one. Four were missed by the random runs and found only by a directed test, see [the full list](docs/fault-injection.md).
- **Docker Compose is tested in CI only**, on Ubuntu: build, write, kill the leader, check all data, restart the old node.
  See [compose-test.sh](scripts/compose-test.sh). Every push also runs all tests and the demo on Ubuntu and Windows.

## Measured results

**All three nodes and all clients share one laptop**, so they compete for one processor and one SSD, and there is no real
network. These numbers do not predict a cluster of three machines.

| Command | Clients | Commands per second | p50 ms | p99 ms |
|---|---|---|---|---|
| PUT | 1 | 490 (468 to 506) | 1.86 (1.77 to 1.92) | 4.38 (2.94 to 4.70) |
| PUT | 16 | 5,689 (5,574 to 5,706) | 2.56 (2.55 to 2.60) | 6.91 (5.28 to 7.14) |
| PUT | 64 | 17,520 (17,319 to 17,897) | 3.30 (3.29 to 3.32) | 8.69 (8.30 to 10.26) |
| GET | 1 | 486 (427 to 506) | 1.83 (1.82 to 2.17) | 4.22 (2.98 to 4.50) |
| GET | 16 | 5,735 (5,642 to 5,804) | 2.51 (2.49 to 2.53) | 6.88 (4.13 to 7.02) |
| GET | 64 | 19,258 (17,582 to 19,899) | 3.01 (2.92 to 3.37) | 8.55 (6.91 to 8.77) |

**Failover:** 785 ms median (555 to 1,825 ms) in 20 runs, from killing the leader to the next acknowledged write.

Each cell is the median of 5 runs, with the lowest and highest run in brackets.

- **Computer:** Intel Core i5-8265U (4 cores, 8 threads), 8 GB RAM, Intel SSDPEKNW512G8 NVMe SSD, on mains power
- **Software:** Windows 11 Home (build 26300), Temurin Java 21.0.11, `-Xmx512m` per node, no Docker
- **Method:** 5 rounds, each with a new cluster, 10 s warm-up and 4 s per measurement in random order. 10,000 keys, values of
  100 bytes. A client waits for each reply before its next command. A reply waits for the fsync of a majority.
- All single runs: [docs/benchmark.txt](docs/benchmark.txt). Repeat it with `./gradlew -q benchmark` (about 4 minutes).

## Limitations

- **It is a cache.** Each node keeps at most `--max-entries` keys (default 10,000). An acknowledged write survives crashes,
  but a later write can evict it, or its TTL can end. All nodes remove the same key at the same position of the log.
- **The log and the client sessions grow without bound**, on disk and in memory, because there are no snapshots.
- TTL uses the clock of the leader. If it is wrong, keys expire too early or too late.
- The set of nodes is fixed, and `--max-entries` must be the same on all of them.
- No TLS and no authentication. By default, a node listens only on `127.0.0.1`.
- Power failures are tested only in the simulator, not on real hardware.
