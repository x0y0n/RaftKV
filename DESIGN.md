# RaftKV: Design

Status: **all milestones are done.** This document describes the current state and its reasons.

| Milestone | Content | State |
|---|---|---|
| 1 | Protocol, single node in memory | done |
| 2 | Durable log and recovery | done |
| 3 | Election | done |
| 4 | Replication | done |
| 5 | LRU, TTL, exactly-once writes | done |
| 6 | Failure tests | done |
| 7 | Docker, demo, benchmark, final review | done |

For every push to `main`, GitHub Actions runs `./gradlew clean build` and the demo on Ubuntu and Windows, and the test of
Docker Compose on Ubuntu.

## 1. Purpose

RaftKV is a replicated in-memory key-value store. Three nodes hold the same data. The cluster keeps
working when one node fails, and an acknowledged write is never lost while a majority of disks survive.

It is a learning and portfolio project, so the order of priorities is:

1. Correct
2. Easy to read and explain
3. Fast

**In scope:** text protocol, Raft (election and replication), durable log, linearizable reads and writes,
LRU and TTL, exactly-once writes, CLI client, Docker Compose, structured logs, metrics.

**Out of scope:** snapshots, membership changes, TLS, authentication.

**Tech:** Java 21, Gradle wrapper, JUnit 5. No runtime dependencies.

## 2. Approaches considered

| Approach | Good | Bad |
|---|---|---|
| **A. One event-loop thread owns all state, one log-writer thread only does disk I/O (chosen)** | No data races inside Raft. The same code runs in a deterministic simulation. A slow fsync does not stop heartbeats. | We must track what is already on disk and hold back replies until then. |
| A0. Like A, but the event loop does the fsync itself | Simplest | A slow fsync blocks heartbeats and causes unnecessary elections. |
| B. Shared state behind one lock, many threads | Familiar style | Easy to hold the lock during I/O. Thread timing makes failures impossible to replay from a seed. |
| C. Shared state split over threads for log, replication and apply | Highest throughput | Many interleavings to reason about, too complex for the goal. |

A wins because a failing test can be replayed exactly from its seed. That matters most when debugging Raft.

## 3. Architecture

```
 CLI / nc                                  other nodes
    | text lines (TCP)                        ^  | binary frames (TCP)
    v                                         |  v
+--------------+                      +----------------+
| ClientServer |                      | PeerTransport  |
| 1 virtual    |                      | virtual threads|
| thread/conn  |                      | reader + writer|
+------+-------+                      +--^----------+--+
       | event + future                  | messages | events
       v                                 |          v
   +---------------- bounded queue ------+-------------+
   |                 EventLoop (1 platform thread)     |
   |                                                   |
   |   Replica.handle(events, time):                   |
   |     1. RaftNode   processes every event           |
   |     2. hands new records to the log writer        |
   |     3. KvStateMachine applies entries that are    |
   |        committed and on the local disk            |
   |     4. releases messages and client replies       |
   +--------+----------------------------------^-------+
            | one batch at a time              | event "batch n is on disk"
            v                                  |
   +--------+----------------------------------+-------+
   |          LogWriter (1 platform thread)            |
   |          write one frame, fsync, report           |
   +---------------------------------------------------+
```

| Package | Responsibility |
|---|---|
| `protocol` | Parse and format the client text protocol |
| `raft` | `RaftNode`, log in memory, messages. Knows nothing about keys, sockets or files. |
| `storage` | `LogFile`: the log on disk and its recovery |
| `kv` | State machine: cache, TTL, client sessions |
| `server` | Config, `Node` (wires everything together), `Replica`, event loop, sockets, log output |
| `client` | Client library with redirect and retry, CLI |

Raft treats a command as text it does not look into. It can be read and tested without knowing anything about the store.

### The one rule for threads

Only the event-loop thread touches Raft state and the state machine. Other threads only put events in the
queue and wait for a result. **There are no locks around Raft state, and the loop never does network or
disk I/O.** Outgoing messages go into a bounded queue per peer. If that queue is full, the message is
dropped, which Raft tolerates.

Only the log-writer thread touches the log file. It receives immutable records, so it shares no mutable
state with the loop. It is a platform thread because file I/O would pin a virtual thread to its carrier.
Connections use virtual threads because they mostly wait.

### The one rule for durability

**A promise waits for the fsync. A heartbeat does not.**

The loop gives the writer one batch at a time. While the writer syncs, the loop keeps running, and new
records collect for the next batch. So one fsync covers many requests (group commit).

| Output | When is it sent? | Why |
|---|---|---|
| `AppendEntries` from the leader, with or without entries | immediately | It promises nothing about the leader's own disk. The leader's term is already on disk, because its `RequestVote` had to wait for that. |
| `RequestVote`, and **every** reply to another node, also rejections | after the fsync of everything they are based on | They promise "I voted" or "I stored this", or they reveal a new term. |
| Client replies that do not come from the log: `STATUS`, `REDIRECT`, `ERR ...` | after the fsync of everything they are based on | They can reveal a new term or its leader. The content is fixed when the request arrives. |
| Client replies | after the entry is committed **and** on the leader's own disk | An acknowledged write must survive. |

What makes this safe:

- `durableIndex` is the last entry on the local disk. The leader counts **itself** towards a majority only up
  to `durableIndex`, not up to the end of its log in memory.
- A candidate counts its own vote only when that vote is on disk.
- Entries are applied only up to `min(commitIndex, durableIndex)`.
- **A new term is revealed only when it is on disk.** Otherwise a node could answer in term 5, crash, wake up in
  term 4 and vote again in term 5. Every reply is therefore tagged with the batch it is based on and held back
  until that batch is synced.
- **A late "batch n is on disk" never counts for replacement entries.** A follower may replace conflicting entries
  while the writer is still syncing the old ones. Three rules cover this:
  1. The log in memory stores for each entry **the number of the batch that writes it**. Batch numbers only grow and
     are never reused. An entry that is written again gets the number of the new batch, even if it is the same entry.
  2. Replacing entries from index *i* on sets `durableIndex = min(durableIndex, i - 1)` at once.
  3. The report contains only the batch number *n*. It moves `durableIndex` forward over the following entries as long
     as their batch number is at most *n*.

  **Why comparing index and term is not enough:** the same entry can come back (compare Figure 8 of the paper).

  | Step | What happens on this node | Entry 5 in memory |
  |---|---|---|
  | 1 | The leader of term 2 sends entry 5. Batch 1 is being synced. | term 2, batch 1 |
  | 2 | The leader of term 3 replaces it. | term 3, batch 2 |
  | 3 | The leader of term 4 still has the entry of term 2 and replaces it again. | term 2, batch 3 |
  | 4 | The late report "batch 1 is on disk" arrives. | term 2, batch 3 |

  Index and term match in step 4, so a term check would accept the report. That would be wrong: batch 2 is written
  next, and after a crash at that moment the disk contains the entry of term 3, although this node had confirmed the one of
  term 2. With batch numbers, 3 > 1 and the report is ignored.

  In our implementation, steps 2 and 3 would share one batch, because only one batch is written at a time. The rule does not
  rely on that, so it stays correct if the writer changes later.

A slow fsync therefore makes writes slower, but the leader keeps sending heartbeats and followers keep
processing them. Neither causes an election. One limit remains: an election itself needs an fsync for the vote. If the
disks of a majority are permanently slower than the election timeout, no leader can be elected.

**A failed write or fsync stops the node.** The process logs the error and exits with a non-zero code. No held-back
reply is released. The fsync is never retried: after a failure, Linux may mark the unsaved data as clean, so a second
fsync can report success although the data was never stored.

There is no graceful shutdown code. Stopping and crashing take the same recovery path.

## 4. Client protocol

UTF-8 text over TCP. One request per line, one reply line per request, in order. A line ends with LF
(a CR before it is ignored).

```
[@clientId/seq] PUT key value [ttlSeconds]
GET key
[@clientId/seq] DELETE key
STATUS
```

**Tokens** are separated by spaces and are either
- bare: no spaces, control characters, `"` or `\`, or
- quoted: `"hello world"`, with the escapes `\"`, `\\`, `\n`, `\r`. Any other escape
  and a real line feed are errors.
  Quotes also allow an empty value: `""`.

**Limits**

| Item | Limit |
|---|---|
| Key | 1 to 256 bytes (UTF-8) |
| Value | 0 to 64 KiB (UTF-8) |
| TTL | 1 to 315,360,000 seconds (10 years) |
| clientId | 1 to 64 characters from `A-Z a-z 0-9 -` |
| seq | 1 to 2^63-1 |
| Line | 132,096 bytes (a fully escaped 64 KiB value plus 1 KiB) |
| Connections per node | 1,000 |

Values are text. Binary data must be encoded by the client, for example as Base64.

A line without LF at the end of the connection is dropped. It may be cut off, and `PUT a 10` must not be executed
if the client wanted to send `PUT a 100`.

**Replies**

| Reply | Meaning | Was it executed? |
|---|---|---|
| `OK` | PUT done | yes |
| `VALUE "..."` | GET result, always quoted | yes |
| `DELETED` | Key existed and was removed | yes |
| `NOT_FOUND` | GET or DELETE on a missing or expired key | yes |
| `STATUS key=value ...` | Node information | yes |
| `REDIRECT 2` | Ask node 2, it is the leader | no |
| `ERR NO_LEADER ...` | No leader known, try again | no |
| `ERR OVERLOADED ...` | Too many unapplied entries or connections | no |
| `ERR BAD_REQUEST ...` | Syntax error | no |
| `ERR TOO_LARGE ...` | Limit exceeded. An overlong line is skipped up to its end, the connection stays usable. | no |
| `ERR STALE_SEQUENCE ...` | This client already used a higher seq | not by this request |
| `ERR SEQUENCE_REUSED ...` | This client already used this seq for a different command | no |
| `ERR UNKNOWN_OUTCOME ...` | Timeout (5 s) or leadership lost | **maybe** |

`UNKNOWN_OUTCOME` is separate on purpose. The entry may still commit later, so claiming failure would be a lie.

**Why redirect to a node id and not an address?** The address of a node differs inside and outside Docker.
The client has its own list (`1=localhost:7001,2=...`) and looks the id up.

A PUT without TTL removes an existing TTL.

`STATUS` is the only command that does not go through the log. It describes one node and must work
when there is no leader.

## 5. Raft

### State (Figure 2 of the paper)

- Persistent: `currentTerm`, `votedFor`, `log[]`
- Volatile: `commitIndex`, `lastApplied`
- Leader only: `nextIndex[]`, `matchIndex[]`

A log entry is `(index, term, leaderTimestamp, command)`. The command is stored as text in the client protocol, for
example `PUT a 1`. So one parser is enough, and the log file is partly readable.

### Time

`RaftNode` never reads a clock. Time and the random generator are passed in. Real nodes use the monotonic
clock for timeouts, because the wall clock can jump. Simulated nodes use virtual time.

Defaults: election timeout random in 500 to 1000 ms, heartbeat every 100 ms. The paper suggests 150 to
300 ms. We use more because the vote itself needs an fsync, and laptop disks can be slow.

### Election

- Timeout: increase term, vote for self, persist, send `RequestVote`.
- A vote is granted if the term is current, we have not voted for someone else in this term, and the
  candidate's log is at least as up to date as ours (last term first, then last index).
- The candidate sends its own vote to itself, like a reply that waits for the fsync. So there is only one rule for all votes.
- A cluster of one node starts its election immediately, because there is no leader to wait for.
- Votes are counted in a set of node ids, so a duplicated reply does not count twice.
- The election timer is reset only when we grant a vote, receive a valid `AppendEntries` from the
  current leader, or start an election.
- Any message with a higher term makes the node a follower.

### Connections between nodes

Each node opens one TCP connection to every other node and only sends on it. Replies are separate messages on the other
connection, so nobody waits for an answer. If a connection fails, queued messages are dropped and the next message
tries to connect again. Messages from ids that are not in `--nodes` are rejected.

**A closed connection is noticed at once.** Otherwise the first message to a restarted node would vanish in the old
connection. Between two followers, that is usually a `RequestVote`. Before this was fixed, 10 of 20 measured failovers
needed a second election, afterwards 0 of 20.

### Replication

- The leader appends the command and sends `AppendEntries` with `prevLogIndex` and `prevLogTerm`.
- At most one unanswered `AppendEntries` per follower, up to 1,000 entries or 512 Ki characters. New entries wait and form the
  next batch. The heartbeat resends, which repairs lost messages.
- A follower deletes entries **only on a real conflict** (same index, different term). A delayed old message
  must not cut off newer entries.
- A follower sets `commitIndex = min(leaderCommit, last index covered by this message)`, not the end of its
  own log, which could contain unchecked entries.
- Messages are asynchronous, so a reply carries `matchIndex` itself. It is `prevLogIndex + number of entries`.
  The leader must not use the current length of its own log: that log may have grown since the request.
  `matchIndex` on the leader only grows within a term, and replies from older terms are ignored. So late and duplicated
  replies are harmless.
- A rejection returns the rejected `prevLogIndex` and the length of the follower's log. The leader steps back
  by one, or directly to the end of a shorter log.
- The leader refuses new commands when 1,024 entries are not applied yet. A leader that is cut off or has a slow
  disk therefore cannot collect entries without limit.

### Commit rule

The leader sets `commitIndex = N` only if a majority has `matchIndex >= N` **and `log[N].term == currentTerm`**.
For itself the leader uses `durableIndex`.
Older entries are committed indirectly with it. Figure 8 of the paper shows how data is lost without this
rule. We have a test for exactly that scenario.

**No-op entry.** As soon as a node becomes leader, it appends one empty entry in its new term and sends it
immediately (section 8 of the paper). When this entry is committed, all older entries before it are committed too.
Without it, they would stay uncommitted until the next client command. The state machine ignores its
content.

### Reads

A GET is a log entry like a PUT and is answered when it is applied. A cut-off old leader cannot commit it, so
it cannot return stale data. The price is one replication round and one fsync per read batch. Raft's ReadIndex
would be faster, but it needs additional rules. It would also break our LRU: GETs change the eviction
order, so every replica must see them.

## 6. Durability

One append-only file per node holds everything: `raft.log`.

```
frame   = magic(4) | length(4) | CRC32C(4) | payload
payload = records of one batch:
          STATE(term, votedFor)
          ENTRY(index, term, timestamp, command)
```

- One batch is one frame with one fsync. The checksum covers the length and the payload.
- An `ENTRY` with index *i* means "remove everything from *i* on, then append". Raft only deletes entries to
  replace them, so no separate delete record is needed.
- The magic number starts with the byte `FF`, which never occurs in UTF-8 text. So no value of a client can look like the
  start of a frame.
- One file means one write order and one recovery path. Term, vote and entries cannot get out of step.

**Recovery** reads frames from the start:

- All valid: done.
- Invalid frame and **no valid frame after it**: torn final write. It was never synced, so it was never
  acknowledged. Truncate, sync, continue.
- Invalid frame with a valid frame after it: this is not a torn write but a damaged file. **Refuse to start.**
  Truncating here would silently delete acknowledged data.

**Before a recovered log counts as durable, the last frame is written again and synced.** If the process was killed between
write and fsync, or the fsync failed, the frame may be readable from the operating system's cache without being on
disk. Only the last frame can be affected, because each frame is synced before the next one is written. Overwriting it is
safe because the bytes are identical.

Known limit: damage to the *last* frame after it was synced looks the same as a torn write and is truncated.

A valid frame with impossible content (a gap in the indexes or an unknown record type) also refuses to start.

A file lock prevents two processes from using the same data directory. At every start, the directory
is synced too, so that a new file cannot disappear after a power failure. Windows does not support that, so there it is skipped.

## 7. State machine

`apply(entry)` depends only on the log, never on the clock, randomness or the iteration order of a hash map.
Same log, same state.

**An acknowledged write can disappear later, on purpose.** Raft guarantees that no crash of a minority undoes it. But
RaftKV is a cache with a maximum size: a later write can evict the key, and a TTL can expire it. That is cache behavior, not
data loss, because it follows from the log and happens on all nodes at the same entry. The README says this too.

**Time.** Each entry carries the wall-clock time of the leader that created it. A new leader's clock may be
behind, so the state machine uses `time = max(previous time, entry timestamp)`. Time never runs backwards, and every
node calculates the same value.

**A leader with a wrong clock expires keys at the wrong time.** All nodes still agree, but:

| Clock of the leader | Effect |
|---|---|
| Ahead | Existing keys expire too early. After the clock is corrected, or with the next leader, time stands still until the correct clocks have caught up. Meanwhile keys live too long. |
| Behind | Time stands still until this clock has caught up, so keys live too long. |

The nodes should therefore use NTP. RaftKV does not detect a wrong clock.

**TTL.** `expiresAt = time + ttl`. A key is expired if `time >= expiresAt`. **Before every command, all expired keys are
removed.** So an expired key can neither be read nor cost a live key its place. To find them, a `TreeSet` holds the entries
with a TTL in the order of their expiry. That costs O(log n), but only for keys with a TTL.

Time moves only with the log. Without new commands, expired keys stay in memory and in the `keys` field of `STATUS`, but the
next command removes them before it is executed.

**LRU.** Maximum number of entries, default 10,000. PUT and a successful GET make a key the most recently used.
If a new key exceeds the limit, the least recently used one is evicted. The order is part of the replicated state: GETs are
in the log too, so it is the same on all nodes and after a restart.

`LruCache` is written by hand with a `HashMap` and a doubly linked list, not with `LinkedHashMap`. The map
finds a node in O(1), and the list moves or removes a node in O(1) because each node knows both neighbours.
So `get`, `put` and `remove` are all O(1).

```java
final class LruCache<K, V> {
    LruCache(int capacity)
    V get(K key);              // null if missing, otherwise becomes most recently used
    V put(K key, V value);     // becomes most recently used, returns the evicted value or null
    V remove(K key);           // null if missing
    int size();
    List<V> valuesByRecency(); // most recent first, O(n), only for comparing nodes
}
```

**The limit must be the same on all nodes**, otherwise they evict different keys and diverge. A connection
between nodes starts with the limit of the sender. If it differs, the receiver logs `max_entries_differs` once and ignores
everything on this connection.

**Exactly-once writes.** The decision is made **when an entry is applied**, not when a request arrives. If a client repeats a
write because the reply was lost, the first attempt may be in the log without being committed yet. Then the same command is
in the log twice, and only the order of the log can decide which one counts.

For each clientId, the state machine stores the last seq, the command and its reply:

| Incoming seq | Action |
|---|---|
| higher than last | execute, store seq and reply |
| equal, same command | do not execute, return the stored original reply |
| equal, different command | do not execute, `ERR SEQUENCE_REUSED` |
| lower | do not execute, `ERR STALE_SEQUENCE` |

A write that is not executed changes nothing, not even the eviction order.

**The session table is separate from the LRU cache.** It is its own `HashMap`, does not count towards the
entry limit, and is never touched by eviction or TTL. A retry returns the original stored reply, even if the key
was changed, expired or evicted since then.

The table is part of the replicated state, so it survives a leader change. A client must have only one open
request at a time. GETs are not included because repeating a read is harmless. A write without
`@clientId/seq` (typed by hand with `nc`) works but has no protection when it is retried.

Sessions are never deleted. Deleting one would allow a very late retry to be applied twice. This costs little here:
without snapshots the log grows with every request anyway, and there is at most one session per log entry.

## 8. Client

Every `KvClient`, and so every CLI process, creates a random clientId (UUID). It has at most one open request and gives every
write the next seq. It knows all nodes and keeps trying for 10 s:

| What happened | Could it have been executed? | The client |
|---|---|---|
| Connection refused, `REDIRECT`, `NO_LEADER`, `OVERLOADED` | no | tries again, at the leader or the next node |
| Connection lost, no reply in time, `UNKNOWN_OUTCOME` | maybe | tries again at the next node, **with the same clientId and seq** |
| Any other reply | clear | returns it |

If the time is over, it reports `NO_LEADER` only if no attempt could have been executed, otherwise `UNKNOWN_OUTCOME`.

Without the same seq, repeating would not be harmless: client A sends `PUT x 1` and loses the connection, B writes `PUT x 2`,
then the repeated `PUT x 1` of A destroys the value of B.

All these decisions are in `ClientSession`, which has no sockets, threads or clock. `KvClient` adds the sockets. The
simulated clients of the tests use the same `ClientSession`, so the simulator tests the real retry logic and not a copy.
After an attempt without a reply, `KvClient` always opens a new connection. Otherwise a late reply could be taken for the
reply to the next command.

A repeated GET has no seq. It changes no data and returns the current value, which is a correct answer at that moment.

If a user interrupts the CLI and types the write again, that is a new process with a new clientId, so it is a new write.

Piped input and output of the CLI are UTF-8. On Windows, Java receives command line *arguments* in the system's
character set, so characters outside it (such as emoji) must be piped or typed in interactive mode.

## 9. Observability

Logs are one line per event on stdout: `ts=... level=INFO node=1 term=4 event=became_leader`. Role changes,
elections, recovery and connection problems are logged, but not each request.

`STATUS` returns: id, role, term, leader, last/commit/applied index, number of keys, evictions, expirations,
elections started, commands handled, fsync count, uptime.

## 10. Test strategy

| Level | What |
|---|---|
| Unit | Parser, WAL (cut the last frame at **every** byte position, flip bits), Raft rules, state machine, cache, client |
| Simulation | Real `Replica` and `LogFile` code on a simulated network, disk and clock, in one thread |
| Process | Three real JVMs, kill the leader during writes, restart it |
| Docker | `scripts/compose-test.sh`, only in GitHub Actions: build, write, kill the leader, check all data, restart the old node, then all containers |

**Simulation.** All events are in a queue ordered by virtual time, and one seeded random generator decides
everything. Same seed, same run. Faults: loss, delay, duplication, reordering, partitions, slow fsyncs, crashes and
restarts, including a crash during an fsync. A failing test prints its seed and the command to repeat it, for example `./gradlew test -Pseed=17 --tests
'RandomElectionTest'`. `-Pseeds=2000` runs more seeds than the usual 100.

A test compares complete traces to prove that the same seed gives the same run, also in a second Java process. That matters
because some Java collections (`Set.of`) change their order with every start.

**The simulated disk** replaces only the file. The real `LogFile` writes to it and recovers from it. There are two crashes:

| Crash | What happens to writes without fsync |
|---|---|
| Power loss | Each one survives completely, partly, with zeros at the end, or not at all |
| Process kill | They stay readable, because the cache of the operating system survives, but they are still not safe |

**Do the crash tests notice a missing fsync?** `LyingDiskTest` uses a disk that reports "durable" too early, so nodes
acknowledge before the fsync. It passes only if the checks find lost acknowledged writes, double votes and terms that were
revealed too early. Another test checks that the random runs really contain lost and partly lost writes.

One separate test makes every fsync of the leader, and then of a follower, take several election timeouts. It expects no
new election and no client reply before the fsync is done.

**Durability rules.** Directed tests, in addition to the random simulation:

| Rule | Test | Milestone |
|---|---|---|
| Failed write or fsync stops the node | Disk that fails on write, and on fsync: no reply is released, no second fsync is called, the stop handler runs | 2 |
| Kill between write and fsync | Recovery writes the last frame again and syncs before it reports entries as durable | 2 |
| New term is durable before it is revealed | Hold the fsync, send a higher term: no vote reply, rejection or `STATUS` leaves until it completes. Crash instead: no reply was ever sent | 3 |
| Late report never counts for replacements | Hold the fsync, replace entries, then complete it: `durableIndex` and commit do not move. Also with a shorter replacement | 4 |
| Late report never counts for the same entry written again | Entry (5, term 2) in batch 1, replaced by (5, term 3), then written again as (5, term 2). The report of batch 1 does not move `durableIndex` and releases no reply for the new write. The report of the last batch does | 4 |

**LRU cache.** Written test-first: capacity 1, updating an existing key, deleting head, tail and the only entry,
eviction order after GET, and a long random run compared with a simple reference model.

**Random replication runs.** `RandomReplicationTest` combines loss, delay (sometimes up to 3 s, so longer than several
elections), duplication, reordering, partitions, power failures, process kills and jumping clocks in one run, with 3 or 5 nodes and 4
clients that repeat commands. Only 5 of 8 keys fit, many have a TTL, and some clients use wrong sequence numbers.
Every run must acknowledge at least 50 commands and have at least 2 leaders, otherwise it fails as too harmless. A
second test checks that all kinds of faults really occur, including replaced log entries.

**What the random tests do not find.** We broke each rule on purpose. In four cases the random runs still passed, and only a
directed test failed:

| Broken rule | Random seeds that passed | Found by |
|---|---|---|
| Only entries of the current term are committed by counting copies | 2,000 | `ReplicationTest.figure8` |
| Replies of older terms are ignored | 100 | `RaftNodeTest.repliesFromOlderTermsAreIgnored` |
| A follower confirms only what the request covered | 100 | `RaftNodeTest.uncheckedEntriesAreNeitherConfirmedNorCommitted` |
| A follower commits only what the request covered | 100 | the same test |

These bugs need a rare exact order of events. So many green random runs do not replace directed tests.

Checked after every step:
1. At most one leader per term
2. Log matching: same index and term means identical logs up to there
3. A committed entry never changes, and every new leader has all of them
4. All nodes have the same state at the same applied index: data, eviction order, expiry times, sessions and time. This also
   compares a restarted node with the time before its crash
5. A committed entry is really on the disks of a majority

Checked at the end, after the network heals:
6. All nodes converge to the same state
7. Every acknowledged write is in the log and was applied exactly once
8. If A was answered before B was sent, A is before B in the log, and all results match `ReferenceModel`, a second and
   very simple implementation, replaying that order
9. No command that was reported as "not executed" is in the committed log

**Linearizability without looking at the servers.** Check 8 trusts the log. `LinearizabilityTest` does not: five clients use
the same three keys during all faults, and `LinearizabilityChecker` sees only command, start, end and reply. It goes through
the starts and ends in the order of time and keeps every state (value, open operations already executed) that is still
possible. When an operation ends, only the states remain in which it was executed with that reply. No state left means that
no order explains what the clients saw.

- An operation with an unknown outcome never ends for the checker: it may be executed at any later time or never.
- An operation reported as "not executed" is left out. If somebody reads its value, the history is wrong.
- Each key is checked alone. This is only correct without TTL and eviction, so these runs use neither. The checker refuses
  commands with a TTL. TTL and eviction are covered by checks 4 and 8.

The checker is tested itself: hand-written wrong histories (stale read, lost write, write executed twice, new value and then
the old one again, value from nowhere) and correct ones, and 20,000 small random histories compared with trying every order.
It also catches a simulated leader that answers GET from its memory, which is the reason why reads go through the log.

**Three real processes.** `ClusterProcessTest` starts three JVMs, kills the leader while four clients write, starts it again
while they still write, and reads every acknowledged write. The commands on the shared keys go through the same
checker. Then all nodes must report the same term, leader, number of keys and applied index. At the end the test stops them and
compares the three log files and the state that follows from each. The memory of the running processes is compared only through
`STATUS`.

**Do the tests find bugs?** We break rules on purpose and check that a test fails. What we learned in milestone 6:

- `ClusterProcessTest` finds a leader that answers before it writes and a node that never reconnects. It does **not** find a
  leader that answers without waiting for the majority, because the kill would have to hit the short time before the entry
  reaches another node.
  The simulation finds that.
- It also does not notice if a restarted node forgets its own entries, because the other two send them again. `ProcessTest`
  with a single node finds that.
- Some client rules are found only by `KvClientTest`: a wrong "not executed" after `UNKNOWN_OUTCOME`, and reusing a connection
  after a missing reply (the simulator has no connections).

In milestone 7, all 44 rule breaks of milestones 4 to 6 were repeated with the same result, plus 4 new ones. The final review
also found three bugs that no test had noticed. Each has a test now:

- A node accepted messages before it was completely constructed. An early message could end the process.
- The first message to a restarted node got lost (section 5, connections between nodes).
- `KvClient` accepted a real line feed inside quotes. The rest of the text was then sent as a second command.

**A leader without a majority never answers a GET.** `ReplicaTest.aLeaderWithoutAMajorityNeverAnswersAGet` checks this for one
node step by step, and `ReplicationTest.anOldLeaderInAPartitionDoesNotAnswerWithStaleData` with a newer leader on the other side.

**No sleeps for synchronisation.** Process tests poll a condition with a deadline.

**What each durability test proves**

| Test | Proves | Does not prove |
|---|---|---|
| `ProcessTest`, `ClusterProcessTest`: kill a real process during writes | A reply is sent only after the data was handed to the operating system. A restart reads it back. | That fsync is called or works. The cache of the operating system survives the kill, so this test would also pass without fsync. |
| `LogFileTest` with `FaultyChannel` | `append` calls fsync after the write and before it returns | That replies wait for `append` |
| `ReplicaTest`, `NodeDiskFailureTest` | Replies, votes and new terms wait for the report of the log writer. After a failed fsync there is no reply and no retry. | What a crash leaves on the disk |
| `AcknowledgedWriteTest`, `RandomElectionTest`, `LinearizabilityTest` with `SimDisk` | If fsync keeps its promise, no acknowledged write and no vote is lost in a power failure, also with torn writes | That a real disk keeps this promise |
| None | | That the operating system and the disk really store data on fsync. This would need real power failures and is **not tested**. |

## 11. Limitations

This list also goes into the README.

- **The Raft log grows without bound**, on disk and in memory, because there are no snapshots. Restarts get slower
  over time, and a full disk stops the node.
- **Client sessions grow without bound.** Every new clientId stays in memory forever. A production system would
  need snapshots and a replicated rule for expiring sessions.
- An election needs an fsync. If a majority of disks is permanently slower than the election timeout, no leader is elected.
- Fixed set of nodes. A node that lost its disk must not rejoin with its old id, because it may have forgotten a vote.
- No TLS and no authentication: trusted networks only. A node therefore listens on `127.0.0.1` unless `--host` says otherwise.
- No PreVote: a node returning from a partition can force one unnecessary election. This is safe but causes a short interruption.
- If a network connection breaks without an error, TCP may need a long time to notice. Until then, messages to that node are lost.
- No CheckQuorum: a cut-off leader still believes it leads. It cannot commit or answer reads, and its clients
  time out and try another node.
- TTL depends on the leader's clock. A wrong clock lets keys expire too early or too late (section 7).
- An acknowledged write can be evicted later when the store is full. This is intended (section 7).
- Changing the entry limit requires stopping all nodes first.
- Raft tolerates crashes, not malicious nodes.
