# Deliberate rule breaks

Do the tests really notice bugs? To find out, 48 rules were broken in the real code, one at a time. Every break made at least
one test fail. The table names one test for each, often others fail too.

**[T] = found only by a targeted test.** The random replication runs (100 seeds) still passed with these four bugs, because
they need a rare exact order of events.

| # | Broken rule | Caught by |
|---|---|---|
| | **Raft and durability** | |
| 1 | **[T]** An entry of an older term is committed by counting copies (Figure 8) | `ReplicationTest.figure8` |
| 2 | **[T]** A follower confirms its whole log, not only what the request covered | `RaftNodeTest.uncheckedEntriesAreNeitherConfirmedNorCommitted` |
| 3 | **[T]** A follower commits entries that the request did not cover | `RaftNodeTest.uncheckedEntriesAreNeitherConfirmedNorCommitted` |
| 4 | **[T]** Replies of older terms count | `RaftNodeTest.repliesFromOlderTermsAreIgnored` |
| 5 | An old message cuts off newer entries | `RaftNodeTest.anOlderMessageNeverRemovesNewerMatchingEntries` |
| 6 | Entries are replaced without a conflict | `ReplicationTest.aVerySlowDiskOfAFollowerCausesNoElectionAndDoesNotStopTheCluster` |
| 7 | The leader uses its own log length as `matchIndex` | `RaftNodeTest.anEntryOfAnOlderTermIsNotCommittedByCountingCopies` |
| 8 | `matchIndex` may move back | `RaftNodeTest.matchIndexNeverMovesBack` |
| 9 | The term of the previous entry is not compared | `ReplicationTest.anOldLeaderInAPartitionDoesNotAnswerWithStaleData` |
| 10 | A node votes for a candidate with an outdated log | `ReplicationTest.anOldLeaderInAPartitionDoesNotAnswerWithStaleData` |
| 11 | The leader counts itself before its fsync | `AcknowledgedWriteTest.everyAcknowledgedWriteSurvivesPowerLoss` |
| 12 | A late fsync report counts for an entry written again | `RaftLogTest.aReportCountsOnlyForEntriesOfItsBatch` |
| 13 | Removed entries still count as durable | `RaftLogTest.removingEntriesAlsoTakesBackThatTheyAreDurable` |
| 14 | Heartbeats wait for the disk | `ReplicationTest.aVerySlowDiskOfTheLeaderCausesNoElectionAndNoEarlyReply` |
| 15 | The leader answers when only its own disk has the entry | `ReplicaTest.aWriteIsConfirmedOnlyWithAMajorityAndTheOwnDisk` |
| 16 | The leader answers `GET` from memory | `ReplicaTest.aLeaderWithoutAMajorityNeverAnswersAGet` |
| 17 | Waiting clients are forgotten when leadership is lost | `ReplicaTest.waitingClientsLearnThatTheOutcomeIsUnknownWhenLeadershipIsLost` |
| | **Exactly-once writes** | |
| 18 | A repeated write is executed again | `KvStateMachineTest.aRepeatedWriteReturnsTheOriginalReplyAndIsNotExecutedAgain` |
| 19 | A repeated write gets `OK` instead of the original reply | `KvStateMachineTest.aRepeatedWriteReturnsTheOriginalReplyAndIsNotExecutedAgain` |
| 20 | An older number is executed | `KvStateMachineTest.anOlderNumberIsRefusedAndChangesNothing` |
| 21 | The same number with another command gets the old reply | `KvStateMachineTest.theSameNumberWithADifferentCommandIsRefusedAndChangesNothing` |
| 22 | Sessions are limited like the cache | `KvStateMachineTest.sessionsAreNotLimitedByTheCapacity` |
| 23 | The number is ignored when an entry is applied | `ReplicaTest.theSameWriteTwiceInTheLogIsExecutedOnce` |
| | **TTL and LRU** | |
| 24 | Time may move back | `KvStateMachineTest.timeNeverMovesBack` |
| 25 | The state machine reads its own clock | `KvStateMachineTest.aRepeatedWriteDoesNotEvenChangeTheEvictionOrderOrTheTtl` |
| 26 | A node applies entries with its own time, not the time in the log | `RandomReplicationTest.nothingAcknowledgedIsLostAndAllResultsAreLinearizable` |
| 27 | Expired keys are removed only by a `GET` | `KvStateMachineTest.anExpiredKeyNeverCostsALiveKeyItsPlace` |
| 28 | The TTL of an evicted key stays | `KvStateMachineTest.theTtlOfADeletedOrEvictedKeyIsForgotten` |
| 29 | The old TTL of an overwritten key stays | `KvStateMachineTest.aNewPutReplacesTheOldTtl` |
| 30 | `GET` does not change the eviction order | `LruCacheTest.behavesLikeASimpleListInALongRandomRun` |
| 31 | Updating a key does not change the eviction order | `LruCacheTest.behavesLikeASimpleListInALongRandomRun` |
| 32 | Eviction follows the order of the hash map | `LruCacheTest.removesHeadMiddleAndTail` |
| 33 | A link in the list is not updated | `LruCacheTest.removesHeadMiddleAndTail` |
| 34 | One node keeps one key more than the others | `RandomReplicationTest.nothingAcknowledgedIsLostAndAllResultsAreLinearizable` |
| 35 | Nodes with a different `--max-entries` work together | `PeerTransportTest.nodesWithADifferentEntryLimitIgnoreEachOther` |
| | **Client** | |
| 36 | A repeated write gets a new number | `LinearizabilityTest.theClientsSeeALinearizableHistory` |
| 37 | Writes have no number | `LinearizabilityTest.theClientsSeeALinearizableHistory` |
| 38 | The number is not increased | `LinearizabilityTest.theClientsSeeALinearizableHistory` |
| 39 | All clients share one id | `KvClientTest.everyWriteGetsTheNextNumberAndEveryClientItsOwnId` |
| 40 | No repeat after a lost connection | `KvClientTest.repeatsAWriteWithoutAnswer` |
| 41 | A missing reply is reported as "not executed" | `LinearizabilityTest.theClientsSeeALinearizableHistory` |
| 42 | `UNKNOWN_OUTCOME` is reported as "not executed" | `KvClientTest.anUnknownRedirectTargetDoesNotHideAnUnknownOutcome` |
| 43 | `UNKNOWN_OUTCOME` is reported as `OK` | `LinearizabilityTest.theClientsSeeALinearizableHistory` |
| 44 | An unknown outcome is carried over to the next command | `KvClientTest.anUnknownRedirectTargetDoesNotHideAnUnknownOutcome` |
| 45 | A late reply is taken for the reply to the next command | `KvClientTest.aLateReplyIsNotTakenForTheReplyToAnotherCommand` |
| | **Connections and protocol** | |
| 46 | Messages are accepted before the node is ready | `PeerTransportTest.nothingIsReceivedBeforeTheStart` |
| 47 | A closed connection to a node is still used | `PeerTransportTest.theFirstMessageAfterARestartOfTheOtherNodeArrives` |
| 48 | A real line feed inside quotes is accepted | `TokensTest.rejectsMalformedTokens` |

The breaks were made with a temporary script that is not part of this repository.
