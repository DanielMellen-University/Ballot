# Raft engine

[Back to Ballot](../README.md).

## Raft roles and terms

`ballot::consensus::Node` starts as a follower and loads the saved term and
vote from its storage backend. A new campaign increments the term and
persists a self-vote before making the node a candidate. An observed
higher term is saved before any candidate or leader steps down, and
clears the old vote. Stale terms do not affect the role or vote.

`confirm_campaign` accepts only the node's current candidate term. The
caller is responsible for verifying a quorum first; this module does not
implement network messages, elections, replication or leader timers.
