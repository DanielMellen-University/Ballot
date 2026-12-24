# TCP client and cluster setup

[Back to Ballot](../README.md).

## Client commands

Pass the complete address list of a cluster you started as `--nodes`, or
give the same cluster file to the client and nodes with `--cluster`.
The disposable [launcher](loopback-demo.py) gathers its own dynamic list.

| Command | What it asks for |
| --- | --- |
| `put KEY VALUE` | Create or replace a key through the leader. |
| `get KEY` | Ask the leader for a linearizable read. |
| `del KEY` | Remove a key through the leader. |
| `local-get NODE KEY` | Read one node's own copy for debugging; it can lag. |
| `shell` | Read one command per line. On a terminal it shows a prompt. |

A successful write prints `OK`. A missing read prints `(nil)` and exits 3.
Exit 2 means a bad command line; exit 1 means the request did not get a
usable answer. A request that times out can still commit. The shell supports
quoted keys or values containing spaces and includes `help` and `exit`.
