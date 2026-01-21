# Lab 3 — Raft Lite (Consensus)

This project implements a simplified version of the Raft consensus protocol (Raft Lite).
The system demonstrates leader election, heartbeats, log replication, majority-based commit,
and recovery after leader failure.

## System Overview

- 3 nodes (A, B, C)
- Roles: Follower, Candidate, Leader
- Communication: HTTP (Python standard library)
- Failure model: crash-stop
- This is a simplified Raft implementation (no persistence, no snapshots)

## Files

- `node.py` — Raft node implementation (leader election, heartbeats, log replication)
- `client.py` — simple client for sending commands to the leader
- `README.md` — run instructions
- `requirements.txt` — dependencies

## How to Run

Open **three separate terminals**.

### Start Node A
```bash
python3 node.py --id A --port 8000 --peers 8001,8002


### Start Node B
**```bash

python3 node.py --id B --port 8001 --peers 8000,8002

### Start Node C
```bash
python3 node.py --id C --port 8002 --peers 8000,8001

Wait a few seconds until one of the nodes becomes the leader:
[Node X] Became Leader
Sending a Client Command
Open a new terminal and send a command to the leader node.
python3 client.py <leader_port> "SET x=5"
Example:
python3 client.py 8001 "SET x=5"
The leader appends the command to its log and commits it after receiving
acknowledgments from a majority of nodes.
Failure Demonstration
Identify the current leader node.
Stop the leader process using Ctrl + C.
Observe that the remaining nodes start a new election.
A new leader is elected automatically.
Send a new command to the new leader successfully.
This demonstrates fault tolerance and liveness of the Raft protocol.

