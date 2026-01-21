import argparse
import threading
import time
import requests
import random
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

# --------- RAFT STATE ----------
node_id = None
peers = []
port = None

currentTerm = 0
votedFor = None
log = []           # [(term, command)]
commitIndex = -1

state = "Follower"  # Follower | Candidate | Leader
lastHeartbeat = time.time()

lock = threading.Lock()

# --------- HTTP HANDLER ----------
class NodeHandler(BaseHTTPRequestHandler):
    def _send(self, code, data):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def do_POST(self):
        global currentTerm, votedFor, state, lastHeartbeat, commitIndex

        length = int(self.headers.get("Content-Length", 0))
        data = json.loads(self.rfile.read(length))
        msg_type = data["type"]

        # ----- RequestVote -----
        if msg_type == "RequestVote":
            term = data["term"]
            candidate = data["candidate"]

            with lock:
                if term > currentTerm:
                    currentTerm = term
                    votedFor = None
                    state = "Follower"

                voteGranted = False
                if (votedFor is None or votedFor == candidate) and term >= currentTerm:
                    votedFor = candidate
                    voteGranted = True

            self._send(200, {"term": currentTerm, "voteGranted": voteGranted})

        # ----- AppendEntries (heartbeat + logs) -----
        elif msg_type == "AppendEntries":
            term = data["term"]
            leader = data["leader"]
            entries = data.get("entries", [])

            with lock:
                if term >= currentTerm:
                    currentTerm = term
                    state = "Follower"
                    lastHeartbeat = time.time()

                    for e in entries:
                        log.append(e)

                    if entries:
                        commitIndex = len(log) - 1

            self._send(200, {"success": True})

        # ----- Client command -----
        elif msg_type == "ClientCommand":
            if state != "Leader":
                self._send(403, {"error": "Not leader"})
                return

            command = data["command"]
            log.append((currentTerm, command))
            print(f"[Leader {node_id}] Append log entry {command}")

            acks = 1
            for p in peers:
                try:
                    r = requests.post(
                        f"http://localhost:{p}",
                        json={
                            "type": "AppendEntries",
                            "term": currentTerm,
                            "leader": node_id,
                            "entries": [(currentTerm, command)]
                        },
                        timeout=2
                    )
                    if r.status_code == 200:
                        acks += 1
                except:
                    pass

            if acks > (len(peers) + 1) // 2:
                commitIndex += 1
                print(f"[Leader {node_id}] Entry committed")

            self._send(200, {"status": "OK"})


# --------- BACKGROUND THREADS ----------
def election_loop():
    global state, currentTerm, votedFor, lastHeartbeat

    while True:
        # randomized election timeout (VERY IMPORTANT)
        timeout = 3 + random.random() * 2
        time.sleep(0.2)

        if state == "Follower" and time.time() - lastHeartbeat > timeout:
            with lock:
                state = "Candidate"
                currentTerm += 1
                votedFor = node_id
                votes = 1

            print(f"[Node {node_id}] Timeout → Candidate (term {currentTerm})")

            for p in peers:
                try:
                    r = requests.post(
                        f"http://localhost:{p}",
                        json={
                            "type": "RequestVote",
                            "term": currentTerm,
                            "candidate": node_id
                        },
                        timeout=2
                    )
                    if r.json().get("voteGranted"):
                        votes += 1
                except:
                    pass

            if votes > (len(peers) + 1) // 2:
                state = "Leader"
                print(f"[Node {node_id}] Became Leader")

        if state == "Leader":
            for p in peers:
                try:
                    requests.post(
                        f"http://localhost:{p}",
                        json={
                            "type": "AppendEntries",
                            "term": currentTerm,
                            "leader": node_id,
                            "entries": []
                        },
                        timeout=1
                    )
                except:
                    pass
            time.sleep(1)
# --------- MAIN ----------
def run():
    server = HTTPServer(("", port), NodeHandler)
    threading.Thread(target=election_loop, daemon=True).start()
    print(f"Node {node_id} running on port {port}")
    server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", required=True)
    args = parser.parse_args()

    node_id = args.id
    port = args.port
    peers = [int(p) for p in args.peers.split(",")]

    run()
