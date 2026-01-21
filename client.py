import sys
import requests

leader_port = sys.argv[1]
command = sys.argv[2]

requests.post(
    f"http://localhost:{leader_port}",
    json={
        "type": "ClientCommand",
        "command": command
    }
)
