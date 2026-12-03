import json
import subprocess

print("\n--- BULLY CLUSTER STATUS ---")

for node_id in range(1, 8):
    container = f"node{node_id}"
    cmd = [
        "docker", "exec", container,
        "python3", "-c",
        "import urllib.request; print(urllib.request.urlopen('http://localhost:8000/health', timeout=1).read().decode())"
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode == 0:
        data = json.loads(result.stdout)
        leader = data.get("leader_id")
        role = "LEADER" if leader == node_id else "Follower"
        print(f"Node {node_id}: [  UP  ]  ({role:8})  -->  Leader is Node {leader}")
    else:
        print(f"Node {node_id}: [ DOWN ]  (Stopped)")

print("----------------------------\n")
