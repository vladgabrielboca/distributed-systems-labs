# The Bully Leader Election Algorithm
 
## 1. Objectives

* Understand how the **Bully Algorithm** elects a leader in an all-to-all mesh network without shared memory.
* Observe parallel message storms (`ELECTION`, `OK`, and `COORDINATOR`) when a high-ID leader fails.
* Compare the **convergence speed** and **message complexity** (O(N²) vs. O(N)) of the Bully Algorithm against the Token Ring Algorithm.
* Simulate a **network partition ("Split-Brain")** and analyze why simple heartbeat monitoring fails to heal conflicting leaders.

---

## 2. System Architecture & Topology

This environment runs **7 independent containers** (`node1` through `node7`) connected via a virtual Docker bridge network (`bully_net`). Each container runs the exact same FastAPI application (`node.py`), differentiated only by its `NODE_ID` environment variable.

### All-to-All Mesh Topology
Unlike a Token Ring (where nodes only talk to their immediate clockwise neighbor), every node in the Bully Algorithm can send messages directly to every other node:

```text
         [Node 1] ◀──────────▶ [Node 2]
          ▲  ▲  ▲               ▲  ▲  ▲
          │  │  └───▶ [Node 3] ◀┘  │  │
          │  └──────▶ [Node 4] ◀───┘  │
          └─────────▶ [Node 5] ◀──────┘
                         ▲
                         ▼
               [Node 6] ◀──▶ [Node 7]
```

---

## 3. How the Algorithm Works

The Bully Algorithm relies on the assumption that every node knows the IDs and network addresses of all other nodes (`node1`–`node7`), and that **the active node with the highest ID always wins**.

1. **Triggering an Election:**
   * A node starts an election when it boots/rejoins the network, or when its periodic `/health` check to the current leader times out.
   * If the node already has the highest possible ID (`NODE_ID == 7`), it skips straight to Step 3 and crowns itself leader immediately.

2. **Challenging Higher Nodes (`POST /election`):**
   * Otherwise, the node sends an `ELECTION` message in parallel to **all nodes with an ID higher than its own** (`id > NODE_ID`).
   * **Case A (No `OK` received):** If all higher nodes are down (no `200 OK` response within `1.0s`), the node wins the election and moves to Step 3.
   * **Case B (`OK` received):** If any higher-ID node is alive, it replies `{"status": "OK"}` (literally "bullying" the lower node into stepping down) and starts its own election against even higher nodes.

3. **Announcing the Coordinator (`POST /coordinator`):**
   * The winning node broadcasts a `COORDINATOR` message to all peers so everyone updates their local `leader_id`.

### Node REST API Endpoints

| Endpoint | Method | Purpose |
| :--- | :--- | :--- |
| `/health` | `GET` | Used by followers to check if the current leader is still alive. |
| `/election` | `POST` | Challenges a higher-ID node; returns `{"status": "OK"}` and triggers an upward election. |
| `/coordinator` | `POST` | Announces the newly elected leader to all nodes in the cluster. |

---

## 4. Getting Started

### Step 1: Build and Launch the Cluster
Open a terminal in VS Code (`Ctrl + \``) and start all 7 nodes in detached mode:
```bash
docker compose up --build -d
```

### Step 2: Monitor Cluster Logs
Stream the combined live logs of all containers:
```bash
docker compose logs -f
```
*(Press `Ctrl + C` anytime to exit the log stream—your containers will keep running in the background.)*

### Step 3: Check Cluster Status
Run the helper script anytime to inspect which nodes are up and who they recognize as the leader:
```bash
python3 status.py
```
Expected initial output:
```text
--- BULLY CLUSTER STATUS ---
Node 1: [  UP  ]  (Follower)  -->  Leader is Node 7
Node 2: [  UP  ]  (Follower)  -->  Leader is Node 7
Node 3: [  UP  ]  (Follower)  -->  Leader is Node 7
Node 4: [  UP  ]  (Follower)  -->  Leader is Node 7
Node 5: [  UP  ]  (Follower)  -->  Leader is Node 7
Node 6: [  UP  ]  (Follower)  -->  Leader is Node 7
Node 7: [  UP  ]  (LEADER  )  -->  Leader is Node 7
----------------------------
```

---

## 5. Lab Exercises

Complete the following exercises and record your observations and answers.

### Exercise 1: Observing the "Bully" Wave
**Goal:** Watch how multiple nodes react simultaneously when the leader crashes, and see how the highest surviving node silences lower nodes.

1. Start watching the live logs (`docker compose logs -f`), then open a second terminal (`Ctrl + Shift + \``) and stop the current leader (`node7`):
   ```bash
   docker stop node7
   ```
2. Run `python3 status.py` to confirm **Node 6** is now the leader.
3. **Observe & Answer:**
   * Which lower node(s) detected the failure of `node7` first?
   * Trace the chain of `ELECTION` and `OK` messages in the logs. Why did multiple nodes start elections at nearly the same time, and how did `node6` silence them?

---

### Exercise 2: Rejoining & Instant Takeover
**Goal:** Observe how a high-ID node reclaims leadership without needing to challenge anyone.

1. Restart `node7`:
   ```bash
   docker start node7
   ```
2. Inspect the logs for `node7` specifically:
   ```bash
   docker logs node7
   ```
3. **Observe & Answer:**
   * Does `node7` send any `POST /election` messages to `node1`–`node6` when it boots? Why or why not?
   * Compare the exact number of messages `node7` sends upon rejoining in the **Bully Algorithm** vs. the **Token Ring Algorithm**.

---

### Exercise 3: Message Complexity Analysis (Bully vs. Token Ring)
**Goal:** Quantify the worst-case network overhead of the Bully Algorithm.

1. Stop `node7`, `node6`, and `node5` (`docker stop node7 node6 node5`) so **Node 4** becomes the leader.
2. Now stop `node4` (`docker stop node4`) and examine the logs from the moment the failure is detected until **Node 3** broadcasts `COORDINATOR`.
3. **Observe & Answer:**
   * If you have $N$ alive nodes and **Node 1** (the lowest ID) is the first to detect a leader failure, how many total `ELECTION` messages are sent across the entire cluster? Derive the worst-case Big-O message complexity.
   * In what specific scenario does the Bully Algorithm achieve its **best-case** $O(N)$ message complexity?
   * **Trade-off Question:** Why might a real-world engineering team choose the Bully Algorithm over Token Ring despite its higher worst-case message count?

---

### Exercise 4: Network Partition & Split-Brain
**Goal:** Simulate a network partition where all 7 containers remain alive, but the network splits into two isolated groups—creating two simultaneous leaders ("Split-Brain").

1. Make sure all 7 nodes are running (`docker compose up -d`) and **Node 7** is the leader (`python3 status.py`).
2. Find the exact name of your Compose bridge network, create an isolated network (`isolated_net`), and move `node6` and `node7` onto it:
   ```bash
   MAIN_NET=\$(docker network ls --filter name=bully_net --format "{{.Name}}")
   docker network create isolated_net
   docker network disconnect "\$MAIN_NET" node6
   docker network disconnect "\$MAIN_NET" node7
   docker network connect isolated_net node6
   docker network connect isolated_net node7
   ```
3. Wait 6 seconds, then run `python3 status.py` to inspect all 7 nodes.
4. Now heal the network partition by reconnecting `node6` and `node7` back to `$MAIN_NET`:
   ```bash
   docker network connect "\$MAIN_NET" node6
   docker network connect "\$MAIN_NET" node7
   ```
5. Wait another 6 seconds and run `python3 status.py` again.
6. **Observe & Answer:**
   * During Step 3 (while partitioned), who did `node1`–`node5` elect as their leader, and who did `node6`–`node7` recognize as their leader? Why is this dangerous in a distributed database?
   * During Step 5 (after reconnecting `$MAIN_NET`), did the two leaders automatically merge back into a single leader, or did the split-brain persist? Why did this happen in `node.py`?
   * **Design Question:** How would you modify `monitor_leader()` or `health()` in `node.py` so that two leaders automatically detect each other and resolve the split-brain as soon as the network heals?
7. **Clean up the extra network:**
   ```bash
   docker network disconnect isolated_net node6
   docker network disconnect isolated_net node7
   docker network rm isolated_net
   ```

---

## 6. Cleanup
When you are finished with the lab, stop and remove all containers and networks:
```bash
docker compose down
```
