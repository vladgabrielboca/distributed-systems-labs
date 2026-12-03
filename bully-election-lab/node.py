import asyncio
import logging
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from pydantic import BaseModel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | [Node %(name)s] %(message)s",
    datefmt="%H:%M:%S",
)

NODE_ID = int(os.getenv("NODE_ID", "1"))
TOTAL_NODES = int(os.getenv("TOTAL_NODES", "7"))
logger = logging.getLogger(str(NODE_ID))


class BullyState:
    def __init__(self):
        self.leader_id: int | None = None
        self.election_in_progress: bool = False
        self.received_ok: bool = False


state = BullyState()


class Message(BaseModel):
    sender_id: int


async def send_post(target_id: int, endpoint: str, payload: dict) -> bool:
    """Sends a POST request to a specific node. Returns True if target responded 200 OK."""
    url = f"http://node{target_id}:8000{endpoint}"
    try:
        async with httpx.AsyncClient(timeout=1.0) as client:
            resp = await client.post(url, json=payload)
            return resp.status_code == 200
    except httpx.RequestError:
        return False


async def broadcast_coordinator():
    """Declares self as leader and notifies all nodes in the cluster."""
    state.leader_id = NODE_ID
    state.election_in_progress = False
    logger.info(f"*** I AM THE NEW LEADER (Node {NODE_ID})! Broadcasting COORDINATOR... ***")

    peers = [i for i in range(1, TOTAL_NODES + 1) if i != NODE_ID]
    tasks = [send_post(peer_id, "/coordinator", {"sender_id": NODE_ID}) for peer_id in peers]
    await asyncio.gather(*tasks)


async def start_election(reason: str):
    """Starts the Bully election process by challenging all higher-ID nodes."""
    if state.election_in_progress:
        return

    state.election_in_progress = True
    state.received_ok = False
    higher_nodes = [i for i in range(NODE_ID + 1, TOTAL_NODES + 1)]

    if not higher_nodes:
        # Highest possible node ID in the system wins immediately
        logger.info(f"Starting ELECTION ({reason}). No higher nodes exist.")
        await broadcast_coordinator()
        return

    logger.info(f"Starting ELECTION ({reason}) -> Challenging higher nodes: {higher_nodes}")

    # Send ELECTION to all higher nodes concurrently
    tasks = [send_post(target_id, "/election", {"sender_id": NODE_ID}) for target_id in higher_nodes]
    results = await asyncio.gather(*tasks)

    if any(results):
        # At least one higher node replied OK -> step down and wait for COORDINATOR
        state.received_ok = True
        logger.info("Higher node(s) replied OK. Stepping down and waiting for COORDINATOR...")

        # Safety fallback: if the higher node crashes before announcing COORDINATOR, restart election
        await asyncio.sleep(3.0)
        if state.leader_id is None or state.leader_id <= NODE_ID:
            logger.warning("Timed out waiting for COORDINATOR from higher node. Restarting election...")
            state.election_in_progress = False
            await start_election(reason="Coordinator timeout")
    else:
        # No higher nodes are alive -> declare victory
        logger.info("No higher nodes responded. Winning election!")
        await broadcast_coordinator()


async def monitor_leader():
    """Periodically checks if the current leader is still alive."""
    await asyncio.sleep(5)
    async with httpx.AsyncClient(timeout=1.0) as client:
        while True:
            await asyncio.sleep(3)
            leader = state.leader_id
            if leader is None or leader == NODE_ID or state.election_in_progress:
                continue

            try:
                resp = await client.get(f"http://node{leader}:8000/health")
                if resp.status_code != 200:
                    raise httpx.RequestError("Unhealthy")
            except httpx.RequestError:
                logger.warning(f"Leader Node {leader} stopped responding!")
                state.leader_id = None
                await start_election(reason=f"Leader Node {leader} failed")


@asynccontextmanager
async def lifespan(app: FastAPI):
    async def startup_trigger():
        await asyncio.sleep(2 + (NODE_ID * 0.15))
        await start_election(reason="Node booted/joined")

    asyncio.create_task(startup_trigger())
    asyncio.create_task(monitor_leader())
    yield


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "alive", "node_id": NODE_ID, "leader_id": state.leader_id}


@app.post("/election")
async def receive_election(msg: Message):
    """Receives an ELECTION challenge from a lower-ID node, replies OK, and bullies upward."""
    logger.info(f"Received ELECTION from Node {msg.sender_id} -> Replying OK (bullying!)")
    if not state.election_in_progress:
        asyncio.create_task(start_election(reason=f"Bullied Node {msg.sender_id}"))
    return {"status": "OK", "responder_id": NODE_ID}


@app.post("/coordinator")
async def receive_coordinator(msg: Message):
    """Accepts the new leader announcement."""
    state.leader_id = msg.sender_id
    state.election_in_progress = False
    logger.info(f"Acknowledged new LEADER: Node {msg.sender_id}")
    return {"status": "acknowledged"}
