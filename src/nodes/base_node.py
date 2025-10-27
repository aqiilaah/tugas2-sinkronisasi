import asyncio
import logging
import os
from aiohttp import web
from utils.config import Config
from consensus.raft import RaftNode
from nodes.lock_manager import LockManager
from nodes.queue_node import QueueNode
from nodes.cache_node import CacheNode
from communication.failure_detector import FailureDetector

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("base_node")

async def create_app():
    app = web.Application()
    # Init raft
    peers = Config.PEERS
    raft = RaftNode(Config.NODE_ID, peers, Config.HTTP_PORT)
    app["raft"] = raft

    # Nodes
    lock_mgr = LockManager(app, raft)
    queue_node = QueueNode(app)
    cache_node = CacheNode(app)

    # Register health
    async def health(request):
        return web.json_response({"status":"ok","node":Config.NODE_ID})
    app.router.add_get('/health', health)

    # Mount raft RPC endpoints (simple)
    async def request_vote(request):
        data = await request.json()
        # extremely simplified: always deny (for safety) unless candidate_id equals our node-> sample response
        return web.json_response({"term": raft.current_term, "vote_granted": False})
    async def append_entries(request):
        data = await request.json()
        # accept heartbeats
        raft.last_heartbeat = asyncio.get_event_loop().time()
        return web.json_response({"term": raft.current_term, "success": True})

    app.router.add_post('/raft/request_vote', request_vote)
    app.router.add_post('/raft/append_entries', append_entries)

    # Start components
    await raft.start(asyncio.get_event_loop())
    # start failure detector
    fd = FailureDetector(peers)
    fd.start(asyncio.get_event_loop())

    # Mount service routes from managers
    lock_mgr.register_routes()
    queue_node.register_routes()
    cache_node.register_routes()

    # Expose metrics route if desired (simple)
    async def metrics(request):
        return web.Response(text="metrics placeholder\n")
    app.router.add_get('/metrics', metrics)

    return app

def main():
    port = Config.HTTP_PORT
    app = asyncio.get_event_loop().run_until_complete(create_app())
    web.run_app(app, port=port)

if __name__ == "__main__":
    main()
