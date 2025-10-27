# src/nodes/lock_manager.py
from aiohttp import web
import asyncio
from src.utils.redis_client import r

class LockManager:
    def __init__(self, node_id):
        self.node_id = node_id

    async def acquire_lock(self, request):
        data = await request.json()
        resource = data.get("resource")
        lock_type = data.get("type", "exclusive")

        key = f"lock:{resource}"
        current = r.get(key)

        if current:
            return web.json_response({"lock_acquired": False, "holder": current}, status=409)
        else:
            r.set(key, f"{lock_type}:{self.node_id}")
            return web.json_response({"lock_acquired": True, "resource": resource})

    async def release_lock(self, request):
        data = await request.json()
        resource = data.get("resource")

        key = f"lock:{resource}"
        if r.exists(key):
            r.delete(key)
            return web.json_response({"lock_released": True})
        else:
            return web.json_response({"lock_released": False, "error": "Not found"}, status=404)

async def init_app():
    app = web.Application()
    node = LockManager("lock_node_1")

    app.add_routes([
        web.post("/lock", node.acquire_lock),
        web.post("/unlock", node.release_lock),
    ])

    return app

if __name__ == "__main__":
    web.run_app(init_app(), port=8001)
