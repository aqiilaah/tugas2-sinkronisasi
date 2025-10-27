# src/nodes/cache_node.py
from aiohttp import web
from src.utils.redis_client import r

class CacheNode:
    def __init__(self, node_id):
        self.node_id = node_id

    async def set_cache(self, request):
        data = await request.json()
        key = data.get("key")
        value = data.get("value")

        r.set(f"cache:{key}", value)
        return web.json_response({"cached": True, "key": key, "value": value})

    async def get_cache(self, request):
        key = request.match_info.get("key")
        value = r.get(f"cache:{key}")

        if value:
            return web.json_response({"key": key, "value": value})
        else:
            return web.json_response({"error": "Not found"}, status=404)

    async def invalidate_cache(self, request):
        data = await request.json()
        key = data.get("key")

        if r.exists(f"cache:{key}"):
            r.delete(f"cache:{key}")
            return web.json_response({"invalidated": True})
        else:
            return web.json_response({"invalidated": False, "error": "Key not found"}, status=404)

async def init_app():
    app = web.Application()
    node = CacheNode("cache_node_1")

    app.add_routes([
        web.post("/cache", node.set_cache),
        web.get("/cache/{key}", node.get_cache),
        web.post("/cache/invalidate", node.invalidate_cache),
    ])

    return app

if __name__ == "__main__":
    web.run_app(init_app(), port=8003)
