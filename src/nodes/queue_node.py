# src/nodes/queue_node.py
from aiohttp import web
from src.utils.redis_client import r

class QueueNode:
    def __init__(self, node_id):
        self.node_id = node_id

    async def enqueue(self, request):
        data = await request.json()
        topic = data.get("topic")
        message = data.get("message")

        r.rpush(f"queue:{topic}", message)
        return web.json_response({"queued": True, "topic": topic})

    async def dequeue(self, request):
        topic = request.query.get("topic")
        msg = r.lpop(f"queue:{topic}")

        if msg:
            return web.json_response({"message": msg})
        else:
            return web.json_response({"message": None, "status": "empty"})

async def init_app():
    app = web.Application()
    node = QueueNode("queue_node_1")

    app.add_routes([
        web.post("/queue", node.enqueue),
        web.get("/queue", node.dequeue),
    ])

    return app

if __name__ == "__main__":
    web.run_app(init_app(), port=8002)
