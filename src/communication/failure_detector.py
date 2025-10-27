import asyncio
import aiohttp
import logging

logger = logging.getLogger("failure_detector")

class FailureDetector:
    def __init__(self, peers, interval=2.0):
        self.peers = peers
        self.interval = interval
        self._task = None
        self.alive = {p: True for p in peers}

    async def _probe(self, peer):
        url = f"http://{peer}/health"
        try:
            async with aiohttp.ClientSession() as s:
                async with s.get(url, timeout=1.5) as r:
                    return r.status == 200
        except:
            return False

    async def _run(self):
        while True:
            for p in self.peers:
                ok = await self._probe(p)
                prev = self.alive.get(p, True)
                if ok != prev:
                    logger.info("peer %s alive state changed %s -> %s", p, prev, ok)
                self.alive[p] = ok
            await asyncio.sleep(self.interval)

    def start(self, loop):
        self._task = loop.create_task(self._run())

    def stop(self):
        if self._task:
            self._task.cancel()
