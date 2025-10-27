import asyncio
import random
import time
import logging
from typing import List
from aiohttp import ClientSession

logger = logging.getLogger("raft")

class RaftNode:
    def __init__(self, node_id: int, peers: List[str], http_port: int):
        self.node_id = node_id
        self.peers = peers  # list like ["localhost:8002", ...]
        self.http_port = http_port
        self.state = "follower"
        self.current_term = 0
        self.voted_for = None
        self.log = []  # list of dict entries
        self.commit_index = -1
        self.last_applied = -1
        # leader state
        self.next_index = {}
        self.match_index = {}
        # election timers
        self.election_task = None
        self.heartbeat_task = None
        self.reset_election_timeout()

    def reset_election_timeout(self):
        self.election_timeout = random.uniform(1.0, 2.0)
        self.last_heartbeat = time.time()

    def is_election_timeout(self):
        return (time.time() - self.last_heartbeat) > self.election_timeout

    async def start(self, loop):
        self.election_task = loop.create_task(self._election_loop())
        # heartbeat task if leader will be started on becoming leader

    async def _election_loop(self):
        while True:
            await asyncio.sleep(0.1)
            if self.state != "leader" and self.is_election_timeout():
                logger.info("[%s] election timeout, start election", self.node_id)
                await self.start_election()

    async def start_election(self):
        self.current_term += 1
        self.state = "candidate"
        self.voted_for = self.node_id
        votes = 1
        tasks = []
        payload = {"term": self.current_term, "candidate_id": self.node_id}
        async with ClientSession() as sess:
            for p in self.peers:
                url = f"http://{p}/raft/request_vote"
                tasks.append(self._post_vote(sess, url, payload))
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for r in results:
                if isinstance(r, dict) and r.get("vote_granted"):
                    votes += 1
        majority = (len(self.peers) + 1) // 2 + 1
        if votes >= majority:
            logger.info("[%s] became leader for term %s (votes=%s/%s)", self.node_id, self.current_term, votes, majority)
            await self.become_leader()
        else:
            logger.debug("[%s] election failed votes=%s", self.node_id, votes)
        self.reset_election_timeout()

    async def _post_vote(self, sess, url, payload):
        try:
            async with sess.post(url, json=payload, timeout=1.0) as r:
                return await r.json()
        except Exception as e:
            return {}

    async def become_leader(self):
        self.state = "leader"
        # init leader indices
        for p in self.peers:
            self.next_index[p] = len(self.log)
            self.match_index[p] = -1
        # start heartbeat
        if self.heartbeat_task and not self.heartbeat_task.done():
            self.heartbeat_task.cancel()
        loop = asyncio.get_event_loop()
        self.heartbeat_task = loop.create_task(self._heartbeat_loop())

    async def _heartbeat_loop(self):
        while self.state == "leader":
            await self.send_append_entries()
            await asyncio.sleep(0.3)

    async def send_append_entries(self):
        payload = {"term": self.current_term, "leader_id": self.node_id, "entries": [], "leader_commit": self.commit_index}
        async with ClientSession() as sess:
            tasks = []
            for p in self.peers:
                url = f"http://{p}/raft/append_entries"
                tasks.append(self._post_append(sess, url, payload))
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _post_append(self, sess, url, payload):
        try:
            async with sess.post(url, json=payload, timeout=1.0) as r:
                return await r.json()
        except Exception:
            return {}
