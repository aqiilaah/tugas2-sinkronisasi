import os
from typing import List

def get_env(key: str, default=None):
    return os.getenv(key, default)

def parse_peers(peers_str: str):
    if not peers_str:
        return []
    return [p.strip() for p in peers_str.split(",") if p.strip()]

class Config:
    NODE_ID = int(get_env("NODE_ID", "1"))
    HTTP_PORT = int(get_env("NODE_HTTP_PORT", "8001"))
    RAFT_PORT = int(get_env("RAFT_PORT", "9001"))
    PEERS = parse_peers(get_env("PEERS", ""))
    REDIS_URL = get_env("REDIS_URL", "redis://localhost:6379/0")
    CACHE_SIZE = int(get_env("CACHE_SIZE", "1000"))
