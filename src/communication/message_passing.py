import aiohttp
import asyncio
import json
import logging

logger = logging.getLogger("message_passing")

async def post_json(url: str, payload: dict, timeout: float = 2.0):
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, timeout=timeout) as resp:
                text = await resp.text()
                try:
                    return resp.status, json.loads(text)
                except Exception:
                    return resp.status, text
    except Exception as e:
        logger.debug("post_json %s error %s", url, e)
        return None, None

async def get_json(url: str, timeout: float = 2.0):
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=timeout) as resp:
                text = await resp.text()
                try:
                    import json
                    return resp.status, json.loads(text)
                except Exception:
                    return resp.status, text
    except Exception as e:
        logger.debug("get_json %s error %s", url, e)
        return None, None
