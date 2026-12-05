import argparse
import asyncio
import json
import time
import uuid
from pathlib import Path

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

ROOT = Path(__file__).resolve().parent
EVENTS = ROOT / "logs" / "business-legacy-timeline.jsonl"


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def write_event(run_id, request_mid, kind, **data):
    record = {
        "ts": now(), "monotonic": time.perf_counter(),
        "run_id": run_id, "message_id": request_mid,
        "kind": kind, **data,
    }
    with EVENTS.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=9215)
    parser.add_argument("--upstream", default="http://127.0.0.1:9201/a2a")
    args = parser.parse_args()
    cache: dict[str, str] = {}

    async def proxy(request: Request):
        raw = await request.body()
        data = json.loads(raw)
        message = (data.get("params") or {}).get("message") or {}
        mid = message["messageId"]
        texts = [p.get("text", "") for p in message.get("parts", []) if "text" in p]
        command = json.loads("\n".join(texts))
        run_id = command["business_key"]
        key = command["business_key"]

        write_event(run_id, mid, "cache_check_enter", key=key)
        cached = cache.get(key)
        write_event(run_id, mid, "cache_check_result", hit=bool(cached))
        if cached:
            return JSONResponse(json.loads(cached), headers={"X-Guard": "business-hit"})

        # Reproduce the check-then-insert window deterministically. This delay
        # exists only in the legacy comparison gateway, not in guard_gateway.py.
        await asyncio.sleep(0.4)
        write_event(run_id, mid, "forward_after_miss", key=key)
        async with httpx.AsyncClient(timeout=30, trust_env=False) as client:
            response = await client.post(
                args.upstream, content=raw,
                headers={"Content-Type": "application/json", "A2A-Version": "1.0"},
            )
        write_event(run_id, mid, "upstream_response", status=response.status_code)
        await asyncio.sleep(0.1)
        cache[key] = response.text
        write_event(run_id, mid, "cache_insert", key=key)
        return JSONResponse(response.json(), headers={"X-Guard": "executed"})

    app = Starlette(routes=[Route("/a2a", proxy, methods=["POST"])])
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    asyncio.run(main())
