"""
main.py
=======

FastAPI server that wires the CRDT engine to WebSocket clients, with Redis
pub/sub as the fan-out bus between multiple server processes.

THE BUG THIS FIXES (vs the original project):
  The old server published the whole CLEAN state ({key: value}, no stamps) to
  Redis, and the listener just forwarded that string to browsers WITHOUT ever
  merging it back into the engine. So with 2+ server processes each engine
  diverged, and no one could merge the payload anyway (the stamps were gone).

THE FIX (op-based sync):
  1. A client edit arrives -> we merge it into THIS server's engine.
  2. We publish the OPERATION (with its (ts, node) stamp) to Redis.
  3. EVERY server (including this one) hears the op on the bus, merges it into
     its own engine, and broadcasts the resulting state to its own clients.
  Same op + same merge rule on every replica => guaranteed convergence.
"""
import asyncio
import json
import os
from contextlib import asynccontextmanager

import redis.asyncio as redis
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

from ConnectionManager import ConnectionManager
from CRDTengine import LWWMap, Operation

load_dotenv()

REDIS_URL = os.getenv("REDIS_URL") or os.getenv("UPSTASH_URL")
if not REDIS_URL:
    raise ValueError("Set REDIS_URL (or UPSTASH_URL) in your .env file")

CHANNEL = "crdt_ops"        # ops bus
SNAPSHOT_KEY = "crdt_doc"   # durable document snapshot

redis_client = redis.from_url(REDIS_URL)
manager = ConnectionManager()

# Each server process is one CRDT replica. Give it a stable id per process.
NODE_ID = f"srv-{os.getpid()}"
engine = LWWMap(NODE_ID)


async def _persist() -> None:
    # Durability: keep the full document snapshot in Redis so a restarted
    # server rebuilds its engine instead of starting empty
    await redis_client.set(SNAPSHOT_KEY, json.dumps(engine.snapshot()))


async def _restore() -> None:
    raw = await redis_client.get(SNAPSHOT_KEY)
    if raw:
        engine.load_snapshot(json.loads(raw))


async def redis_listener() -> None:
    # Hear ops from ANY server, merge into our engine, push state to clients.
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(CHANNEL)
    async for msg in pubsub.listen():
        if msg["type"] != "message":
            continue
        op = Operation.from_dict(json.loads(msg["data"].decode("utf-8")))
        if engine.merge(op):                       # <-- the fix: we MERGE it
            await _persist()
        await manager.broadcast(json.dumps(engine.get_state()))


@asynccontextmanager
async def lifespan(app: FastAPI):
    await _restore()
    task = asyncio.create_task(redis_listener())
    yield
    task.cancel()
    await redis_client.aclose()


app = FastAPI(lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    with open("Tester.html", "r", encoding="utf-8") as f:
        return f.read()


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    await manager.connect(ws)
    await ws.send_text(json.dumps(engine.get_state()))   # initial sync
    try:
        while True:
            data = json.loads(await ws.receive_text())
            # The client sends an intent {key, value, op_type}. The SERVER
            # stamps it with a Lamport ts + node id (clients don't get to
            # invent stamps — that keeps the logical clock honest).
            if data.get("op_type") == "delete":
                op = engine.delete(data["key"])
            else:
                op = engine.set(data["key"], data.get("value"))
            await _persist()
            await redis_client.publish(CHANNEL, json.dumps(op.to_dict()))
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception as e:                            # keep one client's error
        print(f"ws error: {e}")                       # from killing the server
        manager.disconnect(ws)


if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)




# import redis.asyncio as redis
# import asyncio,uvicorn,json
# from contextlib import asynccontextmanager
# from fastapi import FastAPI, WebSocket
# from fastapi.responses import HTMLResponse
# from CRDTengine import CRDT_Engine
# from ConnectionManager import ConnectionManager
# import os

# from dotenv import load_dotenv
# load_dotenv()

# UPSTASH_URL = os.getenv("UPSTASH_URL")

# if not UPSTASH_URL:
#     raise ValueError("Missing UPSTASH_URL in .env file")
    
# redis_client = redis.from_url(UPSTASH_URL)

# @asynccontextmanager
# async def lifespan(app: FastAPI):
#     listener_task = asyncio.create_task(redis_listener())
    
#     yield 
#     listener_task.cancel()
#     await redis_client.close()

# app = FastAPI(lifespan=lifespan)

# @app.get("/",response_class=HTMLResponse)
# def get_index():
#     with open("Tester.html","r",encoding = "utf-8") as file:
#         return file.read()
# #^
# #|
# #|
# #|
# #learn the above code snippet, it is used to create a lifespan context manager for the FastAPI application. 
# #The lifespan context manager allows you to define startup and shutdown events for the application. 
# #In this case, it creates a task to run the redis_listener function when the application starts and 
# #cancels that task when the application shuts down.


# manager = ConnectionManager()
# editor = CRDT_Engine()

# async def redis_listener():
#     pubsub = redis_client.pubsub()
#     await pubsub.subscribe("doc_channel")
    
#     async for message in pubsub.listen():
#         if message["type"] == "message":
#             incoming_data = message["data"].decode("utf-8")
#             await manager.broadcast(incoming_data)

# @app.websocket("/ws")
# async def websocket_endpoint(websocket: WebSocket):
#     await manager.connect(websocket)
    
#     initial_state = json.dumps(editor.get_state())
#     await websocket.send_text(initial_state)
    
#     try:
#         while True:
#             data = await websocket.receive_text()
#             operation = json.loads(data)
            
#             is_updated = editor.merge(operation)
            
#             if is_updated:
#                 new_state = json.dumps(editor.get_state())
#                 await redis_client.publish("doc_channel", new_state)
                    
#     except Exception as e:
#         print(f"Error: {e}")
#     finally:
        # manager.disconnect(websocket)