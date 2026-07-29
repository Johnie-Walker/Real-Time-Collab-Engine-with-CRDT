"""
connection_manager.py

Tracks the live WebSocket clients connected to THIS server process and
broadcasts messages to them. Pure plumbing — no CRDT logic lives here.
"""
from fastapi import WebSocket

class ConnectionManager:
    def __init__(self):
        self.activeConnections: list[WebSocket] = []

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self.activeConnections.append(ws)

    def disconnect(self, ws: WebSocket) -> None:
        if ws in self.activeConnections:
            self.activeConnections.remove(ws)

    async def broadcast(self, message: str) -> None:
        dead: list[WebSocket] = []
        for connect in self.activeConnections:
            try:
                await connect.send_text(message)
            except Exception:
                dead.append(connect)
        for connect in dead:
            self.disconnect(connect)