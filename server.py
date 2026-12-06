access_token=create_token(user), username=user.username)

@app.get("/api/me")
def me(user: User = Depends(current_user)):
    return {"id": user.id, "username": user.username}

@app.get("/api/users")
def list_users(user: User = Depends(current_user)):
    with Session(engine) as s:
        users = s.exec(select(User).where(User.id != user.id)).all()
    return [{"id": u.id, "username": u.username} for u in users]

@app.get("/api/history/{peer_id}")
def history(peer_id: str, user: User = Depends(current_user)):
    with Session(engine) as s:
        msgs = s.exec(
            select(Message)
            .where(
                ((Message.sender_id == user.id) & (Message.recipient_id == peer_id)) |
                ((Message.sender_id == peer_id) & (Message.recipient_id == user.id))
            )
            .order_by(Message.ts)
            .limit(300)
        ).all()
    return [
        {"id": m.id, "from": m.sender_id, "text": m.text, "ts": m.ts.isoformat()}
        for m in msgs
    ]

# ---------------- WebSocket ----------------
class WSManager:
    def __init__(self):
        self.clients: dict[str, WebSocket] = {}

    async def connect(self, user_id: str, ws: WebSocket):
        await ws.accept()
        self.clients[user_id] = ws
        await self.broadcast_presence()

    def disconnect(self, user_id: str):
        self.clients.pop(user_id, None)

    async def send_to(self, user_id: str, payload: dict):
        ws = self.clients.get(user_id)
        if ws:
            try:
                await ws.send_json(payload)
            except Exception:
                self.disconnect(user_id)

    async def broadcast_presence(self):
        ids = list(self.clients.keys())
        for uid in ids:
            await self.send_to(uid, {"type": "presence", "online": ids})

manager = WSManager()

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket, token: str):
    try:
        data = decode_token(token)
    except HTTPException:
        await ws.close(code=4401)
        return

    user_id = data["sub"]
    await manager.connect(user_id, ws)
    try:
        while True:
            raw = await ws.receive_text()
            payload = json.loads(raw)

            if payload.get("type") == "message":
                to = payload.get("to")
                text = (payload.get("text") or "").strip()
                if not to or not text:
                    continue
                msg = Message(sender_id=user_id, recipient_id=to, text=text[:4000])
                with Session(engine) as s:
                    s.add(msg)
                    s.commit()
                    s.refresh(msg)
                out = {
                    "type": "message",
                    "message": {
                        "id": msg.id,
                        "from": msg.sender_id,
                        "to": msg.recipient_id,
                        "text": msg.text,
                        "ts": msg.ts.isoformat(),
                    },
                }
                await manager.send_to(user_id, out)
                await manager.send_to(to, out)

            elif payload.get("type") == "typing":
                to = payload.get("to")
                if to:
                    await manager.send_to(to, {"type": "typing", "from": user_id})
    except WebSocketDisconnect:
        manager.disconnect(user_id)
        await manager.broadcast_presence()

@app.get("/")
async def index():
    return HTMLResponse(Path("static/index.html").read_text(encoding="utf-8"))

if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
