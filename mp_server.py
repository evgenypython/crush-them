# -*- coding: utf-8 -*-
"""HALF-DEATH 3D — WebSocket-сервер мультиплеера (websockets >= 10 API).

Запуск:  python mp_server.py [--host 0.0.0.0] [--port 8765]
"""
import asyncio
import json
import argparse
import websockets
from collections import defaultdict

# room_id -> {user_id: {...}}
ROOMS = defaultdict(dict)
next_uid = [0]  # контейнер, чтобы менять из сопрограмм без nonlocal-хлопот


def room_broadcast(room_id, payload, exclude=set()):
    if room_id not in ROOMS:
        return
    dead = []
    for uid, ws in list(ROOMS[room_id].items()):
        if uid in exclude:
            continue
        try:
            asyncio.create_task(ws.send(payload))
        except Exception:
            dead.append(uid)
    for uid in dead:
        ROOMS[room_id].pop(uid, None)


async def handler(ws):
    uid = next_uid[0]; next_uid[0] += 1
    room_id = None
    me = {}
    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            mtype = msg.get("type")

            if mtype == "join":
                room_id = msg.get("room", "default")
                name = (msg.get("name") or "player%d" % uid)[:12]
                me = {"id": uid, "name": name,
                      "x": msg.get("x", 12), "y": msg.get("y", 12),
                      "a": 0, "hp": 100}
                ROOMS[room_id][uid] = {"conn": ws, "state": me}
                await ws.send(json.dumps({"type": "welcome", "self": uid,
                                          "players": [p["state"] for p in ROOMS[room_id].values()]}))

            elif mtype == "move":
                if room_id is not None and uid in ROOMS[room_id]:
                    p = ROOMS[room_id][uid]["state"]
                    p["x"] = msg.get("x", p["x"])
                    p["y"] = msg.get("y", p["y"])
                    p["a"] = msg.get("a", p["a"])
                    p["hp"] = msg.get("hp", p["hp"])
                    p["pts"] = msg.get("pts", p.get("pts", 0))

            elif mtype == "kill":
                if room_id is not None and uid in ROOMS[room_id]:
                    p = ROOMS[room_id][uid]["state"]
                    p["pts"] = p.get("pts", 0) + int(msg.get("pts", 50))

            elif mtype == "chat":
                if room_id is not None and uid in ROOMS[room_id]:
                    name = ROOMS[room_id][uid]["state"].get("name", "?")
                    chat = {"type": "chat", "name": name, "msg": (msg.get("msg") or "")[:140]}
                    to_send = json.dumps(chat)
                    for cid, info in list(ROOMS[room_id].items()):
                        try:
                            await info["conn"].send(to_send)
                        except Exception:
                            pass

            elif mtype == "leave":
                if room_id is not None and uid in ROOMS.get(room_id, {}):
                    ROOMS[room_id].pop(uid, None)
                break
    except websockets.ConnectionClosed:
        pass
    finally:
        if room_id is not None and uid in ROOMS.get(room_id, {}):
            ROOMS[room_id].pop(uid, None)


async def tick_loop():
    """Рассылка состояний всех игроков комнат (~20 Гц) всем в той комнате."""
    while True:
        for room_id, players in list(ROOMS.items()):
            if not players:
                continue
            states = [p["state"] for p in players.values()]
            payload = json.dumps({"type": "state", "players": states})
            dead = []
            for uid, info in list(players.items()):
                try:
                    await info["conn"].send(payload)
                except Exception:
                    dead.append(uid)
            for uid in dead:
                players.pop(uid, None)
        await asyncio.sleep(0.05)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    print("=" * 54)
    print("HALF-DEATH 3D — multiplayer server")
    print("Listening:  ws://%s:%d" % (args.host, args.port))
    print("В игре укажите: ws://<IP-сервера>:%d" % args.port)
    print("Через интернет — пробросьте порт %d на сервере." % args.port)
    print("=" * 54)
    async with websockets.serve(handler, args.host, args.port):
        await tick_loop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass