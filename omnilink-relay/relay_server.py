import asyncio
import json
import os
import websockets

# Maps room_id (Pairing PIN) -> {"pc": websocket, "phone": websocket}
ROOMS: dict[str, dict] = {}


async def handle_client(websocket):
    role = None
    room_id = None

    try:
        # First packet must register the client as "PC" or "PHONE" in a room
        raw_reg = await asyncio.wait_for(websocket.recv(), timeout=15.0)
        reg = json.loads(raw_reg)

        if reg.get("type") != "RELAY_REGISTER":
            await websocket.close(code=1008, reason="Expected RELAY_REGISTER")
            return

        role = reg.get("role", "").upper()  # "PC" or "PHONE"
        room_id = reg.get("room", "").strip().upper()

        if role not in ("PC", "PHONE") or not room_id:
            await websocket.close(code=1008, reason="Invalid role or room")
            return

        room = ROOMS.setdefault(room_id, {})

        # If a phone tries to connect before the PC is online
        if role == "PHONE" and "pc" not in room:
            await websocket.send(json.dumps({
                "type": "RELAY_ERROR",
                "reason": "PC agent is offline or not connected to relay.",
            }))
            await websocket.close(code=1008)
            return

        # Replace any stale socket for this role
        old_ws = room.get(role.lower())
        if old_ws and old_ws != websocket:
            try:
                await old_ws.close()
            except Exception:
                pass

        room[role.lower()] = websocket
        print(f"[+] {role} joined room [{room_id}]")

        await websocket.send(json.dumps({
            "type": "RELAY_JOINED",
            "room": room_id,
            "role": role,
        }))

        # Forward every subsequent message blindly to the peer in the same room
        peer_key = "phone" if role == "PC" else "pc"
        async for message in websocket:
            peer_ws = ROOMS.get(room_id, {}).get(peer_key)
            if peer_ws:
                try:
                    await peer_ws.send(message)
                except websockets.ConnectionClosed:
                    pass

    except websockets.ConnectionClosed:
        pass
    except Exception as exc:
        print(f"[!] Relay error ({role}/{room_id}): {exc}")
    finally:
        if room_id and role and room_id in ROOMS:
            if ROOMS[room_id].get(role.lower()) == websocket:
                del ROOMS[room_id][role.lower()]
                print(f"[-] {role} left room [{room_id}]")
            if not ROOMS[room_id]:
                del ROOMS[room_id]


async def main():
    port = int(os.environ.get("PORT", 8766))
    print(f"OmniLink Zero-Knowledge Cloud Relay listening on 0.0.0.0:{port}")
    async with websockets.serve(handle_client, "0.0.0.0", port):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())