from aiohttp import web, WSMsgType
from datetime import datetime, timezone
from pathlib import Path
import asyncio
import json
import random
import time

PUBLIC_DIR = Path(__file__).parent / "public"

# ===================== Network testing settings =====================
# Every page sends a "ping" once per second. It is used to measure the RTT
# and also works as an application-level heartbeat: if a device stays silent
# for this long, its connection is considered dead (e.g. airplane mode, where
# no TCP FIN/RST is ever sent and the socket stays "half-open").
HEARTBEAT_TIMEOUT_S = 5
STATS_INTERVAL_S = 1          # how often the dashboard gets fresh numbers
GONE_VISIBLE_S = 60           # how long a lost device stays listed on the dashboard
MAX_DELAY_MS = 5000
MAX_LOSS_PCT = 90

# device_id -> {"websocket", "role" ("sender"/"receiver"/"dashboard"), "name",
#               "last_seen", "net", traffic counters...}
connected_clients = {}

# event_id -> device_id of the sender that created the alert,
# so ACKs can be sent back to the right phone.
alert_owner = {}

# Devices that disconnected or timed out recently (shown on the dashboard).
recently_gone = {}

# Messages a sender produces that must reach every receiver.
FORWARD_TO_RECEIVERS = {"possible_fall", "fall_cancelled", "crash_alert", "accel"}

# Simulated bad network, controlled from the dashboard. TCP never loses data
# by itself (it retransmits under the hood), so to show what packet loss does
# to the application we drop or delay messages here, at the server.
impairment = {
    "loss_pct": 0,          # % of forwarded messages dropped at random (per link)
    "delay_ms": 0,          # extra one-way delay added to everything we forward
    "drop_next_alert": 0,   # drop the next N crash_alert messages (all receivers)
    "drop_next_ack": 0,     # drop the next N ack messages
}
counters = {"forwarded": 0, "dropped": 0, "delayed": 0, "timeouts": 0}

ROLES = {"sender", "receiver", "dashboard"}
NET_FIELDS = ("rtt", "avg", "min", "max", "jitter", "srtt", "rttvar", "reconnects", "queued")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log(text, kind="info"):
    # Local time of the computer running the server (San Diego).
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {text}", flush=True)
    notify_dashboards({"type": "server_event", "t": now_iso(), "text": text, "kind": kind})


def is_phone(client):
    return client["role"] in ("sender", "receiver")


def notify_dashboards(data):
    """Fire-and-forget message to every open dashboard page."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    for client in list(connected_clients.values()):
        if client["role"] == "dashboard":
            loop.create_task(send_to(client["websocket"], data))


def new_client(websocket, device_id, role, name):
    now = time.monotonic()
    return {
        "websocket": websocket,
        "device_id": device_id,
        "role": role,
        "name": name,
        "connected_at": now,
        "last_seen": now,
        "net": {},
        "msgs_in": 0, "msgs_out": 0, "bytes_in": 0, "bytes_out": 0,
        "prev": (0, 0, 0, 0),
        "rate": {"msgs_in": 0, "msgs_out": 0, "bytes_in": 0, "bytes_out": 0},
    }


async def send_to(websocket, data, client=None):
    """Send without crashing the server if that phone just disconnected.
    If `client` is given, the bytes are counted in its traffic statistics."""
    if websocket.closed:
        return False
    text = json.dumps(data)
    try:
        await websocket.send_str(text)
    except Exception as error:
        print(f"Could not send: {error}", flush=True)
        return False
    if client is not None:
        client["msgs_out"] += 1
        client["bytes_out"] += len(text.encode("utf-8"))
    return True


async def _send_later(client, data, seconds):
    await asyncio.sleep(seconds)
    await send_to(client["websocket"], data, client)


async def deliver(client, data, lossy=True):
    """Send one message through the (possibly impaired) network.

    Returns "ok", "delayed", "dropped" or "failed".
    """
    if lossy and impairment["loss_pct"] > 0 and random.random() * 100 < impairment["loss_pct"]:
        counters["dropped"] += 1
        return "dropped"
    delay = impairment["delay_ms"]
    if delay > 0:
        counters["delayed"] += 1
        counters["forwarded"] += 1
        asyncio.get_running_loop().create_task(_send_later(client, data, delay / 1000))
        return "delayed"
    if await send_to(client["websocket"], data, client):
        counters["forwarded"] += 1
        return "ok"
    return "failed"


def packet_event(source, data, size, results):
    """Tell the dashboards that a message went through the server."""
    notify_dashboards({
        "type": "packet",
        "t": now_iso(),
        "from": source["name"] if source else "?",
        "from_role": source["role"] if source else "?",
        "msg_type": data.get("type"),
        "bytes": size,
        "seq": data.get("seq"),
        "event_id": data.get("event_id"),
        "attempt": data.get("attempt"),
        "to": [{"name": name, "status": status} for name, status in results],
    })


def name_of(device_id):
    client = connected_clients.get(device_id)
    return client["name"] if client else device_id


def receivers():
    return [c for c in connected_clients.values() if c["role"] == "receiver"]


async def broadcast_client_list():
    """Tell every phone who is online, so the pages can show it."""
    phones = [c for c in connected_clients.values() if is_phone(c)]
    clients = [{"name": c["name"], "role": c["role"]} for c in phones]
    for client in phones:
        await send_to(client["websocket"], {"type": "clients", "clients": clients})


async def broadcast_impairment():
    data = dict(impairment, type="impairment")
    for client in list(connected_clients.values()):
        await send_to(client["websocket"], data)


def forget_client(device_id, reason):
    client = connected_clients.pop(device_id, None)
    if client and is_phone(client):
        recently_gone[device_id] = {
            "name": client["name"], "role": client["role"],
            "reason": reason, "at": time.monotonic(),
        }
    return client


async def sender_page(request):
    return web.FileResponse(PUBLIC_DIR / "sender.html")


async def receiver_page(request):
    return web.FileResponse(PUBLIC_DIR / "receiver.html")


async def dashboard_page(request):
    return web.FileResponse(PUBLIC_DIR / "dashboard.html")


async def home(request):
    raise web.HTTPFound("/receiver")


def clamp(value, low, high):
    try:
        value = int(value)
    except (TypeError, ValueError):
        return low
    return max(low, min(high, value))


async def websocket_handler(request):
    websocket = web.WebSocketResponse(heartbeat=20)
    await websocket.prepare(request)

    device_id = None

    try:
        async for message in websocket:
            if message.type == WSMsgType.ERROR:
                log(f"WebSocket error: {websocket.exception()}", "bad")
                continue
            if message.type != WSMsgType.TEXT:
                continue

            try:
                data = json.loads(message.data)
            except json.JSONDecodeError:
                log("Invalid JSON received", "bad")
                continue

            size = len(message.data.encode("utf-8"))
            message_type = data.get("type")

            # Any message counts as a heartbeat, and as incoming traffic.
            me = connected_clients.get(device_id) if device_id else None
            if me is not None and me["websocket"] is not websocket:
                me = None   # this is an old connection of a phone that already reconnected
            if me is not None:
                me["last_seen"] = time.monotonic()
                me["msgs_in"] += 1
                me["bytes_in"] += size

            if message_type == "register":
                device_id = data.get("device_id")
                role = data.get("role") if data.get("role") in ROLES else "receiver"
                name = (data.get("name") or "No name")[:20]
                existing = connected_clients.get(device_id)

                if existing and existing["websocket"] is websocket:
                    existing["name"] = name   # only the name changed
                    existing["role"] = role
                    log(f"{name} updated ({role})")
                else:
                    connected_clients[device_id] = new_client(websocket, device_id, role, name)
                    gone = recently_gone.pop(device_id, None)
                    if role == "dashboard":
                        log("Dashboard opened")
                    elif gone:
                        log(f"{name} reconnected as {role} (was: {gone['reason']})", "good")
                    else:
                        log(f"{name} connected as {role}", "good")

                await send_to(websocket, {
                    "type": "registration_success",
                    "device_id": device_id,
                    "name": name,
                })
                await send_to(websocket, dict(impairment, type="impairment"))
                await broadcast_client_list()

            elif message_type == "ping":
                # RTT measurement + heartbeat. The page also reports its own
                # RTT statistics so the dashboard can show them.
                if me is not None:
                    me["net"] = {field: data.get(field) for field in NET_FIELDS}
                pong = {"type": "pong", "seq": data.get("seq"), "t": data.get("t")}
                if me is not None:
                    # Pongs get the extra delay (so the RTT shows it) but are
                    # never dropped, so the heartbeat keeps working in tests.
                    await deliver(me, pong, lossy=False)
                else:
                    await send_to(websocket, pong)
                    # We do not know this connection (e.g. we timed it out while
                    # the phone was asleep): ask the page to register again.
                    await send_to(websocket, {"type": "please_register"})

            elif message_type in FORWARD_TO_RECEIVERS:
                forced_drop = False
                if message_type == "crash_alert":
                    alert_owner[data.get("event_id")] = device_id
                    attempt = data.get("attempt") or 1
                    log(f"CRASH ALERT from {data.get('name')} "
                        f"(attempt {attempt}, reason: {data.get('reason')}, cause: {data.get('cause')})",
                        "bad")
                    if impairment["drop_next_alert"] > 0:
                        impairment["drop_next_alert"] -= 1
                        forced_drop = True
                elif message_type == "possible_fall":
                    log(f"Possible fall of {data.get('name')}, asking if they are OK", "warn")
                elif message_type == "fall_cancelled":
                    log(f"{data.get('name')} answered 'I'm OK', alert cancelled", "good")

                results = []
                for receiver in receivers():
                    if forced_drop:
                        counters["dropped"] += 1
                        status = "dropped"
                    else:
                        status = await deliver(receiver, data)
                    results.append((receiver["name"], status))
                if message_type != "accel" or me is not None:
                    packet_event(me, data, size, results)

                if message_type == "crash_alert":
                    delivered = [n for n, s in results if s in ("ok", "delayed")]
                    lost = [n for n, s in results if s == "dropped"]
                    if forced_drop:
                        log("  crash_alert DROPPED on purpose (test from the dashboard)", "bad")
                        await broadcast_impairment()
                    elif not results:
                        log("  WARNING: no receivers connected!", "bad")
                    if delivered:
                        log(f"  Alert forwarded to: {', '.join(delivered)}")
                    if lost and not forced_drop:
                        log(f"  Alert lost (simulated loss) for: {', '.join(lost)}", "bad")

            elif message_type == "ack":
                event_id = data.get("event_id")
                attempt = data.get("attempt") or 1
                owner = connected_clients.get(alert_owner.get(event_id))
                status = "failed"
                if impairment["drop_next_ack"] > 0:
                    impairment["drop_next_ack"] -= 1
                    counters["dropped"] += 1
                    status = "dropped"
                    log(f"ACK from {data.get('name')} for attempt {attempt} DROPPED on purpose (test)", "bad")
                    await broadcast_impairment()
                elif owner:
                    status = await deliver(owner, data)
                    if status == "dropped":
                        log(f"ACK from {data.get('name')} for attempt {attempt} lost (simulated loss)", "bad")
                    else:
                        log(f"ACK from {data.get('name')} for {event_id} (attempt {attempt})", "good")
                else:
                    log(f"ACK from {data.get('name')} for {event_id}, but its sender is offline", "warn")
                packet_event(me, data, size, [(owner["name"] if owner else "sender offline", status)])

            elif message_type == "set_impairment":
                if me is None or me["role"] != "dashboard":
                    continue
                if "loss_pct" in data:
                    impairment["loss_pct"] = clamp(data["loss_pct"], 0, MAX_LOSS_PCT)
                if "delay_ms" in data:
                    impairment["delay_ms"] = clamp(data["delay_ms"], 0, MAX_DELAY_MS)
                if "drop_next_alert" in data:
                    impairment["drop_next_alert"] = clamp(data["drop_next_alert"], 0, 10)
                if "drop_next_ack" in data:
                    impairment["drop_next_ack"] = clamp(data["drop_next_ack"], 0, 10)
                log(f"Network impairment set: {impairment['loss_pct']}% loss, "
                    f"+{impairment['delay_ms']} ms delay, "
                    f"drop next {impairment['drop_next_alert']} alert(s) / "
                    f"{impairment['drop_next_ack']} ACK(s)", "warn")
                await broadcast_impairment()

    finally:
        # Only remove it if this connection is still the current one
        # (the phone may have already reconnected with a new connection).
        client = connected_clients.get(device_id)
        if client and client["websocket"] is websocket:
            forget_client(device_id, "closed the connection")
            if client["role"] == "dashboard":
                log("Dashboard closed")
            else:
                log(f"{client['name']} disconnected (connection closed)", "warn")
                await broadcast_client_list()

    return websocket


async def stats_loop():
    """Every second: detect dead connections and send numbers to the dashboard."""
    while True:
        await asyncio.sleep(STATS_INTERVAL_S)
        now = time.monotonic()
        lost_someone = False

        for device_id, client in list(connected_clients.items()):
            silent = now - client["last_seen"]
            if silent > HEARTBEAT_TIMEOUT_S:
                # No heartbeat: the TCP connection may still look open, but
                # nobody is answering on the other side.
                forget_client(device_id, f"timed out, no heartbeat for {HEARTBEAT_TIMEOUT_S} s")
                counters["timeouts"] += 1
                if is_phone(client):
                    lost_someone = True
                    log(f"{client['name']} TIMED OUT: no heartbeat for {silent:.0f} s "
                        f"(connection silently dead, e.g. airplane mode)", "bad")
                asyncio.get_running_loop().create_task(client["websocket"].close())
                continue

            current = (client["msgs_in"], client["msgs_out"], client["bytes_in"], client["bytes_out"])
            previous = client["prev"]
            client["rate"] = {
                key: (current[i] - previous[i]) / STATS_INTERVAL_S
                for i, key in enumerate(("msgs_in", "msgs_out", "bytes_in", "bytes_out"))
            }
            client["prev"] = current

        if lost_someone:
            await broadcast_client_list()

        for device_id, gone in list(recently_gone.items()):
            if now - gone["at"] > GONE_VISIBLE_S:
                del recently_gone[device_id]

        dashboards = [c for c in connected_clients.values() if c["role"] == "dashboard"]
        if not dashboards:
            continue

        devices = []
        for client in connected_clients.values():
            if not is_phone(client):
                continue
            devices.append({
                "device_id": client["device_id"],
                "name": client["name"],
                "role": client["role"],
                "status": "online",
                "last_seen_s": round(now - client["last_seen"], 1),
                "connected_s": round(now - client["connected_at"]),
                "net": client["net"],
                "rate": client["rate"],
                "totals": {
                    "msgs_in": client["msgs_in"], "msgs_out": client["msgs_out"],
                    "bytes_in": client["bytes_in"], "bytes_out": client["bytes_out"],
                },
            })
        for device_id, gone in recently_gone.items():
            devices.append({
                "device_id": device_id,
                "name": gone["name"],
                "role": gone["role"],
                "status": "gone",
                "reason": gone["reason"],
                "gone_s": round(now - gone["at"]),
            })

        stats = {
            "type": "stats",
            "t": now_iso(),
            "devices": devices,
            "impairment": impairment,
            "counters": counters,
            "heartbeat_timeout_s": HEARTBEAT_TIMEOUT_S,
        }
        for dashboard in dashboards:
            await send_to(dashboard["websocket"], stats)


async def start_background_tasks(app):
    app["stats_task"] = asyncio.create_task(stats_loop())


async def stop_background_tasks(app):
    app["stats_task"].cancel()


app = web.Application()
app.router.add_get("/", home)
app.router.add_get("/ws", websocket_handler)
app.router.add_get("/sender", sender_page)
app.router.add_get("/receiver", receiver_page)
app.router.add_get("/dashboard", dashboard_page)
app.router.add_static("/static", PUBLIC_DIR)
app.on_startup.append(start_background_tasks)
app.on_cleanup.append(stop_background_tasks)

if __name__ == "__main__":
    from tunnel import lan_ip, start_tunnel

    PORT = 8080
    log("Starting FallAlert server...")
    public = start_tunnel(PORT)
    if public:
        links = (
            "Open these links on the phones (Wi-Fi or mobile data):\n"
            f"Sender:    {public}/sender\n"
            f"Receiver:  {public}/receiver\n"
            "Network dashboard (open it on this PC, show it on the projector):\n"
            f"Dashboard: http://localhost:{PORT}/dashboard\n"
        )
        (Path(__file__).parent / "links.txt").write_text(links, encoding="utf-8")
        log("Open these links on the phones (same link works on Wi-Fi or mobile data):")
        log(f"  Sender:   {public}/sender")
        log(f"  Receiver: {public}/receiver")
        log(f"Network dashboard on this PC: http://localhost:{PORT}/dashboard")
        log("Saved a copy in links.txt. If a warning page appears, tap Visit Site once.")
    else:
        ip = lan_ip()
        log("No public HTTPS link. Phones must be on the same Wi-Fi:")
        log(f"  Sender:   http://{ip}:{PORT}/sender")
        log(f"  Receiver: http://{ip}:{PORT}/receiver")
        log(f"Network dashboard on this PC: http://localhost:{PORT}/dashboard")
        log("iPhone motion detection needs HTTPS, so this Wi-Fi address is not enough for an iPhone sender.")
    web.run_app(app, host="0.0.0.0", port=PORT)
