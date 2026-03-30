"""
=============================================================
  MULTI-ROOM IPL LIVE AUCTION — BOT CLIENT
  Fully automated bidding bot — no manual input needed
=============================================================
  Run:  python client.py [TEAM_NAME]
  e.g.: python client.py MI
        python client.py          ← auto-generates team name
"""

import socket
import threading
import json
import sys
import time
import random
import os

try:
    from colorama import init, Fore, Style
    init(autoreset=True)
    HAS_COLOR = True
except ImportError:
    HAS_COLOR = False
    class _D:
        def __getattr__(self, _): return ""
    Fore = Style = _D()

HOST = "127.0.0.1"
PORT = 5000
USE_SSL = os.path.exists("cert.pem")

# ── color shortcuts ────────────────────────────────────────
W   = Style.BRIGHT + Fore.WHITE
Y   = Style.BRIGHT + Fore.YELLOW
G   = Style.BRIGHT + Fore.GREEN
R   = Style.BRIGHT + Fore.RED
C   = Style.BRIGHT + Fore.CYAN
M   = Style.BRIGHT + Fore.MAGENTA
DIM = Style.DIM
RST = Style.RESET_ALL

# ── shared state ──────────────────────────────────────────
my_team      = ""
my_budget    = 0
my_squad     = []
my_room      = None
auction_live = False
running      = True
print_lock   = threading.Lock()
sock_ref     = None   # global ref so bot thread can send


def pprint(msg, color=""):
    with print_lock:
        print(f"{color}{msg}{RST}")


def send(sock, obj):
    obj["sent_at"] = time.time()
    sock.sendall((json.dumps(obj) + "\n").encode())


# ══════════════════════════════════════════════════════════════
#  BOT BIDDING LOGIC
# ══════════════════════════════════════════════════════════════

def bot_loop(sock, board_ref):
    """
    Runs in background — automatically places bids every few seconds.
    board_ref is a list of 1 element (mutable reference to current board).
    """
    global my_budget, auction_live, running

    time.sleep(2)   # wait for auction to start

    while running:
        if not auction_live or not board_ref[0]:
            time.sleep(0.5)
            continue

        board = board_ref[0]
        # Filter players still available (not sold/unsold)
        available = [r for r in board if not r.get("sold") and not r.get("unsold")]
        if not available:
            time.sleep(1)
            continue

        # Pick a random available player
        player = random.choice(available)
        pid    = player["id"]
        current_bid = player["bid"]

        # Calculate bid: random increment between 10 and 50
        increment  = random.randint(10, 50)
        bid_amount = current_bid + increment

        # Don't bid if over budget
        if bid_amount > my_budget:
            time.sleep(random.uniform(1, 3))
            continue

        # Don't bid if we're already leading
        if player.get("bidder") == my_team:
            time.sleep(random.uniform(1, 3))
            continue

        try:
            send(sock, {"type": "BID", "player_id": pid, "amount": bid_amount})
        except Exception:
            break

        # Wait between bids — random delay
        time.sleep(random.uniform(1.5, 4.0))


# ══════════════════════════════════════════════════════════════
#  MESSAGE HANDLERS
# ══════════════════════════════════════════════════════════════

def on_room_assigned(msg, board_ref):
    global my_team, my_budget, my_room
    my_team  = msg["team"]
    my_budget = msg["budget"]
    my_room  = msg["room"]
    board_ref[0] = msg["board"]

    pprint(f"\n  ✅ Assigned to Room {my_room} as {my_team} | Budget: ₹{my_budget}L", G)
    pprint(f"  Players: {[p['name'] for p in msg['players']]}", DIM)


def on_auction_start(msg, board_ref):
    global auction_live
    auction_live = True
    board_ref[0] = msg["board"]
    pprint(f"\n  🏏 Room {msg['room']} AUCTION LIVE! Hammer: {msg['timer']}s", G)


def on_bid_accepted(msg, board_ref):
    global my_budget
    board_ref[0] = msg["board"]
    is_me = (msg["team"] == my_team)
    if is_me:
        pprint(f"  ✅ MY BID: {msg['player']} @ ₹{msg['amount']}L", G)
    else:
        pprint(f"  ⚡ {msg['team']} bid ₹{msg['amount']}L on {msg['player']}", C)


def on_sold(msg, board_ref):
    global my_budget, my_squad
    board_ref[0] = msg["board"]
    is_me = (msg["team"] == my_team)
    if is_me:
        my_budget -= msg["price"]
        my_squad.append(msg["player"])
        pprint(f"  🎉 WON: {msg['player']} @ ₹{msg['price']}L | Remaining: ₹{my_budget}L", Y)
    else:
        pprint(f"  🔨 SOLD: {msg['player']} → {msg['team']} @ ₹{msg['price']}L", Y)


def on_unsold(msg, board_ref):
    board_ref[0] = msg["board"]
    pprint(f"  ❌ UNSOLD: {msg['player']}", R)


def on_auction_over(msg, board_ref):
    global auction_live, running
    auction_live = False
    pprint(f"\n  🏆 Room {msg['room']} AUCTION COMPLETE", M)
    for r in msg["results"]:
        marker = " ◀ YOU" if r["team"] == my_team else ""
        price  = f"₹{r['price']}L" if r["price"] else "UNSOLD"
        pprint(f"    {r['player']:<20} → {r['team']:<10} {price}{marker}", W)
    running = False


def on_error(msg, board_ref):
    pprint(f"  ⚠️  {msg['msg']}", R)


def on_waiting(msg, board_ref):
    pprint(f"  ⏳ {msg['msg']}", DIM)


HANDLERS = {
    "room_assigned":  on_room_assigned,
    "auction_start":  on_auction_start,
    "bid_accepted":   on_bid_accepted,
    "sold":           on_sold,
    "unsold":         on_unsold,
    "auction_over":   on_auction_over,
    "error":          on_error,
    "waiting":        on_waiting,
    "bid_rejected":   lambda m, b: None,   # normal race condition — ignore silently
    "team_joined":    lambda m, b: None,
    "info":           lambda m, b: None,
}


# ══════════════════════════════════════════════════════════════
#  RECEIVER THREAD
# ══════════════════════════════════════════════════════════════

def receiver(sock, board_ref):
    global running
    buf = ""
    while running:
        try:
            chunk = sock.recv(4096).decode(errors="ignore")
            if not chunk:
                break
            buf += chunk
            while "\n" in buf:
                line, buf = buf.split("\n", 1)
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except Exception:
                    continue
                handler = HANDLERS.get(msg.get("type", ""))
                if handler:
                    handler(msg, board_ref)
        except (ConnectionResetError, OSError):
            break
    running = False


# ══════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════

def main():
    global my_team, running

    # Team name from arg or random
    if len(sys.argv) > 1:
        my_team = sys.argv[1].upper()
    else:
        my_team = random.choice([
            "MI", "CSK", "RCB", "KKR", "SRH",
            "DC", "PBKS", "RR", "GT", "LSG"
        ]) + str(random.randint(10, 99))

    import ssl as ssl_module
    import os

    raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        raw_sock.connect((HOST, PORT))
    except ConnectionRefusedError:
        print(f"[ERROR] Cannot connect to {HOST}:{PORT}. Is server running?")
        sys.exit(1)

    if USE_SSL:
        if USE_SSL:
            ssl_ctx = ssl_module.SSLContext(ssl_module.PROTOCOL_TLS_CLIENT)
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl_module.CERT_NONE
            sock = ssl_ctx.wrap_socket(raw_sock, server_hostname=HOST)
    else:
        sock = raw_sock

    pprint(f"\n  🏏 IPL BOT CLIENT — {my_team}", C)

    # Read ask_name
    buf = b""
    while b"\n" not in buf:
        buf += sock.recv(1024)

    # Register
    send(sock, {"type": "register", "name": my_team})

    board_ref = [None]   # mutable reference shared between threads

    # Start receiver thread
    recv_thread = threading.Thread(target=receiver, args=(sock, board_ref), daemon=True)
    recv_thread.start()

    # Start bot bidding thread
    bot_thread = threading.Thread(target=bot_loop, args=(sock, board_ref), daemon=True)
    bot_thread.start()

    # Wait until auction is over
    while running:
        time.sleep(0.5)

    pprint(f"\n  Bot {my_team} finished. Squad: {my_squad}", G)
    sock.close()


if __name__ == "__main__":
    main()