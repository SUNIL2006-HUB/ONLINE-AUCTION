"""
=============================================================
  MULTI-ROOM IPL LIVE AUCTION — SERVER
  TCP Socket Programming | Dynamic Room Scaling | SSL/TLS
=============================================================
  Run:  python server.py
  Port: 5000

  Rooms are created dynamically:
    3 clients  → 1 room
    9 clients  → 3 rooms
    30 clients → 10 rooms
    300 clients→ 100 rooms

  Run stress test SEPARATELY:
    python stress_test.py
=============================================================
"""
import sys
import socket
import threading
import json
import time
import ssl
import os
from datetime import datetime
from collections import defaultdict

# ══════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════

HOST             = "127.0.0.1"
PORT             = 5000
CLIENTS_PER_ROOM = 3
TEAM_BUDGET      = 1000
HAMMER_SECONDS   = 30     # seconds of no bid → player sold
USE_SSL          = os.path.exists("cert.pem") and os.path.exists("key.pem")

PLAYERS = {
    1: {"name": "Virat Kohli",    "role": "Batsman",    "base": 200},
    2: {"name": "MS Dhoni",       "role": "WK-Batsman", "base": 200},
    3: {"name": "Rohit Sharma",   "role": "Batsman",    "base": 175},
    4: {"name": "Jasprit Bumrah", "role": "Bowler",     "base": 150},
}

TEAM_NAMES = [
    "MI", "CSK", "RCB", "KKR", "SRH",
    "DC", "PBKS", "RR", "GT", "LSG",
]

# ══════════════════════════════════════════════════════════════
#  GLOBAL STATS (thread-safe counters)
# ══════════════════════════════════════════════════════════════

stats_lock       = threading.Lock()
total_bids       = 0       # accepted bids
rejected_bids    = 0       # valid but lost races (too low, already leading, sold)
failed_bids      = 0       # true errors (bad format, unknown player, network)
total_latency_ms = 0.0
active_clients   = 0
rooms            = {}       # room_id -> Room
rooms_lock       = threading.Lock()
pending_clients  = []       # clients waiting for a room
pending_lock     = threading.Lock()
room_counter     = 0
log_lock         = threading.Lock()


def log(msg):
    ts = datetime.now().strftime("%H:%M:%S")
    with log_lock:
        print(f"  [{ts}] {msg}", flush=True)


def inc_stat(bids=0, rejected=0, failed=0, latency_ms=0.0):
    global total_bids, rejected_bids, failed_bids, total_latency_ms
    with stats_lock:
        total_bids       += bids
        rejected_bids    += rejected
        failed_bids      += failed
        total_latency_ms += latency_ms


# ══════════════════════════════════════════════════════════════
#  ROOM CLASS
# ══════════════════════════════════════════════════════════════

class Room:
    def __init__(self, room_id):
        self.room_id  = room_id
        self.lock     = threading.Lock()
        self.clients  = {}    # addr -> {"conn", "name", "budget", "squad"}
        self.started  = False

        self.player_state       = {}
        self.player_locks       = {}
        self.player_timers      = {}
        self.player_timers_lock = threading.Lock()
        self.finished           = False

        for pid, pdata in PLAYERS.items():
            self.player_state[pid] = {
                "current_bid":    pdata["base"],
                "current_bidder": None,
                "sold":           False,
                "sold_to":        None,
                "sold_price":     None,
            }
            self.player_locks[pid] = threading.Lock()

    def send_one(self, addr, obj):        #sends msg to one client
        with self.lock:
            info = self.clients.get(addr)
        if info:
            try:
                info["conn"].sendall((json.dumps(obj) + "\n").encode())
            except Exception:
                pass

    def broadcast(self, obj):       #sends msg to all clients in the room
        with self.lock:
            snapshot = list(self.clients.items())
        for addr, info in snapshot:
            try:
                info["conn"].sendall((json.dumps(obj) + "\n").encode())
            except Exception:
                pass

    def build_board(self):
        rows = []
        for pid, pdata in PLAYERS.items():
            with self.player_locks[pid]:
                ps = self.player_state[pid]
            rows.append({
                "id":         pid,
                "name":       pdata["name"],
                "role":       pdata["role"],
                "base":       pdata["base"],
                "bid":        ps["current_bid"],
                "bidder":     ps["current_bidder"] or "-",
                "sold":       ps["sold"] and ps["sold_to"] is not None,
                "unsold":     ps["sold"] and ps["sold_to"] is None,
                "sold_to":    ps["sold_to"],
                "sold_price": ps["sold_price"],
            })
        return rows

    def all_sold(self):             #checks if all players in the room are sold or unsold (auction complete)
        for pid in PLAYERS:
            with self.player_locks[pid]:
                if not self.player_state[pid]["sold"]:
                    return False
        return True

    def reset_player_timer(self, pid):
        with self.player_timers_lock:
            old = self.player_timers.get(pid)
            if old:
                old.cancel()
            t = threading.Timer(HAMMER_SECONDS, self.hammer, args=(pid,))
            t.daemon = True
            self.player_timers[pid] = t
            t.start()

    def hammer(self, pid):          #called when timer runs out for a player
        pname = PLAYERS[pid]["name"]
        with self.player_locks[pid]:
            ps = self.player_state[pid]
            if ps["sold"]:
                return
            bidder = ps["current_bidder"]
            price  = ps["current_bid"]
            ps["sold"]       = True
            ps["sold_to"]    = bidder
            ps["sold_price"] = price if bidder else None

        if bidder:
            with self.lock:
                for info in self.clients.values():
                    if info["name"] == bidder:
                        info["budget"] -= price
                        info["squad"].append(pname)
                        break
            log(f"[Room {self.room_id}] SOLD  {pname} -> {bidder} @ Rs.{price}L")
            self.broadcast({
                "type": "sold", "pid": pid, "player": pname,
                "team": bidder, "price": price, "board": self.build_board(),
                "room": self.room_id,
            })
        else:
            log(f"[Room {self.room_id}] UNSOLD  {pname}")
            self.broadcast({
                "type": "unsold", "pid": pid, "player": pname,
                "board": self.build_board(), "room": self.room_id,
            })

        if self.all_sold():
            threading.Thread(target=self.finish, daemon=True).start()

    def start_auction(self):
        self.started = True
        log(f"[Room {self.room_id}] AUCTION STARTED")
        self.broadcast({
            "type":    "auction_start",
            "board":   self.build_board(),
            "timer":   HAMMER_SECONDS,
            "room":    self.room_id,
            "message": f"Room {self.room_id} auction is LIVE! All 4 players open.",
        })
        for pid in PLAYERS:
            self.reset_player_timer(pid)

    def process_bid(self, addr, team_name, pid, amount, sent_at):
        if pid not in PLAYERS:          #invalid player id
            self.send_one(addr, {"type": "error", "msg": f"Player {pid} not found."})
            inc_stat(failed=1)   # true error: unknown player id
            return

        pname = PLAYERS[pid]["name"]

        with self.lock:
            info = self.clients.get(addr)
            if not info:
                return
            budget = info["budget"]

        with self.player_locks[pid]:
            ps = self.player_state[pid]
            if ps["sold"]:
                # Normal race condition — player sold between bot's board read and bid
                self.send_one(addr, {"type": "bid_rejected",
                    "reason": "already_sold", "msg": f"{pname} already sold."})
                inc_stat(rejected=1)
                return
            if amount <= ps["current_bid"]:
                # Normal — another bot outbid in the same instant
                self.send_one(addr, {"type": "bid_rejected",
                    "reason": "too_low",
                    "msg": f"Bid Rs.{amount}L too low. Current: Rs.{ps['current_bid']}L."})
                inc_stat(rejected=1)
                return
            if amount > budget:
                self.send_one(addr, {"type": "bid_rejected",
                    "reason": "over_budget",
                    "msg": f"Insufficient budget. You have Rs.{budget}L."})
                inc_stat(rejected=1)
                return
            if team_name == ps["current_bidder"]:
                # Normal — bot is already winning, no need to re-bid
                self.send_one(addr, {"type": "bid_rejected",
                    "reason": "already_leading",
                    "msg": f"You are already leading for {pname}!"})
                inc_stat(rejected=1)
                return

            ps["current_bid"]    = amount
            ps["current_bidder"] = team_name

        self.reset_player_timer(pid)

        latency = (time.time() - sent_at) * 1000    # MEASURE RESPONSE TIME FROM BID SENT TO PROCESSED
        inc_stat(bids=1, latency_ms=latency)

        self.broadcast({
            "type":        "bid_accepted",
            "pid":         pid,
            "player":      pname,
            "amount":      amount,
            "team":        team_name,
            "timer_reset": HAMMER_SECONDS,
            "board":       self.build_board(),
            "room":        self.room_id,
        })

    def finish(self):
        if self.finished:
            return
        self.finished = True
        log(f"[Room {self.room_id}] AUCTION COMPLETE")

        results = []
        for pid, pdata in PLAYERS.items():
            with self.player_locks[pid]:
                ps = self.player_state[pid]
            results.append({                    # RESULTS
                "player": pdata["name"],
                "team":   ps["sold_to"] or "UNSOLD",
                "price":  ps["sold_price"],
            })

        team_summary = []
        with self.lock:
            for info in self.clients.values():
                team_summary.append({           # TEAM SUMMARY
                    "team":   info["name"],
                    "budget": info["budget"],
                    "squad":  info["squad"],
                })

        self.broadcast({
            "type":         "auction_over",
            "results":      results,
            "team_summary": team_summary,
            "room":         self.room_id,
        })

        with rooms_lock:
            rooms.pop(self.room_id, None)           #CLEAN UP ROOM FROM GLOBAL STATE


# ══════════════════════════════════════════════════════════════
#  ROOM ASSIGNMENT
# ══════════════════════════════════════════════════════════════

def assign_to_room(addr, conn, team_name):
    global room_counter

    with pending_lock:
        pending_clients.append({"addr": addr, "conn": conn, "name": team_name})
        current_pending = len(pending_clients)

        if current_pending >= CLIENTS_PER_ROOM:
            batch = pending_clients[:CLIENTS_PER_ROOM]
            del pending_clients[:CLIENTS_PER_ROOM]

            with rooms_lock:
                room_counter += 1
                rid  = room_counter
                room = Room(rid)
                rooms[rid] = room

            used_names = set()              #HANDLE DUPLICATE TEAM NAMES
            for i, c in enumerate(batch):
                name = c["name"]
                if name in used_names:
                    name = f"{c['name']}_{i}"
                used_names.add(name)

                room.clients[c["addr"]] = {     #ADD CLIENTS TO ROOM
                    "conn":   c["conn"],
                    "name":   name,
                    "budget": TEAM_BUDGET,
                    "squad":  [],
                }

            log(f"[Room {rid}] Created with {CLIENTS_PER_ROOM} teams: "
                f"{[v['name'] for v in room.clients.values()]}")

            for c_addr, c_info in room.clients.items():
                try:
                    c_info["conn"].sendall((json.dumps({
                        "type":    "room_assigned",
                        "room":    rid,
                        "team":    c_info["name"],
                        "budget":  TEAM_BUDGET,
                        "players": [
                            {"id": pid, "name": p["name"],
                             "role": p["role"], "base": p["base"]}
                            for pid, p in PLAYERS.items()
                        ],
                        "board":   room.build_board(),
                        "message": f"Assigned to Room {rid}. Auction starts in 2 seconds!",
                    }) + "\n").encode())
                except Exception:
                    pass

            threading.Timer(2.0, room.start_auction).start()
            return room

        else:
            return None


# ══════════════════════════════════════════════════════════════
#  CLIENT HANDLER
# ══════════════════════════════════════════════════════════════

def handle_client(conn, addr):
    global active_clients
    with stats_lock:
        active_clients += 1

    team_name = None
    room      = None
    log(f"Connected: {addr}")

    try:
        conn.sendall((json.dumps({"type": "ask_name"}) + "\n").encode())        #ASKS FOR TEAM NAME UPON CONNECTION

        buf = ""
        while True:
            chunk = conn.recv(2048).decode(errors="ignore")
            if not chunk:
                return              #CLIENT DISCONNECTED 
            buf += chunk
            if "\n" in buf:
                line, buf = buf.split("\n", 1)
                try:
                    msg = json.loads(line.strip())
                    if msg.get("type") == "register":
                        team_name = msg["name"].strip().upper()
                        break
                except Exception:
                    pass

        log(f"Registered: {team_name} from {addr}")

        conn.sendall((json.dumps({
            "type": "waiting",
            "msg":  "Waiting for other teams to join your room...",
        }) + "\n").encode())

        room = assign_to_room(addr, conn, team_name)

        wait_start = time.time()            #IF ROOM NOT READY WAIT
        while room is None:
            time.sleep(0.1)
            if time.time() - wait_start > 60:
                conn.sendall((json.dumps({
                    "type": "error",
                    "msg":  "Timeout waiting for room. Try again.",
                }) + "\n").encode())
                return
            with rooms_lock:
                for r in rooms.values():
                    with r.lock:
                        if addr in r.clients:
                            room = r
                            break

        while True:
            chunk = conn.recv(4096).decode(errors="ignore")     #CONTIOUSLY RECIVE MEDDAGES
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
                dispatch(conn, addr, team_name, room, msg)

    except (ConnectionResetError, BrokenPipeError, OSError):
        pass
    except Exception as e:
        log(f"Unexpected error for {team_name or addr}: {e}")
    finally:
        with stats_lock:
            active_clients -= 1
        if room:
            with room.lock:
                room.clients.pop(addr, None)
            log(f"Disconnected: {team_name} from Room {room.room_id}")
        else:
            with pending_lock:
                pending_clients[:] = [
                    c for c in pending_clients if c["addr"] != addr
                ]
            log(f"Disconnected (unassigned): {team_name or addr}")
        try:
            conn.close()
        except Exception:
            pass


def dispatch(conn, addr, team_name, room, msg):
    mtype = msg.get("type", "").upper()

    if mtype == "BID":
        if not room.started:
            try:
                conn.sendall((json.dumps({
                    "type": "error", "msg": "Auction not started yet."
                }) + "\n").encode())
            except Exception:
                pass
            return

        pid    = msg.get("player_id")
        amount = msg.get("amount")
        sent_at = msg.get("sent_at", time.time())

        try:
            pid    = int(pid)
            amount = int(amount)
        except (TypeError, ValueError):
            try:
                conn.sendall((json.dumps({
                    "type": "error", "msg": "Invalid BID format."
                }) + "\n").encode())
            except Exception:
                pass
            inc_stat(failed=1)
            return

        room.process_bid(addr, team_name, pid, amount, sent_at)

    elif mtype == "STATUS":         #SENDS CURRENT STATUS OF THE ROOM TO THE REQUESTING CLIENT
        with room.lock:
            info = room.clients.get(addr, {})
        try:
            conn.sendall((json.dumps({
                "type":   "status",
                "team":   team_name,
                "budget": info.get("budget", 0),
                "squad":  info.get("squad", []),
                "board":  room.build_board(),
                "room":   room.room_id,
            }) + "\n").encode())
        except Exception:
            pass


# ══════════════════════════════════════════════════════════════
#  STATS DISPLAY THREAD
# ══════════════════════════════════════════════════════════════

def stats_display():
    prev_bids = 0
    prev_time = time.time()

    while True:
        time.sleep(5)
        now     = time.time()
        elapsed = now - prev_time

        with stats_lock:
            tb        = total_bids
            rb        = rejected_bids
            fb        = failed_bids
            ac        = active_clients
            tl        = total_latency_ms
            processed = tb - prev_bids

        with rooms_lock:
            ar = len(rooms)

        throughput = processed / elapsed if elapsed > 0 else 0
        avg_lat    = (tl / tb) if tb > 0 else 0

        prev_bids = tb
        prev_time = now

        with log_lock:
            print()
            print("  +==========================================+")
            print("  |      MULTI IPL AUCTION -- LIVE STATS     |")
            print("  +==========================================+")
            print(f"  |  Active Clients  : {ac:<22}|")
            print(f"  |  Active Rooms    : {ar:<22}|")
            print(f"  |  Bids Accepted   : {tb:<22}|")
            print(f"  |  Bids Rejected * : {rb:<22}|")
            print(f"  |  Bids Failed  ** : {fb:<22}|")
            print(f"  |  Throughput      : {throughput:<18.1f}/s  |")
            print(f"  |  Avg Latency     : {avg_lat:<18.2f}ms  |")
            print("  +==========================================+")
            print("  | * Rejected = too low / already leading   |")
            print("  | ** Failed  = bad format / unknown player |")
            print("  +==========================================+")

            if rooms:
                print()
                with rooms_lock:
                    room_snap = list(rooms.items())
                for rid, room in room_snap[:5]:
                    with room.lock:
                        teams = [v["name"] for v in room.clients.values()]      #GET TEAM NAMES IN ROOM
                    bids_in_room = []
                    for pid, pdata in PLAYERS.items():
                        with room.player_locks[pid]:
                            ps = room.player_state[pid]
                        if ps["current_bidder"]:
                            # Truncate player name to avoid line wrap
                            short_name = pdata["name"].split()[0]  # "Virat" not "Virat Kohli"
                            bids_in_room.append(
                                f"{ps['current_bidder']}>{short_name}@{ps['current_bid']}L"
                            )
                    print(f"  Room {rid}: {', '.join(teams)}")
                    if bids_in_room:
                        # Print each bid on its own indented line to avoid wrapping
                        for b in bids_in_room:
                            print(f"    {b}")
                if len(room_snap) > 5:
                    print(f"  ... and {len(room_snap)-5} more rooms")
            print(flush=True)


# ══════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════

def main():
    print()
    print("  +==========================================+")
    print("  |     MULTI-ROOM IPL AUCTION -- SERVER     |")
    print("+==========================================+")
    print(f"  |  Host      : {HOST}:{PORT}              |")
    print(f"  |  Room size : {CLIENTS_PER_ROOM} clients per room           |")
    print(f"  |  Budget    : Rs.{TEAM_BUDGET} per team              |")
    print(f"  |  Hammer    : {HAMMER_SECONDS}s per player                |")
    print(f"  |  SSL       : {'Enabled' if USE_SSL else 'Disabled':<22}|")
    print("  +==========================================+")
    print()
    print("  NOTE: Run stress test separately with:")
    print("        python stress_test.py")
    print()

    raw_srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    raw_srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    raw_srv.bind((HOST, PORT))
    raw_srv.listen(500)

    if USE_SSL:
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ssl_ctx.load_cert_chain(certfile="cert.pem", keyfile="key.pem")
        srv = ssl_ctx.wrap_socket(raw_srv, server_side=True)
        log("SSL/TLS enabled")
    else:
        srv = raw_srv
        log("Running WITHOUT SSL (cert.pem not found)")

    # Start stats display thread
    stats_thread = threading.Thread(target=stats_display, daemon=True)
    stats_thread.start()

    log(f"Listening on {HOST}:{PORT} ...")

    try:
        while True:
            try:
                conn, addr = srv.accept()
                t = threading.Thread(
                    target=handle_client, args=(conn, addr), daemon=True
                )
                t.start()
            except ssl.SSLError as e:
                log(f"SSL error on accept: {e}")
            except Exception as e:
                log(f"Accept error: {e}")
    except KeyboardInterrupt:
        print("\n  [SERVER] Shutting down.")
        srv.close()
        sys.exit(0)


if __name__ == "__main__":
    main()