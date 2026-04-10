# 🏏 Multi-Room IPL Live Auction System

A real-time, multi-room IPL auction simulator built with Python TCP sockets, featuring automated bidding bots, SSL/TLS encryption, dynamic room scaling, and a stress-testing harness.

---

## 📁 Project Structure

```
.
├── server.py          # TCP auction server — handles rooms, bids, timers
├── client.py          # Automated bot client — connects and bids autonomously
├── stress_test.py     # Load tester — spawns N bots and measures performance
├── generate_ssl.py    # One-time script to generate self-signed SSL cert + key
├── cert.pem           # SSL certificate (auto-generated)
├── key.pem            # SSL private key  (auto-generated)
└── performance.log    # Output log written by stress_test.py
```

---

## ⚙️ How It Works

### Server (`server.py`)

The server listens on `0.0.0.0:5000` and manages the entire auction lifecycle:

1. **Client Registration** — Each connecting client sends a `register` message with a team name.
2. **Room Assignment** — Clients are queued in a pending list. Once `CLIENTS_PER_ROOM` (default: 3) clients are waiting, they are grouped into a new `Room` and their auction begins automatically after 2 seconds.
3. **Auction Logic** — All 4 players go on the block simultaneously. Each player has a 30-second hammer timer that resets on every new bid. When the timer expires with no new bid, the player is sold (or marked unsold if no bids were placed).
4. **Broadcast** — All auction events (bid accepted, sold, unsold, auction over) are broadcast in real time to all clients in the room via JSON over TCP.
5. **Stats Thread** — A background thread prints live stats every 5 seconds: active clients, active rooms, total bids, failed bids, throughput (bids/sec), and average latency.
6. **Auto-launch** — On startup the server automatically launches `stress_test.py` to self-populate with bots.

### Room Scaling

| Clients | Rooms Created |
|---------|--------------|
| 3       | 1            |
| 9       | 3            |
| 30      | 10           |
| 300     | 100          |

Rooms are ephemeral — they are removed from the global registry as soon as their auction completes.

---

### Client (`client.py`)

A fully automated bot that requires no manual input:

- Connects to `HOST:PORT`, optionally wrapping the socket in TLS.
- Registers with a team name (from `sys.argv[1]` or randomly chosen).
- Spawns two background threads:
  - **Receiver thread** — listens for JSON messages and dispatches to handlers.
  - **Bot thread** — every 1.5–4 seconds, picks a random available player and places a bid with a random increment (₹10–50L), subject to budget constraints.
- Tracks its own budget and squad as `sold` events arrive.
- Exits cleanly when `auction_over` is received.

### Bot Bidding Rules

| Rule | Detail |
|------|--------|
| Increment | Random ₹10–50L above current bid |
| Budget check | Will not bid if `bid_amount > remaining_budget` |
| Skip if leading | Will not re-bid on a player it is already winning |
| Delay between bids | Random 1.5–4.0 seconds |

---

### Stress Tester (`stress_test.py`)

Runs configurable load stages, each spawning N concurrent bot clients and measuring:

| Metric | Description |
|--------|-------------|
| Active Clients | Bots currently connected |
| Connections OK / FAIL | TCP handshake success/failure counts |
| Total Bids | Successful bid messages sent |
| Failed Bids | Bids rejected (over budget, already leading, etc.) |
| Throughput | Bids per second during the stage window |
| Avg Latency | Round-trip time from bid send to acknowledgment (ms) |

Results are printed to the console in a formatted table and appended to `performance.log`.

**Default stages** (others are commented out and can be enabled):

```python
STAGES = [
    {"label": "Stage 1 —  10 Clients", "clients": 10},
    # {"label": "Stage 2 —  30 Clients", "clients": 30},
    # {"label": "Stage 3 —  60 Clients", "clients": 60},
    # {"label": "Stage 4 — 120 Clients", "clients": 120},
    # {"label": "Stage 5 — 300 Clients", "clients": 300},
]
```

Bots are staggered (10 per 100ms) to avoid a thundering-herd connection spike. Each stage waits up to 90 seconds for its bots to finish before advancing.

---

### SSL Generator (`generate_ssl.py`)

Generates a self-signed RSA-2048 certificate valid for 365 days:

```
Country : IN
Org     : IPL
CN      : localhost
```

Both `server.py` and `client.py` auto-detect SSL by checking whether `cert.pem` exists at startup. The client disables hostname verification (`CERT_NONE`) since the cert is self-signed.

---

## 🚀 Quick Start

### 1. Install dependencies

```bash
pip install colorama cryptography
```

### 2. Generate SSL (optional but recommended)

```bash
python generate_ssl.py
# ✅ SSL files generated!
```

### 3. Start the server

```bash
python server.py
```

The server will start listening on port 5000 and auto-launch the stress tester.

### 4. Connect bot clients manually (optional)

```bash
python client.py MI      # named team
python client.py         # random team name
```

### 5. Run the stress tester standalone

```bash
python stress_test.py
# Results saved to performance.log
```

---

## 🌐 Network Configuration

| Setting | Value |
|---------|-------|
| Server bind | `0.0.0.0:5000` |
| Client target | `10.30.202.124:5000` (LAN) / `127.0.0.1:5000` (stress test) |
| Protocol | TCP + optional TLS 1.2/1.3 |
| Message format | Newline-delimited JSON (`\n`) |
| Recv buffer | 4096 bytes |

---

## 📨 Message Protocol

All messages are JSON objects terminated by `\n`. Key message types:

### Server → Client

| Type | Description |
|------|-------------|
| `ask_name` | Prompts client to register |
| `waiting` | Client is queued, waiting for room |
| `room_assigned` | Client added to a room; includes board state and player list |
| `auction_start` | Auction is live; includes board and hammer timer |
| `bid_accepted` | A bid was accepted; includes updated board |
| `sold` | Player sold; includes team, price, updated board |
| `unsold` | Player went unsold; includes updated board |
| `auction_over` | Auction complete; includes full results and team summaries |
| `error` | Bid rejected or other error with reason message |
| `status` | Response to a `STATUS` query |

### Client → Server

| Type | Description |
|------|-------------|
| `register` | `{"type": "register", "name": "MI"}` |
| `BID` | `{"type": "BID", "player_id": 1, "amount": 250, "sent_at": <timestamp>}` |
| `STATUS` | Request current board/budget state |

---

## 🏏 Auction Players

| ID | Name | Role | Base Price |
|----|------|------|------------|
| 1 | Virat Kohli | Batsman | ₹200L |
| 2 | MS Dhoni | WK-Batsman | ₹200L |
| 3 | Rohit Sharma | Batsman | ₹175L |
| 4 | Jasprit Bumrah | Bowler | ₹150L |

All 4 players are auctioned **simultaneously** within each room. Each team starts with a budget of **₹1000L**.

---

## 🔒 Thread Safety

The server makes heavy use of Python's `threading` module and uses dedicated locks for every shared resource:

| Lock / Resource | Purpose |
|-----------------|---------|
| `room.lock` | Protects the client registry within a room |
| `room.player_locks[pid]` | Per-player bid state (fine-grained) |
| `room.player_timers_lock` | Guards hammer timer cancellation/reset |
| `stats_lock` | Global bid/latency counters |
| `rooms_lock` | Global room registry |
| `pending_lock` | Pending client queue |
| `log_lock` | Console output serialization |

---

## 🧩 Key Design Decisions

- **Fine-grained per-player locks** prevent bid contention on one player from blocking bids on another.
- **`threading.Timer`** is used for the hammer countdown — each new bid cancels the old timer and starts a fresh 30-second one.
- **Newline-delimited JSON** makes the protocol simple to parse incrementally from a stream buffer without a separate framing layer.
- **Daemon threads** for bots and stats ensure clean process exit without explicit join.
- **Staggered bot launches** (10 per 100ms) in the stress tester avoid OS-level connection storms.

---

## 📊 Sample Performance Log

```
IPL Auction Stress Test — 2026-03-27 11:17:43
=============================================
[11:17:55] Stage 1 — 10 Clients
  Active Clients : 0
  Conn OK/FAIL   : 10 / 0
  Total Bids     : 87
  Failed Bids    : 3
  Throughput     : 1.4 bids/sec
  Avg Latency    : 0.31 ms
---------------------------------------------
```

---

## ⚠️ Known Limitations & Potential Improvements

| Area | Current Behavior | Possible Improvement |
|------|-----------------|----------------------|
| Player pool | Hardcoded 4 players | Load from JSON/DB |
| Room size | Fixed at 3 clients | Configurable via CLI arg |
| Budget tracking | Server-authoritative; client tracks locally too | Remove client-side tracking to avoid drift |
| Duplicate `if USE_SSL` | Redundant double-check in client/stress_test | Clean up to single branch |
| Persistence | No state saved on crash | Add Redis or SQLite backend |
| Authentication | None — any name accepted | Add token-based auth |
| Stress test stages | Most commented out | Use CLI flags to select stage profile |
