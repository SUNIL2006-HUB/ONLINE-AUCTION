"""
=============================================================
  IPL AUCTION -- STRESS TEST  (standalone, run separately)
=============================================================
  Run:  python stress_test.py
  Log:  performance.log

  Load stages:  10 -> 30 -> 60 -> 120 -> 300 clients

  Capacity verdict:
    The test automatically detects when the server starts
    degrading by watching for:
      - Throughput drops > 20% from peak
      - Avg latency climbs above WARNING_LATENCY_MS
      - Failed-bid rate rises above FAIL_RATE_THRESHOLD
=============================================================
"""

import socket
import threading
import json
import time
import random
import sys
import os
from datetime import datetime

USE_SSL = os.path.exists("cert.pem")
HOST    = "127.0.0.1"
PORT    = 5000

# ── Degradation thresholds ────────────────────────────────
WARNING_LATENCY_MS  = 50.0   # flag if avg latency exceeds this
FAIL_RATE_THRESHOLD = 0.05   # flag if >5% of bids fail
THROUGHPUT_DROP_PCT = 0.20   # flag if throughput drops >20% from peak

# ══════════════════════════════════════════════════════════════
#  THREAD-SAFE COUNTERS
# ══════════════════════════════════════════════════════════════

lock             = threading.Lock()
total_bids       = 0
failed_bids      = 0
active_clients   = 0
total_latency_ms = 0.0
connections_ok   = 0
connections_fail = 0

def inc(bids=0, failed=0, lat=0.0, conn_ok=0, conn_fail=0):
    global total_bids, failed_bids, total_latency_ms
    global active_clients, connections_ok, connections_fail
    with lock:
        total_bids       += bids
        failed_bids      += failed
        total_latency_ms += lat
        connections_ok   += conn_ok
        connections_fail += conn_fail

def snapshot():
    with lock:
        return {
            "total_bids":    total_bids,
            "failed_bids":   failed_bids,
            "active_clients": active_clients,
            "latency_ms":    total_latency_ms,
            "conn_ok":       connections_ok,
            "conn_fail":     connections_fail,
        }


# ══════════════════════════════════════════════════════════════
#  BOT CLIENT (runs in thread)
# ══════════════════════════════════════════════════════════════

def bot_client(team_name, bid_count_target=20):
    global active_clients

    import ssl as ssl_module

    try:
        raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        raw_sock.settimeout(10)
        raw_sock.connect((HOST, PORT))

        if USE_SSL:
            ssl_ctx = ssl_module.SSLContext(ssl_module.PROTOCOL_TLS_CLIENT)
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode    = ssl_module.CERT_NONE
            sock = ssl_ctx.wrap_socket(raw_sock, server_hostname=HOST)
        else:
            sock = raw_sock

        inc(conn_ok=1)
    except Exception as e:
        inc(conn_fail=1)
        return

    with lock:
        active_clients += 1

    try:
        # Read ask_name prompt
        buf = b""
        while b"\n" not in buf:
            try:
                chunk = sock.recv(1024)
                if not chunk:
                    return
                buf += chunk
            except Exception:
                return

        # Register
        sock.sendall((json.dumps({
            "type":    "register",
            "name":    team_name,
            "sent_at": time.time()
        }) + "\n").encode())

        recv_buf     = ""
        board        = []
        auction_live = False
        bids_placed  = 0
        budget       = 1000
        running      = True

        sock.settimeout(2.0)

        while running and bids_placed < bid_count_target:
            try:
                chunk = sock.recv(4096).decode(errors="ignore")
                if not chunk:
                    break
                recv_buf += chunk
            except socket.timeout:
                pass   # timeout is fine — try to bid below
            except Exception:
                break

            while "\n" in recv_buf:
                line, recv_buf = recv_buf.split("\n", 1)
                line = line.strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except Exception:
                    continue

                mtype = msg.get("type", "")

                if mtype in ("auction_start", "room_assigned"):
                    auction_live = True
                    board = msg.get("board", [])

                elif mtype == "bid_accepted":
                    board = msg.get("board", [])
                    if msg.get("team") == team_name:
                        bids_placed += 1

                elif mtype == "bid_rejected":
                    # Normal race condition (too low / already leading / already sold)
                    # Update board if provided so next bid is more accurate
                    if msg.get("board"):
                        board = msg["board"]

                elif mtype in ("sold", "unsold"):
                    board = msg.get("board", [])
                    if mtype == "sold" and msg.get("team") == team_name:
                        budget -= msg.get("price", 0)

                elif mtype == "auction_over":
                    running = False
                    break

                elif mtype == "error":
                    # Surface server-side errors in debug mode
                    pass  # counted via failed_bids on server side

            # Place a bid if auction is live
            if auction_live and board:
                available = [
                    r for r in board
                    if not r.get("sold") and not r.get("unsold")
                    and r.get("bidder") != team_name
                ]
                if available:
                    player  = random.choice(available)
                    pid     = player["id"]
                    current = player["bid"]
                    amount  = current + random.randint(5, 30)

                    if amount <= budget:
                        sent_at = time.time()
                        try:
                            sock.sendall((json.dumps({
                                "type":      "BID",
                                "player_id": pid,
                                "amount":    amount,
                                "sent_at":   sent_at,
                            }) + "\n").encode())
                            lat = (time.time() - sent_at) * 1000
                            inc(bids=1, lat=lat)
                        except Exception:
                            inc(failed=1)
                            break
                    else:
                        inc(failed=1)

                time.sleep(random.uniform(0.5, 2.0))

    except Exception:
        pass
    finally:
        with lock:
            active_clients -= 1
        try:
            sock.close()
        except Exception:
            pass


# ══════════════════════════════════════════════════════════════
#  STATS DISPLAY + LOGGING
# ══════════════════════════════════════════════════════════════

def print_stats(stage_label, elapsed, prev_bids, current_bids, peak_throughput):
    s          = snapshot()
    processed  = current_bids - prev_bids
    throughput = processed / elapsed if elapsed > 0 else 0
    avg_lat    = (s["latency_ms"] / s["total_bids"]) if s["total_bids"] > 0 else 0
    fail_rate  = (s["failed_bids"] / s["total_bids"]) if s["total_bids"] > 0 else 0

    # ── Degradation checks ────────────────────────────────
    warnings = []
    if avg_lat > WARNING_LATENCY_MS:
        warnings.append(
            f"  [!] HIGH LATENCY: {avg_lat:.1f}ms (threshold: {WARNING_LATENCY_MS}ms)"
        )
    if fail_rate > FAIL_RATE_THRESHOLD:
        warnings.append(
            f"  [!] HIGH FAIL RATE: {fail_rate*100:.1f}% (threshold: {FAIL_RATE_THRESHOLD*100:.0f}%)"
        )
    if peak_throughput > 0 and throughput < peak_throughput * (1 - THROUGHPUT_DROP_PCT):
        warnings.append(
            f"  [!] THROUGHPUT DROP: {throughput:.1f}/s vs peak {peak_throughput:.1f}/s"
        )

    status = "DEGRADED" if warnings else "OK"

    line = (
        f"\n  +==========================================+\n"
        f"  |  STRESS TEST -- {stage_label:<25}|\n"
        f"  +==========================================+\n"
        f"  |  Status          : {status:<22}|\n"
        f"  |  Active Clients  : {s['active_clients']:<22}|\n"
        f"  |  Connections OK  : {s['conn_ok']:<22}|\n"
        f"  |  Connections FAIL: {s['conn_fail']:<22}|\n"
        f"  |  Total Bids      : {s['total_bids']:<22}|\n"
        f"  |  Failed Bids     : {s['failed_bids']:<22}|\n"
        f"  |  Fail Rate       : {fail_rate*100:<18.1f}%  |\n"
        f"  |  Throughput      : {throughput:<18.1f}/s  |\n"
        f"  |  Avg Latency     : {avg_lat:<18.2f}ms  |\n"
        f"  +==========================================+\n"
    )
    print(line)

    for w in warnings:
        print(w)
    if warnings:
        print()

    # Log to file (plain ASCII, no Unicode)
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open("performance.log", "a", encoding="utf-8") as f:
        f.write(f"[{ts}] {stage_label}\n")
        f.write(f"  Status         : {status}\n")
        f.write(f"  Active Clients : {s['active_clients']}\n")
        f.write(f"  Conn OK/FAIL   : {s['conn_ok']} / {s['conn_fail']}\n")
        f.write(f"  Total Bids     : {s['total_bids']}\n")
        f.write(f"  Failed Bids    : {s['failed_bids']}\n")
        f.write(f"  Fail Rate      : {fail_rate*100:.1f}%\n")
        f.write(f"  Throughput     : {throughput:.1f} bids/sec\n")
        f.write(f"  Avg Latency    : {avg_lat:.2f} ms\n")
        if warnings:
            f.write("  WARNINGS:\n")
            for w in warnings:
                f.write(f"  {w.strip()}\n")
        f.write("-" * 45 + "\n")

    return s["total_bids"], max(peak_throughput, throughput), bool(warnings)


# ══════════════════════════════════════════════════════════════
#  LOAD STAGES
# ══════════════════════════════════════════════════════════════

STAGES = [
    {"label": "Stage 1 --  10 Clients", "clients": 10},
    {"label": "Stage 2 --  30 Clients", "clients": 30},
    {"label": "Stage 3 --  60 Clients", "clients": 60},
    {"label": "Stage 4 -- 120 Clients", "clients": 120},
    {"label": "Stage 5 -- 300 Clients", "clients": 300},
]

TEAM_POOL = [
    "MI", "CSK", "RCB", "KKR", "SRH",
    "DC", "PBKS", "RR", "GT", "LSG",
]


def run_stage(stage, peak_throughput):
    n       = stage["clients"]
    label   = stage["label"]
    threads = []

    print(f"\n  >> Launching {n} clients for {label}...")

    for i in range(n):
        tname = f"{random.choice(TEAM_POOL)}{i:03d}"
        t = threading.Thread(
            target=bot_client,
            args=(tname,),
            daemon=True
        )
        threads.append(t)

    batch_start = time.time()
    prev_bids   = snapshot()["total_bids"]

    for i, t in enumerate(threads):
        t.start()
        if i % 10 == 9:
            time.sleep(0.1)   # small pause every 10 clients

    wait_start = time.time()
    while any(t.is_alive() for t in threads):
        if time.time() - wait_start > 90:
            print(f"  [!] Stage timeout -- moving on.")
            break
        time.sleep(1)

    elapsed      = time.time() - batch_start
    current_bids = snapshot()["total_bids"]
    new_total_bids, new_peak, degraded = print_stats(
        label, elapsed, prev_bids, current_bids, peak_throughput
    )

    print(f"  Pausing 3s before next stage...")
    time.sleep(3)

    return new_peak, degraded


# ══════════════════════════════════════════════════════════════
#  CAPACITY VERDICT
# ══════════════════════════════════════════════════════════════

def write_verdict(stage_results):
    """
    Determine at which client count the server first degraded.
    """
    last_healthy_clients = None
    first_degraded_stage = None

    for label, clients, degraded in stage_results:
        if not degraded:
            last_healthy_clients = clients
        elif first_degraded_stage is None:
            first_degraded_stage = (label, clients)

    lines = []
    lines.append("\nCAPACITY VERDICT")
    lines.append("=" * 45)

    if first_degraded_stage is None:
        lines.append(
            f"  Server handled ALL {stage_results[-1][1]} clients cleanly."
        )
        lines.append(
            f"  No degradation detected at any load stage."
        )
        lines.append(
            f"  Estimated capacity: > {stage_results[-1][1]} concurrent clients."
        )
    else:
        dlabel, dclients = first_degraded_stage
        lines.append(
            f"  First degradation detected at: {dlabel}"
        )
        if last_healthy_clients:
            lines.append(
                f"  Last fully healthy stage     : {last_healthy_clients} clients"
            )
            lines.append(
                f"  Recommended max capacity     : ~{last_healthy_clients} concurrent clients"
            )
        else:
            lines.append(
                f"  Server showed issues from the very first stage."
            )
        lines.append(
            f"  Degradation criteria used:"
        )
        lines.append(
            f"    Latency  > {WARNING_LATENCY_MS}ms"
        )
        lines.append(
            f"    Fail rate> {FAIL_RATE_THRESHOLD*100:.0f}%"
        )
        lines.append(
            f"    Throughput drop > {THROUGHPUT_DROP_PCT*100:.0f}% from peak"
        )

    lines.append("=" * 45)

    for l in lines:
        print(l)

    with open("performance.log", "a", encoding="utf-8") as f:
        f.write("\n")
        for l in lines:
            f.write(l + "\n")


# ══════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════

def main():
    print()
    print("  +==========================================+")
    print("  |       IPL AUCTION -- STRESS TEST         |")
    print("  +==========================================+")
    print(f"  |  Target : {HOST}:{PORT}                 |")
    print(f"  |  SSL    : {'Yes' if USE_SSL else 'No':<22}|")
    print(f"  |  Stages : {len(STAGES):<22}|")
    print(f"  |  Log    : performance.log               |")
    print("  +==========================================+")
    print()
    print("  Degradation thresholds:")
    print(f"    Latency      > {WARNING_LATENCY_MS}ms")
    print(f"    Fail rate    > {FAIL_RATE_THRESHOLD*100:.0f}%")
    print(f"    Throughput   drops > {THROUGHPUT_DROP_PCT*100:.0f}% from peak")
    print()

    # Clear old log
    with open("performance.log", "w", encoding="utf-8") as f:
        f.write(f"IPL Auction Stress Test - {datetime.now()}\n")
        f.write("=" * 45 + "\n\n")
        f.write(f"Degradation thresholds:\n")
        f.write(f"  Latency     > {WARNING_LATENCY_MS}ms\n")
        f.write(f"  Fail rate   > {FAIL_RATE_THRESHOLD*100:.0f}%\n")
        f.write(f"  Throughput drop > {THROUGHPUT_DROP_PCT*100:.0f}% from peak\n\n")

    # Verify server is reachable
    try:
        test = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        test.settimeout(3)
        test.connect((HOST, PORT))
        test.close()
        print(f"  [OK] Server reachable at {HOST}:{PORT}")
    except Exception:
        print(f"  [ERROR] Cannot reach server at {HOST}:{PORT}. Start server.py first!")
        sys.exit(1)

    print()

    peak_throughput = 0.0
    stage_results   = []   # list of (label, clients, degraded)

    for stage in STAGES:
        peak_throughput, degraded = run_stage(stage, peak_throughput)
        stage_results.append((stage["label"], stage["clients"], degraded))

    # Final summary
    s       = snapshot()
    avg_lat = (s["latency_ms"] / s["total_bids"]) if s["total_bids"] > 0 else 0

    print("\n  +==========================================+")
    print("  |         STRESS TEST COMPLETE             |")
    print("  +==========================================+")
    print(f"  |  Total Connections   : {s['conn_ok'] + s['conn_fail']:<18}|")
    print(f"  |  Successful Conns    : {s['conn_ok']:<18}|")
    print(f"  |  Failed Conns        : {s['conn_fail']:<18}|")
    print(f"  |  Total Bids Placed   : {s['total_bids']:<18}|")
    print(f"  |  Failed Bids         : {s['failed_bids']:<18}|")
    print(f"  |  Peak Throughput     : {peak_throughput:<14.1f}/s  |")
    print(f"  |  Overall Avg Latency : {avg_lat:<14.2f}ms  |")
    print("  +==========================================+")
    print("\n  Full results saved to: performance.log\n")

    with open("performance.log", "a", encoding="utf-8") as f:
        f.write("\nFINAL SUMMARY\n")
        f.write(f"  Total Connections : {s['conn_ok'] + s['conn_fail']}\n")
        f.write(f"  Successful        : {s['conn_ok']}\n")
        f.write(f"  Failed            : {s['conn_fail']}\n")
        f.write(f"  Total Bids        : {s['total_bids']}\n")
        f.write(f"  Failed Bids       : {s['failed_bids']}\n")
        f.write(f"  Peak Throughput   : {peak_throughput:.1f} bids/sec\n")
        f.write(f"  Avg Latency       : {avg_lat:.2f} ms\n")

    # Print and log capacity verdict
    write_verdict(stage_results)


if __name__ == "__main__":
    main()