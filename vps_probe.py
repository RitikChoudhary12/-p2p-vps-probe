"""Read-only VPS/latency probe for the P2PONE accept path.

Measures (no secrets, no transactions, nothing is written):
  1. warm JSON-RPC latency to Base RPC endpoints
  2. lp.p2p.lol page latency
  3. WSS diamond-log arrival latency + timestamp age for public feeds
  4. runner location (ipinfo + cloudflare colo)

Usage:  python vps_probe.py [--duration 75]
Optional env: ALCHEMY_WSS=wss://base-mainnet.g.alchemy.com/v2/<key>
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import threading
import time
from collections import defaultdict

import requests
import websocket

ORIGIN = "https://lp.p2p.lol"
DIAMOND = "0x4cad6eC90e65baBec9335cAd728DDC610c316368"
CHAIN_HEX = "0x2105"  # 8453

RPC_ENDPOINTS = {
    "mainnet.base.org": "https://mainnet.base.org",
    "sequencer": "https://mainnet-sequencer.base.org",
    "publicnode": "https://base-rpc.publicnode.com",
    "drpc": "https://base.drpc.org",
}

WSS_ENDPOINTS = {
    "publicnode": "wss://base-rpc.publicnode.com",
    "drpc": "wss://base.drpc.org",
    "tenderly": "wss://base.gateway.tenderly.co",
}
if os.environ.get("ALCHEMY_WSS", "").strip():
    WSS_ENDPOINTS["alchemy"] = os.environ["ALCHEMY_WSS"].strip()


def pct(values: list[float], p: float) -> float:
    v = sorted(values)
    k = (len(v) - 1) * p
    f = int(k)
    c = min(f + 1, len(v) - 1)
    return v[f] + (v[c] - v[f]) * (k - f)


def section(title: str) -> None:
    print("\n=== %s ===" % title, flush=True)


def location() -> None:
    section("LOCATION")
    for url in ("https://ipinfo.io/json", "https://www.cloudflare.com/cdn-cgi/trace"):
        try:
            text = requests.get(url, timeout=8).text
            if "ipinfo" in url:
                data = json.loads(text)
                print("ipinfo: %s, %s, %s | %s" % (
                    data.get("city"), data.get("region"), data.get("country"), data.get("org")))
            else:
                kv = dict(line.split("=", 1) for line in text.splitlines() if "=" in line)
                print("cloudflare colo: %s (%s)" % (kv.get("colo"), kv.get("loc")))
        except Exception as exc:
            print("location check failed (%s): %s" % (url.split("/")[2], exc))


def rpc_probe(rounds: int = 15) -> None:
    section("HTTP RPC (warm keep-alive, eth_blockNumber) ms")
    print("%-18s %6s %8s %8s %8s %8s" % ("endpoint", "ok", "median", "p10", "p90", "max"))
    for name, url in RPC_ENDPOINTS.items():
        session = requests.Session()
        session.headers.update({"content-type": "application/json", "origin": ORIGIN,
                                "referer": ORIGIN + "/"})
        payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
        try:
            session.post(url, data=payload, timeout=10)
        except Exception as exc:
            print("%-18s warm failed: %s" % (name, str(exc)[:70]))
            continue
        samples, ok = [], 0
        for _ in range(rounds):
            started = time.perf_counter()
            try:
                resp = session.post(url, data=payload, timeout=10)
                elapsed = (time.perf_counter() - started) * 1000.0
                body = resp.json() if resp.status_code == 200 else {}
                if resp.status_code == 200 and body.get("result"):
                    ok += 1
                samples.append(elapsed)
            except Exception:
                pass
            time.sleep(0.15)
        if samples:
            print("%-18s %6d %8.0f %8.0f %8.0f %8.0f" % (
                name, ok, statistics.median(samples), pct(samples, .1), pct(samples, .9), max(samples)))
        session.close()


def site_probe(rounds: int = 5) -> None:
    section("SITE lp.p2p.lol (GET /) ms")
    session = requests.Session()
    session.headers.update({"origin": ORIGIN, "referer": ORIGIN + "/"})
    try:
        session.get(ORIGIN + "/", timeout=10)
    except Exception as exc:
        print("warm failed: %s" % str(exc)[:80])
        return
    samples = []
    for _ in range(rounds):
        started = time.perf_counter()
        try:
            r = session.get(ORIGIN + "/", timeout=10)
            if r.status_code == 200:
                samples.append((time.perf_counter() - started) * 1000.0)
        except Exception:
            pass
        time.sleep(0.2)
    if samples:
        print("GET /  ok=%d  median=%.0f ms  p10=%.0f  p90=%.0f" % (
            len(samples), statistics.median(samples), pct(samples, .1), pct(samples, .9)))


def wss_probe(duration: float) -> None:
    section("WSS diamond logs (duration %.0fs)" % duration)
    stop_at = time.monotonic() + duration
    records: dict[str, dict[str, tuple[float, int | None]]] = defaultdict(dict)
    status: dict[str, dict] = {}
    lock = threading.Lock()

    def feed_loop(name: str, url: str) -> None:
        info = status.setdefault(name, {"ok": False, "received": 0, "err": ""})
        ws = None
        try:
            ws = websocket.create_connection(url, timeout=8, origin=ORIGIN)
            ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []}))
            if json.loads(ws.recv()).get("result") != CHAIN_HEX:
                raise RuntimeError("wrong WebSocket chain")
            ws.send(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "eth_subscribe",
                                "params": ["logs", {"address": DIAMOND}]}))
            ack = json.loads(ws.recv())
            sub = ack.get("result")
            if not isinstance(sub, str):
                raise RuntimeError("subscribe rejected: %s" % str(ack.get("error"))[:80])
            info["ok"] = True
            ws.settimeout(1.0)
            while time.monotonic() < stop_at:
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    continue
                except Exception:
                    break
                try:
                    msg = json.loads(raw)
                except Exception:
                    continue
                params = msg.get("params") or {}
                if msg.get("method") != "eth_subscription" or params.get("subscription") != sub:
                    continue
                log = params.get("result") or {}
                key = "%s:%s" % (log.get("blockNumber"), log.get("logIndex"))
                ms_raw = log.get("blockTimestampMs")
                sec_raw = log.get("blockTimestamp")
                ts_ms = None
                try:
                    if ms_raw is not None:
                        ts_ms = int(ms_raw, 0) if isinstance(ms_raw, str) else int(ms_raw)
                    elif sec_raw is not None:
                        ts_ms = (int(sec_raw, 0) if isinstance(sec_raw, str) else int(sec_raw)) * 1000
                except Exception:
                    ts_ms = None
                arrived_wall_ms = time.time() * 1000.0
                with lock:
                    if key not in records[name]:
                        info["received"] += 1
                    records[name][key] = (arrived_wall_ms, int(ts_ms) if ts_ms is not None else None)
        except Exception as exc:
            info["err"] = "%s: %s" % (type(exc).__name__, str(exc)[:90])
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass

    threads = []
    for name, url in WSS_ENDPOINTS.items():
        t = threading.Thread(target=feed_loop, args=(name, url), daemon=True)
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=duration + 15)

    section("WSS feed status")
    for name in WSS_ENDPOINTS:
        i = status.get(name, {})
        print("%-12s connected=%-5s received=%3d  err=%s" % (
            name, i.get("ok", False), i.get("received", 0), i.get("err", "")))

    all_keys = set()
    for name in records:
        all_keys.update(records[name])
    print("\ndistinct diamond logs observed:", len(all_keys))
    if not all_keys:
        return

    section("WSS delay vs fastest feed per log (ms) + timestamp age (ms)")
    print("%-12s %8s %8s %8s %8s %8s %10s %6s" % (
        "feed", "seen", "missed", "med_dly", "p90_dly", "max_dly", "med_age", "fastest"))
    for name in WSS_ENDPOINTS:
        delays, ages, fastest = [], [], 0
        seen = 0
        for key in all_keys:
            if key not in records[name]:
                continue
            seen += 1
            arriving = {feed: records[feed][key][0] for feed in records if key in records[feed]}
            fastest_at = min(arriving.values())
            delays.append(records[name][key][0] - fastest_at)
            if abs(records[name][key][0] - fastest_at) < 1e-6:
                fastest += 1
            ts = records[name][key][1]
            if ts is not None:
                ages.append(records[name][key][0] - ts)
        if seen:
            print("%-12s %8d %8d %8.0f %8.0f %8.0f %10s %6d" % (
                name, seen, len(all_keys) - seen,
                statistics.median(delays), pct(delays, .9), max(delays),
                "%.0f" % statistics.median(ages) if ages else "-", fastest))
        else:
            print("%-12s %8d %8d" % (name, 0, len(all_keys)))


def verdict() -> None:
    section("VERDICT")
    print("Targets for a US-East VPS:  base RPC median < 60 ms, WSS log age median < 550 ms, lp.p2p.lol < 100 ms")
    print("India baseline (2026-12-17): base RPC ~250 ms, WSS age ~660-750 ms, lp.p2p.lol ~725 ms")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=75.0)
    args = parser.parse_args()
    print("probe start", time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()), flush=True)
    location()
    rpc_probe()
    site_probe()
    wss_probe(args.duration)
    verdict()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
