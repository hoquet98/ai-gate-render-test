"""
Standalone Tastytrade DXLink feed test — for diagnosing the silent-stall
we're seeing in prod (Railway). This is the same code path that runs
locally clean for 6+ min but stalls at ~3 min on Railway.

Run this on Render (or any non-Railway cloud) for 30+ min. If it stalls
at the same ~3 min mark, the bug is cloud-in-general (or Tastytrade
classifying cloud IPs). If it runs clean, Railway itself is the problem.

Env vars required:
  TASTYTRADE_CLIENT_SECRET
  TASTYTRADE_REFRESH_TOKEN

Optional:
  TEST_RUN_SECONDS (default: 1800 = 30 min)
"""

import asyncio
import logging
import os
import sys
import threading
import time
from datetime import datetime, timezone

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
)
logging.getLogger("tastytrade").setLevel(logging.WARNING)
logging.getLogger("httpx2").setLevel(logging.WARNING)
logging.getLogger("httpcore2").setLevel(logging.WARNING)

log = logging.getLogger("tt-test")

RUN_SECONDS = int(os.environ.get("TEST_RUN_SECONDS", "1800"))
REPORT_EVERY_SEC = 15
ROOTS = ["GC", "CL", "ES", "MES", "SI", "RTY", "NQ"]
FEED_DEAD_THRESHOLD_SEC = 120

# Shared state (main thread reads, streamer thread writes)
_counts: dict[str, int] = {}
_last_ts: dict[str, float] = {}
_started_at: float | None = None
_stop = threading.Event()


async def _resolve_front(session, code: str):
    """Pick the active_month contract per Tastytrade's own flag."""
    from tastytrade.instruments import Future
    futs = await Future.get(session, product_codes=[code])
    active = [
        f for f in futs
        if getattr(f, "active_month", False)
        and not getattr(f, "is_closing_only", False)
    ]
    if not active:
        futs_sorted = sorted(
            (f for f in futs if f.expires_at is not None and not getattr(f, "is_closing_only", False)),
            key=lambda f: f.expires_at,
        )
        if not futs_sorted:
            raise RuntimeError(f"no non-closing-only contract for {code}")
        return futs_sorted[0]
    return active[0]


async def _run_streamer():
    from tastytrade import Session, DXLinkStreamer
    from tastytrade.dxfeed import Quote, Trade

    secret = os.environ["TASTYTRADE_CLIENT_SECRET"]
    refresh = os.environ["TASTYTRADE_REFRESH_TOKEN"]

    session = Session(provider_secret=secret, refresh_token=refresh)
    await session.refresh(force=True)
    log.info("session authenticated")

    resolved = {}
    for r in ROOTS:
        c = await _resolve_front(session, r)
        resolved[r] = c.streamer_symbol
        log.info(f"{r}: front={c.symbol} streamer={c.streamer_symbol} expires={c.expires_at.date()}")

    symbols = list(resolved.values())
    for s in symbols:
        _counts[s] = 0
        _last_ts[s] = None

    async with DXLinkStreamer(session) as streamer:
        log.info(f"streamer opened; wss_url={streamer._wss_url}")
        await streamer.subscribe(Quote, symbols)
        await streamer.subscribe(Trade, symbols)
        log.info(f"subscribed Quote+Trade to {len(symbols)} instruments")

        async for trade in streamer.listen(Trade):
            # drain pending quotes to update bid/ask
            while True:
                q = streamer.get_event_nowait(Quote)
                if q is None:
                    break
                _last_ts[q.event_symbol] = time.monotonic()

            sym = trade.event_symbol
            _counts[sym] = _counts.get(sym, 0) + 1
            _last_ts[sym] = time.monotonic()

            if _stop.is_set():
                log.info("stop signal received; breaking listen loop")
                break


def _thread_target():
    """Same threading model as prod (asyncio.new_event_loop in a thread)."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(_run_streamer())
    except Exception as e:
        log.error(f"streamer thread CRASHED: {type(e).__name__}: {e}", exc_info=True)
    finally:
        loop.close()
        log.info("streamer thread exited")


def _report_loop():
    while not _stop.is_set():
        time.sleep(REPORT_EVERY_SEC)
        now = time.monotonic()
        elapsed = now - _started_at
        # Compute dead symbols (age > 120s)
        dead = []
        total = 0
        pieces = []
        for sym, c in sorted(_counts.items()):
            last = _last_ts.get(sym)
            total += c
            if last is None:
                age = "never"
                pieces.append(f"{sym}:0(never)")
            else:
                age_sec = now - last
                pieces.append(f"{sym}:{c}({age_sec:.0f}s)")
                if age_sec > FEED_DEAD_THRESHOLD_SEC:
                    dead.append(f"{sym} ({age_sec:.0f}s)")
        alarm = f"  !!!DEAD!!! {', '.join(dead)}" if dead else ""
        log.info(f"[+{elapsed:5.0f}s] tot={total} {' '.join(pieces)}{alarm}")

        if elapsed >= RUN_SECONDS:
            log.info(f"time budget elapsed ({RUN_SECONDS}s); stopping")
            _stop.set()
            break


def main():
    global _started_at
    _started_at = time.monotonic()
    log.info(f"starting TT feed test: {len(ROOTS)} roots, {RUN_SECONDS}s run")
    log.info(f"host={os.environ.get('RENDER_INSTANCE_ID', os.environ.get('HOSTNAME', 'local'))}")
    log.info(f"external_hostname={os.environ.get('RENDER_EXTERNAL_HOSTNAME', 'n/a')}")

    t = threading.Thread(target=_thread_target, name="tt-feed", daemon=True)
    t.start()

    try:
        _report_loop()
    except KeyboardInterrupt:
        log.info("interrupted; stopping")
        _stop.set()

    log.info("waiting up to 10s for streamer thread to exit...")
    t.join(timeout=10)

    now = time.monotonic()
    elapsed = now - _started_at
    log.info(f"=== FINAL after {elapsed:.0f}s ===")
    total = 0
    for sym, c in sorted(_counts.items()):
        total += c
        last = _last_ts.get(sym)
        age = "never" if last is None else f"{now - last:.0f}s ago"
        log.info(f"  {sym}: {c} ticks, last {age}")
    log.info(f"  TOTAL: {total} ticks in {elapsed:.0f}s = {total/max(1,elapsed):.1f}/sec")


if __name__ == "__main__":
    main()
