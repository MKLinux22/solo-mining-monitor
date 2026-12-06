#!/usr/bin/env python3
"""
solo_mining_monitor.py - hashrate & worker watchdog for a ckpool-based solo pool
(e.g. Bassin on Umbrel).

Bassin (https://github.com/duckaxe/bassin) does not offer a REST API in the
style of Public Pool. Instead it serves ckpool's raw status files through a
simple web server:

  GET /pool/pool.status
      -> NOT a single JSON object! Three lines, each its own JSON document:
         line 1: {"runtime":.., "lastupdate":.., "Users":.., "Workers":..,
                  "Idle":.., "Disconnected":..}
         line 2: {"hashrate1m":"2.43T", "hashrate5m":"1.84T", ...}  (strings!)
         line 3: {"diff":.., "accepted":.., "rejected":.., "bestshare":..,
                  "SPS1m":.., ...}
         -> the three lines are merged into one dict.

  GET /users/<btc-address>
      -> one JSON object: hashrate1m/5m/1hr/1d/7d (strings with unit,
         e.g. "838G", "1.72T"), lastshare (Unix timestamp), shares,
         bestshare, bestever, authorised, workers (count),
         worker: [ { workername: "<address>.<name>", hashrate1m/5m/..,
                     lastshare, shares, bestshare, bestever }, ... ]

History is stored in SQLite; Telegram alerts are sent when:
  - a worker goes offline (lastshare too old OR it disappeared from the
    worker array)
  - the hashrate of ONE worker drops relative to its own baseline (median of
    its recent history, per worker, because different miners have different
    nominal hashrates). The baseline is frozen while the alert is active, so a
    long outage does not turn into a false "back to normal".
  - pool.status is no longer updated (lastupdate too old -> ckpool itself may
    have crashed even though the web server still answers)
  - the pool web server is unreachable (after retries)

All settings come from environment variables (see .env.example).
"""

import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

POOL_API_BASE = os.environ.get("POOL_API_BASE", "").rstrip("/")
BTC_ADDRESS = os.environ.get("BTC_ADDRESS", "")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

WORKER_HASHRATE_FIELD = os.environ.get("WORKER_HASHRATE_FIELD", "hashrate5m")
WORKER_DROP_PCT = float(os.environ.get("WORKER_DROP_PCT", "30"))
# Baseline = median of the last N samples (72 x 5 min = 6 h). Replaces the old
# 1-hour rolling average (WORKER_AVG_WINDOW), which followed a longer outage down
# and then reported "back to normal" while the worker was still at a few percent.
WORKER_BASELINE_WINDOW = int(os.environ.get("WORKER_BASELINE_WINDOW", "72"))
MIN_AVG_SAMPLES = int(os.environ.get("MIN_AVG_SAMPLES", "3"))
OFFLINE_STALE_SECONDS = int(os.environ.get("OFFLINE_STALE_SECONDS", "600"))
OFFLINE_GRACE_CYCLES = int(os.environ.get("OFFLINE_GRACE_CYCLES", "2"))
KNOWN_WORKER_LOOKBACK_HOURS = int(os.environ.get("KNOWN_WORKER_LOOKBACK_HOURS", "24"))
POOL_STALE_SECONDS = int(os.environ.get("POOL_STALE_SECONDS", "900"))

POLL_INTERVAL_SEC = int(os.environ.get("POLL_INTERVAL_SEC", "300"))
DB_PATH = os.environ.get("DB_PATH", str(Path(__file__).resolve().parent / "solo_mining_monitor.db"))
DISABLE_TELEGRAM = os.environ.get("DISABLE_TELEGRAM", "0") == "1"
# Optional: URL that is requested (GET) after every successful cycle in loop
# mode, e.g. an Uptime Kuma push monitor or healthchecks.io ping URL.
HEARTBEAT_URL = os.environ.get("HEARTBEAT_URL", "")

HTTP_TIMEOUT = 10
MAX_RETRIES = 4
BASE_BACKOFF = 2  # seconds, exponential: 2, 4, 8, 16

_HASHRATE_RE = re.compile(r"^([\d.]+)\s*([KMGTPE]?)$", re.IGNORECASE)
_HASHRATE_UNITS = {"": 1, "K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "P": 1e15, "E": 1e18}


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{ts}] {msg}", flush=True)


def safe_float(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def parse_ckpool_hashrate(value) -> float:
    """ckpool reports hashrates as strings with a unit, e.g. '1.72T', '838G',
    '217M', sometimes without unit ('0'). Converts to H/s (float)."""
    if value is None:
        return 0.0
    s = str(value).strip()
    m = _HASHRATE_RE.match(s)
    if not m:
        return safe_float(s)
    num, unit = m.groups()
    return safe_float(num) * _HASHRATE_UNITS.get(unit.upper(), 1)


def human_hashrate(hs: float) -> str:
    """H/s -> human readable unit (consistent display for logs/Telegram)."""
    units = ["H/s", "KH/s", "MH/s", "GH/s", "TH/s", "PH/s", "EH/s"]
    idx = 0
    rate = float(hs)
    while rate >= 1000 and idx < len(units) - 1:
        rate /= 1000
        idx += 1
    return f"{rate:.2f} {units[idx]}"


# ---------------------------------------------------------------------------
# HTTP helper with exponential backoff
# ---------------------------------------------------------------------------

def fetch_text(url: str) -> str:
    last_err = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "solo-mining-monitor/1.0"})
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
                return resp.read().decode("utf-8")
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError) as e:
            last_err = e
            if attempt < MAX_RETRIES:
                sleep_for = BASE_BACKOFF * (2 ** (attempt - 1))
                log(f"WARN: fetching {url} failed (attempt {attempt}/{MAX_RETRIES}): {e}. Retry in {sleep_for}s")
                time.sleep(sleep_for)
    raise RuntimeError(f"fetching {url} failed after {MAX_RETRIES} attempts: {last_err}")


def parse_pool_status(text: str) -> dict:
    """/pool/pool.status consists of 3 separate JSON lines that have to be
    merged (the whole text is not valid JSON)."""
    lines = [l for l in text.strip().splitlines() if l.strip()]
    if len(lines) < 3:
        raise RuntimeError(f"pool.status has only {len(lines)} line(s), expected >= 3")
    merged = {}
    for line in lines:
        merged.update(json.loads(line))
    return merged


def fetch_pool_status(base_url: str) -> dict:
    return parse_pool_status(fetch_text(f"{base_url}/pool/pool.status?{int(time.time() * 1000)}"))


def fetch_user_status(base_url: str, btc_address: str) -> dict:
    text = fetch_text(f"{base_url}/users/{btc_address}?{int(time.time() * 1000)}")
    return json.loads(text)


# ---------------------------------------------------------------------------
# SQLite
# ---------------------------------------------------------------------------

def init_db(db_path: str) -> sqlite3.Connection:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)

    expected_pool_cols = ["ts", "hashrate_1m", "hashrate_5m", "hashrate_1hr",
                          "users", "workers", "accepted", "rejected", "lastupdate"]
    _migrate_table_if_schema_changed(conn, "pool_stats", expected_pool_cols)

    expected_worker_cols = ["ts", "worker_name", "hashrate_hs", "bestever", "lastshare"]
    _migrate_table_if_schema_changed(conn, "worker_stats", expected_worker_cols)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS pool_stats (
            ts TEXT PRIMARY KEY,
            hashrate_1m REAL,
            hashrate_5m REAL,
            hashrate_1hr REAL,
            users INTEGER,
            workers INTEGER,
            accepted INTEGER,
            rejected INTEGER,
            lastupdate INTEGER
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS worker_stats (
            ts TEXT,
            worker_name TEXT,
            hashrate_hs REAL,
            bestever REAL,
            lastshare INTEGER
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS monitor_state (
            key TEXT PRIMARY KEY,
            value TEXT
        )
    """)
    conn.commit()
    return conn


def _migrate_table_if_schema_changed(conn: sqlite3.Connection, table: str, expected_cols: list) -> None:
    """If a table with an old/different schema exists (e.g. after switching
    pools), it is renamed to `<table>_legacy_<timestamp>` instead of crashing."""
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    if not rows:
        return
    existing_cols = [r[1] for r in rows]
    if existing_cols != expected_cols:
        backup_name = f"{table}_legacy_{int(time.time())}"
        log(f"WARN: schema of '{table}' changed "
            f"(before: {existing_cols}, now: {expected_cols}). "
            f"Keeping the old table as '{backup_name}' and creating a new one.")
        conn.execute(f"ALTER TABLE {table} RENAME TO {backup_name}")
        conn.commit()


def get_state(conn: sqlite3.Connection, key: str, default: str = "0") -> str:
    row = conn.execute("SELECT value FROM monitor_state WHERE key = ?", (key,)).fetchone()
    return row[0] if row else default


def set_state(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO monitor_state (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )
    conn.commit()


def get_worker_baseline(conn: sqlite3.Connection, worker_name: str, window: int) -> tuple:
    """Median of the last `window` samples - robust against single outliers and
    against an outage as long as it covers less than half of the window.
    Returns (median, sample count)."""
    rows = conn.execute(
        "SELECT hashrate_hs FROM worker_stats WHERE worker_name = ? "
        "ORDER BY ts DESC LIMIT ?",
        (worker_name, window),
    ).fetchall()
    if not rows:
        return 0.0, 0
    values = sorted(r[0] for r in rows)
    n = len(values)
    mid = n // 2
    median = values[mid] if n % 2 else (values[mid - 1] + values[mid]) / 2
    return median, n


def get_known_workers(conn: sqlite3.Connection, lookback_hours: int) -> set:
    rows = conn.execute(
        "SELECT DISTINCT worker_name FROM worker_stats "
        "WHERE ts >= datetime('now', ?)",
        (f"-{lookback_hours} hours",),
    ).fetchall()
    return {r[0] for r in rows}


def handle_offline_transition(conn: sqlite3.Connection, name: str, is_offline_now: bool, detail: str) -> bool:
    """Central per-worker state machine for offline alerts. Alerts only after
    OFFLINE_GRACE_CYCLES consecutive cycles and sends a recovery message once
    the worker is back. Returns whether the worker is currently 'officially
    offline' (alert already sent)."""
    offline_key = f"offline:{name}"
    cycles_key = f"offline_cycles:{name}"

    if is_offline_now:
        cycles = int(get_state(conn, cycles_key, "0")) + 1
        set_state(conn, cycles_key, str(cycles))
        if cycles == OFFLINE_GRACE_CYCLES:
            send_telegram(f"🔴 *Worker `{name}` offline*\n{detail}")
            set_state(conn, offline_key, "1")
        return cycles >= OFFLINE_GRACE_CYCLES
    else:
        if get_state(conn, offline_key) == "1":
            send_telegram(f"✅ *Worker `{name}` back online*")
        set_state(conn, offline_key, "0")
        set_state(conn, cycles_key, "0")
        return False


# ---------------------------------------------------------------------------
# Notifications
# ---------------------------------------------------------------------------

def send_telegram(msg: str) -> None:
    if DISABLE_TELEGRAM:
        log(f"[Telegram disabled] {msg}")
        return
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        log("WARN: TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID not set, skipping alert")
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    data = json.dumps({
        "chat_id": TELEGRAM_CHAT_ID,
        "text": msg,
        "parse_mode": "Markdown",
    }).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
            resp.read()
    except Exception as e:
        log(f"ERROR: could not send Telegram alert: {e}")


def send_heartbeat() -> None:
    """Optional liveness ping; never allowed to break the monitor."""
    if not HEARTBEAT_URL:
        return
    try:
        with urllib.request.urlopen(HEARTBEAT_URL, timeout=HTTP_TIMEOUT) as resp:
            resp.read()
    except Exception as e:
        log(f"WARN: heartbeat failed: {e}")


# ---------------------------------------------------------------------------
# Core logic: one poll cycle
# ---------------------------------------------------------------------------

def run_cycle(conn: sqlite3.Connection) -> None:
    ts = datetime.now(timezone.utc).isoformat()
    now_epoch = time.time()

    # --- Pool-wide stats (/pool/pool.status) ---
    try:
        pool = fetch_pool_status(POOL_API_BASE)
        hr1m = parse_ckpool_hashrate(pool.get("hashrate1m"))
        hr5m = parse_ckpool_hashrate(pool.get("hashrate5m"))
        hr1hr = parse_ckpool_hashrate(pool.get("hashrate1hr"))
        lastupdate = int(safe_float(pool.get("lastupdate", 0)))

        conn.execute(
            "INSERT OR REPLACE INTO pool_stats VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (ts, hr1m, hr5m, hr1hr, int(safe_float(pool.get("Users", 0))),
             int(safe_float(pool.get("Workers", 0))), int(safe_float(pool.get("accepted", 0))),
             int(safe_float(pool.get("rejected", 0))), lastupdate),
        )
        conn.commit()
        log(f"Pool: 1m={human_hashrate(hr1m)} 5m={human_hashrate(hr5m)} 1hr={human_hashrate(hr1hr)} "
            f"| Users={pool.get('Users', 0)} Workers={pool.get('Workers', 0)} "
            f"| accepted={pool.get('accepted', 0)} rejected={pool.get('rejected', 0)}")
    except RuntimeError as e:
        log(f"ERROR: pool.status not available: {e}")
        was_down = get_state(conn, "pool_api_down") == "1"
        if not was_down:
            send_telegram(f"🔴 *Pool not reachable*\n{e}")
            set_state(conn, "pool_api_down", "1")
        return
    else:
        if get_state(conn, "pool_api_down") == "1":
            send_telegram("✅ *Pool reachable again*")
            set_state(conn, "pool_api_down", "0")

        # --- ckpool process health: is lastupdate still moving? ---
        pool_age = now_epoch - lastupdate if lastupdate > 0 else None
        pool_stale = pool_age is not None and pool_age > POOL_STALE_SECONDS
        pool_stale_detail = (f"pool.status has not been updated for {int(pool_age // 60)} minutes "
                             f"(threshold: {POOL_STALE_SECONDS // 60} min). "
                             f"The web server still answers, the ckpool process may have crashed.") \
            if pool_age is not None else "No valid lastupdate value in pool.status."
        handle_offline_transition(conn, "__ckpool_process__", pool_stale, pool_stale_detail)
        if pool_stale:
            log(f"WARN: pool.status looks stale (lastupdate {int(pool_age)}s ago)")

    # --- Own workers (/users/<btc-address>) ---
    if not BTC_ADDRESS:
        log("WARN: BTC_ADDRESS not set, skipping worker check")
        return

    try:
        client = fetch_user_status(POOL_API_BASE, BTC_ADDRESS)
    except RuntimeError as e:
        log(f"ERROR: user status not available: {e}")
        return
    except json.JSONDecodeError as e:
        log(f"ERROR: user status is not valid JSON (wrong address in .env?): {e}")
        return

    raw_workers = client.get("worker", []) or []
    current_names = set()
    active_count = 0

    for w in raw_workers:
        workername = w.get("workername", "unknown")
        # ckpool worker name format: "<btc-address>.<actual-name>"
        name = workername.split(".", 1)[1] if "." in workername else workername
        current_names.add(name)

        hashrate = parse_ckpool_hashrate(w.get(WORKER_HASHRATE_FIELD))
        bestever = safe_float(w.get("bestever", w.get("bestshare", 0)))
        lastshare = safe_float(w.get("lastshare", 0))
        age_sec = (now_epoch - lastshare) if lastshare > 0 else None

        avg_hs, samples = get_worker_baseline(conn, name, WORKER_BASELINE_WINDOW)

        conn.execute(
            "INSERT INTO worker_stats VALUES (?, ?, ?, ?, ?)",
            (ts, name, hashrate, bestever, int(lastshare)),
        )

        age_str = f"lastshare {int(age_sec)}s ago" if age_sec is not None else "lastshare unknown"
        log(f"Worker '{name}': {human_hashrate(hashrate)} ({WORKER_HASHRATE_FIELD})"
            + (f" (baseline, median of {samples}: {human_hashrate(avg_hs)})" if samples else " (no history yet)")
            + f" | bestever={bestever:,.0f} | {age_str}")

        # --- Offline detection via lastshare age ---
        is_stale = age_sec is not None and age_sec > OFFLINE_STALE_SECONDS
        detail = (f"Last share {int(age_sec // 60)} minutes ago "
                  f"(threshold: {OFFLINE_STALE_SECONDS // 60} min).") if age_sec is not None else \
            "No valid lastshare value in the API response."
        already_offline = handle_offline_transition(conn, name, is_stale, detail)
        if not is_stale and not already_offline:
            active_count += 1

        # --- Per-worker hashrate drop relative to its own baseline ---
        # The baseline is frozen when the alert fires (state `baseline:<name>`);
        # "back to normal" only when the hashrate is fine against THAT baseline.
        if not is_stale and not already_offline:
            below_key = f"below_avg:{name}"
            base_key = f"baseline:{name}"
            was_below = get_state(conn, below_key) == "1"
            frozen = safe_float(get_state(conn, base_key, "0"))
            base_hs = frozen if (was_below and frozen > 0) else avg_hs
            if base_hs > 0 and (was_below or samples >= MIN_AVG_SAMPLES):
                drop_pct = (1 - hashrate / base_hs) * 100
                if drop_pct >= WORKER_DROP_PCT:
                    if not was_below:
                        send_telegram(
                            f"⚠️ *Hashrate drop on worker `{name}`*\n"
                            f"Current: {human_hashrate(hashrate)}\n"
                            f"Baseline (median of {samples}): {human_hashrate(base_hs)}\n"
                            f"Drop: {drop_pct:.0f}%"
                        )
                        set_state(conn, below_key, "1")
                        set_state(conn, base_key, repr(base_hs))
                else:
                    if was_below:
                        send_telegram(
                            f"✅ *Worker `{name}` back to normal*: {human_hashrate(hashrate)} "
                            f"(baseline {human_hashrate(base_hs)})"
                        )
                    set_state(conn, below_key, "0")
                    set_state(conn, base_key, "0")

    conn.commit()

    if not raw_workers:
        log("No workers found in the API response")
    else:
        log(f"Own workers according to API: {len(raw_workers)}, active: {active_count}")

    # --- Offline detection for workers that vanished from the array ---
    known_names = get_known_workers(conn, KNOWN_WORKER_LOOKBACK_HOURS)
    missing_names = known_names - current_names - {"__ckpool_process__"}
    for name in missing_names:
        log(f"Worker '{name}' is missing from the current API response")
        handle_offline_transition(
            conn, name, True,
            f"Worker has been missing from the API response for at least "
            f"{OFFLINE_GRACE_CYCLES} cycles."
        )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    if not POOL_API_BASE:
        log("FATAL: POOL_API_BASE not set (check .env)")
        sys.exit(1)

    conn = init_db(DB_PATH)

    loop_mode = "--loop" in sys.argv
    if not loop_mode:
        try:
            run_cycle(conn)
        except Exception as e:
            log(f"ERROR: unexpected error in cycle: {e}")
        conn.close()
        return

    log(f"Starting loop mode, interval={POLL_INTERVAL_SEC}s")
    while True:
        try:
            run_cycle(conn)
            send_heartbeat()
        except Exception as e:
            log(f"ERROR: unexpected error in cycle: {e}")
        time.sleep(POLL_INTERVAL_SEC)


if __name__ == "__main__":
    main()
