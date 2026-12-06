import importlib
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


@pytest.fixture()
def mon(monkeypatch, tmp_path):
    monkeypatch.setenv("POOL_API_BASE", "http://pool.invalid:1234")
    monkeypatch.setenv("BTC_ADDRESS", "addr")
    monkeypatch.setenv("DISABLE_TELEGRAM", "1")
    monkeypatch.setenv("DB_PATH", str(tmp_path / "test.db"))
    import solo_mining_monitor as m
    m = importlib.reload(m)
    sent = []
    monkeypatch.setattr(m, "send_telegram", lambda msg: sent.append(msg))
    m.sent = sent
    return m


def test_parse_hashrate(mon):
    assert mon.parse_ckpool_hashrate("1.72T") == pytest.approx(1.72e12)
    assert mon.parse_ckpool_hashrate("838G") == pytest.approx(838e9)
    assert mon.parse_ckpool_hashrate("0") == 0
    assert mon.parse_ckpool_hashrate(None) == 0
    assert mon.human_hashrate(1.72e12) == "1.72 TH/s"


def test_parse_pool_status_merges_lines(mon):
    text = '{"lastupdate": 1, "Users": 1}\n{"hashrate1m": "2T"}\n{"accepted": 5}\n'
    assert mon.parse_pool_status(text) == {"lastupdate": 1, "Users": 1, "hashrate1m": "2T", "accepted": 5}
    with pytest.raises(RuntimeError):
        mon.parse_pool_status('{"a": 1}\n')


def test_offline_alert_after_grace_cycles(mon, monkeypatch):
    import time
    now = time.time()
    pool = {"lastupdate": now, "hashrate1m": "1T", "hashrate5m": "1T", "hashrate1hr": "1T"}
    worker = {"workername": "addr.rig1", "hashrate5m": "1T", "lastshare": now - 10_000}
    monkeypatch.setattr(mon, "fetch_pool_status", lambda base: pool)
    monkeypatch.setattr(mon, "fetch_user_status", lambda base, a: {"worker": [worker]})
    conn = mon.init_db(mon.DB_PATH)
    mon.run_cycle(conn)
    assert mon.sent == []                      # first stale cycle: grace period
    mon.run_cycle(conn)
    assert any("rig1" in s and "offline" in s for s in mon.sent)
    worker["lastshare"] = time.time()
    mon.run_cycle(conn)
    assert any("back online" in s for s in mon.sent)


def _run(mon, monkeypatch, rates_g):
    """Runs one cycle per value (worker hashrate5m in GH/s), returns messages."""
    import time
    conn = mon.init_db(mon.DB_PATH)
    for g in rates_g:
        now = time.time()
        pool = {"lastupdate": now, "hashrate1m": "1T", "hashrate5m": "1T", "hashrate1hr": "1T"}
        worker = {"workername": "addr.nano", "hashrate5m": f"{g}G", "lastshare": now - 30}
        monkeypatch.setattr(mon, "fetch_pool_status", lambda base, p=pool: p)
        monkeypatch.setattr(mon, "fetch_user_status", lambda base, a, w=worker: {"worker": [w]})
        mon.run_cycle(conn)
    return mon.sent


def test_long_outage_no_false_recovery(mon, monkeypatch):
    # 6 h normal, then 6 h at a few percent (hung miner still sending shares), then fixed.
    # The old 1-hour average followed the outage down and flapped drop/normal.
    sent = _run(mon, monkeypatch, [3200] * 72 + [300, 150, 250, 130, 200, 170] * 12 + [3100] * 3)
    drops = [s for s in sent if "drop" in s]
    normals = [s for s in sent if "back to normal" in s]
    assert len(drops) == 1 and "3.20 TH/s" in drops[0]       # frozen baseline in the alert
    assert len(normals) == 1 and "3.10 TH/s" in normals[0]   # only after the real recovery


def test_recovery_needs_frozen_baseline(mon, monkeypatch):
    sent = _run(mon, monkeypatch, [3200] * 20 + [1000] * 30 + [2000])  # 2000 = -37 % vs. 3200
    assert sum("drop" in s for s in sent) == 1 and not any("back to normal" in s for s in sent)


def test_single_outlier_does_not_move_baseline(mon, monkeypatch):
    sent = _run(mon, monkeypatch, [3200] * 20 + [50] + [3200] * 5 + [2100])  # -34 % vs. median
    assert sum("drop" in s for s in sent) == 2 and sum("back to normal" in s for s in sent) == 1


def test_baseline_is_median(mon, tmp_path):
    conn = mon.init_db(mon.DB_PATH)
    for i, v in enumerate([1, 100, 2, 3, 1000]):
        conn.execute("INSERT INTO worker_stats VALUES (?, 'w', ?, 0, 0)", (f"2026-01-01T00:0{i}", v))
    assert mon.get_worker_baseline(conn, "w", 72) == (3, 5)
    assert mon.get_worker_baseline(conn, "w", 4)[0] == (3 + 100) / 2   # newest 4: 1000, 3, 2, 100
