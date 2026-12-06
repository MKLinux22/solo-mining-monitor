# solo-mining-monitor

A small, dependency-free watchdog for **solo Bitcoin mining on a ckpool-based pool** such as
[Bassin](https://github.com/duckaxe/bassin) (available as an Umbrel app). It polls the pool's
status files, keeps a history in SQLite and sends **Telegram alerts** when something is wrong
with your miners or the pool itself.

Built for a Raspberry Pi running next to a home node, but it runs anywhere with Python 3.9+.

## Features

- **Worker offline detection** – a worker whose last share is too old, or that vanished from
  the pool's worker list, triggers an alert after a configurable grace period; a recovery
  message is sent when it comes back.
- **Per-worker hashrate drop** – each worker is compared against *its own* baseline (median of
  the last 6 h), so a Bitaxe and an S19 on the same address don't distort each other. The
  baseline is frozen while the alert is active, so a long outage doesn't produce a false
  "back to normal" or a flood of drop/normal messages.
- **ckpool process health** – detects a frozen `pool.status` (`lastupdate` not moving) even
  while the web server still answers.
- **Pool unreachable** – HTTP retries with exponential backoff, one alert per outage plus a
  recovery message.
- **History in SQLite** – `pool_stats` and `worker_stats` tables for your own charts.
- **Optional heartbeat URL** – ping Uptime Kuma, healthchecks.io etc. after every cycle.
- Standard library only (`python-dotenv` is optional).

## How it talks to the pool

Bassin serves ckpool's raw status files over HTTP:

| Endpoint | Content |
|---|---|
| `GET /pool/pool.status` | three separate JSON lines (runtime/users, hashrates, shares) that are merged |
| `GET /users/<btc-address>` | one JSON object with per-worker hashrates (`"1.72T"`, `"838G"`), `lastshare`, `bestever` … |

Quick manual check:

```bash
curl -s http://<pool-host>:<port>/pool/pool.status
curl -s http://<pool-host>:<port>/users/<your-btc-address> | python3 -m json.tool
```

## Setup

```bash
git clone https://github.com/MKLinux22/solo-mining-monitor.git
cd solo-mining-monitor
cp .env.example .env
chmod 600 .env
$EDITOR .env          # POOL_API_BASE, BTC_ADDRESS, Telegram token/chat id

# one cycle (good for testing), or run continuously
python3 solo_mining_monitor.py
python3 solo_mining_monitor.py --loop
```

Without systemd, either `pip install python-dotenv` (the script then reads `.env` from the
working directory) or export the variables yourself.

### Telegram

1. Create a bot with [@BotFather](https://t.me/BotFather) (`/newbot`) and copy the token.
2. Send any message to your bot, then open
   `https://api.telegram.org/bot<TOKEN>/getUpdates` and read `"chat":{"id": …}`.
3. Put both values into `.env`. Set `DISABLE_TELEGRAM=1` to only log alerts.

## systemd

`systemd/solo-mining-monitor.service`:

```ini
[Unit]
Description=Solo mining hashrate/worker watchdog (ckpool / Bassin)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=miner
WorkingDirectory=/opt/solo-mining-monitor
EnvironmentFile=/opt/solo-mining-monitor/.env
ExecStart=/usr/bin/python3 /opt/solo-mining-monitor/solo_mining_monitor.py --loop
Restart=on-failure
RestartSec=15

[Install]
WantedBy=multi-user.target
```

```bash
sudo cp systemd/solo-mining-monitor.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now solo-mining-monitor
journalctl -u solo-mining-monitor -f
```

Adjust `User=` and the paths to your installation.

## Configuration

All settings are environment variables (see `.env.example`):

| Variable | Default | Meaning |
|---|---|---|
| `POOL_API_BASE` | – (required) | Base URL of the Bassin/ckpool web server, e.g. `http://<pool-host>:<port>` |
| `BTC_ADDRESS` | – | Your payout address; without it only pool-wide stats are checked |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | – | Telegram credentials |
| `DISABLE_TELEGRAM` | `0` | `1` = log alerts instead of sending them |
| `WORKER_HASHRATE_FIELD` | `hashrate5m` | ckpool window used as the current worker hashrate (`hashrate1m`, `hashrate5m`, `hashrate1hr`, …) |
| `WORKER_DROP_PCT` | `30` | Alert when a worker is this many % below its own baseline |
| `WORKER_BASELINE_WINDOW` | `72` | Samples in the baseline median (72 × 5 min = 6 h); replaces the old `WORKER_AVG_WINDOW` |
| `MIN_AVG_SAMPLES` | `3` | Samples required before drop alerts are active |
| `OFFLINE_STALE_SECONDS` | `600` | Last share older than this → worker offline |
| `OFFLINE_GRACE_CYCLES` | `2` | Consecutive offline cycles before alerting |
| `KNOWN_WORKER_LOOKBACK_HOURS` | `24` | Workers seen in this window are expected to be present |
| `POOL_STALE_SECONDS` | `900` | `pool.status` older than this → ckpool probably dead |
| `POLL_INTERVAL_SEC` | `300` | Interval in `--loop` mode |
| `DB_PATH` | `./solo_mining_monitor.db` next to the script | SQLite history |
| `HEARTBEAT_URL` | – | Optional URL requested after every successful cycle |

With the defaults, drop alerts start ~15 minutes after the first run (3 samples × 5 min).

Inspect the history:

```bash
sqlite3 solo_mining_monitor.db "SELECT * FROM worker_stats ORDER BY ts DESC LIMIT 20;"
```

## Tests

```bash
python3 -m pytest -q
```

## License

MIT – see [LICENSE](LICENSE).
