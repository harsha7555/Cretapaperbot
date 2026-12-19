"""
CRETA bot v6 - Clean Automated CoinDCX Crypto Options Engine (INR)
Assets: BTC, ETH, SOL options only (CALL / PUT buying).
Includes all merged updates & bug fixes:
  1. Pure-Python Black-Scholes Delta & Theta estimator (skips weak Delta < 0.35)
  2. Realistic paper-trade fill & slippage simulator (uses order-book depth)
  3. Order-book spread + resting ask-depth check before entering
  4. Full startup reconciliation + atomic JSON state writes (preserves overnight capital)
  5. Option-bid-only SL/TP monitoring (no spot vs. option price mixing)
  6. Exchange-side hard SL checked first before closing (prevents double-close race)
  7. Explicit quote-currency conversion (USDT -> INR via USD_INR_RATE)
  8. Endpoint fallback (/exchange/v1/markets_details -> /exchange/v1/market_details)
  9. 4-source RSS news corroboration (2-source rule) + Fear & Greed circuit breaker
 10. Burst-mode polling (`--burst-minutes 350`) for 24/7 chained ~6h public GitHub Actions runs
 11. Dual Telegram alerts: sends to both TELEGRAM_CHAT_ID and TELEGRAM_GROUP_ID
 12. Crisp 1080px HD PNG session-start dashboard card (with IST date, time & window)
 13. Crisp 1080px HD PNG rejection dashboard card (with INR values & 3m/5m/15m/1h context)
 14. Multi-timeframe candles: 3m (with 1m-resample fallback), 5m, 15m, and 1h

Paper Trade (Default Safe Mode):
  DRY_RUN=true python CRETA_bot.py --burst-minutes 350

Live Execution (ONLY on static-IP AWS Lightsail after IP binding on CoinDCX):
  DRY_RUN=false IP_BOUND_CONFIRMED=true COINDCX_API_KEY=... COINDCX_API_SECRET=... python CRETA_bot.py
"""

import csv
import hashlib
import hmac
import json
import math
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone
from difflib import SequenceMatcher
from io import BytesIO
from zoneinfo import ZoneInfo

import feedparser
import numpy as np
import pandas as pd
import requests
from PIL import Image, ImageDraw, ImageFont

from coindcx_compliance import validate_coindcx_trade

try:
    import socketio
    HAS_SOCKETIO = True
except ImportError:
    HAS_SOCKETIO = False

IST = ZoneInfo("Asia/Kolkata")

# --- Execution & Safety Mode ---
DRY_RUN = os.getenv("DRY_RUN", "true").lower() == "true"
IP_BOUND_CONFIRMED = os.getenv("IP_BOUND_CONFIRMED", "false").lower() == "true"
COINDCX_API_KEY = os.getenv("COINDCX_API_KEY", "").strip()
COINDCX_API_SECRET = os.getenv("COINDCX_API_SECRET", "").strip()

# --- Configurable CoinDCX Endpoints ---
COINDCX_API_BASE = "https://api.coindcx.com"
COINDCX_PUBLIC_BASE = "https://public.coindcx.com"
COINDCX_WS_URL = "wss://stream.coindcx.com"
MARKET_DETAILS_ENDPOINT = os.getenv("MARKET_DETAILS_ENDPOINT", "/exchange/v1/markets_details").strip()
MARKET_DETAILS_FALLBACK = "/exchange/v1/market_details"
ORDER_CREATE_ENDPOINT = os.getenv("OPTIONS_ORDER_ENDPOINT", "/exchange/v1/orders/create").strip()
ORDER_STATUS_ENDPOINT = os.getenv("OPTIONS_STATUS_ENDPOINT", "/exchange/v1/orders/status").strip()
ORDER_CANCEL_ENDPOINT = os.getenv("OPTIONS_CANCEL_ENDPOINT", "/exchange/v1/orders/cancel").strip()
ACTIVE_ORDERS_ENDPOINT = os.getenv("ACTIVE_ORDERS_ENDPOINT", "/exchange/v1/orders/active_orders").strip()
OPTIONS_ORDER_SIDE = "buy"

# --- Custom Trading Date & Time Window (IST; leave blank for 24/7) ---
TRADE_START_DATE_IST = os.getenv("TRADE_START_DATE_IST", "").strip()  # YYYY-MM-DD
TRADE_END_DATE_IST = os.getenv("TRADE_END_DATE_IST", "").strip()      # YYYY-MM-DD
TRADE_START_IST = os.getenv("TRADE_START_IST", "").strip()            # HH:MM
TRADE_END_IST = os.getenv("TRADE_END_IST", "").strip()                # HH:MM
LOOP_INTERVAL_SEC = int(os.getenv("LOOP_INTERVAL_SEC", "15"))

# --- Rejection PNG Cooldown (prevents Telegram spam every 15s) ---
REJECTION_PNG_COOLDOWN_MIN = int(os.getenv("REJECTION_PNG_COOLDOWN_MIN", "30"))
_LAST_REJECTION_PNG_TS: dict[str, float] = {}
_LAST_OPTION_DEBUG_TS: dict[str, float] = {}

# --- Options-Enabled Assets (BTC, ETH, SOL only) ---
OPTIONS_ASSETS = {
    "BTC": {"spot_pair": "B-BTC_USDT", "strike_step": 500},
    "ETH": {"spot_pair": "B-ETH_USDT", "strike_step": 25},
    "SOL": {"spot_pair": "B-SOL_USDT", "strike_step": 2},
}

# --- Capital, Profit Vault & Risk Rules ---
USD_INR_RATE = float(os.getenv("USD_INR_RATE", "92.37"))
FALLBACK_CAPITAL_INR = float(os.getenv("CRETA_CAPITAL_INR", "100000"))
RESERVE_PCT = 0.20                  # Keep 20% untouched in reserve
MAX_ACTIVE_COINS = 2                # Max simultaneous open option trades
PROFIT_REINVEST_PCT = 0.30          # 30% of realized profit reused; 70% locked
MAX_RISK_PER_TRADE_PCT = float(os.getenv("MAX_RISK_PER_TRADE_PCT", "2.0"))
MIN_HOURS_TO_EXPIRY = float(os.getenv("MIN_HOURS_TO_EXPIRY", "4.0"))
MIN_OPTION_DELTA = float(os.getenv("MIN_OPTION_DELTA", "0.35"))
MAX_SPREAD_PCT = float(os.getenv("MAX_SPREAD_PCT", "1.5"))
MAX_ENTRY_ATR_PCT = 3.5             # Skip extreme IV-crush spike entries
ORDER_FILL_TIMEOUT_SEC = 30

# --- Adaptive ATR Option SL/TP Bounds ---
MIN_OPT_SL_PCT = 3.0
MAX_OPT_SL_PCT = 15.0
RR_TARGET_MULT = 2.0                # 1:2 Risk-to-Reward target

# --- Strategy & Filters ---
SUPERTREND_PERIOD = 10
SUPERTREND_MULT = 3.0
ADX_PERIOD = 14
ADX_MIN_TREND = float(os.getenv("ADX_MIN_TREND", "15.0"))
RSI_PERIOD = 14
VOLUME_SPIKE_MULT = float(os.getenv("VOLUME_SPIKE_MULT", "0.05"))
ATR_PERIOD = 14
MAX_DAILY_TRADES = 5
COOLDOWN_MINUTES = 60
MIN_NET_PROFIT_INR = 250.0
MIN_REWARD_TO_FEE_MULT = 5.0
FNG_EXTREME_LOW = 5
FNG_EXTREME_HIGH = 85

STATE_FILE = "creta_state.json"
TRADE_LEDGER = "creta_auto_trades.csv"

# --- Expanded 4-Source Breaking News Feeds ---
FEEDS = [
    ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
    ("Cointelegraph", "https://cointelegraph.com/rss"),
    ("Decrypt", "https://decrypt.co/feed"),
    ("BitcoinMagazine", "https://bitcoinmagazine.com/.rss/full/"),
]
KEYWORDS = {
    "BTC": ["bitcoin", "btc"],
    "ETH": ["ethereum", "eth", "ether"],
    "SOL": ["solana", "sol"],
}
BULLISH_WORDS = ["etf", "approval", "approved", "surge", "rally", "bullish", "adoption", "upgrade", "inflow", "breakout"]
BEARISH_WORDS = ["hack", "exploit", "lawsuit", "sec", "ban", "crash", "plunge", "bearish", "outage", "liquidation", "sell-off"]
RUMOR_WORDS = ["rumor", "rumour", "unconfirmed", "reportedly", "alleged", "speculation", "airdrop", "100x", "guaranteed", "leaked"]

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
TELEGRAM_GROUP_ID = os.getenv("TELEGRAM_GROUP_ID", "").strip()

LIVE_PRICES: dict[str, float] = {}


# --- Font Helper & Text Wrapper ---
def _load_font(size: int, bold: bool = False):
    """Loads a crisp TrueType font on Ubuntu/Windows, falling back to Pillow default."""
    candidates = (
        [
            "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
            "C:/Windows/Fonts/arialbd.ttf",
            "C:/Windows/Fonts/segoeuib.ttf",
        ]
        if bold
        else [
            "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
            "C:/Windows/Fonts/arial.ttf",
            "C:/Windows/Fonts/segoeui.ttf",
        ]
    )
    for path in candidates:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size)
            except Exception:
                pass
    return ImageFont.load_default()


def _wrap_text(text: str, max_chars: int = 70) -> list[str]:
    words = str(text).split()
    if not words:
        return [""]
    lines, cur = [], words[0]
    for w in words[1:]:
        if len(cur) + 1 + len(w) <= max_chars:
            cur += " " + w
        else:
            lines.append(cur)
            cur = w
    lines.append(cur)
    return lines


# --- Telegram Notifier (Personal Chat ID + Group ID) ---
def _get_telegram_recipients() -> list[str]:
    recipients = []
    for cid in (TELEGRAM_CHAT_ID, TELEGRAM_GROUP_ID):
        if cid and cid not in recipients:
            recipients.append(cid)
    return recipients


def send_telegram(message: str):
    if not TELEGRAM_BOT_TOKEN:
        return
    for chat_id in _get_telegram_recipients():
        try:
            requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                json={"chat_id": chat_id, "text": message, "parse_mode": "Markdown"},
                timeout=10,
            )
        except Exception as e:
            print(f"[Telegram Error] ({chat_id}) {e}")


def send_session_start_png(state: dict):
    """Generates a crisp HD 1080px PNG session-start dashboard card and sends it to Telegram."""
    if not TELEGRAM_BOT_TOKEN:
        return
    recipients = _get_telegram_recipients()
    if not recipients:
        return

    now_ist = datetime.now(IST)
    mode_label = "PAPER TRADE" if DRY_RUN else "LIVE"
    date_str = now_ist.strftime("%d %b %Y")
    time_str = now_ist.strftime("%I:%M:%S %p IST")
    date_win = (
        f"{TRADE_START_DATE_IST or 'Any'} to {TRADE_END_DATE_IST or 'Any'}"
        if (TRADE_START_DATE_IST or TRADE_END_DATE_IST)
        else "All Dates (24/7)"
    )
    time_win = (
        f"{TRADE_START_IST} - {TRADE_END_IST} IST"
        if (TRADE_START_IST and TRADE_END_IST)
        else "All Hours (24/7)"
    )

    width, height = 1080, 620
    img = Image.new("RGB", (width, height), color=(11, 17, 32))
    draw = ImageDraw.Draw(img)

    accent = (16, 185, 129) if DRY_RUN else (239, 68, 68)
    draw.rounded_rectangle([32, 28, width - 32, height - 28], radius=24, fill=(18, 26, 44), outline=(45, 58, 86), width=2)
    draw.rounded_rectangle([32, 28, width - 32, 132], radius=24, fill=accent)
    draw.rectangle([32, 92, width - 32, 132], fill=accent)

    f_title = _load_font(34, bold=True)
    f_badge = _load_font(22, bold=True)
    f_label = _load_font(22, bold=False)
    f_val = _load_font(26, bold=True)
    f_small = _load_font(20, bold=False)

    draw.text((68, 60), "CRETA v6  |  SESSION STARTED", fill=(255, 255, 255), font=f_title)
    draw.rounded_rectangle([width - 270, 56, width - 64, 106], radius=12, fill=(15, 23, 42))
    draw.text((width - 246, 67), mode_label, fill=(255, 255, 255), font=f_badge)

    rows = [
        ("DATE", date_str),
        ("TIME", time_str),
        ("DATE WINDOW", date_win),
        ("TIME WINDOW", time_win),
        ("OPEN TRADES", str(len(state.get("open_positions", [])))),
        ("TRADES TODAY", str(state.get("trades_today", 0))),
        ("CAPITAL USED", f"INR {state.get('used_capital_inr', 0.0):,.2f}"),
    ]
    y = 166
    for i, (label, val) in enumerate(rows):
        if i % 2 == 0:
            draw.rounded_rectangle([64, y - 6, width - 64, y + 48], radius=10, fill=(24, 34, 56))
        draw.text((88, y + 8), label, fill=(148, 163, 184), font=f_label)
        draw.text((380, y + 5), val, fill=(241, 245, 249), font=f_val)
        y += 58

    draw.text((68, height - 66), "BTC / ETH / SOL  •  3m/5m/15m/1h  •  GitHub Actions 24/7", fill=(100, 116, 139), font=f_small)

    buf = BytesIO()
    img.save(buf, format="PNG", optimize=True)
    png_bytes = buf.getvalue()
    caption = (
        f"✅ *CRETA v6 Session Started* (`{mode_label}`)\n"
        f"📅 {date_str} | 🕒 {time_str}\n"
        f"🗓 Window: `{date_win}` | `{time_win}`"
    )

    for chat_id in recipients:
        try:
            requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendPhoto",
                data={"chat_id": chat_id, "caption": caption, "parse_mode": "Markdown"},
                files={"photo": ("session_start.png", png_bytes, "image/png")},
                timeout=15,
            )
        except Exception as e:
            print(f"[Telegram PNG Error] ({chat_id}) {e}")


def send_rejection_png(asset: str, stage: str, reason: str, details: dict):
    """Generates a crisp HD 1080px dashboard PNG explaining why a trade/option was rejected."""
    key = f"{asset}:{stage}"
    now_ts = time.time()
    last_ts = _LAST_REJECTION_PNG_TS.get(key, 0.0)
    if (now_ts - last_ts) < REJECTION_PNG_COOLDOWN_MIN * 60:
        return
    _LAST_REJECTION_PNG_TS[key] = now_ts

    if not TELEGRAM_BOT_TOKEN:
        return
    recipients = _get_telegram_recipients()
    if not recipients:
        return

    now_ist = datetime.now(IST)
    date_str = now_ist.strftime("%d %b %Y")
    time_str = now_ist.strftime("%I:%M:%S %p IST")
    mode_label = "PAPER TRADE" if DRY_RUN else "LIVE"

    f_title = _load_font(34, bold=True)
    f_badge = _load_font(21, bold=True)
    f_sec = _load_font(19, bold=True)
    f_reason = _load_font(23, bold=False)
    f_label = _load_font(19, bold=False)
    f_val = _load_font(23, bold=True)
    f_small = _load_font(18, bold=False)

    reason_lines = _wrap_text(reason, max_chars=70)
    items = list(details.items())
    grid_rows = math.ceil(len(items) / 2)

    width = 1080
    reason_box_h = 84 + len(reason_lines) * 32
    height = 240 + reason_box_h + grid_rows * 94 + 86

    img = Image.new("RGB", (width, height), color=(11, 17, 32))
    draw = ImageDraw.Draw(img)

    draw.rounded_rectangle([32, 28, width - 32, height - 28], radius=24, fill=(18, 26, 44), outline=(45, 58, 86), width=2)
    draw.rounded_rectangle([32, 28, width - 32, 134], radius=24, fill=(217, 119, 6))
    draw.rectangle([32, 92, width - 32, 134], fill=(217, 119, 6))

    draw.text((68, 56), f"CRETA v6  •  TRADE REJECTED [{asset}]", fill=(255, 255, 255), font=f_title)
    draw.rounded_rectangle([width - 270, 56, width - 64, 106], radius=12, fill=(15, 23, 42))
    draw.text((width - 246, 68), mode_label, fill=(252, 211, 77), font=f_badge)

    draw.text((68, 160), f"{date_str}  |  {time_str}", fill=(148, 163, 184), font=f_label)
    stage_w = max(220, len(stage) * 14 + 44)
    draw.rounded_rectangle([width - 68 - stage_w, 150, width - 68, 194], radius=10, fill=(69, 26, 3), outline=(245, 158, 11), width=1)
    draw.text((width - 68 - stage_w + 22, 160), stage, fill=(252, 211, 77), font=f_sec)

    rx0, ry0, rx1, ry1 = 64, 214, width - 64, 214 + reason_box_h
    draw.rounded_rectangle([rx0, ry0, rx1, ry1], radius=16, fill=(30, 41, 59), outline=(217, 119, 6), width=2)
    draw.text((rx0 + 26, ry0 + 20), "REJECTION REASON", fill=(251, 191, 36), font=f_sec)
    ry = ry0 + 54
    for rline in reason_lines:
        draw.text((rx0 + 26, ry), rline, fill=(241, 245, 249), font=f_reason)
        ry += 32

    gx0 = 64
    gap = 20
    col_w = (width - 128 - gap) // 2
    gy = ry1 + 26
    for idx, (k, v) in enumerate(items):
        col = idx % 2
        row = idx // 2
        x0 = gx0 + col * (col_w + gap)
        y0 = gy + row * 94
        draw.rounded_rectangle([x0, y0, x0 + col_w, y0 + 78], radius=14, fill=(24, 34, 56), outline=(51, 65, 85), width=1)
        draw.text((x0 + 22, y0 + 14), k.upper(), fill=(148, 163, 184), font=f_label)
        draw.text((x0 + 22, y0 + 40), str(v), fill=(248, 250, 252), font=f_val)

    draw.text((68, height - 66), "CRETA v6 Risk Engine  •  CoinDCX Options Paper Trade Snapshot", fill=(100, 116, 139), font=f_small)

    buf = BytesIO()
    img.save(buf, format="PNG", optimize=True)
    png_bytes = buf.getvalue()
    caption = (
        f"⛔ *CRETA v6 Trade Rejected* | `{asset}`\n"
        f"Stage: `{stage}`\n"
        f"📅 {date_str} | 🕒 {time_str}"
    )

    for chat_id in recipients:
        try:
            requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendPhoto",
                data={"chat_id": chat_id, "caption": caption, "parse_mode": "Markdown"},
                files={"photo": (f"rejected_{asset}.png", png_bytes, "image/png")},
                timeout=15,
            )
        except Exception as e:
            print(f"[Telegram Reject PNG Error] ({chat_id}) {e}")


# --- Optional WebSocket Listener (CoinDCX Socket.IO v2.4.0 compatible) ---
def start_ws_listener():
    if not HAS_SOCKETIO:
        print("[WS] python-socketio not installed; using fast 15s REST polling.")
        return
    ws_ver = getattr(socketio, "__version__", "unknown")
    print(f"[WS] python-socketio v{ws_ver} detected (CoinDCX stream expects Socket.IO v2.4.0).")
    sio = socketio.Client(reconnection=True, reconnection_attempts=3, logger=False)

    @sio.on("connect")
    def on_connect():
        print("[WS] Connected to wss://stream.coindcx.com")
        for cfg in OPTIONS_ASSETS.values():
            sio.emit("join", {"channelName": f"{cfg['spot_pair']}@trades"})

    @sio.on("new-trade")
    def on_trade(data):
        try:
            sym = data.get("s") or data.get("pair")
            price = float(data.get("p", 0))
            if sym and price > 0:
                LIVE_PRICES[sym] = price
        except Exception:
            pass

    def _run():
        try:
            sio.connect(COINDCX_WS_URL, transports=["websocket"], wait_timeout=10)
            sio.wait()
        except Exception as e:
            print(f"[WS Warning] Stream unavailable ({e}); continuing on 15s REST polling.")

    threading.Thread(target=_run, daemon=True).start()


# --- Pure-Python Black-Scholes Delta & Theta Estimator ---
def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def estimate_option_greeks(spot: float, strike: float, hours_to_expiry: float, vol_pct: float, direction: str) -> dict:
    t_years = max(hours_to_expiry / (24.0 * 365.0), 1e-6)
    sigma = max(vol_pct / 100.0, 0.15)
    d1 = (math.log(max(spot, 1e-6) / max(strike, 1e-6)) + 0.5 * sigma * sigma * t_years) / (sigma * math.sqrt(t_years))
    delta = _norm_cdf(d1) if direction == "CALL" else _norm_cdf(d1) - 1.0
    theta_daily_pct = round((sigma * spot) / (2.0 * math.sqrt(t_years) * 365.0 * spot) * 100.0, 3)
    return {"delta": round(delta, 3), "abs_delta": round(abs(delta), 3), "theta_daily_pct": theta_daily_pct}


# --- CoinDCX HMAC-SHA256 Signed Requests ---
def coindcx_signed_post(endpoint: str, body: dict) -> dict:
    if not COINDCX_API_KEY or not COINDCX_API_SECRET:
        raise ValueError("Missing COINDCX_API_KEY or COINDCX_API_SECRET.")
    if not IP_BOUND_CONFIRMED:
        raise PermissionError("Blocked: Confirm mandatory CoinDCX IP binding (IP_BOUND_CONFIRMED=true).")

    payload = {**body, "timestamp": int(time.time() * 1000)}
    json_body = json.dumps(payload, separators=(",", ":"))
    signature = hmac.new(
        COINDCX_API_SECRET.encode("utf-8"),
        json_body.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()

    headers = {
        "Content-Type": "application/json",
        "X-AUTH-APIKEY": COINDCX_API_KEY,
        "X-AUTH-SIGNATURE": signature,
    }
    resp = requests.post(f"{COINDCX_API_BASE}{endpoint}", data=json_body, headers=headers, timeout=15)
    resp.raise_for_status()
    return resp.json()


# --- Atomic State Persistence ---
def load_state() -> dict:
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            state = json.load(f)
        for k, v in [
            ("open_positions", []),
            ("reinvestable_profit_inr", 0.0),
            ("locked_profit_inr", 0.0),
            ("total_realized_profit_inr", 0.0),
            ("used_capital_inr", 0.0),
            ("last_alert_ts", {}),
            ("trades_today", 0),
            ("lifetime_notional_usdt", 0.0),
            ("daily_refunded_inr", 0.0),
        ]:
            state.setdefault(k, v)
        if state.get("date") != today:
            state["date"] = today
            state["trades_today"] = 0
            state["used_capital_inr"] = round(
                sum(float(p.get("alloc_inr", 0.0)) for p in state["open_positions"]), 2
            )
            state["daily_refunded_inr"] = 0.0
        return state
    return {
        "date": today,
        "trades_today": 0,
        "last_alert_ts": {},
        "used_capital_inr": 0.0,
        "open_positions": [],
        "reinvestable_profit_inr": 0.0,
        "locked_profit_inr": 0.0,
        "total_realized_profit_inr": 0.0,
        "lifetime_notional_usdt": 0.0,
        "daily_refunded_inr": 0.0,
    }


def save_state(state: dict):
    tmp_file = f"{STATE_FILE}.tmp"
    with open(tmp_file, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp_file, STATE_FILE)


# --- Auto-Rebuild Reconciliation on Startup ---
def auto_reconcile_positions(state: dict):
    state["used_capital_inr"] = round(
        sum(float(p.get("alloc_inr", 0.0)) for p in state["open_positions"]), 2
    )
    save_state(state)

    if DRY_RUN or not COINDCX_API_KEY or not IP_BOUND_CONFIRMED:
        return
    try:
        active = coindcx_signed_post(ACTIVE_ORDERS_ENDPOINT, {})
        active_orders = active.get("orders", []) if isinstance(active, dict) else []
        local_ids = {p.get("hard_sl_order_id") for p in state["open_positions"]}
        missing = [o for o in active_orders if o.get("id") not in local_ids]
        if missing:
            send_telegram(f"🔄 *CRETA v6 Reconcile:* `{len(missing)}` external active order(s) detected. Review before next entry.")
    except Exception as e:
        print(f"[Reconcile Warning] {e}")


# --- Live Wallet Balance Check ---
def fetch_live_wallet_inr(state: dict) -> dict:
    total_balance_inr = FALLBACK_CAPITAL_INR
    source = "SIMULATED"
    if not DRY_RUN and COINDCX_API_KEY and COINDCX_API_SECRET and IP_BOUND_CONFIRMED:
        try:
            balances = coindcx_signed_post("/exchange/v1/users/balances", {})
            for b in balances:
                if b.get("currency") == "INR":
                    total_balance_inr = float(b.get("balance", 0.0))
                    source = "LIVE_COINDCX_WALLET"
                    break
        except Exception as e:
            print(f"[Wallet Warning] Live balance fetch failed ({e}); using fallback.")

    reinvest_30 = float(state.get("reinvestable_profit_inr", 0.0))
    locked_70 = float(state.get("locked_profit_inr", 0.0))
    used_inr = float(state.get("used_capital_inr", 0.0))
    base_active = max(0.0, (total_balance_inr - locked_70) * (1.0 - RESERVE_PCT))
    total_usable = base_active + reinvest_30
    return {
        "source": source,
        "total_balance_inr": round(total_balance_inr, 2),
        "locked_70_inr": round(locked_70, 2),
        "reinvest_30_inr": round(reinvest_30, 2),
        "total_usable_inr": round(total_usable, 2),
        "remaining_inr": round(max(0.0, total_usable - used_inr), 2),
    }


# --- Order-Book Spread & Resting Depth Check ---
def check_orderbook_depth(pair: str, required_qty: float = 0.0, max_spread_pct: float = MAX_SPREAD_PCT, is_paper_fallback: bool = False) -> dict | None:
    try:
        resp = requests.get(f"{COINDCX_PUBLIC_BASE}/market_data/orderbook", params={"pair": pair}, timeout=10)
        resp.raise_for_status()
        book = resp.json()
        bids, asks = book.get("bids", {}), book.get("asks", {})
        if not bids or not asks:
            return None

        sorted_bids = sorted(((float(p), float(q)) for p, q in bids.items()), key=lambda x: -x[0])
        sorted_asks = sorted(((float(p), float(q)) for p, q in asks.items()), key=lambda x: x[0])

        best_bid = sorted_bids[0][0]
        best_ask = sorted_asks[0][0]
        mid = (best_bid + best_ask) / 2.0
        spread_pct = ((best_ask - best_bid) / mid) * 100.0 if mid > 0 else 999.0
        if spread_pct > max_spread_pct:
            return None

        max_ask_price = best_ask * (1.0 + max_spread_pct / 100.0)
        ask_depth_qty = sum(q for p, q in sorted_asks if p <= max_ask_price)
        if required_qty > 0 and ask_depth_qty < required_qty:
            print(f"[Depth Guard] {pair} ask depth {ask_depth_qty:.4f} < required {required_qty:.4f}. Skipping.")
            return None

        return {
            "best_bid": best_bid,
            "best_ask": best_ask,
            "mid": mid,
            "spread_pct": round(spread_pct, 2),
            "ask_depth_qty": round(ask_depth_qty, 4),
            "source": "PAPER_SPOT_FALLBACK" if is_paper_fallback else "ORDERBOOK",
        }
    except Exception:
        return None


# --- Risk-Based Contract Quantity Sizing ---
def calc_risk_qty(alloc_inr: float, unit_price_inr: float, min_qty: float, max_qty: float, step: float) -> float:
    if unit_price_inr <= 0 or step <= 0:
        return 0.0
    stepped = math.floor((alloc_inr / unit_price_inr) / step) * step
    decimals = max(0, len(str(step).split(".")[1]) if "." in str(step) else 0)
    qty = round(stepped, decimals)
    return 0.0 if qty < min_qty else min(qty, max_qty)


# --- Realistic Paper-Trade Fill & Slippage Simulator ---
def simulate_realistic_paper_fill(qty: float, limit_price: float, ask_depth_qty: float, spread_pct: float) -> dict:
    slip_pct = min(0.8, max(0.15, spread_pct * 0.35))
    fill_price = round(limit_price * (1.0 + slip_pct / 100.0), 4)
    if ask_depth_qty > 0 and ask_depth_qty < qty:
        filled_qty = round(ask_depth_qty, 4)
        status = "PAPER_PARTIAL_FILL"
    else:
        filled_qty = qty
        status = "PAPER_FILLED_WITH_SLIPPAGE"
    return {
        "filled": filled_qty > 0,
        "filled_qty": filled_qty,
        "status": status,
        "order_id": f"PAPER-{int(time.time())}",
        "avg_price": fill_price,
    }


# --- Limit Order Placement + Partial-Fill Handling ---
def place_limit_order_and_verify(
    market: str,
    side: str,
    qty: float,
    limit_price: float,
    ask_depth_qty: float = 0.0,
    spread_pct: float = 0.5,
) -> dict:
    if DRY_RUN:
        return simulate_realistic_paper_fill(qty, limit_price, ask_depth_qty, spread_pct)

    body = {
        "side": side,
        "order_type": "limit_order",
        "market": market,
        "price_per_unit": limit_price,
        "total_quantity": qty,
    }
    res = coindcx_signed_post(ORDER_CREATE_ENDPOINT, body)
    orders = res.get("orders", [])
    if not orders:
        return {"filled": False, "filled_qty": 0.0, "status": "NO_ORDER_RETURNED", "order_id": None, "avg_price": limit_price}

    order_id = orders[0].get("id")
    deadline = time.time() + ORDER_FILL_TIMEOUT_SEC
    last_filled_qty = 0.0
    last_avg_price = limit_price

    while time.time() < deadline:
        time.sleep(3)
        try:
            st = coindcx_signed_post(ORDER_STATUS_ENDPOINT, {"id": order_id})
            status = st.get("status", "")
            last_filled_qty = float(st.get("filled_quantity", 0.0))
            last_avg_price = float(st.get("avg_price", limit_price)) or limit_price

            if status == "filled":
                return {
                    "filled": True,
                    "filled_qty": last_filled_qty or qty,
                    "status": "filled",
                    "order_id": order_id,
                    "avg_price": last_avg_price,
                }
            if status in ("cancelled", "rejected", "partially_cancelled"):
                return {
                    "filled": last_filled_qty > 0,
                    "filled_qty": last_filled_qty,
                    "status": status,
                    "order_id": order_id,
                    "avg_price": last_avg_price,
                }
        except Exception as e:
            print(f"[Order Status Error] {order_id}: {e}")

    try:
        coindcx_signed_post(ORDER_CANCEL_ENDPOINT, {"id": order_id})
    except Exception as e:
        print(f"[Order Cancel Error] {order_id}: {e}")

    return {
        "filled": last_filled_qty > 0,
        "filled_qty": last_filled_qty,
        "status": "PARTIAL_TIMEOUT_CANCELLED" if last_filled_qty > 0 else "TIMEOUT_CANCELLED",
        "order_id": order_id,
        "avg_price": last_avg_price,
    }


# --- Exchange-Side Hard Stop-Loss ---
def place_exchange_hard_sl(market: str, qty: float, sl_price: float) -> str | None:
    if DRY_RUN or qty <= 0:
        return "PAPER_HARD_SL"
    try:
        limit_sl = round(sl_price * 0.99, 4)
        body = {
            "side": "sell",
            "order_type": "stop_limit",
            "market": market,
            "stop_price": round(sl_price, 4),
            "price_per_unit": limit_sl,
            "total_quantity": qty,
        }
        res = coindcx_signed_post(ORDER_CREATE_ENDPOINT, body)
        orders = res.get("orders", [])
        return orders[0].get("id") if orders else None
    except Exception as e:
        print(f"[Hard SL Warning] Could not place exchange-side SL for {market}: {e}")
        return None


def check_hard_sl_status(order_id: str | None) -> dict | None:
    if DRY_RUN or not order_id or order_id == "PAPER_HARD_SL":
        return None
    try:
        st = coindcx_signed_post(ORDER_STATUS_ENDPOINT, {"id": order_id})
        if st.get("status") == "filled":
            return {
                "filled": True,
                "filled_qty": float(st.get("filled_quantity", 0.0)),
                "avg_price": float(st.get("avg_price", 0.0)),
            }
    except Exception as e:
        print(f"[Hard SL Status Error] {order_id}: {e}")
    return None


def cancel_exchange_order(order_id: str | None):
    if DRY_RUN or not order_id or order_id == "PAPER_HARD_SL":
        return
    try:
        coindcx_signed_post(ORDER_CANCEL_ENDPOINT, {"id": order_id})
    except Exception:
        pass


# --- Strict Options Market & Expiry Checker ---
def parse_expiry_from_symbol(symbol: str) -> datetime | None:
    m_iso = re.search(r"(\d{4}-\d{2}-\d{2})", symbol)
    if m_iso:
        try:
            return datetime.strptime(m_iso.group(1), "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except Exception:
            pass
    m_short = re.search(r"(\d{2})([A-Z]{3})(\d{2})", symbol.upper())
    if m_short:
        try:
            return datetime.strptime(m_short.group(0), "%d%b%y").replace(tzinfo=timezone.utc)
        except Exception:
            pass
    return None


def parse_strike_from_symbol(symbol: str, fallback_spot: float) -> float:
    nums = re.findall(r"(\d+(?:\.\d+)?)", symbol)
    if nums:
        try:
            val = float(nums[-1])
            if val > 0:
                return val
        except Exception:
            pass
    return fallback_spot


def _classify_option_side(sym: str, pair: str, market_type: str) -> str | None:
    text = f"{sym} {pair} {market_type}".upper()
    if re.search(r"(?:^|[-_])C(?:ALL)?(?:$|[-_0-9])|CE\b", text):
        return "CALL"
    if re.search(r"(?:^|[-_])P(?:UT)?(?:$|[-_0-9])|PE\b", text):
        return "PUT"
    if "CALL" in text:
        return "CALL"
    if "PUT" in text:
        return "PUT"
    return None


def _log_option_markets_once(asset: str, direction: str, markets: list[dict], matched_count: int):
    key = f"{asset}:{direction}:{matched_count > 0}"
    now_ts = time.time()
    if now_ts - _LAST_OPTION_DEBUG_TS.get(key, 0.0) < 1800:
        return
    _LAST_OPTION_DEBUG_TS[key] = now_ts

    samples = []
    for m in markets:
        blob = " ".join(
            str(m.get(k, ""))
            for k in ("coindcx_name", "pair", "symbol", "target_currency_short_name", "base_currency_short_name")
        ).upper()
        if asset.upper() in blob and any(t in blob for t in ("OPT", "CALL", "PUT", "-C", "-P", "CE", "PE", "DEC", "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV")):
            samples.append({
                "coindcx_name": m.get("coindcx_name"),
                "pair": m.get("pair"),
                "status": m.get("status"),
            })
        if len(samples) >= 8:
            break

    print(f"[Options Debug] {asset} {direction} | matched={matched_count} | samples={samples}")


def _fetch_market_details_with_fallback() -> list[dict]:
    endpoints = [MARKET_DETAILS_ENDPOINT]
    if MARKET_DETAILS_FALLBACK not in endpoints:
        endpoints.append(MARKET_DETAILS_FALLBACK)

    for ep in endpoints:
        try:
            resp = requests.get(f"{COINDCX_API_BASE}{ep}", timeout=15)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload, list):
                return payload
            if isinstance(payload, dict):
                return payload.get("markets") or payload.get("data") or []
        except Exception as e:
            print(f"[Options Check Error] {ep}: {e}")
    return []


def find_best_live_option(asset: str, direction: str, spot_usd: float) -> dict | None:
    asset_u = asset.upper()
    if asset_u not in OPTIONS_ASSETS:
        return None

    markets = _fetch_market_details_with_fallback()
    now_utc = datetime.now(timezone.utc)
    dir_u = direction.upper()
    candidates = []
    fallback_candidates = []

    for m in markets:
        status = str(m.get("status", "")).lower()
        sym = str(m.get("coindcx_name", "")).upper()
        pair = str(m.get("pair", "")).upper()
        symbol = str(m.get("symbol", "")).upper()
        mtype = str(m.get("type", "") or m.get("contract_type", "")).upper()
        target_curr = str(m.get("target_currency_short_name", "")).upper()

        asset_match = (
            sym.startswith(asset_u)
            or target_curr == asset_u
            or f"-{asset_u}_" in pair
            or f"_{asset_u}-" in pair
            or f"{asset_u}-" in symbol
        )
        if not asset_match:
            continue

        side = _classify_option_side(sym or symbol, pair, mtype)
        if side != dir_u:
            continue

        quote_curr = str(m.get("base_currency_short_name", "USDT")).upper()
        strike_usd = parse_strike_from_symbol(sym or symbol or pair, spot_usd)
        expiry_dt = parse_expiry_from_symbol(f"{sym} {symbol} {pair}")
        hours_left = (expiry_dt - now_utc).total_seconds() / 3600.0 if expiry_dt else 24.0

        record = {
            "market": m.get("coindcx_name") or m.get("pair") or m.get("symbol"),
            "pair": m.get("pair") or m.get("coindcx_name"),
            "quote_currency": quote_curr,
            "strike_usd": strike_usd,
            "min_qty": float(m.get("min_quantity") or 0.01),
            "max_qty": float(m.get("max_quantity") or 1000.0),
            "step": float(m.get("step") or 0.01),
            "expiry_date": expiry_dt.strftime("%Y-%m-%d") if expiry_dt else "PAPER-EXP",
            "hours_to_expiry": round(max(hours_left, 0.0), 1),
            "is_daily_expiry": hours_left <= 30.0,
            "is_paper_fallback": False,
        }

        if status == "active":
            fallback_candidates.append(record)
            if hours_left >= MIN_HOURS_TO_EXPIRY:
                candidates.append(record)

    _log_option_markets_once(asset_u, dir_u, markets, len(candidates) or len(fallback_candidates))

    if candidates:
        candidates.sort(key=lambda x: x["hours_to_expiry"])
        return candidates[0]

    if DRY_RUN:
        if fallback_candidates:
            fallback_candidates.sort(key=lambda x: x["hours_to_expiry"])
            chosen = dict(fallback_candidates[0])
            chosen["hours_to_expiry"] = max(chosen["hours_to_expiry"], MIN_HOURS_TO_EXPIRY)
            return chosen

        step = OPTIONS_ASSETS[asset_u]["strike_step"]
        atm_strike = round(spot_usd / step) * step if step else spot_usd
        side_code = "C" if dir_u == "CALL" else "P"
        exp_str = now_utc.strftime("%Y-%m-%d")
        return {
            "market": f"PAPER-{asset_u}-{exp_str}-{int(atm_strike)}-{side_code}",
            "pair": OPTIONS_ASSETS[asset_u]["spot_pair"],
            "quote_currency": "USDT",
            "strike_usd": float(atm_strike),
            "min_qty": 0.01,
            "max_qty": 1000.0,
            "step": 0.01,
            "expiry_date": exp_str,
            "hours_to_expiry": 24.0,
            "is_daily_expiry": True,
            "is_paper_fallback": True,
        }

    return None


# --- Indicators & Candles ---
def fetch_df(pair: str, interval: str, limit: int = 120) -> pd.DataFrame:
    resp = requests.get(
        f"{COINDCX_PUBLIC_BASE}/market_data/candles/",
        params={"pair": pair, "interval": interval, "limit": limit},
        timeout=15,
    )
    resp.raise_for_status()
    candles = sorted(resp.json(), key=lambda c: c["time"])
    df = pd.DataFrame(candles)
    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = df[col].astype(float)
    df["dt"] = pd.to_datetime(df["time"], unit="ms", utc=True)
    return df


def fetch_df_safe(pair: str, interval: str, limit: int = 120) -> pd.DataFrame:
    """Fetches candles; if CoinDCX rejects 3m directly, resamples 1m candles into 3m bars."""
    try:
        return fetch_df(pair, interval, limit=limit)
    except Exception:
        if interval != "3m":
            raise
        df_1m = fetch_df(pair, "1m", limit=min(limit * 3 + 30, 1000))
        df_1m = df_1m.set_index("dt")
        agg = df_1m.resample("3min").agg(
            {
                "time": "first",
                "open": "first",
                "high": "max",
                "low": "min",
                "close": "last",
                "volume": "sum",
            }
        ).dropna(subset=["open", "close"])
        agg["dt"] = agg.index
        return agg.reset_index(drop=True).tail(limit)


def calc_rsi(series: pd.Series, period: int = RSI_PERIOD) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / period, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / period, adjust=False).mean()
    return (100 - (100 / (1 + gain / loss.replace(0, np.nan)))).fillna(50.0)


def calc_atr(df: pd.DataFrame, period: int = ATR_PERIOD) -> pd.Series:
    prev_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(), (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / period, adjust=False).mean()


def calc_adx(df: pd.DataFrame, period: int = ADX_PERIOD) -> pd.Series:
    up, down = df["high"].diff(), -df["low"].diff()
    p_dm = np.where((up > down) & (up > 0), up, 0.0)
    m_dm = np.where((down > up) & (down > 0), down, 0.0)
    atr = calc_atr(df, period).replace(0, np.nan)
    p_di = 100 * pd.Series(p_dm, index=df.index).ewm(alpha=1 / period, adjust=False).mean() / atr
    m_di = 100 * pd.Series(m_dm, index=df.index).ewm(alpha=1 / period, adjust=False).mean() / atr
    dx = (100 * (p_di - m_di).abs() / (p_di + m_di).replace(0, np.nan)).fillna(0.0)
    return dx.ewm(alpha=1 / period, adjust=False).mean()


def calc_supertrend(df: pd.DataFrame, period: int = SUPERTREND_PERIOD, mult: float = SUPERTREND_MULT) -> pd.Series:
    atr = calc_atr(df, period)
    hl2 = (df["high"] + df["low"]) / 2.0
    upper, lower = hl2 + mult * atr, hl2 - mult * atr
    fu, fl, trend = upper.copy(), lower.copy(), np.ones(len(df), dtype=int)
    for i in range(1, len(df)):
        fu.iloc[i] = upper.iloc[i] if (upper.iloc[i] < fu.iloc[i - 1] or df["close"].iloc[i - 1] > fu.iloc[i - 1]) else fu.iloc[i - 1]
        fl.iloc[i] = lower.iloc[i] if (lower.iloc[i] > fl.iloc[i - 1] or df["close"].iloc[i - 1] < fl.iloc[i - 1]) else fl.iloc[i - 1]
        if trend[i - 1] == 1 and df["close"].iloc[i] < fl.iloc[i]:
            trend[i] = -1
        elif trend[i - 1] == -1 and df["close"].iloc[i] > fu.iloc[i]:
            trend[i] = 1
        else:
            trend[i] = trend[i - 1]
    return pd.Series(trend, index=df.index)


def calc_daily_vwap(df: pd.DataFrame) -> float:
    today = df["dt"].iloc[-1].date()
    d = df[df["dt"].dt.date == today]
    if d.empty:
        d = df.tail(24)
    tp = (d["high"] + d["low"] + d["close"]) / 3.0
    v = d["volume"].sum()
    return float((tp * d["volume"]).sum() / v) if v > 0 else float(df["close"].iloc[-1])


def calc_vol_spike(df: pd.DataFrame) -> float:
    if len(df) < 22:
        return 1.0
    avg_vol = float(df["volume"].iloc[-21:-1].mean())
    return float(df["volume"].iloc[-1] / avg_vol) if avg_vol > 0 else 1.0


# --- 4-Source 2-Source Corroborated RSS News + Fear & Greed Breaker ---
def scan_live_news_and_fng() -> tuple[dict, int]:
    try:
        fng_val = int(requests.get("https://api.alternative.me/fng/", timeout=10).json()["data"][0]["value"])
    except Exception:
        fng_val = 50

    entries_by_src = {}
    for name, url in FEEDS:
        items = []
        try:
            for e in feedparser.parse(url).entries[:15]:
                title = e.get("title", "").strip()
                text = f"{title} {e.get('summary', '')}".lower()
                items.append({"title": title, "text": text, "rumor": any(w in text for w in RUMOR_WORDS)})
        except Exception:
            pass
        entries_by_src[name] = items

    coin_scores = {c: 0 for c in KEYWORDS}
    srcs = list(entries_by_src.keys())
    for src, items in entries_by_src.items():
        others = [it["title"] for os_ in srcs if os_ != src for it in entries_by_src[os_]]
        for it in items:
            if it["rumor"]:
                continue
            corroborated = any(SequenceMatcher(None, it["title"].lower(), o.lower()).ratio() >= 0.48 for o in others)
            if not corroborated:
                continue
            s = sum(1 for w in BULLISH_WORDS if w in it["text"]) - sum(1 for w in BEARISH_WORDS if w in it["text"])
            for coin, kws in KEYWORDS.items():
                if any(k in it["text"] for k in kws):
                    coin_scores[coin] += s
    return coin_scores, fng_val


def is_within_window(start_time_str: str, end_time_str: str, start_date_str: str = "", end_date_str: str = "") -> bool:
    now = datetime.now(IST)
    today_date = now.date()

    try:
        if start_date_str and today_date < datetime.strptime(start_date_str, "%Y-%m-%d").date():
            return False
        if end_date_str and today_date > datetime.strptime(end_date_str, "%Y-%m-%d").date():
            return False
    except Exception:
        pass

    if not start_time_str or not end_time_str:
        return True
    try:
        sh, sm = map(int, start_time_str.split(":"))
        eh, em = map(int, end_time_str.split(":"))
        cm, s_min, e_min = now.hour * 60 + now.minute, sh * 60 + sm, eh * 60 + em
        return (s_min <= cm <= e_min) if s_min <= e_min else (cm >= s_min or cm <= e_min)
    except Exception:
        return True


def record_realized_profit(state: dict, pnl_inr: float):
    if pnl_inr <= 0:
        return 0.0, 0.0
    reinvest = round(pnl_inr * PROFIT_REINVEST_PCT, 2)
    locked = round(pnl_inr - reinvest, 2)
    state["total_realized_profit_inr"] = round(state["total_realized_profit_inr"] + pnl_inr, 2)
    state["reinvestable_profit_inr"] = round(state["reinvestable_profit_inr"] + reinvest, 2)
    state["locked_profit_inr"] = round(state["locked_profit_inr"] + locked, 2)
    return reinvest, locked


def log_trade(row: list):
    exists = os.path.exists(TRADE_LEDGER)
    with open(TRADE_LEDGER, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not exists:
            w.writerow([
                "timestamp_utc", "mode", "event", "asset", "direction", "option_market",
                "expiry_date", "qty", "entry_price", "exit_price", "alloc_inr", "pnl_inr", "note",
            ])
        w.writerow(row)


# --- Trailing SL & Auto-Close Monitor ---
def monitor_open_positions(state: dict):
    still_open = []
    for pos in state["open_positions"]:
        try:
            entry = float(pos["entry_price"])
            sl_pct = float(pos.get("adaptive_sl_pct", MIN_OPT_SL_PCT))
            fx = 1.0 if pos.get("quote_currency") == "INR" else USD_INR_RATE

            sl_fill = check_hard_sl_status(pos.get("hard_sl_order_id"))
            if sl_fill and sl_fill["filled"]:
                exit_price = sl_fill["avg_price"] or pos["trailing_sl"]
                move_pct = ((exit_price - entry) / entry) * 100.0 if entry > 0 else 0.0
                est_pnl_inr = round(pos["alloc_inr"] * (move_pct / 100.0) - pos["upfront_fee_inr"], 2)
                reinv, locked = record_realized_profit(state, est_pnl_inr)
                state["used_capital_inr"] = max(0.0, state["used_capital_inr"] - pos["alloc_inr"])

                log_trade([
                    datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                    "PAPER" if DRY_RUN else "LIVE", "CLOSE", pos["asset"], pos["direction"],
                    pos["option_market"], pos["expiry_date"], pos["qty"], entry, exit_price,
                    pos["alloc_inr"], est_pnl_inr, "EXCHANGE_HARD_SL_FILLED",
                ])
                send_telegram(
                    f"🔴 *CRETA v6 CLOSED BY EXCHANGE HARD SL*\n"
                    f"Contract: `{pos['option_market']}`\n"
                    f"Exit: `₹{exit_price * fx:,.2f}` ({move_pct:+.2f}%) | Est. Net PnL: `₹{est_pnl_inr:,.2f}`\n"
                    f"Profit Split → 30% Reinvest: `₹{reinv:,.0f}` | 70% Locked Vault: `₹{locked:,.0f}`"
                )
                continue

            book = check_orderbook_depth(
                pos["option_pair"], required_qty=0.0, max_spread_pct=6.0,
                is_paper_fallback=bool(pos.get("is_paper_fallback", False)),
            )
            if not book:
                still_open.append(pos)
                continue

            curr_price = book["best_bid"]
            new_sl = curr_price * (1.0 - sl_pct / 100.0)
            if new_sl > pos["trailing_sl"]:
                pos["trailing_sl"] = round(new_sl, 4)

            hit_sl = curr_price <= pos["trailing_sl"]
            hit_tp = curr_price >= pos["target_price"]
            move_pct = ((curr_price - entry) / entry) * 100.0 if entry > 0 else 0.0

            if hit_sl or hit_tp:
                reason = "TARGET_HIT_1_2" if hit_tp else "TRAILING_SL_HIT"
                cancel_exchange_order(pos.get("hard_sl_order_id"))
                exit_price = book["best_bid"]
                res = place_limit_order_and_verify(
                    pos["option_market"], "sell", pos["qty"], exit_price,
                    ask_depth_qty=book["ask_depth_qty"], spread_pct=book["spread_pct"],
                )
                est_pnl_inr = round(pos["alloc_inr"] * (move_pct / 100.0) - pos["upfront_fee_inr"], 2)
                reinv, locked = record_realized_profit(state, est_pnl_inr)
                state["used_capital_inr"] = max(0.0, state["used_capital_inr"] - pos["alloc_inr"])

                log_trade([
                    datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                    "PAPER" if DRY_RUN else "LIVE", "CLOSE", pos["asset"], pos["direction"],
                    pos["option_market"], pos["expiry_date"], pos["qty"], entry, exit_price,
                    pos["alloc_inr"], est_pnl_inr, f"{reason} ({res['status']})",
                ])
                send_telegram(
                    f"{'🟢' if est_pnl_inr > 0 else '🔴'} *CRETA v6 AUTO-CLOSE ({reason})*\n"
                    f"Contract: `{pos['option_market']}` | Source: `OPT_BID`\n"
                    f"Exit: `₹{exit_price * fx:,.2f}` | Move: `{move_pct:+.2f}%` | Est. Net PnL: `₹{est_pnl_inr:,.2f}`\n"
                    f"Profit Split → 30% Reinvest: `₹{reinv:,.0f}` | 70% Locked Vault: `₹{locked:,.0f}`\n"
                    f"Order Status: `{res['status']}`"
                )
            else:
                still_open.append(pos)
        except Exception as e:
            print(f"[Monitor Error] {pos.get('option_market')}: {e}")
            still_open.append(pos)

    state["open_positions"] = still_open
    save_state(state)


# --- Main Execution Cycle ---
def run_cycle():
    state = load_state()
    monitor_open_positions(state)

    if not is_within_window(TRADE_START_IST, TRADE_END_IST, TRADE_START_DATE_IST, TRADE_END_DATE_IST):
        return
    if state["trades_today"] >= MAX_DAILY_TRADES or len(state["open_positions"]) >= MAX_ACTIVE_COINS:
        return

    wallet = fetch_live_wallet_inr(state)
    if wallet["remaining_inr"] < 100.0:
        send_rejection_png(
            "ALL", "CAPITAL_LIMIT",
            f"Remaining usable capital INR {wallet['remaining_inr']:.2f} is below minimum INR 100.00.",
            {
                "Total Usable": f"INR {wallet['total_usable_inr']:,.2f}",
                "Used Capital": f"INR {state['used_capital_inr']:,.2f}",
                "Locked 70%": f"INR {wallet['locked_70_inr']:,.2f}",
                "Open Trades": len(state["open_positions"]),
            },
        )
        return

    news_scores, fng_val = scan_live_news_and_fng()
    if fng_val <= FNG_EXTREME_LOW or fng_val >= FNG_EXTREME_HIGH:
        reason = f"Extreme Fear & Greed Index ({fng_val}) breached limits ({FNG_EXTREME_LOW}..{FNG_EXTREME_HIGH})."
        print(f"[Circuit Breaker] {reason} Skipping new entries.")
        send_rejection_png(
            "ALL", "CIRCUIT_BREAKER", reason,
            {
                "F&G Index": fng_val,
                "Allowed Range": f"{FNG_EXTREME_LOW + 1} - {FNG_EXTREME_HIGH - 1}",
                "Trades Today": state["trades_today"],
                "Open Trades": len(state["open_positions"]),
            },
        )
        return

    per_slot = wallet["total_usable_inr"] / MAX_ACTIVE_COINS
    risk_inr = wallet["total_usable_inr"] * (MAX_RISK_PER_TRADE_PCT / 100.0)
    now_ts = datetime.now(timezone.utc).timestamp()

    for asset, cfg in OPTIONS_ASSETS.items():
        if len(state["open_positions"]) >= MAX_ACTIVE_COINS or state["trades_today"] >= MAX_DAILY_TRADES:
            break
        if any(p["asset"] == asset for p in state["open_positions"]):
            continue
        if (now_ts - state["last_alert_ts"].get(asset, 0)) < COOLDOWN_MINUTES * 60:
            continue

        try:
            df_3m = fetch_df_safe(cfg["spot_pair"], "3m", limit=120)
            df_5m = fetch_df(cfg["spot_pair"], "5m", limit=120)
            df_15m = fetch_df(cfg["spot_pair"], "15m", limit=120)
            df_1h = fetch_df(cfg["spot_pair"], "1h", limit=80)

            st_3m = int(calc_supertrend(df_3m).iloc[-1])
            st_5m = int(calc_supertrend(df_5m).iloc[-1])
            st_15m = int(calc_supertrend(df_15m).iloc[-1])
            st_1h = int(calc_supertrend(df_1h).iloc[-1])

            adx_3m = float(calc_adx(df_3m).iloc[-1])
            adx_5m = float(calc_adx(df_5m).iloc[-1])
            adx_15m = float(calc_adx(df_15m).iloc[-1])

            rsi_3m = float(calc_rsi(df_3m["close"]).iloc[-1])
            rsi_5m = float(calc_rsi(df_5m["close"]).iloc[-1])
            rsi_15m = float(calc_rsi(df_15m["close"]).iloc[-1])

            vwap_3m = calc_daily_vwap(df_3m)
            vwap_5m = calc_daily_vwap(df_5m)
            vwap_15m = calc_daily_vwap(df_15m)

            spot = float(df_3m["close"].iloc[-1])
            atr_pct = float((calc_atr(df_5m).iloc[-1] / spot) * 100.0)

            vol_3m = calc_vol_spike(df_3m)
            vol_5m = calc_vol_spike(df_5m)
            vol_15m = calc_vol_spike(df_15m)
            vol_x = max(vol_3m, vol_5m, vol_15m)

            c_score = news_scores.get(asset, 0)

            def _lbl(v: int) -> str:
                return "BULL" if v == 1 else "BEAR"

            base_details = {
                "Spot Price": f"INR {spot * USD_INR_RATE:,.2f}",
                "VWAP 3m/5m/15m": f"{vwap_3m * USD_INR_RATE:,.0f}/{vwap_5m * USD_INR_RATE:,.0f}/{vwap_15m * USD_INR_RATE:,.0f}",
                "ST 3m/5m/15m/1h": f"{_lbl(st_3m)}/{_lbl(st_5m)}/{_lbl(st_15m)}/{_lbl(st_1h)}",
                "ADX 3m/5m/15m": f"{adx_3m:.1f}/{adx_5m:.1f}/{adx_15m:.1f} (min {ADX_MIN_TREND})",
                "RSI 3m/5m/15m": f"{rsi_3m:.1f}/{rsi_5m:.1f}/{rsi_15m:.1f}",
                "Vol 3m/5m/15m": f"{vol_3m:.2f}x/{vol_5m:.2f}x/{vol_15m:.2f}x (min {VOLUME_SPIKE_MULT}x)",
                "ATR (5m)": f"{atr_pct:.2f}% (max {MAX_ENTRY_ATR_PCT}%)",
                "News Score": c_score,
                "F&G Index": fng_val,
            }

            if atr_pct > MAX_ENTRY_ATR_PCT:
                reason = f"5m ATR {atr_pct:.2f}% exceeds IV-crush guard max {MAX_ENTRY_ATR_PCT}%."
                print(f"[IV Crush Guard] {asset} {reason}")
                send_rejection_png(asset, "IV_CRUSH_GUARD", reason, base_details)
                continue

            adaptive_sl_pct = round(max(MIN_OPT_SL_PCT, min(MAX_OPT_SL_PCT, atr_pct * 2.5)), 2)

            bull_fast = (st_3m == 1 and st_5m == 1 and spot > vwap_3m and spot > vwap_5m and max(adx_3m, adx_5m) >= ADX_MIN_TREND and 48 <= rsi_5m <= 76)
            bear_fast = (st_3m == -1 and st_5m == -1 and spot < vwap_3m and spot < vwap_5m and max(adx_3m, adx_5m) >= ADX_MIN_TREND and 24 <= rsi_5m <= 52)
            htf_bull_ok = (st_15m == 1 or st_1h == 1) and spot >= vwap_15m * 0.995
            htf_bear_ok = (st_15m == -1 or st_1h == -1) and spot <= vwap_15m * 1.005

            direction = None
            if bull_fast and htf_bull_ok and vol_x >= VOLUME_SPIKE_MULT and c_score > -2:
                direction = "CALL"
            elif bear_fast and htf_bear_ok and vol_x >= VOLUME_SPIKE_MULT and c_score < 2:
                direction = "PUT"

            if not direction:
                failed = []
                if st_3m != st_5m:
                    failed.append(f"ST 3m ({st_3m}) != ST 5m ({st_5m})")
                if not htf_bull_ok and not htf_bear_ok:
                    failed.append(f"HTF mismatch ST 15m/1h ({st_15m}/{st_1h})")
                if max(adx_3m, adx_5m) < ADX_MIN_TREND:
                    failed.append(f"Max ADX 3m/5m {max(adx_3m, adx_5m):.1f} < {ADX_MIN_TREND}")
                if vol_x < VOLUME_SPIKE_MULT:
                    failed.append(f"Max Vol {vol_x:.2f}x < {VOLUME_SPIKE_MULT}x")
                if c_score <= -2 or c_score >= 2:
                    failed.append(f"News score {c_score}")
                reason = "Multi-TF filters not aligned: " + (", ".join(failed) if failed else "mixed 3m/5m/15m/1h conditions.")
                send_rejection_png(asset, "STRATEGY_FILTER", reason, base_details)
                continue

            opt = find_best_live_option(asset, direction, spot)
            if not opt:
                reason = f"No active CoinDCX {asset} {direction} option with >= {MIN_HOURS_TO_EXPIRY}h to expiry."
                send_rejection_png(asset, "NO_VALID_OPTION", reason, {**base_details, "Direction": direction})
                continue

            greeks = estimate_option_greeks(
                spot=spot,
                strike=opt["strike_usd"],
                hours_to_expiry=opt["hours_to_expiry"],
                vol_pct=max(atr_pct * 8.0, 35.0),
                direction=direction,
            )
            opt_details = {
                **base_details,
                "Direction": direction,
                "Option Contract": opt["market"],
                "Expiry": f"{opt['expiry_date']} ({opt['hours_to_expiry']}h left)",
                "Strike": f"INR {opt['strike_usd'] * USD_INR_RATE:,.2f}",
                "Delta / Theta": f"{greeks['delta']} / -{greeks['theta_daily_pct']}%/d",
            }
            if greeks["abs_delta"] < MIN_OPTION_DELTA:
                reason = f"|Delta|={greeks['abs_delta']} is below minimum {MIN_OPTION_DELTA} (too far OTM)."
                print(f"[Greeks Guard] {opt['market']} {reason}")
                send_rejection_png(asset, "GREEKS_GUARD", reason, opt_details)
                continue

            book_pre = check_orderbook_depth(
                opt["pair"], required_qty=0.0, max_spread_pct=MAX_SPREAD_PCT,
                is_paper_fallback=bool(opt.get("is_paper_fallback", False)),
            )
            if not book_pre:
                reason = f"Order book empty or bid-ask spread > {MAX_SPREAD_PCT}% for {opt['market']}."
                send_rejection_png(asset, "SPREAD_GUARD", reason, opt_details)
                continue

            limit_price = book_pre["best_ask"]
            unit_price_inr = limit_price if opt["quote_currency"] == "INR" else (limit_price * USD_INR_RATE)

            alloc_inr = min(wallet["remaining_inr"], per_slot, risk_inr / (adaptive_sl_pct / 100.0))
            qty = calc_risk_qty(alloc_inr, unit_price_inr, opt["min_qty"], opt["max_qty"], opt["step"])
            if qty <= 0:
                reason = f"Calculated qty=0 (alloc INR {alloc_inr:,.0f} < min lot {opt['min_qty']} @ INR {unit_price_inr:,.2f})."
                send_rejection_png(asset, "QTY_SIZING", reason, opt_details)
                continue

            book = check_orderbook_depth(
                opt["pair"], required_qty=qty, max_spread_pct=MAX_SPREAD_PCT,
                is_paper_fallback=bool(opt.get("is_paper_fallback", False)),
            )
            if not book:
                reason = f"Insufficient resting ask depth or spread > {MAX_SPREAD_PCT}% for qty {qty}."
                send_rejection_png(asset, "DEPTH_GUARD", reason, {**opt_details, "Required Qty": qty})
                continue

            spot_inr = spot * USD_INR_RATE
            ok, msg_c, fee_info = validate_coindcx_trade(
                asset=asset,
                direction=direction,
                alloc_inr=alloc_inr,
                qty=qty,
                index_price_inr=spot_inr,
                est_premium_inr=unit_price_inr,
                remaining_capital_inr=wallet["remaining_inr"],
                usd_inr_rate=USD_INR_RATE,
                is_daily_expiry=opt["is_daily_expiry"],
                lifetime_notional_usdt=state["lifetime_notional_usdt"],
                daily_refunded_inr=state["daily_refunded_inr"],
                kyc_bav_verified=True,
                is_live_api=(not DRY_RUN),
                ip_bound_confirmed=IP_BOUND_CONFIRMED,
            )
            if not ok:
                send_rejection_png(asset, "COMPLIANCE_GUARD", f"Compliance check failed: {msg_c}", opt_details)
                continue

            expected_net = alloc_inr * (adaptive_sl_pct * RR_TARGET_MULT / 100.0) - fee_info["upfront_fee_inr"]
            if expected_net < MIN_NET_PROFIT_INR or (fee_info["upfront_fee_inr"] > 0 and expected_net < fee_info["upfront_fee_inr"] * MIN_REWARD_TO_FEE_MULT):
                reason = (
                    f"Expected net INR {expected_net:,.2f} below min INR {MIN_NET_PROFIT_INR:,.0f} "
                    f"or {MIN_REWARD_TO_FEE_MULT}x fee (INR {fee_info['upfront_fee_inr']:,.2f})."
                )
                send_rejection_png(asset, "PROFIT_FEE_GUARD", reason, opt_details)
                continue

            time.sleep(5)
            fresh_3m = fetch_df_safe(cfg["spot_pair"], "3m", limit=120)
            fresh_5m = fetch_df(cfg["spot_pair"], "5m", limit=120)
            expected_dir = 1 if direction == "CALL" else -1
            if int(calc_supertrend(fresh_3m).iloc[-1]) != expected_dir or int(calc_supertrend(fresh_5m).iloc[-1]) != expected_dir:
                send_rejection_png(asset, "RECONFIRM_FAILED", "3m/5m Supertrend flipped during 5s re-confirmation wait.", opt_details)
                continue

            order_res = place_limit_order_and_verify(
                opt["market"], OPTIONS_ORDER_SIDE, qty, limit_price,
                ask_depth_qty=book["ask_depth_qty"], spread_pct=book["spread_pct"],
            )
            if not order_res["filled"] or order_res["filled_qty"] <= 0:
                send_rejection_png(asset, "ORDER_NOT_FILLED", f"Limit order ended with status: {order_res['status']}", opt_details)
                continue

            filled_qty = order_res["filled_qty"]
            fill_price = order_res["avg_price"]
            sl_price = round(fill_price * (1.0 - adaptive_sl_pct / 100.0), 4)
            tp_price = round(fill_price * (1.0 + adaptive_sl_pct * RR_TARGET_MULT / 100.0), 4)
            hard_sl_id = place_exchange_hard_sl(opt["market"], filled_qty, sl_price)
            fx = 1.0 if opt["quote_currency"] == "INR" else USD_INR_RATE

            pos = {
                "asset": asset,
                "spot_pair": cfg["spot_pair"],
                "option_pair": opt["pair"],
                "quote_currency": opt["quote_currency"],
                "direction": direction,
                "option_market": opt["market"],
                "expiry_date": opt["expiry_date"],
                "qty": filled_qty,
                "entry_price": round(fill_price, 4),
                "trailing_sl": sl_price,
                "target_price": tp_price,
                "adaptive_sl_pct": adaptive_sl_pct,
                "hard_sl_order_id": hard_sl_id,
                "alloc_inr": round(alloc_inr, 2),
                "upfront_fee_inr": fee_info["upfront_fee_inr"],
                "is_paper_fallback": bool(opt.get("is_paper_fallback", False)),
            }
            state["open_positions"].append(pos)
            state["used_capital_inr"] += alloc_inr
            state["trades_today"] += 1
            state["last_alert_ts"][asset] = now_ts
            save_state(state)

            log_trade([
                datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                "PAPER" if DRY_RUN else "LIVE", "OPEN", asset, direction,
                opt["market"], opt["expiry_date"], filled_qty, fill_price, 0.0,
                round(alloc_inr, 2), 0.0, f"{order_res['status']} | SL_ID={hard_sl_id}",
            ])
            send_telegram(
                f"⚡ *CRETA v6 AUTO-{'PAPER' if DRY_RUN else 'LIVE'} FILLED*\n"
                f"Contract: `{opt['market']}` ({direction} Option | `INR`)\n"
                f"Expiry: `{opt['expiry_date']}` (`{opt['hours_to_expiry']}h` left)\n"
                f"Greeks Est: Delta `{greeks['delta']}` | Daily Theta `-{greeks['theta_daily_pct']}%`\n"
                f"Filled Qty: `{filled_qty}` @ `₹{fill_price * fx:,.2f}` (Spread `{book['spread_pct']}%` | Depth `{book['ask_depth_qty']}`)\n"
                f"Adaptive ATR SL: `{adaptive_sl_pct}%` (`₹{sl_price * fx:,.2f}`) | Hard SL ID: `{hard_sl_id}`\n"
                f"Target 1:2: `₹{tp_price * fx:,.2f}` | Locked 70% Vault: `₹{wallet['locked_70_inr']:,.0f}`"
            )
        except Exception as e:
            print(f"[Scan Error] {asset}: {e}")


if __name__ == "__main__":
    print(
        f"Starting CRETA bot v6 (BTC/ETH/SOL) | DRY_RUN={DRY_RUN} | IP_BOUND_CONFIRMED={IP_BOUND_CONFIRMED} | "
        f"Dates={TRADE_START_DATE_IST or 'ALL'}..{TRADE_END_DATE_IST or 'ALL'} | "
        f"Hours={TRADE_START_IST or '00:00'}..{TRADE_END_IST or '23:59'} IST"
    )
    start_ws_listener()
    state_init = load_state()
    auto_reconcile_positions(state_init)
    send_session_start_png(state_init)

    if "--burst-minutes" in sys.argv:
        idx = sys.argv.index("--burst-minutes")
        mins = int(sys.argv[idx + 1]) if idx + 1 < len(sys.argv) else 350
        end_ts = time.time() + mins * 60
        while time.time() < end_ts:
            run_cycle()
            if time.time() + LOOP_INTERVAL_SEC < end_ts:
                time.sleep(LOOP_INTERVAL_SEC)
            else:
                break
    elif "--once" in sys.argv:
        run_cycle()
    else:
        while True:
            run_cycle()
            time.sleep(LOOP_INTERVAL_SEC)
