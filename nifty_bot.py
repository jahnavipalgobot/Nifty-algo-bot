import threading
import os
import re
import sys
import csv
import json
import time
import fcntl
import logging
import requests
import pandas as pd
from datetime import date, datetime, time as dtime
from zoneinfo import ZoneInfo

# 0. USER CONFIGURATION & MODE SWITCH
PAPER_MODE = True  # Keep True for 6-month zero-risk paper trading
PAPER_MODE = os.environ.get("PAPER_MODE", "True").lower() == "true"

KOTAK_CONSUMER_KEY    = os.environ.get("KOTAK_CONSUMER_KEY", "")
KOTAK_CONSUMER_SECRET = os.environ.get("KOTAK_CONSUMER_SECRET", "")
KOTAK_MOBILE_NUMBER   = os.environ.get("KOTAK_MOBILE_NUMBER", "")
KOTAK_UCC             = os.environ.get("KOTAK_UCC", "")
KOTAK_MPIN            = os.environ.get("KOTAK_MPIN", "")
KOTAK_TOTP_SECRET     = os.environ.get("KOTAK_TOTP_SECRET", "")

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID   = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

# 1. EXACT STRATEGY CONSTANTS & GUARDRAIL LIMITS
IST = ZoneInfo("Asia/Kolkata")
LOT_SIZE = 65
WICK_TOLERANCE = 1.50
TARGET_RUPEES = 9800.00
EMA_PERIOD = 20
PRODUCT_TYPE = "NRML"  # Always NRML (Delivery/Normal)

STALE_TICK_MAX_SECONDS = 3.0
DAILY_MAX_LOSS_RUPEES  = -4000.00
MAX_CONSECUTIVE_ERRORS = 2
MAX_STOP_LOSSES_PER_DAY=2
MIN_EMA_GAP_PTS=3
ATR_PERIOD = 14
ATR_ON_HA = True          # True = ATR from Heikin Ashi candles, False = real candles
EMA_FLAT_LOOKBACK = 3
EMA_FLAT_ATR_MULT = 0.19   # Rule 1: EMA flat
STRETCH_ATR_MULT = 1.75    # Rule 2: stretched
SL_STEP_PTS = 28          # stop moves up every 28 points
GIVEBACK_FRACTION = 0.50  # exit if 50% of peak profit is given back

LOCK_FILE_PATH  = "bot.lock"
STATE_FILE_PATH = "active_trade.json"
CSV_LOG_PATH    = "trades_log.csv"

# 3 Distinct Intraday Sessions (IST)
S1_FIRST_ENTRY = dtime(9, 45, 0)
S1_LAST_ENTRY  = dtime(11, 15, 0)
S1_HARD_EXIT   = dtime(11, 29, 59)

S2_FIRST_ENTRY = dtime(11, 45, 0)
S2_LAST_ENTRY  = dtime(13, 15, 0)
S2_HARD_EXIT   = dtime(13, 29, 59)

S3_FIRST_ENTRY = dtime(13, 45, 0)
S3_LAST_ENTRY  = dtime(15, 0, 0)
S3_HARD_EXIT   = dtime(15, 29, 59)

# 2. GUARDRAIL #7: LOGGING, TELEGRAM & AUTO-CSV
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler("bot_runtime.log"), logging.StreamHandler(sys.stdout)],
)

def send_alert(msg: str):
    logging.info(f"ALERT: {msg}")
    tok = TELEGRAM_BOT_TOKEN.strip()
    cid = TELEGRAM_CHAT_ID.strip()
    if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
        try:
            url = f"https://api.telegram.org/bot{tok}/sendMessage"
            requests.post(url,json={"chat_id":cid,"text":msg},timeout=4)
        except Exception as e:
            logging.warning(f"Telegram send failed: {e}")

def log_trade_to_csv(row: dict):
    file_exists = os.path.isfile(CSV_LOG_PATH)
    fieldnames = [
        "Date", "Mode", "Session", "Product", "Symbol", "Side",
        "Entry_Time", "Entry_Price", "SL_Price", "SL_Pts",
        "Exit_Time", "Exit_Price", "Exit_Reason", "PnL_Rs", "Peak_Price"
    ]
    with open(CSV_LOG_PATH, mode="a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)

# 3. GUARDRAIL #1 & #2: LOCK FILE & CRASH RECOVERY
def acquire_single_instance_lock():
    lock_fp = open(LOCK_FILE_PATH, "w")
    try:
        fcntl.flock(lock_fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock_fp.write(str(os.getpid()))
        lock_fp.flush()
        return lock_fp
    except IOError:
        logging.critical("ABORT: Another instance is already running!")
        sys.exit(1)

def save_active_state(state: dict):
    tmp_path = STATE_FILE_PATH + ".tmp"
    with open(tmp_path, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp_path, STATE_FILE_PATH)

def load_active_state() -> dict:
    if os.path.exists(STATE_FILE_PATH):
        try:
            with open(STATE_FILE_PATH, "r") as f:
                data = json.load(f)
            if data.get("in_trade"):
                send_alert(f"Recovered active trade: {data.get('symbol')} @ {data.get('entry_price')}")
            return data
        except Exception:
            pass
    return {"in_trade": False}

def clear_active_state():
    save_active_state({"in_trade": False})
    # 4. CORE STRATEGY FUNCTIONS (ALL 8 RULES + 3 SESSIONS)
def get_session_tag(entry_time: dtime) -> str:
    if S1_FIRST_ENTRY <= entry_time <= S1_LAST_ENTRY:
        return "SESSION_1_0930_1130"
    elif S2_FIRST_ENTRY <= entry_time <= S2_LAST_ENTRY:
        return "SESSION_2_1130_1330"
    elif S3_FIRST_ENTRY <= entry_time <= S3_LAST_ENTRY:
        return "SESSION_3_1330_1515"
    return "OUTSIDE_SESSION"

def compute_spot_ha_ema(spot_df: pd.DataFrame) -> pd.DataFrame:
    df = spot_df.copy()
    df["ha_close"] = (df["open"] + df["high"] + df["low"] + df["close"]) / 4.0

    ha_open = [df["open"].iloc[0]]
    for i in range(1, len(df)):
        ha_open.append((ha_open[i - 1] + df["ha_close"].iloc[i - 1]) / 2.0)
    df["ha_open"] = ha_open

    df["ha_high"] = df[["high", "ha_open", "ha_close"]].max(axis=1)
    df["ha_low"]  = df[["low", "ha_open", "ha_close"]].min(axis=1)
    df["ema_20"]  = df["ha_close"].ewm(span=EMA_PERIOD, adjust=False).mean()

    if ATR_ON_HA:
        h, l, c = df["ha_high"], df["ha_low"], df["ha_close"]
    else:
        h, l, c = df["high"], df["low"], df["close"]
    pc = c.shift(1)
    tr = pd.concat([h - l, (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1)
    df["atr_14"] = tr.ewm(alpha=1 / ATR_PERIOD, adjust=False).mean()

    return df

def is_entry_window_open(entry_time: dtime) -> bool:
    entry_time = entry_time.replace(microsecond=0)
    s1_ok = S1_FIRST_ENTRY <= entry_time <= S1_LAST_ENTRY
    s2_ok = S2_FIRST_ENTRY <= entry_time <= S2_LAST_ENTRY
    s3_ok = S3_FIRST_ENTRY <= entry_time <= S3_LAST_ENTRY
    return s1_ok or s2_ok or s3_ok

def is_preload_second(now: datetime) -> bool:
    if not ((now.minute % 15 == 14) and (now.second == 30)):
        return False
    upcoming_open = (now + pd.Timedelta(seconds=30)).time()
    return is_entry_window_open(upcoming_open)

def is_candle_close_second(now: datetime) -> bool:
    return (now.minute % 15 == 14) and (now.second == 59)

def preload_itm_strikes(spot_price: float, today: date, live_expiries: list) -> dict:
    chosen_expiry = max(live_expiries)
    for exp in sorted(live_expiries):
        if (exp - today).days > 5:
            chosen_expiry = exp
            break

    base = int(spot_price // 50) * 50
    ce_strike = (base - 50) if spot_price > base else (base - 100)
    pe_strike = base + 100
    exp_tag = chosen_expiry.strftime("%d%b%y").upper()

    return {
        "expiry": chosen_expiry,
        "product_type": PRODUCT_TYPE,
        "ce_strike":ce_strike,
        "pe_strike":pe_strike,
        "CE_symbol": f"NIFTY{exp_tag}{ce_strike}CE",
        "PE_symbol": f"NIFTY{exp_tag}{pe_strike}PE",
    }

def check_entry_signal(ha_df: pd.DataFrame, next_open_time: dtime) -> str:
    if len(ha_df) < EMA_FLAT_LOOKBACK + 2 or not is_entry_window_open(next_open_time):
        return "NONE"

    bar  = ha_df.iloc[-1]
    prev = ha_df.iloc[-2]

    lower_wick = round(abs(bar["ha_open"] - bar["ha_low"]), 2)
    upper_wick = round(abs(bar["ha_high"] - bar["ha_open"]), 2)

    raw = "NONE"
    if (
        bar["ha_close"] > bar["ha_open"]
        and bar["ema_20"] > prev["ema_20"]
        and bar["ha_low"] > bar["ema_20"]
        and lower_wick <= WICK_TOLERANCE
        and (bar["ha_low"] - bar["ema_20"]) >= MIN_EMA_GAP_PTS
    ):
        raw = "BUY_CE"
    elif (
        bar["ha_close"] < bar["ha_open"]
        and bar["ema_20"] < prev["ema_20"]
        and bar["ha_high"] < bar["ema_20"]
        and upper_wick <= WICK_TOLERANCE
        and (bar["ema_20"] - bar["ha_high"]) >= MIN_EMA_GAP_PTS
    ):
        raw = "BUY_PE"

    if raw == "NONE":
        logging.info(
            f"NO SIGNAL | candle={bar.get('timestamp')} HA o={bar['ha_open']:.2f} h={bar['ha_high']:.2f} "
            f"l={bar['ha_low']:.2f} c={bar['ha_close']:.2f} ema={bar['ema_20']:.2f} prev_ema={prev['ema_20']:.2f} "
            f"lw={lower_wick:.2f} uw={upper_wick:.2f}"
        )
        return "NONE"

    atr = bar["atr_14"]
    if pd.isna(atr) or atr <= 0:
        return "NONE"

    # Rule 1: EMA flat
    ema_move = abs(bar["ema_20"] - ha_df["ema_20"].iloc[-1 - EMA_FLAT_LOOKBACK])
    if ema_move < EMA_FLAT_ATR_MULT * atr:
        logging.info(f"FILTER BLOCK {raw}: EMA flat | move={ema_move:.2f} < {EMA_FLAT_ATR_MULT}xATR({atr:.2f})")
        return "NONE"

    # Rule 2: stretched
    if raw == "BUY_CE":
        dist = bar["ha_close"] - bar["ema_20"]
    else:
        dist = bar["ema_20"] - bar["ha_close"]
    if dist > STRETCH_ATR_MULT * atr:
        logging.info(f"FILTER BLOCK {raw}: stretched | dist={dist:.2f} > {STRETCH_ATR_MULT}xATR({atr:.2f})")
        return "NONE"

    logging.info(
        f"SIGNAL OK {raw} | ema_move={ema_move:.2f} dist={dist:.2f} atr={atr:.2f} | "
        f"candle={bar.get('timestamp')} HA o={bar['ha_open']:.2f} h={bar['ha_high']:.2f} "
        f"l={bar['ha_low']:.2f} c={bar['ha_close']:.2f} ema={bar['ema_20']:.2f} prev_ema={prev['ema_20']:.2f}"
    )
    return raw

def get_stop_loss_price(entry_price: float) -> tuple:
    sl_28 = round(entry_price - 28, 2)
    if int(sl_28) % 5 == 0:
        return round(entry_price - 30, 2), 30
    return sl_28, 28

def update_trailing_stop(entry_price: float, peak_price: float, sl_price: float) -> float:
    steps = int((peak_price - entry_price) // SL_STEP_PTS)
    if steps >= 1:
        sl_price = max(sl_price, entry_price + (steps - 1) * SL_STEP_PTS)
    return round(sl_price, 2)
    
def check_exit_triggers(
    pos_type: str,
    entry_price: float,
    sl_price: float,
    ltp: float,
    now_dt: datetime,
    closed_spot_bar=None,
    peak_price=None,
):
    now_time = now_dt.time()

    if ltp > 0:
        # Exit 1: stop loss (trails up in 28-point steps)
        if ltp <= sl_price:
            return "STOP_LOSS_HIT" if sl_price < entry_price else "TRAIL_STOP_HIT"

        # Exit 2: 50% give-back, only after +28 profit
        peak = peak_price if peak_price else entry_price
        profit_at_peak = peak - entry_price
        if profit_at_peak >= SL_STEP_PTS and ltp <= peak - GIVEBACK_FRACTION * profit_at_peak:
            return "GIVEBACK_50_EXIT"

        if (ltp - entry_price) * LOT_SIZE >= TARGET_RUPEES:
            return "TARGET_9800_HIT"

    if dtime(11, 29, 59) <= now_time < dtime(11, 30, 0):
        return "HARD_EXIT_11_29_59"
    if dtime(13, 29, 59) <= now_time < dtime(13, 30, 0):
        return "HARD_EXIT_13_29_59"
    if now_time >= S3_HARD_EXIT:
        return "HARD_EXIT_15_29_59"

    if is_candle_close_second(now_dt) and closed_spot_bar is not None:
        if pos_type == "CE":
            opp_wick = round(abs(closed_spot_bar["ha_open"] - closed_spot_bar["ha_low"]), 2)
            if opp_wick > WICK_TOLERANCE:
                return "OPPOSITE_WICK_EXIT"
        elif pos_type == "PE":
            opp_wick = round(abs(closed_spot_bar["ha_high"] - closed_spot_bar["ha_open"]), 2)
            if opp_wick > WICK_TOLERANCE:
                return "OPPOSITE_WICK_EXIT"

    return None
    # 5. BROKER ADAPTER (GUARDRAILS #3 SYNC, #4 WATCHDOG, #5 SERVER SL)
class KotakBrokerGateway:
    def __init__(self, paper_mode: bool = True):
        self.paper_mode = paper_mode
        self.client = None
        self.last_spot_tick_ts = 0.0
        self.last_opt_tick_ts  = 0.0
        self.latest_spot_ltp   = 0.0
        self.latest_opt_ltp    = 0.0
        self.on_reconnect = None
        self.active_opt_token=None
        self.index_ltp=0.0
        self.index_ts=0.0
        self.api_lock = threading.Lock()

    def connect(self, force=False):
        if self.client is not None and not force:
            return
        if not KOTAK_CONSUMER_KEY or not KOTAK_TOTP_SECRET:
            logging.info("Gateway running in PAPER_MODE = True (Simulated feed).")
            return
        import pyotp
        from neo_api_client import NeoAPI
        self.client = NeoAPI(consumer_key=KOTAK_CONSUMER_KEY.strip(), environment="prod")
        totp_now = pyotp.TOTP(KOTAK_TOTP_SECRET.strip()).now()
        self.client.totp_login(
            mobile_number=KOTAK_MOBILE_NUMBER.strip(),
            ucc=KOTAK_UCC.strip(),
            totp=totp_now,
        )
        self.client.totp_validate(mpin=KOTAK_MPIN.strip())
        logging.info("Connected to Kotak Neo Live API successfully (Mode: PAPER_MODE).")
        if self.on_reconnect:
            self.on_reconnect()

    def is_feed_healthy(self, check_option: bool = False) -> bool:
        now_ts = time.time()
        if (now_ts - self.last_spot_tick_ts) > STALE_TICK_MAX_SECONDS:
            logging.warning("Guardrail #4 WATCHDOG: Spot tick stale (>3s)! Reconnecting...")
            self.connect(force=True)
            return False
        if check_option and (now_ts - self.last_opt_tick_ts) > STALE_TICK_MAX_SECONDS:
            logging.warning("Guardrail #4 WATCHDOG: Option tick stale (>3s)! Reconnecting...")
            self.connect(force=True)
            return False
        return True
    active_opt_token = None
    
    def fetch_ltp(self, token: str) -> float:
        try:
            resp = self.client.quotes(
                instrument_tokens=[{"instrument_token": str(token), "exchange_segment": "nse_fo"}],
                quote_type="ltp",
            )
            rows = resp if isinstance(resp, list) else (resp.get("data") or [])
            for r in rows:
                if str(r.get("exchange_token")) == str(token):
                    return float(r.get("ltp") or 0)
        except Exception as e:
            logging.warning(f"fetch_ltp notice: {e}")
        return 0.0
        
    def resolve_option(self, strike: int, opt_type: str, expiry_date):
        if getattr(self, "_opt_rows", None) is None:
            res = self.client.search_scrip(exchange_segment="nse_fo", symbol="NIFTY")
            rows = res if isinstance(res, list) else (res.get("data") if isinstance(res, dict) else [])
            self._opt_rows = [
                r for r in (rows or [])
                if isinstance(r, dict)
                and str(r.get("pSymbolName", "")).upper() == "NIFTY"
                and str(r.get("pOptionType", "")).upper() in ("CE", "PE")
            ]
            logging.info(f"Option list cached: {len(self._opt_rows)} NIFTY option rows")

        ref = f"NIFTY{expiry_date.strftime('%d%b%y').upper()}{int(strike)}.00{opt_type}"
        for r in self._opt_rows:
            if str(r.get("pScripRefKey", "")).upper() == ref:
                return str(r["pTrdSymbol"]), str(r["pSymbol"])

        for r in self._opt_rows:
            try:
                if str(r.get("pOptionType", "")).upper() != opt_type:
                    continue
                if int(round(float(r.get("dStrikePrice;") or 0) / 100)) != int(strike):
                    continue
                exp = datetime.utcfromtimestamp(int(r["lExpiryDate"]) + 315532800).date()
                if exp == expiry_date:
                    return str(r["pTrdSymbol"]), str(r["pSymbol"])
            except Exception:
                continue

        raise RuntimeError(
            f"Option not found: NIFTY {strike} {opt_type} {expiry_date} "
            f"(looked for {ref} among {len(self._opt_rows)} rows)"
        )  
          
    index_ltp = 0.0
    index_ts = 0.0

    def strike_reference_price(self) -> float:
        if self.index_ltp > 0 and (time.time() - self.index_ts) < 10:
            return self.index_ltp
        raise RuntimeError("Nifty index price unavailable, skipping strike selection")
        
    def has_open_broker_position(self, symbol: str) -> bool:
        if self.paper_mode:
            return False
        pos_resp = self.client.positions()
        for p in pos_resp.get("data", []):
            net_qty = int(p.get("flBuyQty", 0)) - int(p.get("flSellQty", 0))
            if p.get("trdSym") == symbol and net_qty != 0:
                return True
        return False

    def enter_nrml_with_server_sl(self, symbol: str, expected_ltp: float) -> dict:
        if self.has_open_broker_position(symbol):
            raise RuntimeError(f"Guardrail #3 BLOCK: Duplicate position detected for {symbol}")

        if self.paper_mode:
            fill_price = round(expected_ltp, 2)
            sl_price, sl_pts = get_stop_loss_price(fill_price)
            return {"fill_price": fill_price, "sl_price": sl_price, "sl_pts": sl_pts, "sl_order_id": "PAPER_SL_01"}

        buy_resp = self.client.place_order(
            exchange_segment="nse_fo",
            product=PRODUCT_TYPE,
            price="0",
            order_type="MKT",
            quantity=str(LOT_SIZE),
            validity="DAY",
            trading_symbol=symbol,
            transaction_type="B",
        )
        order_id = buy_resp.get("nOrdNo")
        time.sleep(0.4)
        fill_price = self._get_filled_price(order_id, fallback=expected_ltp)
        sl_price, sl_pts = get_stop_loss_price(fill_price)

        sl_limit = round(max(0.05, sl_price - 1.50), 2)
        sl_resp = self.client.place_order(
            exchange_segment="nse_fo",
            product=PRODUCT_TYPE,
            price=str(sl_limit),
            trigger_price=str(sl_price),
            order_type="SL",
            quantity=str(LOT_SIZE),
            validity="DAY",
            trading_symbol=symbol,
            transaction_type="S",
        )
        return {
            "fill_price": fill_price,
            "sl_price": sl_price,
            "sl_pts": sl_pts,
            "sl_order_id": sl_resp.get("nOrdNo"),
        }

    def exit_nrml_position(self, symbol: str, sl_order_id: str, expected_ltp: float) -> float:
        if self.paper_mode:
            return round(expected_ltp, 2)

        if sl_order_id:
            try:
                self.client.cancel_order(order_id=sl_order_id)
            except Exception as e:
                logging.warning(f"SL order cancel notice: {e}")

        if not self.has_open_broker_position(symbol):
            logging.info("Guardrail #3 SYNC: Position already closed on broker.")
            return expected_ltp

        sell_resp = self.client.place_order(
            exchange_segment="nse_fo",
            product=PRODUCT_TYPE,
            price="0",
            order_type="MKT",
            quantity=str(LOT_SIZE),
            validity="DAY",
            trading_symbol=symbol,
            transaction_type="S",
        )
        time.sleep(0.4)
        return self._get_filled_price(sell_resp.get("nOrdNo"), fallback=expected_ltp)

    def _get_filled_price(self, order_id: str, fallback: float) -> float:
        try:
            history = self.client.order_history(order_id=order_id)
            for item in history.get("data", []):
                if float(item.get("avgPrc", 0)) > 0:
                    return float(item["avgPrc"])
        except Exception:
            pass
        return fallback
        # 6. MAIN EXECUTION ENGINE (WITH GUARDRAIL #6 CIRCUIT BREAKER)
def run_trading_bot(spot_candles_provider, live_expiries_provider, gateway: KotakBrokerGateway):
    lock_fp = acquire_single_instance_lock()

    state = load_active_state()
    if state.get("in_trade"):
        gateway.active_opt_token = state.get("opt_token")
    preloaded_strikes = None
    daily_pnl = 0.0
    sl_hits_today=0
    kill_switch=False
    consecutive_errors = 0
    last_processed_second = None

    send_alert(f"Nifty 50 Bot Started | Mode: {'PAPER' if PAPER_MODE else 'LIVE'} | Product: {PRODUCT_TYPE}")

    try:
        while True:
            now_dt = datetime.now(IST)
            now_sec_key = now_dt.strftime("%Y-%m-%d %H:%M:%S")
            if now_sec_key == last_processed_second:
                time.sleep(0.05)
                continue
            last_processed_second = now_sec_key

            if now_dt.time() > dtime(15, 35, 0):
                logging.info("Market closed for the day. Shutting down cleanly.")
                break

            if daily_pnl <= DAILY_MAX_LOSS_RUPEES:
                if not state.get("in_trade"):
                    logging.warning(f"Guardrail #6 CIRCUIT BREAKER: Daily loss {daily_pnl:.2f} hit limit. Halted.")
                    time.sleep(5)
                    continue

            try:
                if not state.get("in_trade") and is_preload_second(now_dt):
                    if gateway.is_feed_healthy(check_option=False):
                        live_expiries = live_expiries_provider()
                        preloaded_strikes = preload_itm_strikes(gateway.latest_spot_ltp, now_dt.date(), live_expiries)
                        logging.info(f"Pre-loaded 2 ITM strikes: {preloaded_strikes}")

                if state.get("in_trade"):
                    closed_bar = None
                    if is_candle_close_second(now_dt):
                        spot_df = spot_candles_provider()
                        ha_df = compute_spot_ha_ema(spot_df)
                        closed_bar = ha_df.iloc[-1]
                    ltp_now = gateway.latest_opt_ltp
                    if ltp_now > state.get("peak_price", state["entry_price"]):
                        state["peak_price"] = ltp_now
                        state["sl_price"] = update_trailing_stop(
                            state["entry_price"], ltp_now, state["sl_price"]
                        )
                        save_active_state(state)
                    exit_reason = check_exit_triggers(
                        pos_type=state["pos_type"],
                        entry_price=state["entry_price"],
                        sl_price=state["sl_price"],
                        ltp=gateway.latest_opt_ltp,
                        now_dt=now_dt,
                        closed_spot_bar=closed_bar,
                        peak_price=state.get("peak_price", state["entry_price"]),
                    )

                    if exit_reason:
                        exit_price = gateway.exit_nrml_position(
                            symbol=state["symbol"],
                            sl_order_id=state.get("sl_order_id"),
                            expected_ltp=gateway.latest_opt_ltp,
                        )
                        pnl = round((exit_price - state["entry_price"]) * LOT_SIZE, 2)
                        daily_pnl = round(daily_pnl + pnl, 2)

                        log_trade_to_csv({
                            "Date": now_dt.strftime("%Y-%m-%d"),
                            "Mode": "PAPER" if PAPER_MODE else "LIVE",
                            "Session": state["session"],
                            "Product": PRODUCT_TYPE,
                            "Symbol": state["symbol"],
                            "Side": state["pos_type"],
                            "Entry_Time": state["entry_time"],
                            "Entry_Price": state["entry_price"],
                            "SL_Price": state["sl_price"],
                            "SL_Pts": state["sl_pts"],
                            "Exit_Time": now_dt.strftime("%H:%M:%S"),
                            "Exit_Price": exit_price,
                            "Exit_Reason": exit_reason,
                            "PnL_Rs": pnl,
                            "Peak_Price": state.get("peak_price"),
                        })
                        send_alert(
                            f"EXIT ({exit_reason}) | {state['symbol']} | "
                            f"Exit: Rs.{exit_price} | Trade P&L: Rs.{pnl:+.2f} | Day P&L: Rs.{daily_pnl:+.2f}"
                        )
                        clear_active_state()
                        state = {"in_trade": False}
                        gateway.active_opt_token=None
                        if exit_reason == "STOP_LOSS_HIT":
                            sl_hits_today += 1
                            if sl_hits_today >= MAX_STOP_LOSSES_PER_DAY:
                                kill_switch = True
                                send_alert("KILL SWITCH: 2 stop losses hit today. No more trades. Bot shutting down.")

                if not state.get("in_trade") and not kill_switch and (now_dt.minute % 15 == 0) and (now_dt.second == 0):
                    if is_entry_window_open(now_dt.time()) and gateway.is_feed_healthy(check_option=False):
                        spot_df = spot_candles_provider()
                        ha_df = compute_spot_ha_ema(spot_df)
                        sig = check_entry_signal(ha_df, now_dt.time())

                        if sig in ("BUY_CE", "BUY_PE"):
                            if not preloaded_strikes:
                                preloaded_strikes = preload_itm_strikes(
                                    gateway.strike_reference_price(), now_dt.date(), live_expiries_provider()
                                )
                            pos_type = "CE" if sig == "BUY_CE" else "PE"
                            strike = preloaded_strikes["ce_strike"] if pos_type == "CE" else preloaded_strikes["pe_strike"]
                            symbol, opt_token = gateway.resolve_option(strike, pos_type, preloaded_strikes["expiry"])
                            opt_ltp = gateway.fetch_ltp(opt_token)
                            if opt_ltp <= 0:
                                raise RuntimeError(f"No option price for {symbol}")
                            gateway.latest_opt_ltp = opt_ltp
                            order_info = gateway.enter_nrml_with_server_sl(symbol, opt_ltp)
                            gateway.active_opt_token = opt_token
                            
                            state = {
                                "in_trade": True,
                                "session": get_session_tag(now_dt.time()),
                                "pos_type": pos_type,
                                "symbol": symbol,
                                "entry_time": now_dt.strftime("%H:%M:%S"),
                                "entry_price": order_info["fill_price"],
                                "sl_price": order_info["sl_price"],
                                "sl_pts": order_info["sl_pts"],
                                "sl_order_id": order_info["sl_order_id"],
                                "peak_price": order_info["fill_price"],
                                "opt_token": opt_token,
                            }
                            save_active_state(state)
                            send_alert(
                                f"ENTRY ({state['session']}) | {symbol} ({PRODUCT_TYPE}) @ Rs.{state['entry_price']} | "
                                f"SL: Rs.{state['sl_price']} (-{state['sl_pts']} pts)"
                            )
                        preloaded_strikes = None

                consecutive_errors = 0

            except Exception as loop_err:
                consecutive_errors += 1
                logging.error(f"Loop error ({consecutive_errors}/{MAX_CONSECUTIVE_ERRORS}): {loop_err}")
                if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                    send_alert(f"CRITICAL: Bot paused after {MAX_CONSECUTIVE_ERRORS} consecutive errors: {loop_err}")
                    time.sleep(15)

            time.sleep(0.1)

    finally:
        fcntl.flock(lock_fp, fcntl.LOCK_UN)
        lock_fp.close()

print("Complete Production Bot + All 7 Safety Guardrails Ready (PAPER_MODE = True).")
import threading
from datetime import timedelta

class KotakLiveFeedManager:
    def __init__(self, gateway: KotakBrokerGateway):
        self.gateway = gateway
        self.lock = threading.Lock()
        self.candles_15m = []
        self.current_bucket = None
        self.current_bar = None
        self.fut_token = None
        self.fut_symbol = "NIFTY1!"
        self.subscribed_opt_token = None

    def _load_kotak_index_candles(self):
        client = self.gateway.client
        if client is None or not hasattr(client, "historical_data"):
            return False
        from_dt = (datetime.now(IST) - timedelta(days=15)).strftime("%Y-%m-%d")
        to_dt = datetime.now(IST).strftime("%Y-%m-%d")
        for attempt in range(3):
            try:
                resp = client.historical_data(
                    neosymbol="nse_cm|Nifty 50", interval="15min",
                    from_date=from_dt, to_date=to_dt,
                )
                data = resp.get("data") if isinstance(resp, dict) else None
                candles = data.get("candles") if isinstance(data, dict) else None
                if not candles:
                    logging.warning(f"Kotak index history gave no candles: {str(resp)[:200]}")
                    if isinstance(resp, dict) and resp.get("code") == 429:
                        time.sleep(5)
                        continue
                    return False
                cutoff = self._bucket_start(datetime.now(IST))
                out, cur = [], None
                for c in candles:
                    ts = datetime.strptime(c[0], "%Y-%m-%dT%H:%M:%S%z").astimezone(IST)
                    ts = ts.replace(second=0, microsecond=0)
                    bar = {"timestamp": ts, "open": float(c[1]), "high": float(c[2]),
                           "low": float(c[3]), "close": float(c[4])}
                    if ts == cutoff:
                        cur = bar
                    elif ts < cutoff:
                        out.append(bar)
                if len(out) < 50:
                    logging.warning(f"Kotak index history too short ({len(out)} candles)")
                    return False
                self.candles_15m = out[-300:]
                if cur is not None:
                    self.current_bucket = cutoff
                    self.current_bar = cur
                logging.info(f"Loaded {len(self.candles_15m)} Nifty 50 INDEX 15m candles from Kotak "
                             f"(last closed: {self.candles_15m[-1]['timestamp']}, forming candle adopted: {cur is not None})")
                return True
            except Exception as e:
                logging.warning(f"Kotak index history notice (try {attempt + 1}/3): {e}")
                time.sleep(5)
        return False
        
    def _preload_300_futures_candles(self):
        if self._load_kotak_index_candles():
            return
        if self.fut_token and hasattr(self.gateway.client, "historical_data"):
            try:
                from_dt = (datetime.now(IST) - timedelta(days=15)).strftime("%Y-%m-%d")
                to_dt = datetime.now(IST).strftime("%Y-%m-%d")
                resp = self.gateway.client.historical_data(
                    neosymbol=f"nse_fo|{self.fut_token}",
                    interval="15min",
                    from_date=from_dt,
                    to_date=to_dt,
                )
                rows = resp if isinstance(resp, list) else resp.get("data", [])
                if rows:
                    self.candles_15m = []
                    for r in rows[-300:]:
                        raw_ts = pd.to_datetime(r.get("time") or r.get("datetime"))
                        ts = raw_ts.tz_localize(IST) if raw_ts.tzinfo is None else raw_ts.tz_convert(IST)
                        self.candles_15m.append({
                            "timestamp": ts.replace(second=0, microsecond=0),
                            "open": float(r["open"]),
                            "high": float(r["high"]),
                            "low": float(r["low"]),
                            "close": float(r["close"]),
                        })
                    logging.info(f"Loaded {len(self.candles_15m)} PURE Nifty Futures 15m candles from Kotak Neo!")
                    return
            except Exception as e:
                logging.warning(f"Kotak Futures historical endpoint notice: {e}")

        try:
            url = "https://query1.finance.yahoo.com/v8/finance/chart/%5ENSEI?interval=15m&range=10d"
            r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=8).json()
            res = r["chart"]["result"][0]
            ts_list = res["timestamp"]
            q = res["indicators"]["quote"][0]
            raw = []
            for i in range(max(0, len(ts_list) - 300), len(ts_list)):
                if q["close"][i] is None:
                    continue
                ts = datetime.fromtimestamp(ts_list[i], tz=IST).replace(second=0, microsecond=0)
                raw.append({"timestamp": ts, "open": float(q["open"][i]), "high": float(q["high"][i]), "low": float(q["low"][i]), "close": float(q["close"][i])})
            raw=[c for c in raw if c["timestamp"]<self._bucket_start(datetime.now(IST))]
            if raw:
                spot_ref = raw[-1]["close"]
                fut_ref = self.gateway.latest_spot_ltp if self.gateway.latest_spot_ltp > 0 else spot_ref
                basis = 0.0
                self.candles_15m = [{
                    "timestamp": c["timestamp"],
                    "open": round(c["open"] + basis, 2),
                    "high": round(c["high"] + basis, 2),
                    "low": round(c["low"] + basis, 2),
                    "close": round(c["close"] + basis, 2),
                } for c in raw]
                logging.info(f"Loaded {len(self.candles_15m)} Futures-aligned 15m candles (basis={basis:+.2f} pts).")
        except Exception as e:
            logging.warning(f"Futures historical warm-up notice: {e}")

    def _bucket_start(self, dt: datetime) -> datetime:
        return dt.replace(minute=(dt.minute // 15) * 15, second=0, microsecond=0)

    def on_spot_tick(self, ltp: float, tick_dt: datetime = None):
        if ltp <= 0:
            return
        now_ist = tick_dt or datetime.now(IST)
        if not (dtime(9, 15) <= now_ist.time() < dtime(15, 30)):
            return
        with self.lock:
            self.gateway.latest_spot_ltp = float(ltp)
            self.gateway.last_spot_tick_ts = time.time()
            bucket = self._bucket_start(now_ist)
            if self.current_bucket is None or bucket > self.current_bucket:
                if self.current_bar is not None:
                    self.candles_15m.append(self.current_bar)
                    if len(self.candles_15m) > 350:
                        self.candles_15m.pop(0)
                self.current_bucket = bucket
                self.current_bar = {"timestamp": bucket, "open": ltp, "high": ltp, "low": ltp, "close": ltp}
            else:
                self.current_bar["high"] = max(self.current_bar["high"], ltp)
                self.current_bar["low"] = min(self.current_bar["low"], ltp)
                self.current_bar["close"] = ltp

    def on_option_tick(self, ltp: float):
        if ltp <= 0:
            return
        with self.lock:
            self.gateway.latest_opt_ltp = float(ltp)
            self.gateway.last_opt_tick_ts = time.time()

    def get_closed_15m_candles(self) -> pd.DataFrame:
        with self.lock:
            bars = list(self.candles_15m)
            if self.current_bar is not None and self.current_bucket is not None:
                bucket_end = self.current_bucket + timedelta(minutes=15)
                if datetime.now(IST) >= bucket_end - timedelta(seconds=2):
                    bars.append(self.current_bar)
            if not bars:
                return pd.DataFrame(columns=["timestamp", "open", "high", "low", "close"])
            return pd.DataFrame(bars)

    def _resolve_active_nifty_future(self):
        try:
            res = self.gateway.client.search_scrip(exchange_segment="nse_fo", symbol="NIFTY")
            rows = res if isinstance(res, list) else res.get("data", [])
            futs = [r for r in rows
                    if str(r.get("pInstType", "")).upper() == "FUTIDX"
                    and re.fullmatch(r"NIFTY\d{2}[A-Z]{3}FUT", str(r.get("pTrdSymbol", "")))]
            futs.sort(key=lambda r: int(r.get("lExpiryDate", 9999999999)))
            if futs:
                self.fut_token = str(futs[0].get("pSymbol"))
                self.fut_symbol = str(futs[0].get("pTrdSymbol", "NIFTY_FUT"))
                logging.info(f"Resolved Current-Month Nifty Future: {self.fut_symbol} (token={self.fut_token})")
        except Exception as e:
            logging.warning(f"Nifty Future lookup fallback to Spot index: {e}")

    def subscribe_option_strike(self, strike: int, opt_type: str, expiry_date):
        if not KOTAK_CONSUMER_KEY or not KOTAK_TOTP_SECRET:
            return
        try:
            exp_str = expiry_date.strftime("%d%b%Y").upper()
            res = self.gateway.client.search_scrip(
                exchange_segment="nse_fo", symbol="NIFTY",
                expiry=exp_str, option_type=opt_type, strike_price=str(strike)
            )
            rows = res if isinstance(res, list) else res.get("data", [])
            if rows:
                tok = str(rows[0].get("pSymbol"))
                if tok != self.subscribed_opt_token:
                    self.subscribed_opt_token = tok
                    self.gateway.client.subscribe(
                        instrument_tokens=[{"instrument_token": tok, "exchange_segment": "nse_fo"}],
                        isIndex=False, isDepth=False,
                    )
                    logging.info(f"Subscribed LIVE Option LTP: NIFTY {strike} {opt_type} ({exp_str})")
        except Exception as e:
            logging.warning(f"Option LTP subscription notice: {e}")

    def start_websocket_stream(self):
        if not KOTAK_CONSUMER_KEY or not KOTAK_TOTP_SECRET:
            def _heartbeat():
                while True:
                    self.gateway.last_spot_tick_ts = time.time()
                    self.gateway.last_opt_tick_ts = time.time()
                    time.sleep(1.0)
            threading.Thread(target=_heartbeat, daemon=True).start()
            return

        self._resolve_active_nifty_future()
        threading.Thread(target=self._poll_quotes_loop,daemon=True).start()
        threading.Thread(target=self._poll_index_loop,daemon=True).start()
        time.sleep(3)
        self._preload_300_futures_candles()
        _tok = None
        try:
            _base = int(self.gateway.index_ltp // 50) * 50
            _exp = get_upcoming_tuesday_expiries()[0]
            _sym, _tok = self.gateway.resolve_option(_base, "CE", _exp)
            logging.info(f"OPT CHECK OK: {_sym} token={_tok} price={self.gateway.fetch_ltp(_tok)}")
        except Exception as e:
            logging.warning(f"OPT CHECK failed: {e}")
        try:
            self.start_debug_stream(_tok)
        except Exception as e:
            logging.warning(f"STREAM debug failed: {e}")

    def start_debug_stream(self, opt_token=None):
        self._dbg_count = 0
        def _on_message(msg):
            try:
                self._dbg_count += 1
                if self._dbg_count <= 12:
                    logging.info(f"STREAM RAW #{self._dbg_count}: {str(msg)[:400]}")
                elif self._dbg_count % 100 == 0:
                    logging.info(f"STREAM count={self._dbg_count}")
            except Exception:
                pass
        c = self.gateway.client
        c.on_message = _on_message
        c.on_error = lambda e: logging.info(f"STREAM error: {e}")
        c.on_close = lambda m: logging.info(f"STREAM closed: {m}")
        c.on_open = lambda m: logging.info(f"STREAM open: {m}")
        c.subscribe(instrument_tokens=[{"instrument_token": "Nifty 50", "exchange_segment": "nse_cm"}],
                    isIndex=True, isDepth=False)
        logging.info("STREAM: subscribed to Nifty 50 index (listen only)")
        if opt_token:
            c.subscribe(instrument_tokens=[{"instrument_token": str(opt_token), "exchange_segment": "nse_fo"}],
                        isIndex=False, isDepth=False)
            logging.info(f"STREAM: subscribed to option token {opt_token} (listen only)")
            
    def attach_and_subscribe(self):
        def _on_message(msg):
            try:
                ticks = msg if isinstance(msg, list) else msg.get("data", [msg])
                for t in ticks:
                    tk = str(t.get("tk", ""))
                    ltp = float(t.get("ltp", 0))
                    if self.fut_token and tk == self.fut_token:
                        self.on_spot_tick(ltp)
                    elif not self.fut_token and (tk == "Nifty 50" or t.get("ts") == "Nifty 50"):
                        self.on_spot_tick(ltp)
                    elif self.subscribed_opt_token and tk == self.subscribed_opt_token:
                        self.on_option_tick(ltp)
            except Exception as err:
                logging.warning(f"Tick parse notice: {err}")

        c = self.gateway.client
        c.on_message = _on_message
        c.on_error = lambda e: logging.warning(f"WS error: {e}")
        c.on_close = lambda m: logging.warning(f"WS closed: {m}")
        c.on_open = lambda m: logging.info("WS open")

        if self.fut_token:
            c.subscribe(
                instrument_tokens=[{"instrument_token": self.fut_token, "exchange_segment": "nse_fo"}],
                isIndex=False, isDepth=False,
            )
            logging.info(f"Subscribed to LIVE Current-Month Nifty Futures feed: {self.fut_symbol}!")
        else:
            c.subscribe(
                instrument_tokens=[{"instrument_token": "Nifty 50", "exchange_segment": "nse_cm"}],
                isIndex=True, isDepth=False,
            )
            logging.info("Subscribed to LIVE Nifty 50 Spot fallback feed.")
    def _poll_quotes_loop(self):
        logged_sample = False
        while True:
            try:
                self.subscribed_opt_token=self.gateway.active_opt_token
                toks = []
                if self.fut_token:
                    toks.append({"instrument_token": self.fut_token, "exchange_segment": "nse_fo"})
                if self.subscribed_opt_token:
                    toks.append({"instrument_token": self.subscribed_opt_token, "exchange_segment": "nse_fo"})
                if toks:
                    with self.gateway.api_lock:
                        resp = self.gateway.client.quotes(instrument_tokens=toks, quote_type="ltp")
                    if not logged_sample:
                        logging.info(f"QUOTES sample: {str(resp)[:400]}")
                        logged_sample = True
                    rows = resp if isinstance(resp, list) else (resp.get("data") or resp.get("message") or [])
                    for r in rows:
                        tk = str(r.get("instrument_token") or r.get("exchange_token") or "")
                        ltp = float(r.get("ltp") or r.get("last_traded_price") or 0)
                        if self.fut_token and tk == self.fut_token:
                            pass
                        elif self.subscribed_opt_token and tk == self.subscribed_opt_token:
                            self.on_option_tick(ltp)
            except Exception as e:
                logging.warning(f"Quotes poll notice: {e}")
            time.sleep(2.0)

    def _poll_index_loop(self):
        logged = False
        while True:
            try:
                with self.gateway.api_lock:
                    resp = self.gateway.client.quotes(
                    instrument_tokens=[{"instrument_token": "Nifty 50", "exchange_segment": "nse_cm"}],
                    quote_type="ltp",
                )
                if not logged:
                    logging.info(f"INDEX sample: {str(resp)[:300]}")
                    logged = True
                rows = resp if isinstance(resp, list) else (resp.get("data") or [])
                for r in rows:
                    ltp = float(r.get("ltp") or 0)
                    if ltp > 0:
                        self.gateway.index_ltp = ltp
                        self.gateway.index_ts = time.time()
                        self.on_spot_tick(ltp)
                        break
            except Exception as e:
                logging.warning(f"Index poll notice: {e}")
            time.sleep(2.0)
def get_upcoming_tuesday_expiries() -> list:
    today = datetime.now(IST).date()
    return [today + timedelta(days=d) for d in range(1, 35) if (today + timedelta(days=d)).weekday() == 1]

if __name__ == "__main__":
    gw = KotakBrokerGateway(paper_mode=PAPER_MODE)
    feed = KotakLiveFeedManager(gw)
    gw.connect()
    feed.start_websocket_stream()
    run_trading_bot(
        spot_candles_provider=feed.get_closed_15m_candles,
        live_expiries_provider=get_upcoming_tuesday_expiries,
        gateway=gw,
    )
