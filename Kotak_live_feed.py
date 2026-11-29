import time
import threading
import pandas as pd
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from nifty_bot import (
    IST,
    PAPER_MODE,
    KOTAK_CONSUMER_KEY,
    KotakBrokerGateway,
    run_trading_bot,
    logging,
)


class KotakLiveFeedManager:
    """Streams Nifty 50 Spot & Option LTP and builds live 15-minute Spot candles."""

    def __init__(self, gateway: KotakBrokerGateway):
        self.gateway = gateway
        self.lock = threading.Lock()
        self.candles_15m = []  # List of dicts: {timestamp, open, high, low, close}
        self.current_bucket = None
        self.current_bar = None
        self.subscribed_opt_token = None

    def _bucket_start(self, dt: datetime) -> datetime:
        floored_min = (dt.minute // 15) * 15
        return dt.replace(minute=floored_min, second=0, microsecond=0)

    def on_spot_tick(self, ltp: float, tick_dt: datetime = None):
        if ltp <= 0:
            return
        now_ist = tick_dt or datetime.now(IST)
        with self.lock:
            self.gateway.latest_spot_ltp = float(ltp)
            self.gateway.last_spot_tick_ts = time.time()

            bucket = self._bucket_start(now_ist)
            if self.current_bucket is None:
                self.current_bucket = bucket
                self.current_bar = {
                    "timestamp": bucket,
                    "open": ltp,
                    "high": ltp,
                    "low": ltp,
                    "close": ltp,
                }
            elif bucket > self.current_bucket:
                self.candles_15m.append(self.current_bar)
                if len(self.candles_15m) > 120:
                    self.candles_15m.pop(0)
                self.current_bucket = bucket
                self.current_bar = {
                    "timestamp": bucket,
                    "open": ltp,
                    "high": ltp,
                    "low": ltp,
                    "close": ltp,
                }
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
            if not self.candles_15m:
                return pd.DataFrame(columns=["timestamp", "open", "high", "low", "close"])
            return pd.DataFrame(self.candles_15m)
          def start_websocket_stream(self):
        if self.gateway.paper_mode and not KOTAK_CONSUMER_KEY:
            logging.info("Paper mode active without API keys: running feed heartbeat.")
            def _heartbeat():
                while True:
                    self.gateway.last_spot_tick_ts = time.time()
                    self.gateway.last_opt_tick_ts = time.time()
                    time.sleep(1.0)
            threading.Thread(target=_heartbeat, daemon=True).start()
            return

        def _on_message(msg):
            try:
                ticks = msg if isinstance(msg, list) else msg.get("data", [msg])
                for t in ticks:
                    tk = str(t.get("tk", ""))
                    ltp = float(t.get("ltp", 0))
                    if tk == "Nifty 50" or t.get("ts") == "Nifty 50":
                        self.on_spot_tick(ltp)
                    elif self.subscribed_opt_token and tk == self.subscribed_opt_token:
                        self.on_option_tick(ltp)
            except Exception as err:
                logging.warning(f"Tick parse notice: {err}")

        self.gateway.client.on_message = _on_message
        self.gateway.client.subscribe(
            instrument_tokens=[{"instrument_token": "Nifty 50", "exchange_segment": "nse_cm"}],
            isIndex=True,
            isDepth=False,
        )
        logging.info("Subscribed to live Nifty 50 Spot WebSocket feed.")


def get_upcoming_thursday_expiries() -> list:
    """Returns upcoming Nifty weekly expiry dates (> 5 days away handled by strategy)."""
    today = datetime.now(IST).date()
    expiries = []
    for offset in range(1, 35):
        candidate = today + timedelta(days=offset)
        if candidate.weekday() == 3:  # Thursday
            expiries.append(candidate)
    return expiries


if __name__ == "__main__":
    gw = KotakBrokerGateway(paper_mode=PAPER_MODE)
    feed = KotakLiveFeedManager(gw)
    gw.connect()
    feed.start_websocket_stream()
    run_trading_bot(
        spot_candles_provider=feed.get_closed_15m_candles,
        live_expiries_provider=get_upcoming_thursday_expiries,
        gateway=gw,
    )
