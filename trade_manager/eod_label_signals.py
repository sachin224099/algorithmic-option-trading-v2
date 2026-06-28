import argparse
import sys
from datetime import datetime, time
from pathlib import Path
from typing import Dict, Optional

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from core.config_loader import Config
from data.zerodha_client import ZerodhaClient
from trade_manager.database import TradeDatabase


MARKET_CLOSE_TIME = time(15, 30)
LABEL_SOURCE = "eod_minute_v1"


def _parse_timestamp(value: Optional[str]) -> Optional[pd.Timestamp]:
    if value is None:
        return None

    ts = pd.Timestamp(value)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("Asia/Kolkata").tz_localize(None)
    return ts


def _fetch_minute_data(kite, instrument_token: int, from_date: datetime, to_date: datetime) -> pd.DataFrame:
    data = kite.historical_data(
        instrument_token=instrument_token,
        from_date=from_date,
        to_date=to_date,
        interval="minute"
    )

    if not data:
        return pd.DataFrame(columns=["date", "open", "high", "low", "close", "volume"])

    df = pd.DataFrame(data)
    df["date"] = pd.to_datetime(df["date"])
    if getattr(df["date"].dt, "tz", None) is not None:
        df["date"] = df["date"].dt.tz_convert("Asia/Kolkata").dt.tz_localize(None)

    return df.sort_values("date").reset_index(drop=True)


def _calculate_return_eod(signal: str, entry_price: float, eod_close: float) -> Optional[float]:
    if entry_price in (None, 0) or eod_close is None:
        return None

    if signal == "CE":
        return round(((eod_close - entry_price) / entry_price) * 100, 4)
    if signal == "PE":
        return round(((entry_price - eod_close) / entry_price) * 100, 4)
    return None


def _calculate_mfe_mae(signal: str, entry_price: float, minute_df: pd.DataFrame) -> tuple[Optional[float], Optional[float]]:
    if entry_price in (None, 0) or minute_df.empty:
        return None, None

    if signal == "CE":
        mfe_pct = ((minute_df["high"].max() - entry_price) / entry_price) * 100
        mae_pct = ((minute_df["low"].min() - entry_price) / entry_price) * 100
    else:
        mfe_pct = ((entry_price - minute_df["low"].min()) / entry_price) * 100
        mae_pct = ((entry_price - minute_df["high"].max()) / entry_price) * 100

    return round(mfe_pct, 4), round(mae_pct, 4)


def _resolve_target_stop_loss(
    signal: str,
    target_price: float,
    stop_loss_price: float,
    minute_df: pd.DataFrame
) -> Dict[str, Optional[object]]:
    for _, candle in minute_df.iterrows():
        candle_time = pd.Timestamp(candle["date"]).isoformat()
        high = candle["high"]
        low = candle["low"]

        if signal == "CE":
            target_hit = high >= target_price
            sl_hit = low <= stop_loss_price
        else:
            target_hit = low <= target_price
            sl_hit = high >= stop_loss_price

        if target_hit and sl_hit:
            return {
                "label_status": "AMBIGUOUS",
                "target_hit": 1,
                "sl_hit": 1,
                "hit_first": "AMBIGUOUS",
                "hit_time": candle_time,
                "exit_price": None,
                "exit_reason": "AMBIGUOUS",
            }

        if target_hit:
            return {
                "label_status": "LABELED",
                "target_hit": 1,
                "sl_hit": 0,
                "hit_first": "TARGET",
                "hit_time": candle_time,
                "exit_price": target_price,
                "exit_reason": "TARGET",
            }

        if sl_hit:
            return {
                "label_status": "LABELED",
                "target_hit": 0,
                "sl_hit": 1,
                "hit_first": "STOP_LOSS",
                "hit_time": candle_time,
                "exit_price": stop_loss_price,
                "exit_reason": "STOP_LOSS",
            }

    return {
        "label_status": "LABELED",
        "target_hit": 0,
        "sl_hit": 0,
        "hit_first": "NONE",
        "hit_time": None,
        "exit_price": float(minute_df.iloc[-1]["close"]) if not minute_df.empty else None,
        "exit_reason": "EOD_EXIT",
    }


def _build_label_update(signal_label: Dict[str, object], minute_df: pd.DataFrame) -> Dict[str, Optional[object]]:
    entry_price = signal_label.get("entry_reference_price")
    target_price = signal_label.get("target_price")
    stop_loss_price = signal_label.get("stop_loss_price")
    signal = signal_label.get("signal")

    if minute_df.empty:
        return {
            "label_source": LABEL_SOURCE,
            "label_status": "NO_DATA",
            "target_hit": None,
            "sl_hit": None,
            "hit_first": None,
            "hit_time": None,
            "exit_price": None,
            "exit_reason": "NO_DATA",
            "return_eod": None,
            "mfe_pct": None,
            "mae_pct": None,
            "labeled_at": datetime.now().isoformat(),
        }

    hit_update = _resolve_target_stop_loss(signal, target_price, stop_loss_price, minute_df)
    eod_close = float(minute_df.iloc[-1]["close"])
    return_eod = _calculate_return_eod(signal, entry_price, eod_close)
    mfe_pct, mae_pct = _calculate_mfe_mae(signal, entry_price, minute_df)

    hit_update.update({
        "label_source": LABEL_SOURCE,
        "return_eod": return_eod,
        "mfe_pct": mfe_pct,
        "mae_pct": mae_pct,
        "labeled_at": datetime.now().isoformat(),
    })
    return hit_update


def label_pending_signals(target_date: Optional[str] = None, limit: Optional[int] = None, dry_run: bool = False):
    config = Config()
    db = TradeDatabase()
    zerodha_client = ZerodhaClient(config)
    kite = zerodha_client.get_kite()

    try:
        pending_labels = db.get_pending_signal_labels()

        if target_date:
            target_day = pd.Timestamp(target_date).date()
            pending_labels = [
                row for row in pending_labels
                if _parse_timestamp(row.get("candle_close_time")) is not None
                and _parse_timestamp(row.get("candle_close_time")).date() == target_day
            ]

        if limit is not None:
            pending_labels = pending_labels[:limit]

        if not pending_labels:
            print("No pending signal labels found")
            return

        processed_count = 0
        for row in pending_labels:
            signal_id = row["signal_id"]
            instrument_token = row.get("instrument_token")
            candle_close_time = _parse_timestamp(row.get("candle_close_time"))

            if instrument_token is None or candle_close_time is None:
                update = {
                    "label_source": LABEL_SOURCE,
                    "label_status": "NO_DATA",
                    "exit_reason": "MISSING_REFERENCE",
                    "labeled_at": datetime.now().isoformat(),
                }
                if not dry_run:
                    db.update_signal_label(signal_id, update)
                processed_count += 1
                continue

            session_end = datetime.combine(candle_close_time.date(), MARKET_CLOSE_TIME)
            if candle_close_time >= session_end:
                update = {
                    "label_source": LABEL_SOURCE,
                    "label_status": "NO_DATA",
                    "exit_reason": "NO_EOD_WINDOW",
                    "labeled_at": datetime.now().isoformat(),
                }
                if not dry_run:
                    db.update_signal_label(signal_id, update)
                processed_count += 1
                continue

            minute_df = _fetch_minute_data(
                kite,
                instrument_token,
                candle_close_time.to_pydatetime(),
                session_end
            )
            if not minute_df.empty:
                minute_df = minute_df[minute_df["date"] >= candle_close_time].reset_index(drop=True)

            update = _build_label_update(row, minute_df)
            if not dry_run:
                db.update_signal_label(signal_id, update)

            processed_count += 1
            print(
                f"Labeled {row.get('symbol')} {row.get('signal')} "
                f"({signal_id}) -> {update.get('exit_reason')} [{update.get('label_status')}]"
            )

        print(f"Processed {processed_count} signal label(s)")
    finally:
        db.close()


def main():
    parser = argparse.ArgumentParser(description="Label pending signal events using EOD 1-minute futures data.")
    parser.add_argument("--date", help="Only label signals from this date (YYYY-MM-DD).")
    parser.add_argument("--limit", type=int, help="Process only the first N pending labels.")
    parser.add_argument("--dry-run", action="store_true", help="Compute labels without updating the DB.")
    args = parser.parse_args()

    label_pending_signals(
        target_date=args.date,
        limit=args.limit,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
