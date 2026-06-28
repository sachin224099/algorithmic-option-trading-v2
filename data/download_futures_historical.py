import argparse
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterable, List, Optional

import pandas as pd


project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from core.config_loader import Config
from data.historic_data import get_historical_data
from data.zerodha_client import ZerodhaClient


TIMEFRAME_ALIASES = {
    "1m": "minute",
    "minute": "minute",
    "1minute": "minute",
    "3m": "3minute",
    "3minute": "3minute",
    "5m": "5minute",
    "5minute": "5minute",
    "10m": "10minute",
    "10minute": "10minute",
    "15m": "15minute",
    "15minute": "15minute",
    "30m": "30minute",
    "30minute": "30minute",
    "60m": "60minute",
    "60minute": "60minute",
    "1h": "60minute",
    "day": "day",
    "1d": "day",
    "daily": "day",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download and save historical futures OHLC/OI data from Zerodha."
    )
    parser.add_argument(
        "--timeframe",
        required=True,
        help="Candle timeframe. Examples: 1m, 5m, 15m, 30m, 60m, day",
    )
    parser.add_argument(
        "--start-date",
        required=True,
        help="Start date/time in 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM:SS' format.",
    )
    parser.add_argument(
        "--end-date",
        required=True,
        help="End date/time in 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM:SS' format.",
    )
    parser.add_argument(
        "--symbols",
        nargs="*",
        help="Optional stock symbols filter. Example: --symbols RELIANCE SBIN",
    )
    parser.add_argument(
        "--output",
        help="Optional output directory path. Default is 'historical data'.",
    )
    parser.add_argument(
        "--pause-seconds",
        type=float,
        default=0.35,
        help="Pause between API calls to reduce rate-limit pressure. Default: 0.35",
    )
    return parser.parse_args()


def normalize_timeframe(timeframe: str) -> str:
    normalized = TIMEFRAME_ALIASES.get(timeframe.strip().lower())
    if not normalized:
        valid = ", ".join(sorted(TIMEFRAME_ALIASES.keys()))
        raise ValueError(f"Unsupported timeframe '{timeframe}'. Valid values: {valid}")
    return normalized


def parse_datetime(value: str, is_end: bool = False) -> datetime:
    formats = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d")
    for fmt in formats:
        try:
            parsed = datetime.strptime(value, fmt)
            if fmt == "%Y-%m-%d" and is_end:
                return parsed.replace(hour=23, minute=59, second=59)
            return parsed
        except ValueError:
            continue
    raise ValueError(
        f"Invalid date format '{value}'. Use 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM:SS'."
    )


def get_chunk_size(interval: str) -> timedelta:
    if interval == "day":
        return timedelta(days=365)
    return timedelta(days=55)


def build_ranges(start_date: datetime, end_date: datetime, interval: str) -> List[tuple]:
    chunk_size = get_chunk_size(interval)
    ranges = []
    current_start = start_date

    while current_start <= end_date:
        current_end = min(current_start + chunk_size, end_date)
        ranges.append((current_start, current_end))
        current_start = current_end + timedelta(seconds=1)

    return ranges


def ensure_ist_datetime(series: pd.Series) -> pd.Series:
    series = pd.to_datetime(series)
    try:
        if series.dt.tz is None:
            return series.dt.tz_localize("Asia/Kolkata")
        return series.dt.tz_convert("Asia/Kolkata")
    except AttributeError:
        return series


def filter_futures_master(futures_master: pd.DataFrame, symbols: Optional[Iterable[str]]) -> pd.DataFrame:
    if not symbols:
        return futures_master.copy()

    requested = {symbol.strip().upper() for symbol in symbols if symbol.strip()}
    filtered = futures_master[futures_master["symbol"].astype(str).str.upper().isin(requested)].copy()

    if filtered.empty:
        raise ValueError(f"No futures instruments found for symbols: {sorted(requested)}")

    return filtered


def fetch_symbol_history(
    kite,
    row: pd.Series,
    interval: str,
    start_date: datetime,
    end_date: datetime,
    pause_seconds: float,
) -> pd.DataFrame:
    frames = []
    instrument_token = int(row["instrument_token"])

    for chunk_start, chunk_end in build_ranges(start_date, end_date, interval):
        chunk_df = get_historical_data(
            kite=kite,
            instrument_token=instrument_token,
            from_date=chunk_start,
            to_date=chunk_end,
            interval=interval,
            oi=True,
        )

        if chunk_df is not None and not chunk_df.empty:
            frames.append(chunk_df)

        if pause_seconds > 0:
            time.sleep(pause_seconds)

    if not frames:
        return pd.DataFrame()

    symbol_df = pd.concat(frames, ignore_index=True).drop_duplicates(subset=["date"])
    symbol_df["date"] = ensure_ist_datetime(symbol_df["date"])
    symbol_df["symbol"] = row["symbol"]
    symbol_df["futures_symbol"] = row["futures_symbol"]
    symbol_df["instrument_token"] = instrument_token
    symbol_df["expiry"] = pd.to_datetime(row["expiry"]).date().isoformat()
    symbol_df["lot_size"] = int(row["lot_size"])

    expected_columns = [
        "date",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "oi",
        "symbol",
        "futures_symbol",
        "instrument_token",
        "expiry",
        "lot_size",
    ]

    if "oi" not in symbol_df.columns:
        symbol_df["oi"] = pd.NA
    if "volume" not in symbol_df.columns:
        symbol_df["volume"] = pd.NA

    return symbol_df[expected_columns]


def default_output_dir() -> str:
    output_dir = "historical data"
    os.makedirs(output_dir, exist_ok=True)
    return output_dir


def build_symbol_output_path(
    output_dir: str,
    symbol: str,
    futures_symbol: str,
    interval: str,
    start_date: datetime,
    end_date: datetime,
) -> str:
    start_label = start_date.strftime("%Y%m%d")
    end_label = end_date.strftime("%Y%m%d")
    safe_futures_symbol = str(futures_symbol).replace("\\", "_").replace("/", "_")
    file_name = f"{symbol}_{safe_futures_symbol}_{interval}_{start_label}_{end_label}.csv"
    return os.path.join(output_dir, file_name)


def main() -> None:
    args = parse_args()

    interval = normalize_timeframe(args.timeframe)
    start_date = parse_datetime(args.start_date)
    end_date = parse_datetime(args.end_date, is_end=True)

    if start_date > end_date:
        raise ValueError("start-date must be earlier than or equal to end-date.")

    config = Config()
    zerodha_client = ZerodhaClient(config)
    kite = zerodha_client.get_kite()
    futures_master = filter_futures_master(zerodha_client.futures_master, args.symbols)

    total_symbols = len(futures_master)
    output_dir = args.output or default_output_dir()
    os.makedirs(output_dir, exist_ok=True)
    files_written = 0
    total_rows = 0

    print(f"Downloading {interval} futures data for {total_symbols} instrument(s)")
    print(f"Date range: {start_date} to {end_date}")
    print(f"Output directory: {output_dir}")

    for index, (_, row) in enumerate(futures_master.iterrows(), start=1):
        symbol = row["symbol"]
        futures_symbol = row["futures_symbol"]
        print(f"[{index}/{total_symbols}] Fetching {symbol} ({futures_symbol})")

        try:
            symbol_df = fetch_symbol_history(
                kite=kite,
                row=row,
                interval=interval,
                start_date=start_date,
                end_date=end_date,
                pause_seconds=args.pause_seconds,
            )
        except Exception as exc:
            print(f"Failed for {symbol}: {exc}")
            continue

        if symbol_df.empty:
            print(f"No candles returned for {symbol}")
            continue

        symbol_df = symbol_df.sort_values("date").reset_index(drop=True)
        symbol_df = symbol_df.rename(columns={"date": "date_time"})
        output_path = build_symbol_output_path(
            output_dir=output_dir,
            symbol=symbol,
            futures_symbol=futures_symbol,
            interval=interval,
            start_date=start_date,
            end_date=end_date,
        )
        symbol_df.to_csv(output_path, index=False)
        files_written += 1
        total_rows += len(symbol_df)
        print(f"Saved {len(symbol_df)} rows to {output_path}")

    if files_written == 0:
        print("No historical futures data downloaded.")
        return

    print(f"Saved {total_rows} rows across {files_written} file(s)")
    print("Columns:")
    print("date_time, open, high, low, close, volume, oi, symbol, futures_symbol, instrument_token, expiry, lot_size")


if __name__ == "__main__":
    main()
