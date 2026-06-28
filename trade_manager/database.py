"""
Database module for trade_manager.
Handles SQLite database operations for open_orders and open_positions tables.
"""

import json
import sqlite3
import os
from datetime import datetime
from typing import Dict, List, Optional, Any

from target_stoploss.target_stop_loss_calculator import calculate_target_stop_loss_fixed_percentage


class TradeDatabase:
    """Manages SQLite database for trade orders and positions."""

    def __init__(self, db_path: str = "trade_manager/trades.db"):
        """
        Initialize database connection.
        
        Args:
            db_path: Path to SQLite database file
        """
        self.db_path = db_path
        # Create directory if it doesn't exist
        db_dir = os.path.dirname(db_path)
        if db_dir:  # Only create directory if path contains a directory
            os.makedirs(db_dir, exist_ok=True)
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.create_tables()

    def create_tables(self):
        """Create trading lifecycle tables and immutable signal event table."""
        cursor = self.conn.cursor()

        # Create open_orders table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS open_orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_status TEXT NOT NULL DEFAULT 'open',
                signal_id TEXT,
                signal_timestamp TEXT,
                symbol TEXT,
                futures_symbol TEXT,
                strategy TEXT,
                instrument_token INTEGER,
                expiry TEXT,
                lot_size INTEGER,
                signal TEXT,
                close REAL,
                volume_spike_ratio REAL,
                price_change_pct REAL,
                oi_change_pct REAL,
                oi_structure TEXT,
                oi_trend TEXT,
                current_atr REAL,
                atr_percentage REAL,
                candle_range REAL,
                range_ratio REAL,
                atr_expanding_3_candles INTEGER,
                atr_expanding_2_candles INTEGER,
                vwap REAL,
                is_vwap_slope_rising INTEGER,
                above_vwap_duration_min INTEGER,
                is_compression INTEGER,
                is_liquidity_sweep_breakout INTEGER,
                is_bollinger_compression INTEGER,
                target REAL,
                stop_loss REAL,
                score REAL,
                score_category TEXT,
                created_at TEXT NOT NULL,
                executed_at TEXT
            )
        """)

        # Create open_positions table (all columns from open_orders except order_status, plus position-specific fields)
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS open_positions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id TEXT,
                signal_timestamp TEXT,
                symbol TEXT,
                futures_symbol TEXT,
                strategy TEXT,
                instrument_token INTEGER,
                expiry TEXT,
                lot_size INTEGER,
                signal TEXT,
                close REAL,
                volume_spike_ratio REAL,
                price_change_pct REAL,
                oi_change_pct REAL,
                oi_structure TEXT,
                oi_trend TEXT,
                current_atr REAL,
                atr_percentage REAL,
                candle_range REAL,
                range_ratio REAL,
                atr_expanding_3_candles INTEGER,
                atr_expanding_2_candles INTEGER,
                vwap REAL,
                is_vwap_slope_rising INTEGER,
                above_vwap_duration_min INTEGER,
                is_compression INTEGER,
                is_liquidity_sweep_breakout INTEGER,
                is_bollinger_compression INTEGER,
                target REAL,
                stop_loss REAL,
                score REAL,
                score_category TEXT,
                entry_price REAL NOT NULL,
                exit_price REAL,
                exit_reason TEXT,
                profit_loss REAL,
                profit_loss_pct REAL,
                created_at TEXT NOT NULL,
                executed_at TEXT,
                exited_at TEXT
            )
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS signal_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id TEXT UNIQUE NOT NULL,
                scan_batch_id TEXT,
                scan_time TEXT NOT NULL,
                candle_close_time TEXT,
                feature_version INTEGER,
                timeframe_minutes INTEGER,
                symbol TEXT,
                futures_symbol TEXT,
                strategy TEXT,
                instrument_token INTEGER,
                expiry TEXT,
                lot_size INTEGER,
                signal TEXT,
                open_price REAL,
                high_price REAL,
                low_price REAL,
                close REAL,
                body_size REAL,
                body_pct REAL,
                upper_wick REAL,
                lower_wick REAL,
                close_location_in_range REAL,
                is_bullish_candle INTEGER,
                prev_high REAL,
                prev_low REAL,
                prev_close REAL,
                prev_range REAL,
                two_candle_momentum_pct REAL,
                three_candle_momentum_pct REAL,
                distance_from_recent_high_pct REAL,
                distance_from_recent_low_pct REAL,
                lookback_range_pct REAL,
                minutes_from_open INTEGER,
                minutes_to_close INTEGER,
                entry_hour INTEGER,
                entry_minute_bucket INTEGER,
                day_of_week INTEGER,
                volume_spike_ratio REAL,
                price_change_pct REAL,
                oi_change_pct REAL,
                oi_structure TEXT,
                oi_trend TEXT,
                current_atr REAL,
                atr_percentage REAL,
                candle_range REAL,
                range_ratio REAL,
                atr_expanding_3_candles INTEGER,
                atr_expanding_2_candles INTEGER,
                vwap REAL,
                is_vwap_slope_rising INTEGER,
                above_vwap_duration_min INTEGER,
                distance_from_vwap_pct REAL,
                bars_above_vwap INTEGER,
                bars_below_vwap INTEGER,
                is_compression INTEGER,
                is_liquidity_sweep_breakout INTEGER,
                is_bollinger_compression INTEGER,
                ema_fast REAL,
                ema_slow REAL,
                ema_gap_pct REAL,
                ema_fast_slope_pct REAL,
                ema_slow_slope_pct REAL,
                ema_pullback_distance_pct REAL,
                ema_trend_direction TEXT,
                ema_trend_aligned INTEGER,
                ema_pullback_valid INTEGER,
                ema_resumption_strength REAL,
                price_vs_ema_fast_pct REAL,
                price_vs_ema_slow_pct REAL,
                orb_opening_high REAL,
                orb_opening_low REAL,
                orb_range_size REAL,
                orb_range_pct REAL,
                orb_breakout_distance_pct REAL,
                orb_signal_minutes_from_range_end INTEGER,
                orb_window_valid INTEGER,
                orb_breakout_strength REAL,
                orb_direction TEXT,
                score REAL,
                score_category TEXT,
                raw_signal_json TEXT,
                created_at TEXT NOT NULL
            )
        """)

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS signal_labels (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id TEXT UNIQUE NOT NULL,
                scan_batch_id TEXT,
                strategy TEXT,
                symbol TEXT,
                signal TEXT,
                candle_close_time TEXT,
                entry_reference_price REAL,
                target_price REAL,
                stop_loss_price REAL,
                label_source TEXT,
                label_status TEXT NOT NULL DEFAULT 'PENDING',
                target_hit INTEGER,
                sl_hit INTEGER,
                hit_first TEXT,
                hit_time TEXT,
                exit_price REAL,
                exit_reason TEXT,
                return_eod REAL,
                mfe_pct REAL,
                mae_pct REAL,
                labeled_at TEXT,
                created_at TEXT NOT NULL
            )
        """)

        # Create processed_signals table to track which signal files have been processed
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS processed_signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                file_path TEXT UNIQUE NOT NULL,
                file_timestamp TEXT,
                processed_at TEXT NOT NULL
            )
        """)

        self._ensure_column_exists("open_orders", "signal_id", "TEXT")
        self._ensure_column_exists("open_positions", "signal_id", "TEXT")
        self._ensure_column_exists("open_orders", "strategy", "TEXT")
        self._ensure_column_exists("open_positions", "strategy", "TEXT")
        signal_event_columns = {
            "open_price": "REAL",
            "high_price": "REAL",
            "low_price": "REAL",
            "body_size": "REAL",
            "body_pct": "REAL",
            "upper_wick": "REAL",
            "lower_wick": "REAL",
            "close_location_in_range": "REAL",
            "is_bullish_candle": "INTEGER",
            "prev_high": "REAL",
            "prev_low": "REAL",
            "prev_close": "REAL",
            "prev_range": "REAL",
            "two_candle_momentum_pct": "REAL",
            "three_candle_momentum_pct": "REAL",
            "distance_from_recent_high_pct": "REAL",
            "distance_from_recent_low_pct": "REAL",
            "lookback_range_pct": "REAL",
            "minutes_from_open": "INTEGER",
            "minutes_to_close": "INTEGER",
            "entry_hour": "INTEGER",
            "entry_minute_bucket": "INTEGER",
            "day_of_week": "INTEGER",
            "distance_from_vwap_pct": "REAL",
            "bars_above_vwap": "INTEGER",
            "bars_below_vwap": "INTEGER",
            "price_vs_ema_fast_pct": "REAL",
            "price_vs_ema_slow_pct": "REAL",
        }
        for column_name, column_type in signal_event_columns.items():
            self._ensure_column_exists("signal_events", column_name, column_type)

        self.conn.commit()

    def _ensure_column_exists(self, table_name: str, column_name: str, column_type: str):
        """Add a column to an existing table if it does not already exist."""
        cursor = self.conn.cursor()
        cursor.execute(f"PRAGMA table_info({table_name})")
        existing_columns = {row["name"] for row in cursor.fetchall()}

        if column_name not in existing_columns:
            cursor.execute(
                f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}"
            )

    def _to_iso_string(self, value: Any) -> Optional[str]:
        if value is None:
            return None
        if isinstance(value, str):
            return value
        if hasattr(value, "isoformat"):
            return value.isoformat()
        return str(value)

    def _to_db_bool(self, value: Any) -> int:
        return 1 if value else 0

    def _serialize_signal_payload(self, signal_data: Dict[str, Any]) -> str:
        return json.dumps(signal_data, default=str, sort_keys=True)

    def _build_signal_event_record(
        self,
        signal_data: Dict[str, Any],
        scan_batch_id: Optional[str] = None,
        scan_time: Optional[Any] = None
    ) -> tuple:
        signal_time = self._to_iso_string(scan_time or signal_data.get("scan_time") or datetime.now())

        return (
            signal_data.get("signal_id"),
            scan_batch_id or signal_data.get("scan_batch_id"),
            signal_time,
            self._to_iso_string(signal_data.get("candle_close_time")),
            signal_data.get("feature_version"),
            signal_data.get("timeframe_minutes"),
            signal_data.get("symbol"),
            signal_data.get("futures_symbol"),
            signal_data.get("strategy"),
            signal_data.get("instrument_token"),
            signal_data.get("expiry"),
            signal_data.get("lot_size"),
            signal_data.get("signal"),
            signal_data.get("open_price"),
            signal_data.get("high_price"),
            signal_data.get("low_price"),
            signal_data.get("close"),
            signal_data.get("body_size"),
            signal_data.get("body_pct"),
            signal_data.get("upper_wick"),
            signal_data.get("lower_wick"),
            signal_data.get("close_location_in_range"),
            self._to_db_bool(signal_data.get("is_bullish_candle")),
            signal_data.get("prev_high"),
            signal_data.get("prev_low"),
            signal_data.get("prev_close"),
            signal_data.get("prev_range"),
            signal_data.get("two_candle_momentum_pct"),
            signal_data.get("three_candle_momentum_pct"),
            signal_data.get("distance_from_recent_high_pct"),
            signal_data.get("distance_from_recent_low_pct"),
            signal_data.get("lookback_range_pct"),
            signal_data.get("minutes_from_open"),
            signal_data.get("minutes_to_close"),
            signal_data.get("entry_hour"),
            signal_data.get("entry_minute_bucket"),
            signal_data.get("day_of_week"),
            signal_data.get("volume_spike_ratio"),
            signal_data.get("price_change_pct"),
            signal_data.get("oi_change_pct"),
            signal_data.get("oi_structure"),
            signal_data.get("oi_trend"),
            signal_data.get("current_atr"),
            signal_data.get("atr_percentage"),
            signal_data.get("candle_range"),
            signal_data.get("range_ratio"),
            self._to_db_bool(signal_data.get("atr_expanding_3_candles")),
            self._to_db_bool(signal_data.get("atr_expanding_2_candles")),
            signal_data.get("vwap"),
            self._to_db_bool(signal_data.get("is_vwap_slope_rising")),
            signal_data.get("above_vwap_duration_min"),
            signal_data.get("distance_from_vwap_pct"),
            signal_data.get("bars_above_vwap"),
            signal_data.get("bars_below_vwap"),
            self._to_db_bool(signal_data.get("is_compression")),
            self._to_db_bool(signal_data.get("is_liquidity_sweep_breakout")),
            self._to_db_bool(signal_data.get("is_bollinger_compression")),
            signal_data.get("ema_fast"),
            signal_data.get("ema_slow"),
            signal_data.get("ema_gap_pct"),
            signal_data.get("ema_fast_slope_pct"),
            signal_data.get("ema_slow_slope_pct"),
            signal_data.get("ema_pullback_distance_pct"),
            signal_data.get("ema_trend_direction"),
            self._to_db_bool(signal_data.get("ema_trend_aligned")),
            self._to_db_bool(signal_data.get("ema_pullback_valid")),
            signal_data.get("ema_resumption_strength"),
            signal_data.get("price_vs_ema_fast_pct"),
            signal_data.get("price_vs_ema_slow_pct"),
            signal_data.get("orb_opening_high"),
            signal_data.get("orb_opening_low"),
            signal_data.get("orb_range_size"),
            signal_data.get("orb_range_pct"),
            signal_data.get("orb_breakout_distance_pct"),
            signal_data.get("orb_signal_minutes_from_range_end"),
            self._to_db_bool(signal_data.get("orb_window_valid")),
            signal_data.get("orb_breakout_strength"),
            signal_data.get("orb_direction"),
            signal_data.get("score"),
            signal_data.get("score_category"),
            self._serialize_signal_payload(signal_data),
            datetime.now().isoformat()
        )

    def _build_signal_label_record(
        self,
        signal_data: Dict[str, Any],
        scan_batch_id: Optional[str] = None
    ) -> tuple:
        reference_price = signal_data.get("close")
        target_stop_loss = calculate_target_stop_loss_fixed_percentage(
            reference_price,
            signal_data.get("signal")
        ) if reference_price is not None else None

        target_price = None
        stop_loss_price = None
        if isinstance(target_stop_loss, dict):
            target_price = target_stop_loss.get("target")
            stop_loss_price = target_stop_loss.get("stop_loss")

        return (
            signal_data.get("signal_id"),
            scan_batch_id or signal_data.get("scan_batch_id"),
            signal_data.get("strategy"),
            signal_data.get("symbol"),
            signal_data.get("signal"),
            self._to_iso_string(signal_data.get("candle_close_time")),
            reference_price,
            target_price,
            stop_loss_price,
            "fixed_percentage_v1",
            "PENDING",
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            datetime.now().isoformat()
        )

    def insert_signal_events(
        self,
        signals: List[Dict[str, Any]],
        scan_batch_id: Optional[str] = None,
        scan_time: Optional[Any] = None
    ) -> int:
        """Persist all generated candidate signals before final filtering."""
        if not signals:
            return 0

        cursor = self.conn.cursor()
        signal_records = []
        signal_label_records = []
        for signal in signals:
            signal_dict = signal.to_dict() if hasattr(signal, "to_dict") else dict(signal)
            signal_records.append(
                self._build_signal_event_record(
                    signal_dict,
                    scan_batch_id=scan_batch_id,
                    scan_time=scan_time
                )
            )
            signal_label_records.append(
                self._build_signal_label_record(
                    signal_dict,
                    scan_batch_id=scan_batch_id
                )
            )

        signal_event_columns = [
            "signal_id", "scan_batch_id", "scan_time", "candle_close_time", "feature_version",
            "timeframe_minutes", "symbol", "futures_symbol", "strategy", "instrument_token",
            "expiry", "lot_size", "signal", "open_price", "high_price", "low_price", "close",
            "body_size", "body_pct", "upper_wick", "lower_wick", "close_location_in_range",
            "is_bullish_candle", "prev_high", "prev_low", "prev_close", "prev_range",
            "two_candle_momentum_pct", "three_candle_momentum_pct", "distance_from_recent_high_pct",
            "distance_from_recent_low_pct", "lookback_range_pct", "minutes_from_open",
            "minutes_to_close", "entry_hour", "entry_minute_bucket", "day_of_week",
            "volume_spike_ratio", "price_change_pct", "oi_change_pct", "oi_structure", "oi_trend",
            "current_atr", "atr_percentage", "candle_range", "range_ratio", "atr_expanding_3_candles",
            "atr_expanding_2_candles", "vwap", "is_vwap_slope_rising", "above_vwap_duration_min",
            "distance_from_vwap_pct", "bars_above_vwap", "bars_below_vwap", "is_compression",
            "is_liquidity_sweep_breakout", "is_bollinger_compression", "ema_fast", "ema_slow",
            "ema_gap_pct", "ema_fast_slope_pct", "ema_slow_slope_pct", "ema_pullback_distance_pct",
            "ema_trend_direction", "ema_trend_aligned", "ema_pullback_valid", "ema_resumption_strength",
            "price_vs_ema_fast_pct", "price_vs_ema_slow_pct", "orb_opening_high", "orb_opening_low",
            "orb_range_size", "orb_range_pct", "orb_breakout_distance_pct",
            "orb_signal_minutes_from_range_end", "orb_window_valid", "orb_breakout_strength",
            "orb_direction", "score", "score_category", "raw_signal_json", "created_at",
        ]
        placeholders = ", ".join(["?"] * len(signal_event_columns))
        columns_sql = ", ".join(signal_event_columns)

        cursor.executemany(
            f"INSERT OR IGNORE INTO signal_events ({columns_sql}) VALUES ({placeholders})",
            signal_records
        )

        cursor.executemany("""
            INSERT OR IGNORE INTO signal_labels (
                signal_id, scan_batch_id, strategy, symbol, signal, candle_close_time,
                entry_reference_price, target_price, stop_loss_price, label_source,
                label_status, target_hit, sl_hit, hit_first, hit_time, exit_price,
                exit_reason, return_eod, mfe_pct, mae_pct, labeled_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, signal_label_records)

        self.conn.commit()
        return cursor.rowcount

    def insert_order(self, signal_data: Dict[str, Any]) -> int:
        """
        Insert a new order into open_orders table.
        
        Args:
            signal_data: Dictionary containing signal data (excluding options object)
            
        Returns:
            order_id: ID of the inserted order
        """
        cursor = self.conn.cursor()

        # Extract futures_target_sl_context
        target_sl = signal_data.get("futures_target_sl_context", {})
        target = target_sl.get("target") if isinstance(target_sl, dict) else None
        stop_loss = target_sl.get("stop_loss") if isinstance(target_sl, dict) else None

        # Convert boolean values to integers
        atr_expanding_3 = self._to_db_bool(signal_data.get("atr_expanding_3_candles", False))
        atr_expanding_2 = self._to_db_bool(signal_data.get("atr_expanding_2_candles", False))
        is_vwap_rising = self._to_db_bool(signal_data.get("is_vwap_slope_rising", False))
        is_compression = self._to_db_bool(signal_data.get("is_compression", False))
        is_liquidity_sweep = self._to_db_bool(signal_data.get("is_liquidity_sweep_breakout", False))
        is_bollinger = self._to_db_bool(signal_data.get("is_bollinger_compression", False))

        cursor.execute("""
            INSERT INTO open_orders (
                order_status, signal_id, signal_timestamp, symbol, futures_symbol, strategy, instrument_token,
                expiry, lot_size, signal, close, volume_spike_ratio, price_change_pct,
                oi_change_pct, oi_structure, oi_trend, current_atr, atr_percentage,
                candle_range, range_ratio, atr_expanding_3_candles, atr_expanding_2_candles,
                vwap, is_vwap_slope_rising, above_vwap_duration_min, is_compression,
                is_liquidity_sweep_breakout, is_bollinger_compression, target, stop_loss,
                score, score_category, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            "open",
            signal_data.get("signal_id"),
            signal_data.get("timestamp") or datetime.now().isoformat(),
            signal_data.get("symbol"),
            signal_data.get("futures_symbol"),
            signal_data.get("strategy"),
            signal_data.get("instrument_token"),
            signal_data.get("expiry"),
            signal_data.get("lot_size"),
            signal_data.get("signal"),
            signal_data.get("close"),
            signal_data.get("volume_spike_ratio"),
            signal_data.get("price_change_pct"),
            signal_data.get("oi_change_pct"),
            signal_data.get("oi_structure"),
            signal_data.get("oi_trend"),
            signal_data.get("current_atr"),
            signal_data.get("atr_percentage"),
            signal_data.get("candle_range"),
            signal_data.get("range_ratio"),
            atr_expanding_3,
            atr_expanding_2,
            signal_data.get("vwap"),
            is_vwap_rising,
            signal_data.get("above_vwap_duration_min"),
            is_compression,
            is_liquidity_sweep,
            is_bollinger,
            target,
            stop_loss,
            signal_data.get("score"),
            signal_data.get("score_category"),
            datetime.now().isoformat()
        ))

        self.conn.commit()
        return cursor.lastrowid

    def get_open_orders(self) -> List[Dict[str, Any]]:
        """
        Get all orders with status='open'.
        
        Returns:
            List of order dictionaries
        """
        cursor = self.conn.cursor()
        cursor.execute("SELECT * FROM open_orders WHERE order_status = 'open'")
        rows = cursor.fetchall()
        return [dict(row) for row in rows]

    def get_pending_signal_labels(self) -> List[Dict[str, Any]]:
        """Get signals whose target/SL labels are initialized but not yet resolved."""
        cursor = self.conn.cursor()
        cursor.execute("""
            SELECT
                l.*,
                e.instrument_token,
                e.timeframe_minutes,
                e.scan_time,
                e.score,
                e.score_category
            FROM signal_labels l
            JOIN signal_events e
              ON e.signal_id = l.signal_id
            WHERE l.label_status = 'PENDING'
            ORDER BY l.candle_close_time, l.signal_id
        """)
        rows = cursor.fetchall()
        return [dict(row) for row in rows]

    def update_signal_label(self, signal_id: str, updates: Dict[str, Any]):
        """Update a signal label row with derived EOD outcomes."""
        if not updates:
            return

        allowed_columns = {
            "label_source",
            "label_status",
            "target_hit",
            "sl_hit",
            "hit_first",
            "hit_time",
            "exit_price",
            "exit_reason",
            "return_eod",
            "mfe_pct",
            "mae_pct",
            "labeled_at",
        }

        filtered_updates = {
            key: value for key, value in updates.items() if key in allowed_columns
        }
        if not filtered_updates:
            return

        assignments = ", ".join(f"{column} = ?" for column in filtered_updates.keys())
        values = list(filtered_updates.values())
        values.append(signal_id)

        cursor = self.conn.cursor()
        cursor.execute(
            f"UPDATE signal_labels SET {assignments} WHERE signal_id = ?",
            values
        )
        self.conn.commit()

    def update_order_status(self, order_id: int, status: str, executed_at: Optional[str] = None):
        """
        Update order status.
        
        Args:
            order_id: ID of the order
            status: New status ('open' or 'executed')
            executed_at: ISO timestamp when executed (optional)
        """
        cursor = self.conn.cursor()
        if executed_at is None:
            executed_at = datetime.now().isoformat()
        
        cursor.execute("""
            UPDATE open_orders 
            SET order_status = ?, executed_at = ?
            WHERE id = ?
        """, (status, executed_at, order_id))
        self.conn.commit()

    def move_to_positions(self, order_id: int, entry_price: float, 
                         adjusted_target: Optional[float] = None, 
                         adjusted_stop_loss: Optional[float] = None) -> int:
        """
        Move an order from open_orders to open_positions.
        
        Args:
            order_id: ID of the order to move
            entry_price: Price at which the order was executed
            adjusted_target: Adjusted target price (if None, uses original target)
            adjusted_stop_loss: Adjusted stop_loss price (if None, uses original stop_loss)
            
        Returns:
            position_id: ID of the new position
        """
        cursor = self.conn.cursor()

        # Get the order data
        cursor.execute("SELECT * FROM open_orders WHERE id = ?", (order_id,))
        order = cursor.fetchone()
        if not order:
            raise ValueError(f"Order {order_id} not found")

        order_dict = dict(order)
        executed_at = order_dict.get("executed_at") or datetime.now().isoformat()

        # Use adjusted target/stop_loss if provided, otherwise use original values
        final_target = adjusted_target if adjusted_target is not None else order_dict.get("target")
        final_stop_loss = adjusted_stop_loss if adjusted_stop_loss is not None else order_dict.get("stop_loss")

        # Insert into open_positions (excluding order_status and id)
        cursor.execute("""
            INSERT INTO open_positions (
                signal_id, signal_timestamp, symbol, futures_symbol, strategy, instrument_token,
                expiry, lot_size, signal, close, volume_spike_ratio, price_change_pct,
                oi_change_pct, oi_structure, oi_trend, current_atr, atr_percentage,
                candle_range, range_ratio, atr_expanding_3_candles, atr_expanding_2_candles,
                vwap, is_vwap_slope_rising, above_vwap_duration_min, is_compression,
                is_liquidity_sweep_breakout, is_bollinger_compression, target, stop_loss,
                score, score_category, entry_price, created_at, executed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            order_dict.get("signal_id"),
            order_dict.get("signal_timestamp"),
            order_dict.get("symbol"),
            order_dict.get("futures_symbol"),
            order_dict.get("strategy"),
            order_dict.get("instrument_token"),
            order_dict.get("expiry"),
            order_dict.get("lot_size"),
            order_dict.get("signal"),
            order_dict.get("close"),
            order_dict.get("volume_spike_ratio"),
            order_dict.get("price_change_pct"),
            order_dict.get("oi_change_pct"),
            order_dict.get("oi_structure"),
            order_dict.get("oi_trend"),
            order_dict.get("current_atr"),
            order_dict.get("atr_percentage"),
            order_dict.get("candle_range"),
            order_dict.get("range_ratio"),
            order_dict.get("atr_expanding_3_candles"),
            order_dict.get("atr_expanding_2_candles"),
            order_dict.get("vwap"),
            order_dict.get("is_vwap_slope_rising"),
            order_dict.get("above_vwap_duration_min"),
            order_dict.get("is_compression"),
            order_dict.get("is_liquidity_sweep_breakout"),
            order_dict.get("is_bollinger_compression"),
            final_target,
            final_stop_loss,
            order_dict.get("score"),
            order_dict.get("score_category"),
            entry_price,
            order_dict.get("created_at"),
            executed_at
        ))

        # Delete from open_orders
        cursor.execute("DELETE FROM open_orders WHERE id = ?", (order_id,))
        self.conn.commit()

        return cursor.lastrowid

    def get_open_positions(self) -> List[Dict[str, Any]]:
        """
        Get all open positions (where exit_price is NULL).
        
        Returns:
            List of position dictionaries
        """
        cursor = self.conn.cursor()
        cursor.execute("SELECT * FROM open_positions WHERE exit_price IS NULL")
        rows = cursor.fetchall()
        return [dict(row) for row in rows]

    def update_position_exit(self, position_id: int, exit_price: float, 
                            exit_reason: str, profit_loss: float, profit_loss_pct: float):
        """
        Update position with exit information.
        
        Args:
            position_id: ID of the position
            exit_price: Price at which position was closed
            exit_reason: 'target' or 'stop_loss'
            profit_loss: Calculated profit/loss amount
            profit_loss_pct: Calculated profit/loss percentage
        """
        cursor = self.conn.cursor()
        cursor.execute("""
            UPDATE open_positions 
            SET exit_price = ?, exit_reason = ?, profit_loss = ?, 
                profit_loss_pct = ?, exited_at = ?
            WHERE id = ?
        """, (exit_price, exit_reason, profit_loss, profit_loss_pct, 
              datetime.now().isoformat(), position_id))
        self.conn.commit()

    def mark_signal_processed(self, file_path: str, file_timestamp: str):
        """
        Mark a signal file as processed.
        
        Args:
            file_path: Path to the signal file
            file_timestamp: Timestamp from the signal file
        """
        cursor = self.conn.cursor()
        cursor.execute("""
            INSERT OR IGNORE INTO processed_signals (file_path, file_timestamp, processed_at)
            VALUES (?, ?, ?)
        """, (file_path, file_timestamp, datetime.now().isoformat()))
        self.conn.commit()

    def is_signal_processed(self, file_path: str) -> bool:
        """
        Check if a signal file has been processed.
        
        Args:
            file_path: Path to the signal file
            
        Returns:
            True if processed, False otherwise
        """
        cursor = self.conn.cursor()
        cursor.execute("SELECT 1 FROM processed_signals WHERE file_path = ?", (file_path,))
        return cursor.fetchone() is not None

    def close(self):
        """Close database connection."""
        self.conn.close()
