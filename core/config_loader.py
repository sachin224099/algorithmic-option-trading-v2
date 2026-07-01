import yaml


class Config:

    def __init__(self, path="config/config.yaml"):
        with open(path, "r") as f:
            self.data = yaml.safe_load(f)

    def get(self, *keys):
        ref = self.data
        for key in keys:
            ref = ref[key]
        return ref

    def get_api_credentials(self):
        return (
            self.get("api", "api_key"),
            self.get("api", "access_token")
        )
    
    def get_expiry_date(self):
        return self.get("strategy", "expiry_date")

    def get_timeframe_minutes(self):
        return self.get("strategy", "timeframe_minutes")

    def get_enabled_strategies(self):
        strategies = self.get("strategy", "enabled_strategies")
        return strategies if strategies else ["breakout"]
    
    def get_lookback_candles(self):
        return self.get("strategy", "lookback_candles")

    def get_opening_range_minutes(self):
        return self.get("strategy", "opening_range_minutes")

    def get_opening_range_signal_minutes(self):
        return self.get("strategy", "opening_range_signal_minutes")

    def get_orb_min_breakout_strength(self):
        return self.data.get("strategy", {}).get("orb_min_breakout_strength", 0.0)

    def get_ema_fast_period(self):
        return self.get("strategy", "ema_fast_period")

    def get_ema_slow_period(self):
        return self.get("strategy", "ema_slow_period")

    def get_ema_pullback_max_distance_pct(self):
        return self.get("strategy", "ema_pullback_max_distance_pct")

    def get_ema_pullback_atr_multiplier(self):
        return self.data.get("strategy", {}).get("ema_pullback_atr_multiplier")
    
    def get_futures_target_atr_multiplier(self):
        return self.get("futures", "target_atr_multiplier")

    def get_futures_stop_loss_atr_multiplier(self):
        return self.get("futures", "stop_loss_atr_multiplier")

    def get_futures_regime_multipliers(self):
        return self.data.get("futures", {}).get("regime_multipliers")

    def get_options_default_delta(self):
        return self.get("options", "default_delta")

    def get_options_enabled(self):
        options = self.data.get("options", {})
        return options.get("enabled", True)
    
    def get_scoring_weights(self, strategy_name=None):
        weights = self.get("scoring", "weights")

        if strategy_name is None:
            return weights

        # Backward compatibility: if weights are flat, return as-is.
        if "default" not in weights:
            return weights

        merged_weights = dict(weights["default"])
        strategy_overrides = weights.get(strategy_name, {})
        merged_weights.update(strategy_overrides)
        return merged_weights

    def get_compression_window(self):
        return self.get("strategy", "compression_window")
