#!/usr/bin/env python3
"""
Apex FreqAI Oracle Mixin

Bridge seco e pragmático para publicar previsões do FreqAI para outro processo
(Hummingbot, risk daemon, dashboard, etc.) via JSON atômico e/ou Redis.

A ideia aqui é simples:
- Freqtrade/FreqAI pensa.
- Hummingbot executa.
- Nada de acoplamento barroco por amor ao sofrimento.

Uso sugerido:

    from apex_freqai_oracle_mixin import ApexFreqAIOracleMixin

    class MyFreqAIStrategy(ApexFreqAIOracleMixin, IStrategy):
        INTERFACE_VERSION = 3
        timeframe = "5m"

        def bot_loop_start(self, current_time, **kwargs):
            for pair in self.dp.current_whitelist():
                self.apex_publish_oracle(pair=pair, current_time=current_time)

Exemplo mínimo de colunas esperadas no dataframe analisado:
- `atr`
- `close`
- opcional: `&-market_regime_pred`
- opcional: `&-trend_score_pred`
- opcional: `&-regime_confidence`
- opcional: `&-maker_edge_bps`

Se as colunas FreqAI não existirem, o mixin degrada graciosamente usando ATR/close.
"""

from __future__ import annotations

import os
import tempfile
import time
from datetime import datetime
from typing import Any, Dict, Optional

import orjson

try:
    import redis
except Exception:  # pragma: no cover - redis é opcional aqui
    redis = None


class ApexFreqAIOracleMixin:
    oracle_file = os.getenv("APEX_ORACLE_FILE", "/tmp/apex_freqai_oracle.json")
    oracle_redis_url = os.getenv("APEX_ORACLE_REDIS_URL", "")
    oracle_redis_key = os.getenv("APEX_ORACLE_REDIS_KEY", "apex:oracle:latest")
    oracle_redis_channel = os.getenv("APEX_ORACLE_REDIS_CHANNEL", "apex.oracle")
    oracle_pair_filter = os.getenv("APEX_ORACLE_PRIMARY_PAIR", "")

    def _apex_now_ts(self, current_time: Optional[datetime]) -> float:
        if current_time is None:
            return time.time()
        return current_time.timestamp()

    def _apex_normalize_pair_for_hb(self, pair: str) -> str:
        return pair.replace("/", "-")

    def _apex_classify_regime(self, atr_pct: float, trend_score: float) -> str:
        abs_trend = abs(trend_score)
        if abs_trend < 0.15 and atr_pct >= 0.004:
            return "LATERAL_HIGH_VOL"
        if abs_trend < 0.15 and atr_pct < 0.004:
            return "LATERAL_LOW_VOL"
        if trend_score <= -0.35:
            return "STRONG_DOWNTREND"
        if trend_score >= 0.35:
            return "STRONG_UPTREND"
        return "TRANSITION"

    def _apex_extract_signal(self, pair: str, current_time: Optional[datetime]) -> Optional[Dict[str, Any]]:
        dataframe, _ = self.dp.get_analyzed_dataframe(pair=pair, timeframe=self.timeframe)
        if dataframe is None or dataframe.empty:
            return None

        row = dataframe.iloc[-1]
        close = float(row.get("close", 0.0) or 0.0)
        atr = float(row.get("atr", 0.0) or 0.0)
        atr_pct = float(row.get("&-atr_pct_pred", row.get("atr_pct_pred", (atr / close) if close > 0 else 0.0)))
        trend_score = float(row.get("&-trend_score_pred", row.get("trend_score_pred", 0.0)))
        confidence = float(row.get("&-regime_confidence", row.get("regime_confidence", 0.50)))
        maker_edge_bps = float(row.get("&-maker_edge_bps", row.get("maker_edge_bps", 2.0)))

        regime_raw = row.get("&-market_regime_pred", row.get("market_regime_pred", None))
        regime = str(regime_raw).upper() if regime_raw not in (None, "", "nan") else self._apex_classify_regime(atr_pct, trend_score)

        return {
            "pair": pair,
            "hb_trading_pair": self._apex_normalize_pair_for_hb(pair),
            "regime": regime,
            "atr_pct": round(atr_pct, 8),
            "trend_bias": round(trend_score, 8),
            "confidence": round(confidence, 6),
            "maker_edge_bps": round(maker_edge_bps, 4),
            "ts": self._apex_now_ts(current_time),
        }

    def _apex_atomic_write_json(self, payload: Dict[str, Any]) -> None:
        os.makedirs(os.path.dirname(self.oracle_file), exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(prefix="apex_oracle_", suffix=".json", dir=os.path.dirname(self.oracle_file))
        try:
            with os.fdopen(fd, "wb") as tmp:
                tmp.write(orjson.dumps(payload))
                tmp.flush()
                os.fsync(tmp.fileno())
            os.replace(tmp_path, self.oracle_file)
        finally:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass

    def _apex_publish_redis(self, payload: Dict[str, Any]) -> None:
        if not self.oracle_redis_url or redis is None:
            return
        client = redis.Redis.from_url(self.oracle_redis_url, decode_responses=False)
        blob = orjson.dumps(payload)
        client.set(self.oracle_redis_key, blob, ex=10)
        client.publish(self.oracle_redis_channel, blob)

    def apex_publish_oracle(self, pair: str, current_time: Optional[datetime] = None) -> Optional[Dict[str, Any]]:
        if self.oracle_pair_filter and pair != self.oracle_pair_filter:
            return None
        payload = self._apex_extract_signal(pair=pair, current_time=current_time)
        if payload is None:
            return None
        self._apex_atomic_write_json(payload)
        self._apex_publish_redis(payload)
        return payload
