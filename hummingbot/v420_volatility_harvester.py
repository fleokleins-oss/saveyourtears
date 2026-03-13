#!/usr/bin/env python3
"""
Apex Citadel v3 — v420 Volatility Harvester

Maker-only market making script para Hummingbot usando ScriptStrategyBase.
O objetivo não é adivinhar topo/fundo; é colher o ruído, sobreviver às tendências
violentas e obedecer um oráculo externo de volatilidade/regime vindo do FreqAI.

Como usar:
- copiar este arquivo para `hummingbot/scripts/`
- ajustar as variáveis de classe ou promover para config própria se quiser
- iniciar no Hummingbot

Oracle externo (JSON):
{
  "pair": "BTC/USDT",
  "hb_trading_pair": "BTC-USDT",
  "regime": "LATERAL_HIGH_VOL",
  "atr_pct": 0.0062,
  "trend_bias": -0.11,
  "confidence": 0.83,
  "maker_edge_bps": 4.5,
  "ts": 1710000000.123
}
"""

from __future__ import annotations

import math
import os
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Dict, List, Optional, Tuple

import orjson
from hummingbot.core.event.events import OrderType
from hummingbot.strategy.script_strategy_base import ScriptStrategyBase


@dataclass
class OracleState:
    regime: str
    atr_pct: Decimal
    trend_bias: Decimal
    confidence: Decimal
    maker_edge_bps: Decimal
    ts: float
    stale: bool = False


@dataclass
class DesiredOrder:
    side: str
    price: Decimal
    amount: Decimal
    level: int


class V420VolatilityHarvester(ScriptStrategyBase):
    """
    Script maker-only para spot. O modo seguro em downtrend é:
    - cortar bids
    - manter asks makers para escoar inventário
    - widen spread quando o oráculo diz que a areia está radioativa
    """

    exchange = os.getenv("APEX_HB_EXCHANGE", "binance_paper_trade")
    trading_pair = os.getenv("APEX_HB_PAIR", "BTC-USDT")
    markets = {exchange: {trading_pair}}

    # Quoting
    order_levels = int(os.getenv("APEX_HB_LEVELS", "2"))
    base_order_amount = Decimal(os.getenv("APEX_HB_ORDER_AMOUNT", "0.0002"))
    order_level_amount_step = Decimal(os.getenv("APEX_HB_ORDER_LEVEL_STEP", "0.20"))
    base_half_spread_bps = Decimal(os.getenv("APEX_HB_BASE_HALF_SPREAD_BPS", "8"))
    min_half_spread_bps = Decimal(os.getenv("APEX_HB_MIN_HALF_SPREAD_BPS", "6"))
    level_step_bps = Decimal(os.getenv("APEX_HB_LEVEL_STEP_BPS", "4"))
    refresh_tolerance_bps = Decimal(os.getenv("APEX_HB_REFRESH_TOLERANCE_BPS", "3"))
    max_order_age_sec = float(os.getenv("APEX_HB_MAX_ORDER_AGE_SEC", "12"))

    # Risk / inventory
    inventory_target_base_pct = Decimal(os.getenv("APEX_HB_TARGET_BASE_PCT", "50"))
    inventory_gain = Decimal(os.getenv("APEX_HB_INVENTORY_GAIN", "2.4"))
    max_inventory_scale = Decimal(os.getenv("APEX_HB_MAX_INV_SCALE", "1.75"))
    quote_balance_utilization = Decimal(os.getenv("APEX_HB_QUOTE_UTILIZATION", "0.92"))
    base_balance_utilization = Decimal(os.getenv("APEX_HB_BASE_UTILIZATION", "0.92"))

    # Oracle
    oracle_file = os.getenv("APEX_ORACLE_FILE", "/tmp/apex_freqai_oracle.json")
    oracle_stale_sec = float(os.getenv("APEX_ORACLE_STALE_SEC", "5"))

    # Internal
    _last_oracle: Optional[OracleState] = None
    _last_mid: Decimal = Decimal("0")
    _last_regime: str = "UNKNOWN"

    @property
    def connector_name(self) -> str:
        return self.exchange

    @property
    def connector(self):
        return self.connectors[self.connector_name]

    @property
    def base_asset(self) -> str:
        return self.trading_pair.split("-")[0]

    @property
    def quote_asset(self) -> str:
        return self.trading_pair.split("-")[1]

    def on_tick(self):
        oracle = self._read_oracle_state()
        best_bid, best_ask, mid = self._best_prices()
        if mid <= 0:
            return
        self._last_mid = mid

        desired = self._build_desired_orders(oracle, best_bid, best_ask, mid)
        active_orders = self.get_active_orders(self.connector_name)

        if self._should_refresh_orders(active_orders, desired, oracle, mid):
            self._cancel_all_active_orders("proposal drift / age / oracle shift")
            active_orders = []

        if not active_orders:
            self._place_desired_orders(desired)

    def _read_oracle_state(self) -> OracleState:
        now = time.time()
        fallback = OracleState(
            regime="SAFE",
            atr_pct=Decimal("0"),
            trend_bias=Decimal("0"),
            confidence=Decimal("0"),
            maker_edge_bps=Decimal("0"),
            ts=now,
            stale=True,
        )
        try:
            with open(self.oracle_file, "rb") as fp:
                raw = fp.read()
            payload = orjson.loads(raw)
            ts = float(payload.get("ts", 0.0))
            stale = (now - ts) > self.oracle_stale_sec
            state = OracleState(
                regime=str(payload.get("regime", "SAFE")).upper(),
                atr_pct=Decimal(str(payload.get("atr_pct", "0"))),
                trend_bias=Decimal(str(payload.get("trend_bias", "0"))),
                confidence=Decimal(str(payload.get("confidence", "0"))),
                maker_edge_bps=Decimal(str(payload.get("maker_edge_bps", "0"))),
                ts=ts,
                stale=stale,
            )
            self._last_oracle = state
            return state
        except Exception:
            if self._last_oracle is not None:
                stale_last = OracleState(**{**self._last_oracle.__dict__, "stale": True})
                return stale_last
            return fallback

    def _best_prices(self) -> Tuple[Decimal, Decimal, Decimal]:
        bid = Decimal(str(self.connector.get_price(self.trading_pair, False)))
        ask = Decimal(str(self.connector.get_price(self.trading_pair, True)))
        mid = (bid + ask) / Decimal("2") if bid > 0 and ask > 0 else Decimal("0")
        return bid, ask, mid

    def _dynamic_half_spread_bps(self, oracle: OracleState) -> Decimal:
        atr_bps = oracle.atr_pct * Decimal("10000")
        regime_multiplier = Decimal("1.0")
        if oracle.regime == "LATERAL_HIGH_VOL":
            regime_multiplier = Decimal("1.30")
        elif oracle.regime in {"STRONG_DOWNTREND", "STRONG_UPTREND"}:
            regime_multiplier = Decimal("1.45")
        elif oracle.regime == "SAFE":
            regime_multiplier = Decimal("1.60") if oracle.stale else Decimal("1.20")

        raw_half_spread = self.base_half_spread_bps + atr_bps * Decimal("0.55") + oracle.maker_edge_bps
        return max(self.min_half_spread_bps, raw_half_spread * regime_multiplier)

    def _inventory_scales(self, mid: Decimal, oracle: OracleState) -> Tuple[Decimal, Decimal, Decimal]:
        base_bal = Decimal(str(self.connector.get_available_balance(self.base_asset)))
        quote_bal = Decimal(str(self.connector.get_available_balance(self.quote_asset)))
        base_value = base_bal * mid
        total_value = base_value + quote_bal
        if total_value <= 0:
            return Decimal("0"), Decimal("0"), Decimal("0.5")

        base_pct = (base_value / total_value) * Decimal("100")
        imbalance = (self.inventory_target_base_pct - base_pct) / Decimal("100")

        buy_scale = self._clamp(
            Decimal("1") + imbalance * self.inventory_gain,
            Decimal("0"),
            self.max_inventory_scale,
        )
        sell_scale = self._clamp(
            Decimal("1") - imbalance * self.inventory_gain,
            Decimal("0"),
            self.max_inventory_scale,
        )

        # Se a areia começou a descer o morro, não alimentamos o precipício.
        if oracle.regime == "STRONG_DOWNTREND":
            buy_scale = Decimal("0")
            sell_scale = max(sell_scale, Decimal("1.35"))
        elif oracle.regime == "SAFE" and oracle.stale:
            buy_scale = Decimal("0")
            sell_scale = max(sell_scale, Decimal("1.10"))

        return buy_scale, sell_scale, base_pct

    def _build_desired_orders(
        self,
        oracle: OracleState,
        best_bid: Decimal,
        best_ask: Decimal,
        mid: Decimal,
    ) -> List[DesiredOrder]:
        quote_orders: List[DesiredOrder] = []
        half_spread_bps = self._dynamic_half_spread_bps(oracle)
        buy_scale, sell_scale, _ = self._inventory_scales(mid, oracle)

        price_q = Decimal(str(self.connector.get_order_price_quantum(self.trading_pair, mid)))
        maker_type = self.connector.get_maker_order_type()
        _ = maker_type  # explicit; we only emit maker orders later.

        for level in range(self.order_levels):
            level_amount_multiplier = Decimal("1") + self.order_level_amount_step * Decimal(str(level))
            level_spread_bps = half_spread_bps + self.level_step_bps * Decimal(str(level))

            bid_price = mid * (Decimal("1") - (level_spread_bps / Decimal("10000")))
            ask_price = mid * (Decimal("1") + (level_spread_bps / Decimal("10000")))

            if bid_price >= best_ask:
                bid_price = best_ask - price_q
            if ask_price <= best_bid:
                ask_price = best_bid + price_q

            bid_price = self.connector.quantize_order_price(self.trading_pair, bid_price)
            ask_price = self.connector.quantize_order_price(self.trading_pair, ask_price)

            buy_amount = self.connector.quantize_order_amount(
                self.trading_pair,
                self.base_order_amount * level_amount_multiplier * buy_scale,
            )
            sell_amount = self.connector.quantize_order_amount(
                self.trading_pair,
                self.base_order_amount * level_amount_multiplier * sell_scale,
            )

            buy_amount = self._budget_capped_buy_amount(buy_amount, bid_price)
            sell_amount = self._budget_capped_sell_amount(sell_amount)

            if buy_amount > 0 and bid_price > 0 and bid_price < best_ask:
                quote_orders.append(DesiredOrder("buy", bid_price, buy_amount, level))
            if sell_amount > 0 and ask_price > 0 and ask_price > best_bid:
                quote_orders.append(DesiredOrder("sell", ask_price, sell_amount, level))

        return quote_orders

    def _budget_capped_buy_amount(self, raw_amount: Decimal, price: Decimal) -> Decimal:
        if raw_amount <= 0 or price <= 0:
            return Decimal("0")
        available_quote = Decimal(str(self.connector.get_available_balance(self.quote_asset))) * self.quote_balance_utilization
        max_amount = available_quote / price if price > 0 else Decimal("0")
        capped = min(raw_amount, max_amount)
        capped = self.connector.quantize_order_amount(self.trading_pair, capped)
        return max(capped, Decimal("0"))

    def _budget_capped_sell_amount(self, raw_amount: Decimal) -> Decimal:
        if raw_amount <= 0:
            return Decimal("0")
        available_base = Decimal(str(self.connector.get_available_balance(self.base_asset))) * self.base_balance_utilization
        capped = min(raw_amount, available_base)
        capped = self.connector.quantize_order_amount(self.trading_pair, capped)
        return max(capped, Decimal("0"))

    def _should_refresh_orders(
        self,
        active_orders: List,
        desired: List[DesiredOrder],
        oracle: OracleState,
        mid: Decimal,
    ) -> bool:
        if not active_orders and desired:
            return False
        if active_orders and not desired:
            return True
        if len(active_orders) != len(desired):
            return True

        desired_by_side = sorted(desired, key=lambda x: (x.side, x.level, x.price))
        active_by_side = sorted(active_orders, key=lambda x: ("buy" if x.is_buy else "sell", x.price))

        for order in active_orders:
            if order.age() > self.max_order_age_sec:
                return True

        # Ordem desviou demais do novo proposal? cancela. Não fazemos dança de milissegundo por capricho.
        for active, proposal in zip(active_by_side, desired_by_side):
            side = "buy" if active.is_buy else "sell"
            if side != proposal.side:
                return True
            ref = max(Decimal("1e-8"), mid)
            drift_bps = (abs(Decimal(str(active.price)) - proposal.price) / ref) * Decimal("10000")
            if drift_bps >= self.refresh_tolerance_bps:
                return True
            qty_drift = abs(Decimal(str(active.quantity)) - proposal.amount)
            if qty_drift > Decimal("0"):
                return True

        if oracle.regime != self._last_regime:
            return True
        return False

    def _cancel_all_active_orders(self, reason: str):
        for order in self.get_active_orders(self.connector_name):
            self.logger().info(f"Cancel {order.client_order_id} | {reason}")
            self.cancel(self.connector_name, self.trading_pair, order.client_order_id)

    def _place_desired_orders(self, desired: List[DesiredOrder]):
        if not desired:
            return
        maker_order_type = self.connector.get_maker_order_type()
        for proposal in desired:
            if proposal.side == "buy":
                cid = self.buy(
                    self.connector_name,
                    self.trading_pair,
                    proposal.amount,
                    maker_order_type,
                    proposal.price,
                )
                self.logger().info(
                    f"BID L{proposal.level} {cid}: {proposal.amount} {self.base_asset} @ {proposal.price}"
                )
            else:
                cid = self.sell(
                    self.connector_name,
                    self.trading_pair,
                    proposal.amount,
                    maker_order_type,
                    proposal.price,
                )
                self.logger().info(
                    f"ASK L{proposal.level} {cid}: {proposal.amount} {self.base_asset} @ {proposal.price}"
                )
        self._last_regime = self._last_oracle.regime if self._last_oracle else "UNKNOWN"

    def format_status(self) -> str:
        lines = [super().format_status()]
        if self._last_oracle:
            lines.extend(
                [
                    "",
                    " Oracle:",
                    f"  regime={self._last_oracle.regime}",
                    f"  atr_pct={self._last_oracle.atr_pct}",
                    f"  trend_bias={self._last_oracle.trend_bias}",
                    f"  confidence={self._last_oracle.confidence}",
                    f"  maker_edge_bps={self._last_oracle.maker_edge_bps}",
                    f"  stale={self._last_oracle.stale}",
                ]
            )
        if self._last_mid > 0:
            lines.extend(["", f" Mid={self._last_mid}"])
        return "\n".join(lines)

    @staticmethod
    def _clamp(value: Decimal, low: Decimal, high: Decimal) -> Decimal:
        return max(low, min(value, high))
