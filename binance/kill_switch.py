#!/usr/bin/env python3
"""
Apex Citadel v3 — Kill Switch

Escuta user data stream de USDⓈ-M Futures, reconcilia equity/positions via REST,
expõe métricas Prometheus e, se a banca perfurar o piso, cancela tudo e tenta
achatar todas as posições a mercado.

Notas práticas:
- A WebSocket user data do SDK modular ainda teve bugs reportados em 2025; por isso
  este daemon usa os endpoints oficiais e websocket bruto, com HMAC assinado no REST.
- A sobrevivência importa mais que elegância acadêmica. Quando o casco rompe, a poesia acaba.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Dict, List, Optional, Set
from urllib.parse import urlencode

import aiohttp
import orjson
import websockets
from dotenv import load_dotenv
from prometheus_client import Gauge, Counter, start_http_server


LOGGER = logging.getLogger("apex.kill_switch")

EQUITY_GAUGE = Gauge("apex_equity", "Current account equity in quote units")
DRAWDOWN_GAUGE = Gauge("apex_drawdown", "Absolute drawdown from configured start equity")
UPNL_GAUGE = Gauge("apex_unrealized_pnl", "Total unrealized pnl")
POSITION_NOTIONAL_GAUGE = Gauge("apex_position_notional", "Absolute position notional", ["symbol"])
KILL_TRIGGERED_GAUGE = Gauge("apex_killswitch_triggered", "1 after kill-switch fires")
WS_RECONNECTS = Counter("apex_ws_reconnects_total", "User data websocket reconnects")


@dataclass
class Position:
    symbol: str
    position_amt: Decimal = Decimal("0")
    entry_price: Decimal = Decimal("0")
    unrealized_pnl: Decimal = Decimal("0")
    notional: Decimal = Decimal("0")
    position_side: str = "BOTH"

    @property
    def is_open(self) -> bool:
        return self.position_amt != 0


@dataclass
class AccountState:
    equity: Decimal = Decimal("0")
    wallet_balance: Decimal = Decimal("0")
    cross_unpnl: Decimal = Decimal("0")
    available_balance: Decimal = Decimal("0")
    last_update_ts: float = 0.0
    positions: Dict[str, Position] = field(default_factory=dict)
    symbols_seen: Set[str] = field(default_factory=set)
    kill_triggered: bool = False

    def update_metrics(self, start_equity: Decimal) -> None:
        EQUITY_GAUGE.set(float(self.equity))
        DRAWDOWN_GAUGE.set(float(start_equity - self.equity))
        total_upnl = Decimal("0")
        for symbol, pos in self.positions.items():
            POSITION_NOTIONAL_GAUGE.labels(symbol=symbol).set(float(abs(pos.notional)))
            total_upnl += pos.unrealized_pnl
        UPNL_GAUGE.set(float(total_upnl))
        KILL_TRIGGERED_GAUGE.set(1.0 if self.kill_triggered else 0.0)


class SignedFuturesREST:
    def __init__(self, api_key: str, api_secret: str, base_url: str, timeout_ms: int = 2500):
        self.api_key = api_key
        self.api_secret = api_secret.encode()
        self.base_url = base_url.rstrip("/")
        self.timeout = aiohttp.ClientTimeout(total=timeout_ms / 1000)
        self.session: Optional[aiohttp.ClientSession] = None

    async def __aenter__(self):
        self.session = aiohttp.ClientSession(timeout=self.timeout)
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if self.session:
            await self.session.close()

    def _sign(self, params: Dict[str, Any]) -> str:
        query = urlencode(params, doseq=True)
        return hmac.new(self.api_secret, query.encode(), hashlib.sha256).hexdigest()

    async def _request(self, method: str, path: str, signed: bool = False, **params):
        assert self.session is not None
        headers = {"X-MBX-APIKEY": self.api_key}
        if signed:
            params.setdefault("timestamp", int(time.time() * 1000))
            params.setdefault("recvWindow", 2500)
            params["signature"] = self._sign(params)
        url = f"{self.base_url}{path}"
        async with self.session.request(method, url, headers=headers, params=params) as resp:
            text = await resp.text()
            if resp.status >= 400:
                raise RuntimeError(f"{method} {path} -> {resp.status}: {text}")
            return orjson.loads(text) if text else {}

    async def create_listen_key(self) -> str:
        data = await self._request("POST", "/fapi/v1/listenKey")
        return data["listenKey"]

    async def keepalive_listen_key(self, listen_key: str) -> None:
        await self._request("PUT", "/fapi/v1/listenKey", listenKey=listen_key)

    async def close_listen_key(self, listen_key: str) -> None:
        await self._request("DELETE", "/fapi/v1/listenKey", listenKey=listen_key)

    async def account_balance(self) -> List[Dict[str, Any]]:
        return await self._request("GET", "/fapi/v3/balance", signed=True)

    async def account_info(self) -> Dict[str, Any]:
        return await self._request("GET", "/fapi/v3/account", signed=True)

    async def position_risk(self) -> List[Dict[str, Any]]:
        return await self._request("GET", "/fapi/v3/positionRisk", signed=True)

    async def open_orders(self, symbol: Optional[str] = None) -> List[Dict[str, Any]]:
        path = "/fapi/v1/openOrders"
        kwargs = {"symbol": symbol} if symbol else {}
        return await self._request("GET", path, signed=True, **kwargs)

    async def cancel_all_open_orders(self, symbol: str) -> Dict[str, Any]:
        return await self._request("DELETE", "/fapi/v1/allOpenOrders", signed=True, symbol=symbol)

    async def new_order(self, **params) -> Dict[str, Any]:
        return await self._request("POST", "/fapi/v1/order", signed=True, **params)


class ApexKillSwitch:
    def __init__(self) -> None:
        load_dotenv()
        self.api_key = os.environ["BINANCE_API_KEY"]
        self.api_secret = os.environ["BINANCE_API_SECRET"]
        self.base_url = os.getenv("BINANCE_FAPI_BASE_URL", "https://fapi.binance.com")
        self.ws_url = os.getenv("BINANCE_FAPI_WS_URL", "wss://fstream.binance.com/ws")
        self.quote_asset = os.getenv("ACCOUNT_QUOTE_ASSET", "USDT")
        self.start_equity = Decimal(os.getenv("ACCOUNT_EQUITY_START", "426"))
        self.floor_equity = Decimal(os.getenv("ACCOUNT_EQUITY_FLOOR", "416"))
        self.reconcile_interval = int(os.getenv("MAX_RECONCILE_INTERVAL_SEC", "20"))
        self.keepalive_interval = int(os.getenv("LISTENKEY_KEEPALIVE_SEC", "1800"))
        self.notify_stdout = os.getenv("KILL_SWITCH_NOTIFY_STDOUT", "true").lower() == "true"
        self.cancel_all = os.getenv("KILL_SWITCH_CANCEL_ALL", "true").lower() == "true"
        self.flatten = os.getenv("KILL_SWITCH_FLATTEN", "true").lower() == "true"
        self.exit_mode = os.getenv("KILL_SWITCH_EXIT_MODE", "reduce_only_market")
        self.state = AccountState(equity=self.start_equity)
        self._shutdown = asyncio.Event()

    async def run(self) -> None:
        prom_host = os.getenv("PROMETHEUS_HOST", "0.0.0.0")
        prom_port = int(os.getenv("PROMETHEUS_PORT", "9108"))
        start_http_server(prom_port, addr=prom_host)
        LOGGER.info("Prometheus exporter on %s:%s", prom_host, prom_port)

        async with SignedFuturesREST(self.api_key, self.api_secret, self.base_url, int(os.getenv("BINANCE_TIMEOUT_MS", "2500"))) as rest:
            self.rest = rest
            await self._bootstrap_state()
            await asyncio.gather(
                self._listen_user_data_forever(),
                self._reconcile_loop(),
                self._listenkey_keepalive_loop(),
                self._shutdown_waiter(),
            )

    async def _bootstrap_state(self) -> None:
        balance_rows = await self.rest.account_balance()
        for row in balance_rows:
            if row.get("asset") == self.quote_asset:
                self.state.wallet_balance = Decimal(str(row.get("balance", "0")))
                self.state.available_balance = Decimal(str(row.get("availableBalance", "0")))
                self.state.cross_unpnl = Decimal(str(row.get("crossUnPnl", "0")))
                self.state.equity = self.state.wallet_balance + self.state.cross_unpnl
                break

        await self._refresh_positions()
        self.state.last_update_ts = time.time()
        self.state.update_metrics(self.start_equity)
        LOGGER.info("Bootstrap equity=%s floor=%s", self.state.equity, self.floor_equity)

    async def _refresh_positions(self) -> None:
        rows = await self.rest.position_risk()
        positions: Dict[str, Position] = {}
        for row in rows:
            symbol = row.get("symbol")
            amt = Decimal(str(row.get("positionAmt", "0")))
            side = row.get("positionSide", "BOTH")
            upnl = Decimal(str(row.get("unRealizedProfit", row.get("unrealizedProfit", "0"))))
            notional = Decimal(str(row.get("notional", "0")))
            entry_price = Decimal(str(row.get("entryPrice", "0")))
            pos = Position(symbol=symbol, position_amt=amt, entry_price=entry_price, unrealized_pnl=upnl, notional=notional, position_side=side)
            if pos.is_open or notional != 0:
                positions[f"{symbol}:{side}"] = pos
                self.state.symbols_seen.add(symbol)
        self.state.positions = positions

    async def _listen_user_data_forever(self) -> None:
        while not self._shutdown.is_set():
            listen_key = await self.rest.create_listen_key()
            self.listen_key = listen_key
            ws_uri = f"{self.ws_url}/{listen_key}"
            LOGGER.info("Connected to user data stream %s", ws_uri)
            try:
                async with websockets.connect(ws_uri, ping_interval=170, ping_timeout=30, max_size=8 * 1024 * 1024) as ws:
                    async for message in ws:
                        payload = orjson.loads(message)
                        await self._handle_user_event(payload)
            except Exception as exc:
                WS_RECONNECTS.inc()
                LOGGER.warning("User data WS reconnect after error: %s", exc)
                await asyncio.sleep(2.0)

    async def _handle_user_event(self, payload: Dict[str, Any]) -> None:
        event_type = payload.get("e")
        self.state.last_update_ts = time.time()

        if event_type == "ACCOUNT_UPDATE":
            update = payload.get("a", {})
            for bal in update.get("B", []):
                if bal.get("a") == self.quote_asset:
                    self.state.wallet_balance = Decimal(str(bal.get("wb", "0")))
                    self.state.cross_unpnl = Decimal(str(bal.get("cw", "0")))
            for pos in update.get("P", []):
                symbol = pos.get("s")
                side = pos.get("ps", "BOTH")
                key = f"{symbol}:{side}"
                position_amt = Decimal(str(pos.get("pa", "0")))
                entry_price = Decimal(str(pos.get("ep", "0")))
                upnl = Decimal(str(pos.get("up", "0")))
                notional = position_amt * entry_price
                if position_amt == 0:
                    self.state.positions.pop(key, None)
                else:
                    self.state.positions[key] = Position(
                        symbol=symbol,
                        position_amt=position_amt,
                        entry_price=entry_price,
                        unrealized_pnl=upnl,
                        notional=notional,
                        position_side=side,
                    )
                    self.state.symbols_seen.add(symbol)

        elif event_type == "ORDER_TRADE_UPDATE":
            o = payload.get("o", {})
            symbol = o.get("s")
            if symbol:
                self.state.symbols_seen.add(symbol)

        self._recompute_equity_from_state()
        await self._check_kill_condition()

    def _recompute_equity_from_state(self) -> None:
        total_upnl = sum((p.unrealized_pnl for p in self.state.positions.values()), Decimal("0"))
        # wallet_balance vem do stream; UPnL aqui vem da agregação atual das posições.
        self.state.equity = self.state.wallet_balance + total_upnl
        self.state.update_metrics(self.start_equity)

    async def _check_kill_condition(self) -> None:
        if self.state.kill_triggered:
            return
        if self.state.equity <= self.floor_equity:
            self.state.kill_triggered = True
            self.state.update_metrics(self.start_equity)
            LOGGER.error("KILL SWITCH FIRED: equity=%s floor=%s", self.state.equity, self.floor_equity)
            if self.notify_stdout:
                print(f"[APEX-KILL] equity={self.state.equity} floor={self.floor_equity}", flush=True)
            await self._execute_kill_sequence()

    async def _execute_kill_sequence(self) -> None:
        try:
            if self.cancel_all:
                await self._cancel_all_orders_for_seen_symbols()
            if self.flatten:
                await self._flatten_all_positions()
        finally:
            # Mantém o daemon vivo para observabilidade, mas já marcado como disparado.
            LOGGER.critical("Kill sequence completed")

    async def _cancel_all_orders_for_seen_symbols(self) -> None:
        symbols = set(self.state.symbols_seen)
        if not symbols:
            # tenta descobrir open orders em batch simples consultando account/positions já vistos.
            await self._refresh_positions()
            symbols = {pos.symbol for pos in self.state.positions.values()}
        tasks = [self.rest.cancel_all_open_orders(symbol=s) for s in symbols]
        for coro in asyncio.as_completed(tasks):
            try:
                result = await coro
                LOGGER.warning("cancel_all_open_orders -> %s", result)
            except Exception as exc:
                LOGGER.warning("cancel_all_open_orders failed: %s", exc)

    async def _flatten_all_positions(self) -> None:
        await self._refresh_positions()
        tasks = []
        for pos in list(self.state.positions.values()):
            if not pos.is_open:
                continue
            side = "SELL" if pos.position_amt > 0 else "BUY"
            qty = str(abs(pos.position_amt))
            params: Dict[str, Any] = {
                "symbol": pos.symbol,
                "side": side,
                "type": "MARKET",
                "quantity": qty,
                "newOrderRespType": "RESULT",
            }
            if pos.position_side != "BOTH":
                params["positionSide"] = pos.position_side
            else:
                params["reduceOnly"] = "true"
            tasks.append(self.rest.new_order(**params))

        for coro in asyncio.as_completed(tasks):
            try:
                result = await coro
                LOGGER.critical("flatten order result=%s", result)
            except Exception as exc:
                LOGGER.critical("flatten order failed: %s", exc)

    async def _reconcile_loop(self) -> None:
        while not self._shutdown.is_set():
            try:
                await asyncio.sleep(self.reconcile_interval)
                await self._bootstrap_state()
                await self._check_kill_condition()
            except Exception as exc:
                LOGGER.warning("reconcile loop error: %s", exc)

    async def _listenkey_keepalive_loop(self) -> None:
        while not self._shutdown.is_set():
            await asyncio.sleep(self.keepalive_interval)
            try:
                listen_key = getattr(self, "listen_key", None)
                if listen_key:
                    await self.rest.keepalive_listen_key(listen_key)
                    LOGGER.info("listenKey keepalive ok")
            except Exception as exc:
                LOGGER.warning("listenKey keepalive failed: %s", exc)

    async def _shutdown_waiter(self) -> None:
        while not self._shutdown.is_set():
            await asyncio.sleep(0.5)

    def request_shutdown(self) -> None:
        self._shutdown.set()


def setup_logging() -> None:
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
    )


async def amain() -> int:
    setup_logging()
    daemon = ApexKillSwitch()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, daemon.request_shutdown)
        except NotImplementedError:
            pass
    await daemon.run()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(amain()))
    except KeyboardInterrupt:
        raise SystemExit(130)
