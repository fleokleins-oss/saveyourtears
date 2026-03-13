# Apex Citadel v3 — Volatility Capture Pack

Pacote pronto para o novo stack:

- `hummingbot/v420_volatility_harvester.py` — script custom de pure market making, maker-only, spread dinâmico guiado pelo oráculo externo.
- `freqtrade/apex_freqai_oracle_mixin.py` — bridge FreqAI → JSON atômico e/ou Redis.
- `binance/kill_switch.py` — escudo assíncrono de drawdown para USDⓈ-M Futures.
- `.env.example` — variáveis comuns do kill-switch.
- `ops/` — exemplos de operação.

## Observação importante

Isto é um stack de **captura de volatilidade**, não HFT de co-location. Python + Docker + Hummingbot + Freqtrade operam bem como *low-latency retail infra*, mas não disputam fila de matching engine com quem está colado fisicamente no matching venue. O código foi escrito para sobreviver, não para fingir que o Pop!_OS virou Mahwah.

## 1) Hummingbot

Coloque `hummingbot/v420_volatility_harvester.py` dentro de `scripts/` do seu Hummingbot.

Exemplo de uso:

```bash
# dentro do cliente Hummingbot
create --script-config v420_volatility_harvester
start --script v420_volatility_harvester.py
```

Ou, se estiver usando o fluxo mais novo de scripts/configs, adapte para o layout da sua instalação. O script usa `ScriptStrategyBase` porque o PMM clássico segue no mundo V1/legado e a migração V2 ainda está em trânsito.

## 2) Freqtrade / FreqAI

Copie `freqtrade/apex_freqai_oracle_mixin.py` para `user_data/strategies/` ou para um módulo auxiliar importável.

A forma mais simples é:

```python
from apex_freqai_oracle_mixin import ApexFreqAIOracleMixin

class MinhaStrategy(ApexFreqAIOracleMixin, IStrategy):
    ...
```

Depois, dentro do callback `bot_loop_start`, publique o estado do regime para cada par.

## 3) Kill switch Binance

O kill-switch foi escrito para USDⓈ-M Futures, com reconciliação via REST e escuta contínua de user data stream.

```bash
cp .env.example .env
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python binance/kill_switch.py
```

## 4) Prometheus

O `kill_switch.py` já sobe um exporter embutido em `:9108/metrics`.

Métricas expostas:

- `apex_equity`
- `apex_drawdown`
- `apex_unrealized_pnl`
- `apex_position_notional`
- `apex_killswitch_triggered`
- `apex_ws_reconnects_total`

## 5) Filosofia operacional

- Maker-only no quoting principal.
- Cancelar e repor ordens só quando realmente houver motivo.
- Oracle stale = entrar em safe mode.
- Queda forte = desligar bids e despejar inventário via asks makers.
- Drawdown hard-stop = cancelar tudo, fechar tudo, respirar, sobreviver.
