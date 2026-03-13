# Operação Rápida

## 1. Freqtrade publica o oráculo

O processo do Freqtrade/FreqAI deve escrever um JSON fresco em `/tmp/apex_freqai_oracle.json`.

## 2. Hummingbot lê o oráculo

O script `v420_volatility_harvester.py` lê esse arquivo a cada tick.

## 3. Kill switch fica em paralelo

Suba `binance/kill_switch.py` fora do container do Hummingbot, ou num sidecar separado.

## 4. Docker kill real

A parte de `docker stop hummingbot` não foi embutida no kill switch porque isso depende do ambiente. Em produção, o caminho limpo é fazer o Prometheus/Alertmanager ou um systemd unit observar `apex_killswitch_triggered == 1` e então derrubar os containers desejados.
