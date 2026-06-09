# Solana New-Pair Scalping Bot

Automated Solana memecoin scalping engine with a real-time premium dashboard. Independent scraping, multi-layer scoring, and adaptive exit logic.

## Architecture

- **Engine** (`live_trade.py`) — live trading via Jupiter aggregator, balance pre-check, TX verification, multi-route + fallback swaps
- **Analyzer** (`paper_web.py`) — 5-layer token scoring + A7 instant-scalping filter
- **Copy-trade monitor** (`copy_trade.py`) — track smart-money wallet pings
- **GMGN trenches** (`gmgn_trenches.py`) — independent new-pair discovery

## Strategy (5-Layer Scoring)

| Layer | Signal | Source |
|-------|--------|--------|
| L1 Bundle | vol/txn ratio, bundle detection | DexScreener |
| L2 Holder | wallet age, top-holder balance | DexScreener / RugCheck |
| L3 Volume | fee-vs-volume (wash-trade detector) | global fees |
| L4 Timing | dip/bounce momentum | priceChange 5m |
| L5 Safety | mint/freeze authority, LP lock | RugCheck |

### A7 Instant-Scalping Filter (4-step)

1. **Gas fee** — high gas = crowded, slow execution
2. **Holder wallet age** — funded <24h = manipulation flag
3. **Top holder balance** — <0.2 SOL = not real players
4. **Entry market cap** — sweet-spot $10K–$500K

`2+ flags = SKIP`, `≤1 flag = GO`. Potential 60–70% scalp on fresh launch.

### Money Management

- 10% position sizing, max open positions cap
- Adaptive TP/SL per MC tier (micro 50%/-25%, mid 35%/-20%)
- Trailing stop (peak − 15%)
- 35% of profit auto-moved to savings (compounding protection)

## Dashboard

Premium real-time UI with SSE live updates: balance, P&L, open positions, win rate, signal counters, strategy rules grid.

```
http://localhost:8083
```

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env   # fill in your keys + wallet path
python3 live_trade.py
```

## ⚠️ Disclaimer

Trades real funds on Solana mainnet. Memecoin trading is extremely high-risk — you can lose your entire balance. Use at your own risk. Educational purposes only.

## License

MIT
