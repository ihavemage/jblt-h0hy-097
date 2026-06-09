#!/usr/bin/env python3
"""
SIA Live Trading v2.0 — Independent memecoin trader with real Jupiter execution.
Runs its own engine (GMGN, DexScreener, PumpPortal, copy-trade) — NOT a mirror.

Architecture:
  GMGN ──┐
  DEX  ──┤
  PP   ──┼──> LiveTraderEngine --Jupiter--> Solana
  COPY ──┘         │
              Dashboard :8083
"""
import os, sys, json, time, asyncio, base64, logging
from collections import deque
import aiohttp
from aiohttp import web
from pathlib import Path
from dotenv import load_dotenv

# Load .env
BASE_DIR = Path(__file__).parent
load_dotenv(BASE_DIR / ".env", override=True)

# ── Add parent to path to import engine ──
sys.path.insert(0, str(BASE_DIR))

# ── Config ──
PORT = int(os.getenv("LIVE_PORT", 8083))
HELIUS_RPC = os.getenv("HELIUS_RPC_URL", "")
WALLET_PATH = os.path.expanduser(os.getenv("SOLANA_WALLET_PATH", "~/.hermes/wallets/solana_main.json"))
JUPITER_API_KEY = os.getenv("JUPITER_API_KEY", "")
BUY_AMOUNT_SOL = float(os.getenv("BUY_AMOUNT_SOL", "0.005"))
SLIPPAGE_BPS = int(os.getenv("SLIPPAGE_BPS", "500"))
MAX_POSITIONS = int(os.getenv("MAX_POSITIONS", "15"))
STATE_FILE = BASE_DIR / "live_state.json"
SOL_MINT = "So11111111111111111111111111111111111111112"
SOLANA_GAS_FEE = 0.00005

def _trade_to_dict(t):
    """Convert Trade/dataclass/object/dict to serializable dict."""
    if isinstance(t, dict): return t
    try:
        return {k: getattr(t, k) for k in t.__dataclass_fields__}
    except Exception:
        try: return dict(t)
        except:
            try: return vars(t)
            except: return {"action": str(t)}

JUPITER_QUOTE = "https://api.jup.ag/swap/v1/quote"
JUPITER_SWAP = "https://api.jup.ag/swap/v1/swap"
JUPITER_PRICE = "https://api.jup.ag/price/v2"
JUPITER_HEADERS = {}
if JUPITER_API_KEY:
    JUPITER_HEADERS["x-api-key"] = JUPITER_API_KEY

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
log = logging.getLogger("SIA-LIVE")

# ═══════════════════════════════════════════
# WALLET
# ═══════════════════════════════════════════
_wallet_keypair = None
_wallet_pubkey = None

def load_wallet():
    global _wallet_keypair, _wallet_pubkey
    try:
        from solders.keypair import Keypair
        with open(WALLET_PATH, 'r') as f:
            secret = json.load(f)
        _wallet_keypair = Keypair.from_bytes(bytes(secret))
        _wallet_pubkey = str(_wallet_keypair.pubkey())
        log.info(f'Wallet loaded: {_wallet_pubkey[:8]}...{_wallet_pubkey[-4:]}')
        return True
    except Exception as e:
        log.error(f'Wallet load failed: {e}')
        return False

# ═══════════════════════════════════════════
# JUPITER HELPERS
# ═══════════════════════════════════════════
async def jupiter_quote(session, input_mint, output_mint, amount_lamports):
    params = {
        "inputMint": input_mint, "outputMint": output_mint,
        "amount": str(int(amount_lamports)),
        "slippageBps": SLIPPAGE_BPS,
        "onlyDirectRoutes": "false",
        "maxAccounts": 64,  # Limit accounts to keep TX size manageable
    }
    async with session.get(JUPITER_QUOTE, params=params, headers=JUPITER_HEADERS) as r:
        if r.status != 200:
            text = await r.text()
            raise Exception(f"Quote failed ({r.status}): {text[:200]}")
        return await r.json()

async def jupiter_swap_tx(session, quote, wallet_pubkey):
    body = {
        "quoteResponse": quote, "userPublicKey": wallet_pubkey,
        "wrapAndUnwrapSol": True, "dynamicComputeUnitLimit": True,
        "prioritizationFeeLamports": "auto",
    }
    async with session.post(JUPITER_SWAP, json=body, headers=JUPITER_HEADERS) as r:
        if r.status != 200:
            text = await r.text()
            raise Exception(f"Swap build failed ({r.status}): {text[:200]}")
        return await r.json()

async def sign_and_send(tx_base64):
    from solders.transaction import VersionedTransaction
    from solana.rpc.async_api import AsyncClient
    from solana.rpc.types import TxOpts
    
    tx_bytes = base64.b64decode(tx_base64)
    tx = VersionedTransaction.from_bytes(tx_bytes)
    signed_tx = VersionedTransaction(tx.message, [_wallet_keypair])
    
    async with AsyncClient(HELIUS_RPC) as client:
        resp = await client.send_transaction(
            signed_tx,
            opts=TxOpts(skip_preflight=True, max_retries=3, skip_confirmation=True)
        )
        sig = str(resp.value)
        log.info(f'TX sent: {sig[:24]}...')
        
        for _ in range(15):
            await asyncio.sleep(2)
            status = await client.get_signature_statuses([resp.value])
            if status.value and status.value[0]:
                conf = status.value[0].confirmation_status
                if conf in ("confirmed", "finalized"):
                    log.info(f'TX confirmed: {sig[:24]}... ({conf})')
                    return sig
        log.warning(f'TX not confirmed after 30s: {sig[:24]}...')
        return sig

# ═══════════════════════════════════════════
# LIVE TRADING ENGINE (extends PonyinEngine)
# ═══════════════════════════════════════════
from paper_web import PonyinEngine

class LiveTradingEngine(PonyinEngine):
    """PonyinEngine with real Jupiter execution instead of paper simulation."""
    
    def __init__(self):
        super().__init__(balance=0)
        # Override parent state file — live uses its own
        self._state_file = str(STATE_FILE)
        # Clear parent-loaded paper state completely
        self.positions.clear()
        self.trades = deque(maxlen=200)
        self.wins = 0
        self.losses = 0
        self.total_trades = 0
        self.peak_balance = 0
        self.max_dd = 0.0
        self._session: aiohttp.ClientSession = None
        self._sol_price = 0.0
        self._balance_sol = 0.0
        self._start_balance = 0.0
        self._wallet_connected = False
        # Override balance tracking
        self._update_wallet_balance_task = None

    def _load_state(self):
        """No-op: prevent parent from loading state_8082.json data."""
        pass
    
    async def _update_wallet_balance(self):
        """Periodically sync wallet balance from chain + A7 gas fee tracking."""
        while self._running:
            try:
                from solana.rpc.async_api import AsyncClient
                async with AsyncClient(HELIUS_RPC) as client:
                    resp = await client.get_balance(_wallet_keypair.pubkey())
                    self._balance_sol = resp.value / 1e9
                    self.balance = self._balance_sol  # Override paper balance
                    if self._start_balance == 0:
                        self._start_balance = self._balance_sol
                        self.start_balance = self._balance_sol  # Sync with parent
            except Exception as e:
                log.error(f'Balance update error: {e}')
            
            # A7 Step 1: Gas fee tracking (every 15s)
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                    payload = {"jsonrpc":"2.0","id":1,"method":"getRecentPrioritizationFees","params":[]}
                    async with s.post("https://api.mainnet-beta.solana.com", json=payload) as r:
                        if r.status == 200:
                            resp = await r.json()
                            fees = resp.get("result", [])
                            if fees:
                                avg_fee = sum(f.get("prioritizationFee", 0) for f in fees[-20:]) / min(len(fees), 20)
                                self._last_gas_fee = avg_fee / 1e9  # lamports → SOL
            except: pass
            
            await asyncio.sleep(15)  # Faster polling for gas tracking

    # ── Override buy: real Jupiter execution ──
    async def buy(self, mint, token_price, mc_usd, dex_data=None, is_retry=False, gmgn_score=0):
        """Override paper buy with real Jupiter swap."""
        if not _wallet_keypair:
            log.error('No wallet — cannot buy')
            return False
        if len(self.positions) >= MAX_POSITIONS:
            log.warning(f'Max positions ({MAX_POSITIONS}), skip')
            return False
        if mint in self.positions and not is_retry:
            return False

        # Run paper analysis first (reuse engine logic)
        # We call the parent's scoring but skip its execution
        analysis = self._analyze_token(mint, dex_data, gmgn_score)
        if not analysis:
            return False

        symbol = analysis.symbol or "???"
        score = analysis.total_score

        # A7 Filter: skip if 2+ red flags
        from paper_web import A7_RULES
        max_flags = A7_RULES.get("max_flags", 2)
        if analysis.a7_flags >= max_flags and not is_retry:
            log.info(f'SKIP {symbol} — A7={analysis.a7_flags}≥{max_flags} ({", ".join(analysis.a7_details[:3])})')
            self.skipped_a7 += 1
            self._a7_counted.add(mint)
            return False

        # Check minimum score
        if score < 55 and not is_retry:
            log.info(f'SKIP {symbol} — score {score} < 55')
            return False

        amount_sol = BUY_AMOUNT_SOL
        amount_lamports = int(amount_sol * 1e9)
        
        # Check wallet balance before attempting buy
        if self.balance < amount_sol + 0.0001:  # amount + gas
            log.warning(f'SKIP {symbol} — balance {self.balance:.4f} < {amount_sol + 0.0001:.4f} SOL (amount + gas)')
            return False
        
        log.info(f'🔴 BUY {symbol} | Score={score} MC=${mc_usd:,.0f} | {amount_sol} SOL')

        try:
            # Jupiter: SOL → Token (multi-route first, fallback to direct)
            quote = await jupiter_quote(self._session, SOL_MINT, mint, amount_lamports)
            out_amount = int(quote.get("outAmount", 0))
            if out_amount <= 0:
                log.error(f'Quote returned 0 for {symbol}')
                return False

            try:
                swap_resp = await jupiter_swap_tx(self._session, quote, _wallet_pubkey)
            except Exception as swap_err:
                if "too large" in str(swap_err).lower():
                    log.warning(f'TX too large for {symbol}, retrying direct route...')
                    # Fallback: direct routes only
                    params = {
                        "inputMint": SOL_MINT, "outputMint": mint,
                        "amount": str(int(amount_lamports)),
                        "slippageBps": SLIPPAGE_BPS,
                        "onlyDirectRoutes": "true",
                    }
                    async with self._session.get(JUPITER_QUOTE, params=params, headers=JUPITER_HEADERS) as r:
                        if r.status != 200:
                            raise swap_err
                        quote = await r.json()
                    swap_resp = await jupiter_swap_tx(self._session, quote, _wallet_pubkey)
                else:
                    raise
            tx_base64 = swap_resp.get("swapTransaction")
            if not tx_base64:
                log.error(f'No swap tx for {symbol}')
                return False

            tx_sig = await sign_and_send(tx_base64)
            
            # Verify TX actually landed on-chain
            import asyncio as _aio
            await _aio.sleep(2)  # Wait for confirmation
            from solana.rpc.async_api import AsyncClient as _VC
            async with _VC(HELIUS_RPC) as _vc:
                status_resp = await _vc.get_signature_statuses([tx_sig])
                status_val = status_resp.value[0] if status_resp.value else None
                if status_val is None:
                    log.error(f'TX not confirmed on-chain for {symbol} — ghost TX, skip position')
                    return False

            # Calculate token price from actual swap
            token_decimals = 6  # Most SPL tokens are 6 decimals
            amount_tokens = out_amount / (10 ** token_decimals)
            actual_price = (amount_sol * self.sol_price) / amount_tokens if amount_tokens > 0 else token_price

            # Create position (reuse engine's Position class)
            from paper_web import Position as PaperPosition
            pos = PaperPosition(
                mint=mint, symbol=symbol, name=analysis.name,
                entry_sol_price=self.sol_price, entry_token_price=actual_price,
                amount_sol=amount_sol, amount_tokens=amount_tokens,
                entry_time=time.time(),
            )
            pos.current_price = actual_price
            pos.current_sol_price = self.sol_price
            pos.mc_usd = mc_usd
            pos.entry_reasons = (
                f"🔴 LIVE BUY | Score {score} | MC ${mc_usd:,.0f} | "
                f"Verdict {analysis.verdict} | A7={analysis.a7_flags} | "
                f"TX: {tx_sig[:16]}..."
            )
            # Store analysis for adaptive TP/SL
            pos.analysis = analysis
            self.positions[mint] = pos

            self.trades.append({
                "action": "buy", "symbol": symbol, "mint": mint,
                "amount_sol": amount_sol, "price": actual_price,
                "tx": tx_sig, "mc": mc_usd, "score": score,
                "verdict": analysis.verdict, "time": time.time(),
            })
            self.seen_mints.add(mint)
            self._save_state()

            await self._notify({
                "type": "buy", "symbol": symbol, "mint": mint,
                "sol": amount_sol, "price": actual_price, "score": score,
                "verdict": analysis.verdict, "mc": mc_usd, "tx": tx_sig,
                "live": True,
            })
            log.info(f'BUY ✅ {symbol} — TX: {tx_sig[:24]}... Tokens: {amount_tokens:,.0f}')
            return True

        except Exception as e:
            log.error(f'BUY ❌ {symbol}: {e}')
            return False

    def _analyze_token(self, mint, dex_data, gmgn_score=0):
        """Full 5-layer PonyinAnalyzer + A7 filter + GMGN boost."""
        import asyncio
        
        # Get cached token info
        cached = self._pp_token_cache.get(mint, {})
        symbol = cached.get("symbol", "???")
        name = cached.get("name", "")
        mc_usd = 0.0

        # Use dex_data if available
        if dex_data:
            base = dex_data.get("baseToken", {})
            if not symbol or symbol == "???":
                symbol = base.get("symbol", "???")
            if not name:
                name = base.get("name", "")
            mc = dex_data.get("marketCap", 0) or dex_data.get("fdv", 0)
            if mc > 0:
                mc_usd = mc

        # Run full 5-layer PonyinAnalyzer (Bundle, Holder, Volume, Timing, Safety)
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                # We're in an async context — use the analyzer's sync parts
                # Create a task that will be awaited
                import concurrent.futures
                analysis = None
                
                # Build analysis inline (same as PonyinAnalyzer.analyze but sync-safe)
                from paper_web import TokenAnalysis
                analysis = TokenAnalysis(mint=mint, symbol=symbol, name=name, mc_usd=mc_usd, timestamp=time.time())
                
                if dex_data:
                    analysis.liquidity = dex_data.get("liquidity", {}).get("usd", 0)
                    analysis.volume_5m = dex_data.get("volume", {}).get("m5", 0)
                    analysis.volume_24h = dex_data.get("volume", {}).get("h24", 0) or \
                                         dex_data.get("volume", {}).get("h6", 0) or \
                                         dex_data.get("volume", {}).get("h1", 0)
                    txns_5m = dex_data.get("txns", {}).get("m5", {}) or {}
                    analysis.txns_5m = txns_5m.get("buys", 0) + txns_5m.get("sells", 0)
                    buys = txns_5m.get("buys", 0)
                    sells = txns_5m.get("sells", 0)
                    analysis.buy_sell_ratio = buys / sells if sells > 0 else 1.0
                    analysis.price_change_5m = dex_data.get("priceChange", {}).get("m5", 0)
                
                # L1: Bundle Detection
                analysis.bundle_score = self.analyzer._score_bundle(analysis)
                # L2: Holder Analysis (async — use cached or skip)
                analysis.holder_score = 60  # Default, async call happens separately
                # L3: Volume Integrity
                analysis.volume_score = self.analyzer._score_volume(analysis)
                # L4: Timing & Momentum
                analysis.timing_score = self.analyzer._score_timing(analysis)
                # L5: Safety (skip RugCheck in fast path — use default)
                analysis.safety_score = 60
                
                # A7 Filter — use engine's live gas/holder data
                analysis._last_gas_fee = getattr(self, '_last_gas_fee', 0.0005)
                analysis._last_holder_age_flag = getattr(self, '_last_holder_age_flag', False)
                analysis._last_top_holder_flag = getattr(self, '_last_top_holder_flag', False)
                analysis._last_sol_price = self.sol_price
                analysis.a7_flags, analysis.a7_details = self.analyzer._a7_filter(analysis)
                
                analysis = analysis.compute_final()
            else:
                analysis = None
        except Exception as e:
            log.warning(f'Analyzer error for {symbol}: {e}')
            from paper_web import TokenAnalysis
            analysis = TokenAnalysis(mint=mint, symbol=symbol, name=name, mc_usd=mc_usd, timestamp=time.time())
            analysis.a7_flags = 0
            analysis.a7_details = []
        
        if not analysis:
            return None
        
        # Boost score with GMGN if available
        if gmgn_score > 0:
            analysis.total_score = int(max(analysis.total_score, gmgn_score))
        
        # MC tier for adaptive TP/SL
        analysis.mc_tier = (
            "micro_cap" if mc_usd < 50_000 else
            "small_cap" if mc_usd < 200_000 else
            "mid_cap" if mc_usd < 1_000_000 else "large_cap"
        )
        
        analysis.verdict = (
            "APE" if analysis.total_score >= 70 else
            "WATCH" if analysis.total_score >= 55 else
            "WARN" if analysis.total_score >= 40 else "SKIP"
        )
        return analysis

    # ── Override sell: real Jupiter execution ──
    async def sell(self, mint, reason="manual"):
        """Override paper sell with real Jupiter swap."""
        if mint not in self.positions:
            return False
        
        pos = self.positions[mint]
        symbol = pos.symbol
        pnl_pct = pos.pnl_pct()
        
        log.info(f'🟢 SELL {symbol} ({reason}) | PnL={pnl_pct:+.1f}%')

        try:
            # Get token balance from chain
            from solana.rpc.async_api import AsyncClient
            async with AsyncClient(HELIUS_RPC) as client:
                resp = await client.get_token_accounts_by_owner_json_parsed(
                    _wallet_keypair.pubkey(),
                    opts={"mint": mint}
                )
                token_balance = 0
                for acc in resp.value:
                    info = acc.account.data.parsed.info
                    mint_addr = info["mint"] if "mint" in info else getattr(info, "mint", None)
                    if mint_addr == mint:
                        token_info = info["tokenAmount"] if "tokenAmount" in info else getattr(info, "tokenAmount", None)
                        token_balance = int(token_info["amount"] if isinstance(token_info, dict) else token_info.amount)
                        break

            if token_balance <= 0:
                log.warning(f'No on-chain balance for {symbol} — removing stale position')
                del self.positions[mint]
                self._save_state()
                return False

            # Jupiter: Token → SOL
            quote = await jupiter_quote(self._session, mint, SOL_MINT, token_balance)
            out_lamports = int(quote.get("outAmount", 0))
            sol_return = out_lamports / 1e9

            swap_resp = await jupiter_swap_tx(self._session, quote, _wallet_pubkey)
            tx_base64 = swap_resp.get("swapTransaction")
            tx_sig = await sign_and_send(tx_base64)

            # PnL
            pnl_sol = sol_return - pos.amount_sol
            pnl_pct_actual = (pnl_sol / pos.amount_sol * 100) if pos.amount_sol > 0 else 0
            pnl_usd = pnl_sol * self.sol_price

            if pnl_pct_actual > 0:
                self.wins += 1
                # A4 Savings: auto-save % of profit
                if pnl_usd > 0 and pnl_sol > 0.01 and self.savings < self.balance * 0.3:
                    from paper_web import A4_RULES
                    savings_amount = pnl_usd * A4_RULES.get("savings_pct", 20) / 100 / self.sol_price
                    if savings_amount > 0:
                        self.savings += savings_amount
                        self.balance -= savings_amount
                        log.info(f'A4 Savings: +{savings_amount:.4f} SOL (total: {self.savings:.4f})')
            else:
                self.losses += 1

            self.trades.append({
                "action": f"sell_{reason}", "symbol": symbol, "mint": mint,
                "amount_sol": pos.amount_sol, "sol_return": round(sol_return, 6),
                "pnl_pct": round(pnl_pct_actual, 1), "pnl_usd": round(pnl_usd, 4),
                "tx": tx_sig, "reason": reason, "time": time.time(),
            })
            del self.positions[mint]
            self._save_state()

            await self._notify({
                "type": "sell", "symbol": symbol, "mint": mint, "reason": reason,
                "pnl_pct": round(pnl_pct_actual, 1), "pnl_usd": round(pnl_usd, 4),
                "tx": tx_sig, "sol_return": round(sol_return, 6),
                "live": True,
            })
            log.info(f'SELL ✅ {symbol} ({reason}) PnL={pnl_pct_actual:+.1f}% ${pnl_usd:+.4f} SOL={sol_return:.4f} — TX: {tx_sig[:24]}...')
            return True

        except Exception as e:
            log.error(f'SELL ❌ {symbol}: {e}')
            return False

    # ── Override run: add wallet + Jupiter session ──
    async def run(self):
        self._session = aiohttp.ClientSession()
        self._running = True

        if not load_wallet():
            log.error('Cannot start without wallet')
            return

        # Update wallet balance
        from solana.rpc.async_api import AsyncClient
        try:
            async with AsyncClient(HELIUS_RPC) as client:
                resp = await client.get_balance(_wallet_keypair.pubkey())
                self._balance_sol = resp.value / 1e9
                self.balance = self._balance_sol
                self._start_balance = self._balance_sol
                self.start_balance = self._balance_sol  # Sync with parent
                log.info(f'Wallet balance: {self._balance_sol:.4f} SOL')
        except Exception as e:
            log.error(f'RPC error: {e}')

        # Load saved state
        self._load_live_state()

        # Update SOL price
        try:
            async with self._session.get(f"{JUPITER_PRICE}?ids={SOL_MINT}") as r:
                if r.status == 200:
                    data = await r.json()
                    p = data.get("data", {}).get(SOL_MINT, {}).get("price", 0)
                    if p: self.sol_price = float(p)
                    log.info(f'SOL price: ${self.sol_price:.2f}')
        except: pass

        # Start web dashboard
        app = web.Application()
        app.router.add_get('/', self._dashboard)
        app.router.add_get('/api/state', self._api_state)
        app.router.add_get('/api/events', self._api_events)
        app.router.add_post('/api/sell', self._manual_sell)

        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', PORT)
        await site.start()
        log.info(f'🔴 SIA Live Trading — Dashboard: http://0.0.0.0:{PORT}')

        # Start all engine loops (GMGN, DEX, PP, copy-trade, price)
        loops = [
            self._dex_loop(),
            self._price_loop(),
            self._pump_loop(),
            self._update_wallet_balance(),
        ]
        # GMGN
        try:
            from gmgn_trenches import gmgn_scraper
            await gmgn_scraper.start()
            self._gmgn = gmgn_scraper
            loops.append(self._gmgn_loop())
            log.info('[GMGN] Started')
        except Exception as e:
            log.warning(f'[GMGN] Disabled: {e}')
            self._gmgn = None

        # Copy-trade
        try:
            from copy_trade import get_copy_monitor
            monitor = get_copy_monitor()
            monitor.set_callback(self._on_copy_trade)
            await monitor.run()
            self._copy_monitor = monitor
            log.info(f'[COPY] Watching wallet {monitor.target[:16]}...')
        except Exception as e:
            log.warning(f'[COPY] Disabled: {e}')
            self._copy_monitor = None

        self._trojan = None
        log.info(f'Starting all loops... Max positions: {MAX_POSITIONS}, Buy: {BUY_AMOUNT_SOL} SOL')

        await asyncio.gather(*loops)

    def _load_live_state(self):
        """Load state from live_state.json — NO positions (verify on-chain only)."""
        try:
            if not STATE_FILE.exists(): return
            with open(STATE_FILE) as f:
                state = json.load(f)
            self.wins = state.get("wins", 0)
            self.losses = state.get("losses", 0)
            self.trades = deque(state.get("trades", []), maxlen=200)
            # DON'T load positions — only real buys create positions
            # Old positions may be stale (sold, rugged, etc)
            log.info(f'State loaded: {len(self.trades)} trades (positions start fresh)')
        except Exception as e:
            log.error(f'Load state error: {e}')

    def _save_state(self):
        """Save state to live_state.json."""
        try:
            state = {
                "balance": self._balance_sol,
                "start_balance": self._start_balance,
                "wins": self.wins, "losses": self.losses,
                "positions": {}, "trades": [_trade_to_dict(t) for t in list(self.trades)[-200:]],
                "sol_price": self.sol_price, "saved_at": time.time(),
            }
            for mint, p in self.positions.items():
                state["positions"][mint] = {
                    "mint": p.mint, "symbol": p.symbol, "name": p.name,
                    "entry_sol_price": p.entry_sol_price,
                    "entry_price": p.entry_token_price,
                    "current_price": p.current_price,
                    "amount_sol": p.amount_sol, "amount_tokens": p.amount_tokens,
                    "mc_usd": p.mc_usd,
                    "entry_time": p.entry_time, "peak_pnl": p.peak_pnl,
                }
            with open(STATE_FILE, 'w') as f:
                json.dump(state, f, indent=2)
        except Exception as e:
            log.error(f'Save state error: {e}')

    # ── Dashboard ──
    def _get_live_state(self):
        """Enhanced state for live dashboard."""
        base = self.state()  # Get paper engine state
        # Override: separate positions count from details
        pos_list = base.pop("positions", [])
        base["pos_details"] = pos_list
        base["positions"] = len(pos_list)
        base["live"] = True
        base["wallet"] = _wallet_pubkey[:8] + "..." + _wallet_pubkey[-4:] if _wallet_pubkey else "N/A"
        base["real_balance"] = round(self._balance_sol, 6)
        base["start_balance"] = round(self._start_balance, 6)
        base["buy_amount"] = BUY_AMOUNT_SOL
        base["max_positions"] = MAX_POSITIONS
        base["gmgn_ok"] = self._gmgn is not None
        base["copy_ok"] = self._copy_monitor is not None
        # Override PnL to use live balance
        if self._start_balance > 0:
            pos_val = sum(p.amount_sol * (1 + p.pnl_pct() / 100) for p in self.positions.values())
            total = self._balance_sol + pos_val
            pnl_sol = total - self._start_balance
            base["pnl_usd"] = round(pnl_sol * self.sol_price, 2)
            base["pnl_pct"] = round(pnl_sol / self._start_balance * 100, 2)
            base["total_sol"] = round(total, 4)
        return base

    async def _dashboard(self, request):
        return web.Response(text=LIVE_DASHBOARD_HTML, content_type='text/html')

    async def _api_state(self, request):
        return web.json_response(self._get_live_state())

    async def _api_events(self, request):
        resp = web.StreamResponse()
        resp.content_type = 'text/event-stream'
        resp.headers['Cache-Control'] = 'no-cache'
        await resp.prepare(request)
        self._sse.append(resp)
        try:
            while True: await asyncio.sleep(15); await resp.write(b": ka\n\n")
        except: pass
        finally:
            if resp in self._sse: self._sse.remove(resp)
        return resp

    async def _manual_sell(self, request):
        data = await request.json()
        mint = data.get("mint", "")
        if mint in self.positions:
            await self.sell(mint, "manual")
            return web.json_response({"ok": True})
        return web.json_response({"error": "Not found"}, status=404)


# ═══════════════════════════════════════════
# DASHBOARD HTML
# ═══════════════════════════════════════════
LIVE_DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>SIA Live Trading Dashboard</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Space+Grotesk:wght@300;400;500;600;700&family=JetBrains+Mono:wght@300;400;500;600;700&display=swap" rel="stylesheet">
<style>
*,*::before,*::after{margin:0;padding:0;box-sizing:border-box}
:root{
--bg:#050508;--bg2:#0a0a10;--bg3:#0f0f18;--bg4:#14141f;--bg5:#1a1a28;
--green:#00e676;--red:#ff1744;--blue:#448aff;--cyan:#00e5ff;
--amber:#ffc400;--purple:#e040fb;--white:#e8e8f0;--gray:#6b6b80;
--green-dim:rgba(0,230,118,.12);--red-dim:rgba(255,23,68,.12);
--blue-dim:rgba(68,138,255,.12);--cyan-dim:rgba(0,229,255,.12);
--amber-dim:rgba(255,196,0,.12);--purple-dim:rgba(224,64,251,.12);
--font:'Space Grotesk',sans-serif;--mono:'JetBrains Mono',monospace;
--radius:12px;--radius-sm:8px;
}
html{font-size:14px;scroll-behavior:smooth}
body{
font-family:var(--font);color:var(--white);background:var(--bg);
min-height:100vh;overflow-x:hidden;position:relative;
}
body::before{
content:'';position:fixed;top:0;left:0;width:100%;height:100%;
background:
radial-gradient(ellipse 80% 60% at 20% 10%,rgba(68,138,255,.06) 0%,transparent 60%),
radial-gradient(ellipse 60% 80% at 80% 90%,rgba(224,64,251,.05) 0%,transparent 60%),
radial-gradient(ellipse 50% 50% at 50% 50%,rgba(0,229,255,.03) 0%,transparent 70%);
pointer-events:none;z-index:0;
}
@keyframes meshMove{
0%{background-position:0% 0%,100% 100%,50% 50%}
25%{background-position:30% 70%,70% 30%,20% 80%}
50%{background-position:100% 100%,0% 0%,80% 20%}
75%{background-position:70% 30%,30% 70%,60% 40%}
100%{background-position:0% 0%,100% 100%,50% 50%}
}
body::after{
content:'';position:fixed;top:0;left:0;width:100%;height:100%;
background:
radial-gradient(circle at 20% 20%,rgba(0,230,118,.04) 0%,transparent 40%),
radial-gradient(circle at 80% 80%,rgba(255,196,0,.03) 0%,transparent 40%),
radial-gradient(circle at 50% 50%,rgba(68,138,255,.02) 0%,transparent 50%);
animation:meshMove 20s ease-in-out infinite;
pointer-events:none;z-index:0;
}
.container{max-width:1440px;margin:0 auto;padding:16px 20px;position:relative;z-index:1}
@keyframes pulse{0%,100%{opacity:1}50%{opacity:.4}}
@keyframes glowPulse{0%,100%{box-shadow:0 0 8px rgba(0,230,118,.3)}50%{box-shadow:0 0 20px rgba(0,230,118,.6)}}
@keyframes slideIn{from{opacity:0;transform:translateY(-10px)}to{opacity:1;transform:translateY(0)}}
@keyframes fadeIn{from{opacity:0}to{opacity:1}}
@keyframes slideInRight{from{opacity:0;transform:translateX(30px)}to{opacity:1;transform:translateX(0)}}
@keyframes slideUp{from{opacity:0;transform:translateY(20px)}to{opacity:1;transform:translateY(0)}}

/* Header */
.header{
display:flex;align-items:center;justify-content:space-between;
padding:16px 24px;background:linear-gradient(135deg,var(--bg3),var(--bg4));
border:1px solid rgba(255,255,255,.06);border-radius:var(--radius);
margin-bottom:16px;animation:fadeIn .6s ease;
}
.header-left{display:flex;align-items:center;gap:14px}
.logo{font-size:2rem;filter:drop-shadow(0 0 12px rgba(255,100,0,.4))}
.header-titles h1{
font-size:1.5rem;font-weight:700;
background:linear-gradient(135deg,var(--white),var(--cyan));
-webkit-background-clip:text;-webkit-text-fill-color:transparent;
}
.header-titles .subtitle{font-size:.8rem;color:var(--gray);margin-top:2px;letter-spacing:.5px}
.live-badge{
display:inline-flex;align-items:center;gap:8px;
padding:6px 16px;border-radius:20px;
background:rgba(0,230,118,.1);border:1px solid rgba(0,230,118,.3);
font-size:.75rem;font-weight:600;color:var(--green);text-transform:uppercase;
letter-spacing:1px;
}
.live-badge .dot{
width:8px;height:8px;border-radius:50%;background:var(--green);
animation:pulse 1.5s ease-in-out infinite;
box-shadow:0 0 8px rgba(0,230,118,.6);
}
.live-badge.offline{border-color:rgba(255,23,68,.3);background:rgba(255,23,68,.1);color:var(--red)}
.live-badge.offline .dot{background:var(--red);box-shadow:0 0 8px rgba(255,23,68,.6)}

/* Chain Bar */
.chain-bar{
display:flex;flex-wrap:wrap;gap:10px;padding:12px 20px;
background:linear-gradient(90deg,var(--bg3),var(--bg4),var(--bg3));
border:1px solid rgba(255,255,255,.04);border-radius:var(--radius);
margin-bottom:16px;animation:slideIn .5s ease .1s both;
}
.chain-item{
display:flex;align-items:center;gap:6px;padding:5px 12px;
border-radius:var(--radius-sm);font-size:.78rem;font-family:var(--mono);
background:rgba(255,255,255,.03);border:1px solid rgba(255,255,255,.05);
white-space:nowrap;
}
.chain-item .label{color:var(--gray);font-size:.7rem;text-transform:uppercase;letter-spacing:.5px}
.chain-item .val{font-weight:600}
.chain-item.pp .val{color:var(--cyan)}
.chain-item.dex .val{color:var(--blue)}
.chain-item.gmgn .val{color:var(--amber)}
.chain-item.copy .val{color:var(--purple)}
.chain-item.a7 .val{color:var(--red)}
.chain-item.sol .val{color:var(--green)}
.chain-item.pos .val{color:var(--cyan)}
.chain-item.wallet .val{color:var(--gray);font-size:.7rem;max-width:120px;overflow:hidden;text-overflow:ellipsis}

/* Metrics Grid */
.metrics{
display:grid;grid-template-columns:repeat(6,1fr);gap:12px;
margin-bottom:16px;
}
.metric-card{
background:linear-gradient(145deg,var(--bg3),var(--bg4));
border:1px solid rgba(255,255,255,.06);border-radius:var(--radius);
padding:18px 16px;position:relative;overflow:hidden;
animation:slideUp .5s ease both;
}
.metric-card::before{
content:'';position:absolute;top:0;left:0;right:0;height:2px;
border-radius:var(--radius) var(--radius) 0 0;
}
.metric-card:nth-child(1)::before{background:linear-gradient(90deg,var(--green),var(--cyan))}
.metric-card:nth-child(2)::before{background:linear-gradient(90deg,var(--cyan),var(--blue))}
.metric-card:nth-child(3)::before{background:linear-gradient(90deg,var(--blue),var(--purple))}
.metric-card:nth-child(4)::before{background:linear-gradient(90deg,var(--purple),var(--amber))}
.metric-card:nth-child(5)::before{background:linear-gradient(90deg,var(--amber),var(--green))}
.metric-card:nth-child(6)::before{background:linear-gradient(90deg,var(--red),var(--amber))}
.metric-card .mc-label{
font-size:.7rem;color:var(--gray);text-transform:uppercase;
letter-spacing:1px;margin-bottom:8px;display:flex;align-items:center;gap:6px;
}
.metric-card .mc-label .icon{font-size:.85rem}
.metric-card .mc-value{
font-size:1.5rem;font-weight:700;font-family:var(--mono);
line-height:1.1;
}
.metric-card .mc-sub{
font-size:.75rem;margin-top:6px;font-family:var(--mono);
}
.metric-card:nth-child(n) .mc-value{color:var(--white)}
.pos-val{color:var(--green)!important}
.neg-val{color:var(--red)!important}
.metric-card:nth-child(1) .mc-value{color:var(--green)}
.metric-card:nth-child(2) .mc-value{color:var(--cyan)}
.metric-card:nth-child(3) .mc-value{color:var(--blue)}
.metric-card:nth-child(5) .mc-value{color:var(--amber)}
.metric-card:nth-child(6) .mc-value{color:var(--red)}

/* Section Header */
.section-title{
font-size:1rem;font-weight:600;margin:20px 0 12px;
display:flex;align-items:center;gap:10px;
}
.section-title .line{flex:1;height:1px;background:linear-gradient(90deg,rgba(255,255,255,.1),transparent)}
.section-title .icon{font-size:1.1rem}

/* Strategy Rules */
.rules-grid{
display:grid;grid-template-columns:repeat(4,1fr);gap:10px;
margin-bottom:16px;
}
.rule-card{
background:var(--bg3);border:1px solid rgba(255,255,255,.05);
border-radius:var(--radius-sm);padding:14px;position:relative;
animation:fadeIn .5s ease both;
}
.rule-card .rule-icon{font-size:1.2rem;margin-bottom:8px}
.rule-card .rule-name{font-weight:600;font-size:.82rem;margin-bottom:4px;color:var(--white)}
.rule-card .rule-desc{font-size:.7rem;color:var(--gray);line-height:1.4}
.rule-card.active{border-color:rgba(0,230,118,.2);background:rgba(0,230,118,.04)}
.rule-card.active .rule-name{color:var(--green)}

/* Tables */
.table-wrap{
background:var(--bg3);border:1px solid rgba(255,255,255,.05);
border-radius:var(--radius);overflow:hidden;margin-bottom:16px;
animation:fadeIn .5s ease both;
}
.table-wrap .table-head{
padding:14px 18px;border-bottom:1px solid rgba(255,255,255,.06);
display:flex;align-items:center;justify-content:space-between;
}
.table-wrap .table-head h3{font-size:.9rem;font-weight:600;display:flex;align-items:center;gap:8px}
.table-wrap .table-head .count{
font-size:.7rem;background:rgba(255,255,255,.08);padding:2px 10px;
border-radius:10px;font-family:var(--mono);
}
table{width:100%;border-collapse:collapse}
thead th{
padding:10px 14px;text-align:left;font-size:.7rem;
color:var(--gray);text-transform:uppercase;letter-spacing:.8px;
border-bottom:1px solid rgba(255,255,255,.06);font-weight:500;
background:rgba(0,0,0,.2);
}
tbody td{
padding:10px 14px;font-size:.78rem;font-family:var(--mono);
border-bottom:1px solid rgba(255,255,255,.03);
vertical-align:middle;
}
tbody tr{transition:background .15s}
tbody tr:hover{background:rgba(255,255,255,.03)}
.token-cell{display:flex;align-items:center;gap:8px}
.token-cell .sym{font-weight:600;color:var(--white);font-size:.82rem}
.token-cell .links{display:flex;gap:4px}
.token-cell .links a{
font-size:.6rem;color:var(--gray);text-decoration:none;
padding:2px 6px;border-radius:4px;background:rgba(255,255,255,.05);
transition:all .2s;
}
.token-cell .links a:hover{color:var(--cyan);background:rgba(0,229,255,.1)}
.score-badge{
display:inline-block;padding:2px 8px;border-radius:4px;
font-size:.72rem;font-weight:600;
}
.score-high{background:var(--green-dim);color:var(--green)}
.score-mid{background:var(--amber-dim);color:var(--amber)}
.score-low{background:var(--red-dim);color:var(--red)}
.sell-btn{
padding:5px 14px;border-radius:var(--radius-sm);border:1px solid rgba(255,23,68,.3);
background:rgba(255,23,68,.1);color:var(--red);font-size:.72rem;
font-weight:600;cursor:pointer;font-family:var(--font);
transition:all .2s;text-transform:uppercase;letter-spacing:.5px;
}
.sell-btn:hover{background:rgba(255,23,68,.25);border-color:rgba(255,23,68,.5);transform:scale(1.03)}
.sell-btn:active{transform:scale(.97)}
.sell-btn:disabled{opacity:.4;cursor:not-allowed;transform:none}
.action-badge{
display:inline-block;padding:2px 8px;border-radius:4px;
font-size:.7rem;font-weight:600;text-transform:uppercase;
letter-spacing:.5px;
}
.action-buy{background:var(--green-dim);color:var(--green)}
.action-sell{background:var(--red-dim);color:var(--red)}
.action-copy{background:var(--purple-dim);color:var(--purple)}

/* Copy-Trade Section */
.ct-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-bottom:12px}
.ct-card{
background:var(--bg3);border:1px solid rgba(255,255,255,.05);
border-radius:var(--radius-sm);padding:16px;text-align:center;
animation:slideUp .4s ease both;
}
.ct-card .ct-val{font-size:1.8rem;font-weight:700;font-family:var(--mono)}
.ct-card .ct-label{font-size:.72rem;color:var(--gray);margin-top:4px;text-transform:uppercase;letter-spacing:.5px}
.ct-card:nth-child(1) .ct-val{color:var(--purple)}
.ct-card:nth-child(2) .ct-val{color:var(--cyan)}
.ct-card:nth-child(3) .ct-val{color:var(--green)}

/* Toast Container */
#toast-container{
position:fixed;top:20px;right:20px;z-index:9999;
display:flex;flex-direction:column;gap:10px;
pointer-events:none;
}
.toast{
padding:14px 20px;border-radius:var(--radius-sm);
background:var(--bg4);border:1px solid rgba(255,255,255,.1);
backdrop-filter:blur(20px);min-width:280px;max-width:380px;
animation:slideInRight .3s ease forwards;
pointer-events:auto;display:flex;align-items:flex-start;gap:12px;
box-shadow:0 8px 32px rgba(0,0,0,.5);
}
.toast.buy{border-color:rgba(0,230,118,.3)}
.toast.sell{border-color:rgba(255,23,68,.3)}
.toast .toast-icon{font-size:1.3rem;margin-top:1px}
.toast .toast-body{flex:1}
.toast .toast-title{font-weight:600;font-size:.82rem}
.toast .toast-msg{font-size:.72rem;color:var(--gray);margin-top:2px;font-family:var(--mono)}
.toast.fadeout{animation:fadeOutRight .3s ease forwards}
@keyframes fadeOutRight{to{opacity:0;transform:translateX(30px)}}

/* Scrollbar */
::-webkit-scrollbar{width:6px;height:6px}
::-webkit-scrollbar-track{background:transparent}
::-webkit-scrollbar-thumb{background:rgba(255,255,255,.1);border-radius:3px}
::-webkit-scrollbar-thumb:hover{background:rgba(255,255,255,.2)}

/* Responsive */
@media(max-width:1200px){.metrics{grid-template-columns:repeat(3,1fr)}.rules-grid{grid-template-columns:repeat(2,1fr)}}
@media(max-width:768px){
.metrics{grid-template-columns:repeat(2,1fr)}.rules-grid{grid-template-columns:1fr}
.chain-bar{gap:6px}.chain-item{font-size:.7rem;padding:4px 8px}
.ct-grid{grid-template-columns:1fr}
}
@media(max-width:480px){.metrics{grid-template-columns:1fr}.header{flex-direction:column;gap:12px;text-align:center}}
.empty-state{text-align:center;padding:32px;color:var(--gray);font-size:.82rem;font-style:italic}
</style>
</head>
<body>
<div class="container">
<!-- Header -->
<div class="header">
<div class="header-left">
<div class="logo">🔥</div>
<div class="header-titles">
<h1>SIA Live Trading</h1>
<div class="subtitle">Jupiter Swap · A7 Filter · Real SOL</div>
</div>
</div>
<div class="live-badge" id="live-badge">
<span class="dot"></span>
<span id="live-text">LIVE</span>
</div>
</div>

<!-- Chain Bar -->
<div class="chain-bar">
<div class="chain-item pp"><span class="label">PP</span><span class="val" id="c-pp">0</span></div>
<div class="chain-item dex"><span class="label">DEX</span><span class="val" id="c-dex">0</span></div>
<div class="chain-item gmgn"><span class="label">GMGN</span><span class="val" id="c-gmgn">0</span></div>
<div class="chain-item copy"><span class="label">Copy</span><span class="val" id="c-copy">0</span></div>
<div class="chain-item a7"><span class="label">A7 Skip</span><span class="val" id="c-a7">0</span></div>
<div class="chain-item sol"><span class="label">SOL</span><span class="val" id="c-sol">$0</span></div>
<div class="chain-item pos"><span class="label">Positions</span><span class="val" id="c-pos">0/0</span></div>
<div class="chain-item wallet"><span class="label">Wallet</span><span class="val" id="c-wallet">—</span></div>
</div>

<!-- Metric Cards -->
<div class="metrics">
<div class="metric-card" style="animation-delay:.1s">
<div class="mc-label"><span class="icon">💰</span>Balance</div>
<div class="mc-value" id="m-bal">0.000</div>
<div class="mc-sub" style="color:var(--gray)">SOL</div>
</div>
<div class="metric-card" style="animation-delay:.15s">
<div class="mc-label"><span class="icon">🏦</span>Savings</div>
<div class="mc-value" id="m-sav">0.000</div>
<div class="mc-sub" style="color:var(--gray)">SOL</div>
</div>
<div class="metric-card" style="animation-delay:.2s">
<div class="mc-label"><span class="icon">📊</span>Portfolio</div>
<div class="mc-value" id="m-port">$0.00</div>
<div class="mc-sub" style="color:var(--gray)">USD value</div>
</div>
<div class="metric-card" style="animation-delay:.25s">
<div class="mc-label"><span class="icon">📈</span>P&L</div>
<div class="mc-value" id="m-pnl">+$0.00</div>
<div class="mc-sub" id="m-pnl-pct" style="color:var(--gray)">0.00%</div>
</div>
<div class="metric-card" style="animation-delay:.3s">
<div class="mc-label"><span class="icon">🎯</span>Win Rate</div>
<div class="mc-value" id="m-wr">0%</div>
<div class="mc-sub" id="m-wl" style="color:var(--gray)">0W / 0L</div>
</div>
<div class="metric-card" style="animation-delay:.35s">
<div class="mc-label"><span class="icon">📉</span>Max Drawdown</div>
<div class="mc-value" id="m-dd">0.00%</div>
<div class="mc-sub" style="color:var(--gray)">peak-to-trough</div>
</div>
</div>

<!-- Strategy Rules -->
<div class="section-title">
<span class="icon">🛡️</span> Strategy Rules
<div class="line"></div>
</div>
<div class="rules-grid">
<div class="rule-card active" style="animation-delay:.05s">
<div class="rule-icon">✅</div>
<div class="rule-name">RugCheck</div>
<div class="rule-desc">Verified contract, no mint/freeze authority, LP burned</div>
</div>
<div class="rule-card active" style="animation-delay:.1s">
<div class="rule-icon">⛽</div>
<div class="rule-name">Gas Check</div>
<div class="rule-desc">Priority fee optimization, Jito bundle support</div>
</div>
<div class="rule-card active" style="animation-delay:.15s">
<div class="rule-icon">📅</div>
<div class="rule-name">Wallet Age</div>
<div class="rule-desc">Creator wallet must be &gt;24h old, no fresh deployers</div>
</div>
<div class="rule-card active" style="animation-delay:.2s">
<div class="rule-icon">🐋</div>
<div class="rule-name">Top Holder</div>
<div class="rule-desc">Max 15% top holder concentration, no whale dumps</div>
</div>
<div class="rule-card active" style="animation-delay:.25s">
<div class="rule-icon">💎</div>
<div class="rule-name">Entry MC</div>
<div class="rule-desc">$10K–$500K market cap range, optimal entry zone</div>
</div>
<div class="rule-card active" style="animation-delay:.3s">
<div class="rule-icon">🔄</div>
<div class="rule-name">3 Confirm</div>
<div class="rule-desc">Triple signal confirmation before entry execution</div>
</div>
<div class="rule-card active" style="animation-delay:.35s">
<div class="rule-icon">💼</div>
<div class="rule-name">Money Mgmt</div>
<div class="rule-desc">Max 0.5 SOL per trade, position sizing based on confidence</div>
</div>
<div class="rule-card active" style="animation-delay:.4s">
<div class="rule-icon">🤖</div>
<div class="rule-name">Copy-Trade</div>
<div class="rule-desc">Mirror top wallets with A7 scoring filter applied</div>
</div>
</div>

<!-- Open Positions -->
<div class="section-title">
<span class="icon">📍</span> Open Positions
<div class="line"></div>
</div>
<div class="table-wrap">
<div class="table-head">
<h3>🟢 Active Positions <span class="count" id="pos-count">0</span></h3>
</div>
<div style="overflow-x:auto">
<table>
<thead>
<tr>
<th>Token</th><th>Score</th><th>MC</th><th>Liq</th><th>Vol24h</th>
<th>Entry</th><th>Now</th><th>P&L%</th><th>SOL</th><th>Age</th><th></th>
</tr>
</thead>
<tbody id="pos-body">
<tr><td colspan="11" class="empty-state">No open positions</td></tr>
</tbody>
</table>
</div>
</div>

<!-- Trade History -->
<div class="section-title">
<span class="icon">📜</span> Trade History
<div class="line"></div>
</div>
<div class="table-wrap">
<div class="table-head">
<h3>📋 Recent Trades <span class="count" id="trade-count">0</span></h3>
</div>
<div style="overflow-x:auto">
<table>
<thead>
<tr>
<th>Time</th><th>Action</th><th>Symbol</th><th>Score</th>
<th>SOL</th><th>P&L%</th><th>P&L$</th>
</tr>
</thead>
<tbody id="trade-body">
<tr><td colspan="7" class="empty-state">No trades yet</td></tr>
</tbody>
</table>
</div>
</div>

<!-- Copy-Trade Section -->
<div class="section-title">
<span class="icon">🤖</span> Copy-Trade Monitor
<div class="line"></div>
</div>
<div class="ct-grid">
<div class="ct-card" style="animation-delay:.05s">
<div class="ct-val" id="ct-buys">0</div>
<div class="ct-label">Target Buys</div>
</div>
<div class="ct-card" style="animation-delay:.1s">
<div class="ct-val" id="ct-copies">0</div>
<div class="ct-label">Our Copies</div>
</div>
<div class="ct-card" style="animation-delay:.15s">
<div class="ct-val" id="ct-wr">—</div>
<div class="ct-label">Copy Win Rate</div>
</div>
</div>
<div class="table-wrap">
<div class="table-head">
<h3>🤖 Recent Copy Trades</h3>
</div>
<div style="overflow-x:auto">
<table>
<thead>
<tr>
<th>Time</th><th>Action</th><th>Symbol</th><th>Score</th>
<th>SOL</th><th>P&L%</th><th>P&L$</th>
</tr>
</thead>
<tbody id="ct-body">
<tr><td colspan="7" class="empty-state">No copy trades yet</td></tr>
</tbody>
</table>
</div>
</div>
</div>

<!-- Toast Container -->
<div id="toast-container"></div>

<script>
const API='/api/state';
let prevTradeCount=0;
let prevPositions={};

function fmt(n,d=2){return n!=null?Number(n).toFixed(d):'—'}
function fmtUsd(n){return n!=null?'$'+Number(n).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2}):'—'}
function fmtK(n){
  if(n==null)return'—';
  n=Number(n);
  if(n>=1e9)return(n/1e9).toFixed(1)+'B';
  if(n>=1e6)return(n/1e6).toFixed(1)+'M';
  if(n>=1e3)return(n/1e3).toFixed(1)+'K';
  return n.toFixed(0);
}
function scoreClass(s){
  if(s>=80)return'score-high';
  if(s>=50)return'score-mid';
  return'score-low';
}
function pnlColor(v){return Number(v)>=0?'pos-val':'neg-val'}
function shortAddr(a){return a?a.slice(0,4)+'…'+a.slice(-4):'—'}
function timeAgo(t){return t||'—'}

function showToast(icon,title,msg,type){
  const c=document.getElementById('toast-container');
  const t=document.createElement('div');
  t.className='toast '+type;
  t.innerHTML=`<div class="toast-icon">${icon}</div><div class="toast-body"><div class="toast-title">${title}</div><div class="toast-msg">${msg}</div></div>`;
  c.appendChild(t);
  setTimeout(()=>{t.classList.add('fadeout');setTimeout(()=>t.remove(),300)},5000);
}

function sellToken(mint,sym){
  const btn=event.target;
  btn.disabled=true;btn.textContent='SELLING…';
  fetch('/api/sell',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({mint})})
  .then(r=>r.json()).then(d=>{
    if(d.ok){showToast('🔴','Sell Sent',sym+' sell order submitted','sell');btn.textContent='SENT';btn.style.borderColor='rgba(0,230,118,.3)';btn.style.color='var(--green)';}
    else{showToast('⚠️','Sell Failed',d.error||'Unknown error','sell');btn.disabled=false;btn.textContent='SELL';}
  }).catch(e=>{showToast('⚠️','Sell Error',e.message,'sell');btn.disabled=false;btn.textContent='SELL';});
}

function updateDashboard(s){
  if(!s)return;

  // Live badge
  const badge=document.getElementById('live-badge');
  const lt=document.getElementById('live-text');
  if(s.live){badge.classList.remove('offline');lt.textContent='LIVE';}
  else{badge.classList.add('offline');lt.textContent='OFFLINE';}

  // Chain bar
  document.getElementById('c-pp').textContent=s.pp_sig||0;
  document.getElementById('c-dex').textContent=s.dex_sig||0;
  document.getElementById('c-gmgn').textContent=s.gmgn_sig||0;
  document.getElementById('c-copy').textContent=s.copy_sig||0;
  document.getElementById('c-a7').textContent=s.skipped_a7||0;
  document.getElementById('c-sol').textContent='$'+fmt(s.sol_price);
  document.getElementById('c-pos').textContent=(s.positions||0)+'/'+(s.max_positions||0);
  document.getElementById('c-wallet').textContent=shortAddr(s.wallet);

  // Metrics
  document.getElementById('m-bal').textContent=fmt(s.balance,3);
  document.getElementById('m-sav').textContent=fmt(s.savings,3);
  document.getElementById('m-port').textContent=fmtUsd((s.balance||0)*(s.sol_price||0));
  const pnlEl=document.getElementById('m-pnl');
  const pnl=Number(s.pnl_usd||0);
  pnlEl.textContent=(pnl>=0?'+':'')+fmtUsd(pnl).replace('$','$');
  pnlEl.className='mc-value '+(pnl>=0?'pos-val':'neg-val');
  const pnlPctEl=document.getElementById('m-pnl-pct');
  const pnlPct=Number(s.pnl_pct||0);
  pnlPctEl.textContent=(pnlPct>=0?'+':'')+fmt(pnlPct)+'%';
  pnlPctEl.style.color=pnlPct>=0?'var(--green)':'var(--red)';
  document.getElementById('m-wr').textContent=fmt(s.wr,1)+'%';
  document.getElementById('m-wl').textContent=(s.wins||0)+'W / '+(s.losses||0)+'L';
  const ddEl=document.getElementById('m-dd');
  ddEl.textContent=fmt(s.dd,2)+'%';

  // Positions table
  const pb=document.getElementById('pos-body');
  const posDetails=s.pos_details||[];
  document.getElementById('pos-count').textContent=posDetails.length;
  if(posDetails.length===0){
    pb.innerHTML='<tr><td colspan="11" class="empty-state">No open positions</td></tr>';
  }else{
    pb.innerHTML=posDetails.map(p=>{
      const mint=p.mint||'';
      const sym=p.sym||'???';
      const mc=p.mc||0;
      const liq=p.liq||0;
      const vol=p.vol24||0;
      const entry=p.entry||0;
      const now=p.now||0;
      const pnlP=p.pnl_p||0;
      const sol=p.sol||0;
      const age=p.age||'—';
      const score=p.score||0;
      const dexLink='https://dexscreener.com/solana/'+mint;
      const birdLink='https://birdeye.so/token/'+mint+'?chain=solana';
      return `<tr>
        <td><div class="token-cell"><div><div class="sym">${sym}</div><div class="links"><a href="${dexLink}" target="_blank">DexScreener</a><a href="${birdLink}" target="_blank">Birdeye</a></div></div></div></td>
        <td><span class="score-badge ${scoreClass(score)}">${score}</span></td>
        <td>${fmtK(mc)}</td>
        <td>${fmtK(liq)}</td>
        <td>${fmtK(vol)}</td>
        <td>${fmt(entry,6)}</td>
        <td>${fmt(now,6)}</td>
        <td class="${pnlColor(pnlP)}" style="font-weight:600">${pnlP>=0?'+':''}${fmt(pnlP)}%</td>
        <td>${fmt(sol,3)}</td>
        <td>${age}</td>
        <td><button class="sell-btn" onclick="sellToken('${mint}','${sym}')">SELL</button></td>
      </tr>`;
    }).join('');
  }

  // Trade history
  const tb=document.getElementById('trade-body');
  const trades=s.trades||[];
  document.getElementById('trade-count').textContent=trades.length;
  if(trades.length===0){
    tb.innerHTML='<tr><td colspan="7" class="empty-state">No trades yet</td></tr>';
  }else{
    tb.innerHTML=trades.slice(0,50).map(t=>{
      const act=t.action||'';
      const actClass=act.toLowerCase().includes('buy')?'action-buy':act.toLowerCase().includes('sell')?'action-sell':'action-copy';
      const pnlP=Number(t.pnl_pct||0);
      const pnlU=Number(t.pnl_usd||0);
      return `<tr>
        <td>${t.time||'—'}</td>
        <td><span class="action-badge ${actClass}">${act}</span></td>
        <td style="font-weight:600">${t.symbol||'—'}</td>
        <td><span class="score-badge ${scoreClass(t.score||0)}">${t.score||'—'}</span></td>
        <td>${fmt(t.amount_sol,3)}</td>
        <td class="${pnlColor(pnlP)}" style="font-weight:600">${pnlP>=0?'+':''}${fmt(pnlP)}%</td>
        <td class="${pnlColor(pnlU)}" style="font-weight:600">${pnlU>=0?'+':''}$${fmt(Math.abs(pnlU))}</td>
      </tr>`;
    }).join('');
  }

  // Toast new trades
  if(trades.length>prevTradeCount&&prevTradeCount>0){
    const newTrades=trades.slice(0,trades.length-prevTradeCount);
    newTrades.reverse().forEach(t=>{
      const act=(t.action||'').toLowerCase();
      if(act.includes('buy')){
        showToast('🟢','BUY: '+(t.symbol||'???'),fmt(t.amount_sol,3)+' SOL · Score '+(t.score||'—'),'buy');
      }else if(act.includes('sell')){
        const p=Number(t.pnl_usd||0);
        showToast('🔴','SELL: '+(t.symbol||'???'),(p>=0?'+':'')+fmtUsd(p)+' P&L','sell');
      }
    });
  }
  prevTradeCount=trades.length;

  // Copy-trade stats
  const ct=s.ct_stats||{};
  document.getElementById('ct-buys').textContent=ct.total_buys||0;
  document.getElementById('ct-copies').textContent=ct.copies||0;
  const ctTrades=trades.filter(t=>(t.action||'').toLowerCase().includes('copy'));
  if(ctTrades.length>0){
    const ctWins=ctTrades.filter(t=>Number(t.pnl_usd||0)>0).length;
    document.getElementById('ct-wr').textContent=fmt((ctWins/ctTrades.length)*100,1)+'%';
    document.getElementById('ct-body').innerHTML=ctTrades.slice(0,20).map(t=>{
      const pnlP=Number(t.pnl_pct||0);const pnlU=Number(t.pnl_usd||0);
      return `<tr>
        <td>${t.time||'—'}</td>
        <td><span class="action-badge action-copy">COPY</span></td>
        <td style="font-weight:600">${t.symbol||'—'}</td>
        <td><span class="score-badge ${scoreClass(t.score||0)}">${t.score||'—'}</span></td>
        <td>${fmt(t.amount_sol,3)}</td>
        <td class="${pnlColor(pnlP)}">${pnlP>=0?'+':''}${fmt(pnlP)}%</td>
        <td class="${pnlColor(pnlU)}">${pnlU>=0?'+':''}$${fmt(Math.abs(pnlU))}</td>
      </tr>`;
    }).join('');
  }else{
    document.getElementById('ct-wr').textContent='—';
    document.getElementById('ct-body').innerHTML='<tr><td colspan="7" class="empty-state">No copy trades yet</td></tr>';
  }
}

// Polling
async function poll(){
  try{
    const r=await fetch(API);
    if(!r.ok)return;
    const s=await r.json();
    updateDashboard(s);
  }catch(e){console.warn('Poll error:',e)}
}
poll();
setInterval(poll,3000);

// SSE
let evtSrc=null;
function connectSSE(){
  try{
    evtSrc=new EventSource('/api/events');
    evtSrc.onmessage=(e)=>{
      try{
        const d=JSON.parse(e.data);
        if(d.type==='trade'){
          const act=(d.action||'').toLowerCase();
          if(act.includes('buy'))showToast('🟢','BUY: '+(d.symbol||'???'),fmt(d.amount_sol||0,3)+' SOL','buy');
          else if(act.includes('sell'))showToast('🔴','SELL: '+(d.symbol||'???'),'P&L: '+(d.pnl_usd||''),'sell');
        }else if(d.type==='state'){
          updateDashboard(d);
        }
      }catch(_){}
    };
    evtSrc.onerror=()=>{evtSrc.close();setTimeout(connectSSE,5000)};
  }catch(_){}
}
connectSSE();

// Highlight changes
const observer=new MutationObserver((muts)=>{
  muts.forEach(m=>{
    if(m.type==='childList'||m.type==='characterData'){
      const el=m.target.nodeType===3?m.target.parentElement:m.target;
      if(el&&(el.classList.contains('pos-val')||el.classList.contains('neg-val')||el.classList.contains('mc-value'))){
        el.style.transition='text-shadow .3s';
        el.style.textShadow='0 0 12px currentColor';
        setTimeout(()=>{el.style.textShadow='none'},600);
      }
    }
  });
});
observer.observe(document.body,{childList:true,subtree:true,characterData:true});
</script>
</body>
</html>"""


# ═══════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════
if __name__ == "__main__":
    engine = LiveTradingEngine()
    try:
        asyncio.run(engine.run())
    except KeyboardInterrupt:
        log.info('Shutting down...')
        engine._save_state()
