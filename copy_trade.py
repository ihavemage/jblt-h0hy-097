"""
Copy-Trade Monitor
Watches a target Solana wallet for new token buys via WebSocket.
When target buys a token → alert + paper trade.
"""

import asyncio
import json
import time
import aiohttp
from typing import Callable, Optional, Dict, Set
from dataclasses import dataclass, field

# Target wallet to copy-trade
COPY_TARGET = "3NtxeVw1TUKM5i6o7SMx8pnbnwq7q6qoXN5WHAfnHmWJ"

# Solana WebSocket endpoints (fallback)
WS_ENDPOINTS = [
    "wss://api.mainnet-beta.solana.com",
    "wss://solana-mainnet.g.alchemy.com/v2/demo",
]

# RPC endpoints for fetching tx details
RPC_ENDPOINTS = [
    "https://api.mainnet-beta.solana.com",
]


@dataclass
class CopyTradeSignal:
    """A signal from the target wallet's activity."""
    mint: str
    symbol: str
    action: str  # "buy" or "sell"
    sol_amount: float
    mc_usd: float = 0
    dex_data: dict = field(default_factory=dict)
    confidence: float = 0.5  # 0-1, how confident we are this is a good trade
    reason: str = ""
    timestamp: float = 0


class CopyTradeMonitor:
    """Monitors target wallet for new trades via Solana WebSocket."""
    
    def __init__(self, target_wallet: str = COPY_TARGET):
        self.target = target_wallet
        self._running = False
        self._seen_sigs: Set[str] = set()
        self._sig_timestamps: Dict[str, float] = {}  # sig -> timestamp for dedup
        self._callback: Optional[Callable] = None
        self._last_sol_price = 77.0
        self._trade_history: list = []  # Track target's trades for pattern analysis
        
    def set_callback(self, cb: Callable):
        """Set callback for when target makes a trade."""
        self._callback = cb
    
    async def run(self):
        """Main loop — subscribe to target wallet's txns via WebSocket."""
        self._running = True
        
        # Strategy 1: Poll via RPC (more reliable, primary)
        asyncio.create_task(self._poll_loop())
        
        # Strategy 2: WebSocket subscription (real-time backup, slight delay to avoid dupes)
        asyncio.create_task(self._ws_loop())
    
    async def _ws_loop(self):
        """Subscribe to target wallet via WebSocket for real-time alerts."""
        try:
            import websockets
        except ImportError:
            print('[COPY] websockets not installed, using poll only')
            return
        
        while self._running:
            for ws_url in WS_ENDPOINTS:
                try:
                    async with websockets.connect(ws_url, ping_interval=30) as ws:
                        print(f'[COPY] Connected to {ws_url}')
                        
                        # Subscribe to logsSubscribe for target wallet
                        sub_msg = json.dumps({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "logsSubscribe",
                            "params": [
                                {"mentions": [self.target]},
                                {"commitment": "processed"}
                            ]
                        })
                        await ws.send(sub_msg)
                        resp = await asyncio.wait_for(ws.recv(), timeout=10)
                        sub_data = json.loads(resp)
                        sub_id = sub_data.get('result')
                        print(f'[COPY] Subscribed (id={sub_id})')
                        
                        # Listen for events
                        while self._running:
                            try:
                                msg = await asyncio.wait_for(ws.recv(), timeout=60)
                                data = json.loads(msg)
                                
                                if data.get('method') == 'logsNotification':
                                    result = data.get('params', {}).get('result', {})
                                    value = result.get('result', {}).get('value', {})
                                    sig = value.get('signature', '')
                                    err = value.get('err')
                                    logs = value.get('logs', [])
                                    
                                    if err or sig in self._seen_sigs:
                                        continue
                                    
                                    # Time-based dedup: skip if processed in last 10s
                                    now = time.time()
                                    if sig in self._sig_timestamps and now - self._sig_timestamps[sig] < 10:
                                        continue
                                    
                                    self._seen_sigs.add(sig)
                                    self._sig_timestamps[sig] = now
                                    
                                    # Check if this involves a token swap
                                    is_swap = any('swap' in l.lower() or 'transfer' in l.lower() for l in logs)
                                    is_raydium = any('raydium' in l.lower() or '6EF8' in l for l in logs)
                                    is_pump = any('pump' in l.lower() for l in logs)
                                    
                                    if is_swap or is_raydium or is_pump:
                                        print(f'[COPY] New tx: {sig[:16]}... (swap={is_swap}, ray={is_raydium}, pump={is_pump})')
                                        # Fetch full tx details
                                        await self._process_tx(sig)
                                    
                            except asyncio.TimeoutError:
                                continue
                            
                except Exception as e:
                    print(f'[COPY] WS error: {e}')
                    await asyncio.sleep(5)
    
    async def _poll_loop(self):
        """Poll target wallet for new transactions every 15 seconds."""
        while self._running:
            try:
                await asyncio.sleep(15)
                await self._check_recent_txs()
            except Exception as e:
                print(f'[COPY] Poll error: {e}')
                await asyncio.sleep(15)
    
    async def _check_recent_txs(self):
        """Fetch recent signatures and process only truly new ones."""
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                # Get recent signatures
                payload = {
                    "jsonrpc": "2.0", "id": 1,
                    "method": "getSignaturesForAddress",
                    "params": [self.target, {"limit": 10}]
                }
                async with session.post(RPC_ENDPOINTS[0], json=payload) as resp:
                    if resp.status != 200:
                        return
                    data = await resp.json()
                    
                sigs = data.get('result', [])
                now = time.time()
                
                # Only process sigs we haven't seen AND are recent (< 120s old)
                new_sigs = []
                for s in sigs:
                    sig = s['signature']
                    if sig in self._seen_sigs:
                        continue
                    # Skip old txs (> 2 minutes old) to avoid processing stale data
                    block_time = s.get('blockTime', 0)
                    if block_time and (now - block_time) > 120:
                        self._seen_sigs.add(sig)  # Mark as seen so we never re-process
                        continue
                    new_sigs.append(s)
                
                for sig_info in new_sigs[:2]:  # Process max 2 per cycle
                    sig = sig_info['signature']
                    
                    # Double-check dedup with timestamp
                    if sig in self._sig_timestamps and now - self._sig_timestamps[sig] < 30:
                        continue
                    
                    self._seen_sigs.add(sig)
                    self._sig_timestamps[sig] = now
                    await self._process_tx(sig)
                    await asyncio.sleep(0.5)
                    
        except Exception as e:
            pass  # Silent fail on poll errors
    
    async def _process_tx(self, sig: str):
        """Fetch and analyze a transaction."""
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                payload = {
                    "jsonrpc": "2.0", "id": 1,
                    "method": "getTransaction",
                    "params": [sig, {
                        "encoding": "jsonParsed",
                        "maxSupportedTransactionVersion": 0
                    }]
                }
                async with session.post(RPC_ENDPOINTS[0], json=payload) as resp:
                    if resp.status != 200:
                        return
                    data = await resp.json()
                    
                tx = data.get('result', {})
                if not tx:
                    return
                
                meta = tx.get('meta', {})
                msg = tx.get('transaction', {}).get('message', {})
                accounts = msg.get('accountKeys', [])
                
                # Find target wallet index
                wallet_idx = -1
                for i, acc in enumerate(accounts):
                    pk = acc.get('pubkey', acc) if isinstance(acc, dict) else acc
                    if pk == self.target:
                        wallet_idx = i
                        break
                
                if wallet_idx < 0:
                    return
                
                # SOL balance change
                pre = meta.get('preBalances', [])
                post = meta.get('postBalances', [])
                if len(pre) <= wallet_idx:
                    return
                    
                sol_change = (post[wallet_idx] - pre[wallet_idx]) / 1e9
                
                # Token balance changes
                pre_tokens = {(t['mint'], t.get('owner', '')): t for t in (meta.get('preTokenBalances') or [])}
                post_tokens = {(t['mint'], t.get('owner', '')): t for t in (meta.get('postTokenBalances') or [])}
                
                # Find tokens that appeared (buy) or disappeared (sell)
                all_mints = set()
                for key in list(pre_tokens.keys()) + list(post_tokens.keys()):
                    all_mints.add(key[0])
                
                for mint in all_mints:
                    pre_amt = 0
                    post_amt = 0
                    
                    for key, val in pre_tokens.items():
                        if key[0] == mint and key[1] == self.target:
                            pre_amt = float(val.get('uiTokenAmount', {}).get('uiAmount', 0) or 0)
                    
                    for key, val in post_tokens.items():
                        if key[0] == mint and key[1] == self.target:
                            post_amt = float(val.get('uiTokenAmount', {}).get('uiAmount', 0) or 0)
                    
                    delta = post_amt - pre_amt
                    
                    if abs(delta) > 0 and mint != 'So11111111111111111111111111111111111111112':
                        action = "buy" if delta > 0 else "sell"
                        sol_spent = abs(sol_change) if action == "buy" else 0
                        
                        # Get MC estimate from DexScreener
                        mc_usd = 0
                        dex_data = {}
                        try:
                            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                                async with s.get(f"https://api.dexscreener.com/tokens/v1/solana/{mint}") as r:
                                    if r.status == 200:
                                        pairs_data = await r.json()
                                        pairs = pairs_data.get('pairs', pairs_data) if isinstance(pairs_data, dict) else pairs_data
                                        if isinstance(pairs, list) and pairs:
                                            best = max(pairs, key=lambda p: p.get('liquidity', {}).get('usd', 0))
                                            mc_usd = float(best.get('marketCap', 0) or best.get('fdv', 0))
                                            dex_data = best
                        except:
                            pass
                        
                        sym = dex_data.get('baseToken', {}).get('symbol', '???') if dex_data else '???'
                        
                        # Calculate confidence based on strategy
                        confidence = self._calc_confidence(action, sol_spent, mc_usd, dex_data)
                        
                        signal = CopyTradeSignal(
                            mint=mint, symbol=sym, action=action,
                            sol_amount=abs(sol_change), mc_usd=mc_usd,
                            dex_data=dex_data, confidence=confidence,
                            reason=f"Target {action}: {sol_spent:.4f} SOL",
                            timestamp=time.time()
                        )
                        
                        self._trade_history.append({
                            'mint': mint, 'action': action, 'sol': abs(sol_change),
                            'mc': mc_usd, 'time': time.time()
                        })
                        
                        print(f'[COPY] 🎯 Target {action.upper()} {sym} ({mint[:8]}...) | SOL: {abs(sol_change):.4f} | MC: ${mc_usd:,.0f} | Conf: {confidence:.0%}')
                        
                        if self._callback:
                            await self._callback(signal)
                        
        except Exception as e:
            print(f'[COPY] Process error: {e}')
    
    def _calc_confidence(self, action: str, sol_amount: float, mc_usd: float, dex_data: dict) -> float:
        """Calculate confidence score for copy-trade signal."""
        score = 0.5  # Base
        
        if action == "buy":
            # Higher confidence if:
            # 1. Target uses reasonable position size (0.05-0.2 SOL)
            if 0.03 <= sol_amount <= 0.3:
                score += 0.15
            elif sol_amount < 0.01:
                score -= 0.2  # Too small, might be test
            
            # 2. MC is early (< $5K)
            if mc_usd > 0 and mc_usd < 5000:
                score += 0.15
            elif mc_usd > 0 and mc_usd < 10000:
                score += 0.05
            
            # 3. Has liquidity
            liq = float(dex_data.get('liquidity', {}).get('usd', 0)) if dex_data else 0
            if liq > 1000:
                score += 0.1
            
            # 4. Has volume
            vol = float(dex_data.get('volume', {}).get('h24', 0)) if dex_data else 0
            if vol > 1000:
                score += 0.1
            
            # 5. Recent pattern — if target bought multiple tokens recently, higher confidence
            recent_buys = [t for t in self._trade_history if t['action'] == 'buy' 
                          and time.time() - t['time'] < 3600]
            if len(recent_buys) >= 3:
                score += 0.05  # Active trading session
        
        return min(max(score, 0.1), 1.0)
    
    def get_stats(self) -> dict:
        """Get copy-trade monitor stats."""
        buys = [t for t in self._trade_history if t['action'] == 'buy']
        sells = [t for t in self._trade_history if t['action'] == 'sell']
        return {
            'target': self.target,
            'total_buys': len(buys),
            'total_sells': len(sells),
            'total_volume_sol': sum(t['sol'] for t in self._trade_history),
            'recent_buys': len([t for t in buys if time.time() - t['time'] < 3600]),
        }


# Singleton
_monitor = None

def get_copy_monitor() -> CopyTradeMonitor:
    global _monitor
    if _monitor is None:
        _monitor = CopyTradeMonitor()
    return _monitor
