#!/usr/bin/env python3
"""
SIA Paper Trading [BACKUP — TP 25%] v3 — Ponyin Strategy Engine
Implements: A7 4-Step Filter, 3 Konfirmasi Candle, A4 Money Management,
            Bundle Detection, Holder Analysis, Cabal Detection, MC Tier Strategy.
Data Sources: PumpPortal WS, DexScreener, RugCheck, GMGN Trenches.
"""
import asyncio, json, time, math, os, hashlib, secrets
from dataclasses import dataclass, field
from typing import Dict, Optional, List, Set, Tuple
from datetime import datetime
from collections import deque
from aiohttp import web
import aiohttp
from pathlib import Path

# ═══════════════════════════════════════════
# AUTH CONFIG
# ═══════════════════════════════════════════
def _load_auth():
    """Load auth from .env file"""
    env_path = Path(__file__).parent / ".env"
    if env_path.exists():
        for line in env_path.read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                os.environ[k.strip()] = v.strip()
    return os.environ.get("SIA_USER", "admin"), os.environ.get("SIA_PASS", "changeme")

AUTH_USER, AUTH_PASS = _load_auth()
SESSION_SECRET = secrets.token_hex(32)
SESSION_COOKIE = "sia_session"
SESSION_TTL = 86400 * 7  # 7 days

# Active sessions: token -> expiry timestamp
_active_sessions: Dict[str, float] = {}

def _create_session() -> str:
    """Create new session token"""
    token = secrets.token_urlsafe(32)
    _active_sessions[token] = time.time() + SESSION_TTL
    return token

def _validate_session(token: str) -> bool:
    """Check if session is valid"""
    if not token or token not in _active_sessions:
        return False
    if time.time() > _active_sessions[token]:
        del _active_sessions[token]
        return False
    return True

LOGIN_HTML = '''<!DOCTYPE html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SIA — Login</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{background:#0a0a0f;color:#e0e0e0;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;
display:flex;justify-content:center;align-items:center;min-height:100vh}
.login-box{background:#12121a;border:1px solid #1e1e2e;border-radius:16px;padding:40px;width:360px;
box-shadow:0 8px 32px rgba(0,0,0,0.5)}
.logo{text-align:center;margin-bottom:32px}
.logo h1{font-size:28px;color:#f97316;margin-bottom:4px}
.logo p{color:#666;font-size:13px}
.field{margin-bottom:20px}
.field label{display:block;color:#888;font-size:12px;text-transform:uppercase;letter-spacing:1px;margin-bottom:6px}
.field input{width:100%;padding:12px 16px;background:#1a1a2e;border:1px solid #2a2a3e;border-radius:8px;
color:#fff;font-size:15px;outline:none;transition:border-color 0.2s}
.field input:focus{border-color:#f97316}
.btn{width:100%;padding:14px;background:#f97316;color:#000;border:none;border-radius:8px;font-size:15px;
font-weight:700;cursor:pointer;transition:all 0.2s}
.btn:hover{background:#fb923c;transform:translateY(-1px)}
.error{background:#1a0000;border:1px solid #ff4444;border-radius:8px;padding:10px;color:#ff6666;
font-size:13px;margin-bottom:16px;text-align:center}
</style></head><body>
<div class="login-box">
<div class="logo"><h1>🔥 SIA</h1><p>Ponyin Strategy Engine</p></div>
''' + ('<div class="error">Username atau password salah</div>' if False else '') + '''
<form method="POST" action="/login">
<div class="field"><label>Username</label><input name="user" autocomplete="username" required autofocus></div>
<div class="field"><label>Password</label><input name="pass" type="password" autocomplete="current-password" required></div>
<button class="btn" type="submit">MASUK →</button>
</form></div></body></html>'''

LOGIN_HTML_ERROR = LOGIN_HTML.replace(
    '</div>\n<form',
    '<div class="error">⚠️ Username atau password salah</div>\n<form'
)

@web.middleware
async def auth_middleware(request, handler):
    path = request.path

    # Public routes
    if path == '/login':
        if request.method == 'POST':
            data = await request.post()
            user = data.get('user', '')
            passwd = data.get('pass', '')
            if user == AUTH_USER and passwd == AUTH_PASS:
                token = _create_session()
                resp = web.HTTPFound('/')
                resp.set_cookie(SESSION_COOKIE, token, httponly=True, secure=False, max_age=SESSION_TTL, samesite='Lax')
                raise resp
            return web.Response(text=LOGIN_HTML_ERROR, content_type='text/html', status=401)
        return web.Response(text=LOGIN_HTML, content_type='text/html')

    if path == '/health':
        return await handler(request)
    if path == '/api/events':
        return await handler(request)
    if path == '/api/refresh':
        return await handler(request)

    # Check session
    token = request.cookies.get(SESSION_COOKIE, '')
    if not _validate_session(token):
        raise web.HTTPFound('/login')

    return await handler(request)

STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state_8082.json")
PUMP_WS_URL = "wss://pumpportal.fun/api/data"
DEX_API = "https://api.dexscreener.com/tokens/v1/solana"
SOL_MINT = "So11111111111111111111111111111111111111112"
BIRDEYE_API = "https://public-api.birdeye.so"
RUGCHECK_API = "https://api.rugcheck.xyz/v1/tokens"

# ═══════════════════════════════════════════
# PONYIN TRADING RULES (from materi)
# ═══════════════════════════════════════════

# A7: 4-Step Instant Scalping Filter
A7_RULES = {
    "max_funded_age_hours": 24,     # Wallet funded < 24h = suspicious (Step 2)
    "min_top_holder_sol": 0.2,      # Top holders < 0.2 SOL = not serious (Step 3)
    "max_entry_mc": 10000,           # MC > $10K at deploy = late entry (PumpPortal ends at $69K)
    "max_flags": 1,                 # 2+ flags = SKIP per materi A7
    "high_gas_threshold": 0.001,    # Priority fee > 0.001 SOL = crowded (Step 1)
    "min_fees_sol": 1.0,            # Pool fees must be >= 1 SOL / $80 (Step 5)
}

# MC Tier Strategy (from materi #9)
MC_TIERS = {
    "new_pair":   {"min": 0,      "max": 5000,    "strategy": "snipe_fast_exit"},
    "micro_cap":  {"min": 5000,   "max": 5_000_000, "strategy": "scalp_reversal"},
    "mid_cap":    {"min": 5_000_000, "max": 50_000_000, "strategy": "precise_entry"},
    "high_cap":   {"min": 50_000_000, "max": 200_000_000, "strategy": "thin_dca"},
    "cex":        {"min": 200_000_000, "max": float('inf'), "strategy": "small_position"},
}

# Solana gas fee — real cost per tx (~0.000005 base + ~0.000045 priority = 0.00005 SOL)
SOLANA_GAS_FEE = 0.00005  # ~$0.003 USD at $60 SOL

# A4: Money Management
A4_RULES = {
    "position_pct": 0.10,     # 10% of balance per trade (reduced from 15% to limit drawdown)
    "target_pct": 0.25,       # Target 25% profit per trade (TP)
    "savings_pct": 0.35,      # Move 35% of profits to savings
    "max_open": 15,           # Max simultaneous positions
    "cooldown_sec": 45,       # Cooldown between buys
    "max_age_sec": 7200,      # 2 hours — sell if older + not profitable
}

# Blacklist: stablecoins & wrapped tokens (jangan trade)
BLACKLIST_SYMBOLS = {
    "usdc", "usdt", "dai", "busd", "tusd", "usdp", "frax", "lusd",
    "susd", "gusd", "usdd", "crvusd", "gho", "mkusd",
    "sol", "wrapped solana", "wsol",
    "bonk",  # too established, not scalpable
}

# 3 Konfirmasi Candle
CANDLE_RULES = {
    "dip1_action": "skip",           # First dip: DON'T ENTER
    "bounce_buy_pct": 0.10,          # Buy 10% of planned position
    "dip2_buy_pct": 1.0,             # Full entry on dip #2
    "dip_threshold_pct": -15,        # Dip = -15% from local high
    "bounce_threshold_pct": 5,       # Bounce = +5% from local low
}


# ═══════════════════════════════════════════
# DATA STRUCTURES
# ═══════════════════════════════════════════

@dataclass
class TokenAnalysis:
    """Ponyin 5-layer scoring result."""
    mint: str
    symbol: str
    name: str
    mc_usd: float = 0.0
    liquidity: float = 0.0
    volume_5m: float = 0.0
    volume_24h: float = 0.0
    txns_5m: int = 0
    buy_sell_ratio: float = 0.0
    price_change_5m: float = 0.0
    # Scores (0-100 per layer)
    bundle_score: int = 0      # L1: Bundle detection
    holder_score: int = 0      # L2: Holder analysis
    volume_score: int = 0      # L3: Volume integrity
    timing_score: int = 0      # L4: Timing & momentum
    safety_score: int = 0      # L5: Contract safety
    # RugCheck data
    rugcheck_score: int = -1     # -1 = not fetched, 0-100 = score
    rugcheck_risks: list = field(default_factory=list)
    rugcheck_insiders: int = 0
    rugcheck_lp_locked: float = 0.0
    rugcheck_mint_auth: bool = False
    rugcheck_freeze_auth: bool = False
    rugcheck_mutable: bool = False
    rugcheck_holders: list = field(default_factory=list)
    # A7 filter flags
    a7_flags: int = 0
    a7_details: List[str] = field(default_factory=list)
    # Final
    total_score: int = 0
    verdict: str = "SKIP"      # APE / WARN / SKIP
    mc_tier: str = "new_pair"
    strategy: str = ""
    timestamp: float = 0.0

    def compute_final(self):
        """Compute total score and verdict from layer scores.
        v2: GMGN boost integrated into score, verdict matches actual decision."""
        weights = [0.25, 0.20, 0.20, 0.20, 0.15]
        scores = [self.bundle_score, self.holder_score, self.volume_score,
                  self.timing_score, self.safety_score]
        self.total_score = int(sum(s * w for s, w in zip(scores, weights)))

        # MC tier
        for tier, cfg in MC_TIERS.items():
            if cfg["min"] <= self.mc_usd < cfg["max"]:
                self.mc_tier = tier
                self.strategy = cfg["strategy"]
                break

        # Verdict (clean, no bypass confusion)
        if self.total_score >= 70:
            self.verdict = "APE"
        elif self.total_score >= 55:
            self.verdict = "WARN"
        else:
            self.verdict = "SKIP"

        return self


@dataclass
class Position:
    mint: str
    symbol: str
    name: str
    entry_sol_price: float
    entry_token_price: float
    amount_sol: float
    amount_tokens: float
    entry_time: float
    current_price: float = 0.0
    current_sol_price: float = 0.0
    # Market data
    mc_usd: float = 0.0
    liquidity: float = 0.0
    volume_24h: float = 0.0
    fees_paid: float = 0.0
    audit_score: int = 0       # 0-100 safety score
    audit_notes: str = ""
    entry_reasons: str = ""  # Human-readable why we entered
    # 3 Konfirmasi state
    phase: str = "full"
    dip1_high: float = 0.0
    local_low: float = 0.0
    partial_buy: float = 0.0
    analysis: Optional[TokenAnalysis] = None
    peak_pnl: float = 0.0

    @property
    def age_str(self) -> str:
        s = time.time() - self.entry_time
        if s < 60: return f"{int(s)}s"
        if s < 3600: return f"{int(s//60)}m {int(s%60)}s"
        return f"{int(s//3600)}h {int((s%3600)//60)}m"

    def pnl_pct(self) -> float:
        if self.entry_token_price <= 0 or self.current_price <= 0: return 0.0
        return ((self.current_price - self.entry_token_price) / self.entry_token_price) * 100

    def pnl_usd(self) -> float:
        return self.amount_sol * self.entry_sol_price * (self.pnl_pct() / 100)


@dataclass
class Trade:
    timestamp: float
    action: str
    symbol: str
    mint: str
    amount_sol: float
    price: float
    score: int = 0
    verdict: str = ""
    pnl_pct: float = 0.0
    pnl_usd: float = 0.0


# ═══════════════════════════════════════════
# PONYIN ANALYSIS ENGINE
# ═══════════════════════════════════════════

class PonyinAnalyzer:
    """5-layer token analysis based on Ponyin materi."""

    def __init__(self):
        self._bundle_cache: Dict[str, list] = {}  # mint -> [buy_timestamps]
        self._holder_cache: Dict[str, dict] = {}

    async def analyze(self, mint: str, mc_usd: float, dex_data: dict = None) -> TokenAnalysis:
        ta = TokenAnalysis(mint=mint, symbol="", name="", mc_usd=mc_usd, timestamp=time.time())

        if dex_data:
            ta.symbol = dex_data.get("baseToken", {}).get("symbol", "???")
            ta.name = dex_data.get("baseToken", {}).get("name", "")
            ta.liquidity = dex_data.get("liquidity", {}).get("usd", 0)
            ta.volume_5m = dex_data.get("volume", {}).get("m5", 0)
            ta.volume_24h = dex_data.get("volume", {}).get("h24", 0) or \
                           dex_data.get("volume", {}).get("h6", 0) or \
                           dex_data.get("volume", {}).get("h1", 0)
            ta.txns_5m = (dex_data.get("txns", {}).get("m5", {}) or {}).get("buys", 0) + \
                         (dex_data.get("txns", {}).get("m5", {}) or {}).get("sells", 0)
            buys = (dex_data.get("txns", {}).get("m5", {}) or {}).get("buys", 0)
            sells = (dex_data.get("txns", {}).get("m5", {}) or {}).get("sells", 0)
            ta.buy_sell_ratio = buys / sells if sells > 0 else 1.0
            ta.price_change_5m = dex_data.get("priceChange", {}).get("m5", 0)

        # L1: Bundle Detection (Ponyin materi #1)
        ta.bundle_score = self._score_bundle(ta)
        # L2: Holder Analysis (Ponyin materi #8)
        ta.holder_score = await self._score_holders(mint, mc_usd)
        # L3: Volume Integrity (Ponyin materi #2 — Global Fees)
        ta.volume_score = self._score_volume(ta)
        # L4: Timing & Momentum (Ponyin materi #6 — 3 Konfirmasi)
        ta.timing_score = self._score_timing(ta)
        # L5: Safety — RugCheck API (real data, not assumptions)
        await self._fetch_rugcheck(ta)
        ta.safety_score = self._score_safety(ta)

        # A7 Filter — pass engine's live data
        ta._last_gas_fee = getattr(self, '_last_gas_fee', 0.0005)
        ta._last_holder_age_flag = getattr(self, '_last_holder_age_flag', False)
        ta._last_top_holder_flag = getattr(self, '_last_top_holder_flag', False)
        ta._last_sol_price = getattr(self, 'sol_price', 120.0)
        ta.a7_flags, ta.a7_details = self._a7_filter(ta)

        return ta.compute_final()

    def _score_bundle(self, ta: TokenAnalysis) -> int:
        """Bundle detection (Materi #1): Global Fees = fake volume detector.
        Compare volume vs fees — high vol + low fees = wash trading."""
        score = 70  # Start neutral
        
        # Materi #2 — Global Fees: Vol vs Fees ratio
        if ta.volume_5m > 0 and ta.txns_5m > 0:
            vol_per_txn = ta.volume_5m / ta.txns_5m
            # Healthy organic: $10-$500 per txn
            if 10 < vol_per_txn < 500:
                score += 15
            # Bot pump: >$2K per txn
            elif vol_per_txn > 2000:
                score -= 30
            # Possible wash: extreme buy pressure
            if ta.buy_sell_ratio > 5.0:
                score -= 20
        
        # Zero volume = dead token
        if ta.volume_5m == 0:
            score -= 10
        
        return max(0, min(100, score))

    async def _score_holders(self, mint: str, mc_usd: float) -> int:
        """Holder analysis (Materi #8): wallet age + top holder balance.
        Uses DexScreener top traders when available."""
        score = 60
        if mc_usd < 1000:
            return 50
        
        # Try to get holder data from DexScreener
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                url = f"https://api.dexscreener.com/tokens/v1/solana/{mint}"
                async with s.get(url) as r:
                    if r.status == 200:
                        data = await r.json()
                        pairs = data.get("pairs", data) if isinstance(data, dict) else data
                        if isinstance(pairs, list) and pairs:
                            pair = max(pairs, key=lambda p: p.get("liquidity", {}).get("usd", 0))
                            txns = pair.get("txns", {}).get("m5", {}) or {}
                            buys = txns.get("buys", 0)
                            sells = txns.get("sells", 0)
                            # Healthy: balanced buys/sells
                            if buys > 0 and sells > 0:
                                ratio = buys / sells
                                if 0.5 < ratio < 3.0:
                                    score += 20  # Organic
                                elif ratio > 5.0:
                                    score -= 15  # Possible wash/bundle
                            # Volume health
                            vol5m = float(pair.get("volume", {}).get("m5", 0))
                            if vol5m > 100:
                                score += 10
        except: pass
        
        return max(0, min(100, score))

    def _score_volume(self, ta: TokenAnalysis) -> int:
        """Volume integrity (Materi #2 — Global Fees).
        The most accurate fake volume detection: fees vs volume ratio."""
        score = 50
        
        if ta.volume_5m > 0 and ta.txns_5m > 0:
            vol_per_txn = ta.volume_5m / ta.txns_5m
            # Organic: fees proportional to volume ($10-$500/txn)
            if 10 < vol_per_txn < 500:
                score += 30
            # Bot pump: volume explodes but fees don't match
            elif vol_per_txn > 2000:
                score -= 30
            # Healthy txn count
            if ta.txns_5m >= 3:
                score += 10
        
        if ta.volume_5m == 0:
            score = 20
        
        return max(0, min(100, score))

    def _score_timing(self, ta: TokenAnalysis) -> int:
        """Timing (Materi #6 — 3 Konfirmasi Candle)."""
        score = 50
        # Favor tokens that dipped and bounced (not straight up)
        if ta.price_change_5m < -20:
            score += 20  # Big dip = potential bounce entry
        elif ta.price_change_5m > 100:
            score -= 20  # Already pumped hard = risky
        elif -10 <= ta.price_change_5m <= 10:
            score += 10  # Consolidating = healthy
        return max(0, min(100, score))

    async def _fetch_rugcheck(self, ta: TokenAnalysis):
        """Fetch RugCheck data — real contract safety analysis.
        Returns: score, risks, top holders, insiders, LP lock, mint/freeze auth."""
        try:
            url = f"{RUGCHECK_API}/{ta.mint}/report"
            async with aiohttp.ClientSession() as s:
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=5)) as r:
                    if r.status != 200:
                        return
                    d = await r.json()

            # Score (lower = safer on RugCheck, 0 = best)
            rc_score = d.get("score", 100)
            # RugCheck: 0=safe, 100+=risky → invert to 0-100 where 100=safe
            ta.rugcheck_score = max(0, min(100, 100 - min(rc_score, 100)))

            # Risks
            ta.rugcheck_risks = d.get("risks", [])

            # Top holders
            holders = d.get("topHolders", [])
            ta.rugcheck_holders = holders
            ta.rugcheck_insiders = sum(1 for h in holders if h.get("insider", False))

            # LP locked percentage
            ta.rugcheck_lp_locked = d.get("lpLockedPct", 0)

            # Mint authority
            mint_auth = d.get("mintAuthority", None)
            ta.rugcheck_mint_auth = mint_auth is not None and mint_auth != ""

            # Freeze authority
            freeze_auth = d.get("freezeAuthority", None)
            ta.rugcheck_freeze_auth = freeze_auth is not None and freeze_auth != ""

            # Mutable metadata
            token_meta = d.get("tokenMeta", {})
            ta.rugcheck_mutable = token_meta.get("mutable", False)

        except Exception:
            pass  # Non-critical, fall back to defaults

    def _score_safety(self, ta: TokenAnalysis) -> int:
        """Safety — RugCheck powered (real contract data).
        Score based on: mint authority, freeze authority, LP lock,
        insider holdings, risk flags, mutable metadata."""
        # Use RugCheck score as primary if available
        if ta.rugcheck_score >= 0:
            score = ta.rugcheck_score
        else:
            score = 50  # Unknown = moderate risk

        # === Risk deductions ===
        # Mint authority = can print tokens = DANGER
        if ta.rugcheck_mint_auth:
            score -= 30

        # Freeze authority = can freeze your tokens = DANGER
        if ta.rugcheck_freeze_auth:
            score -= 20

        # Mutable metadata = can change name/symbol = suspicious
        if ta.rugcheck_mutable:
            score -= 10

        # Insider holdings > 20% = manipulation risk
        insider_pct = (ta.rugcheck_insiders / max(len(ta.rugcheck_holders), 1)) * 100
        if insider_pct > 30:
            score -= 25
        elif insider_pct > 15:
            score -= 15
        elif insider_pct > 5:
            score -= 5

        # LP lock bonus
        if ta.rugcheck_lp_locked > 90:
            score += 15  # Well locked
        elif ta.rugcheck_lp_locked > 70:
            score += 8
        elif ta.rugcheck_lp_locked < 30 and ta.rugcheck_lp_locked > 0:
            score -= 10  # Low lock = easy rug

        # High risk count
        high_risks = sum(1 for r in ta.rugcheck_risks if r.get("level") == "danger")
        if high_risks >= 3:
            score -= 20
        elif high_risks >= 1:
            score -= 10

        # === Fallback: liquidity-based (when RugCheck not available) ===
        if ta.rugcheck_score < 0:
            if ta.liquidity > 5000:
                score += 15
            elif ta.liquidity > 1000:
                score += 5
            elif ta.liquidity < 100:
                score -= 15

        # Buy/sell balance = organic activity
        if ta.buy_sell_ratio > 5.0:
            score -= 10

        return max(0, min(100, score))

    def _a7_filter(self, ta: TokenAnalysis) -> Tuple[int, List[str]]:
        """A7: 4-Step Instant Scalping Filter — EXACT per Materi A7.
        Step 1: Gas Fee — High gas = crowded war, slower execution
        Step 2: Holder Wallet Age — Funded <24h = manipulation
        Step 3: Top Holder Balance — <0.2 SOL = not real players
        Step 4: Entry MC — >$10K from deploy = insiders already exited
        2+ flags = SKIP. 1 flag = GO."""
        flags = 0
        details = []
        
        # ═══ Step 1: Gas Fee Check ═══
        gas_fee = getattr(ta, '_last_gas_fee', 0.0005)
        if gas_fee > A7_RULES["high_gas_threshold"]:
            flags += 1
            details.append(f"⛽ Gas {gas_fee*1e6:.0f}μ SOL (high)")
        else:
            details.append(f"⛽ Gas OK ({gas_fee*1e6:.0f}μ)")
        
        # ═══ Step 2: Holder Wallet Age ═══
        holder_age_flag = getattr(ta, '_last_holder_age_flag', False)
        if holder_age_flag:
            flags += 1
            details.append("👛 Wallets <24h (suspicious)")
        else:
            details.append("👛 Wallet age OK")
        
        # ═══ Step 3: Top Holder Balance ═══
        top_holder_flag = getattr(ta, '_last_top_holder_flag', False)
        if top_holder_flag:
            flags += 1
            details.append("💰 Top holders <0.2 SOL")
        else:
            details.append("💰 Holders OK")
        
        # ═══ Step 4: Entry MC ═══
        # Flag if MC is TOO LOW (<$5K = high rug risk) or TOO HIGH (>$500K = late entry)
        if ta.mc_usd < 10000:
            flags += 1
            details.append(f"📊 MC ${ta.mc_usd:,.0f} < $10K (too early/risky)")
        elif ta.mc_usd > 500000:
            flags += 1
            details.append(f"📊 MC ${ta.mc_usd:,.0f} > $500K (late entry)")
        else:
            details.append(f"📊 MC ${ta.mc_usd:,.0f} (sweet spot)")

        # ═══ Step 5: Minimum Pool Fees ═══
        # Fees = volume_24h * fee_rate. Must be >= 1 SOL equivalent.
        # Skip for PumpPortal bonding tokens (no DEX volume yet)
        sol_price = getattr(ta, '_last_sol_price', 120.0)
        fee_rate = 0.0025  # PumpSwap/Raydium 0.25%
        pool_fees_usd = ta.volume_24h * fee_rate if ta.volume_24h > 0 else 0
        pool_fees_sol = pool_fees_usd / sol_price if sol_price > 0 else 0
        ta.pool_fees_sol = pool_fees_sol
        min_fees_sol = A7_RULES["min_fees_sol"]
        if ta.volume_24h <= 0:
            # No volume data — PumpPortal bonding token, skip fees check
            details.append("💸 Fees N/A (bonding curve)")
        elif pool_fees_sol < min_fees_sol:
            flags += 1
            details.append(f"💸 Fees {pool_fees_sol:.2f} SOL < {min_fees_sol} (too low)")
        else:
            details.append(f"💸 Fees {pool_fees_sol:.2f} SOL (OK)")
        
        return flags, details


# ═══════════════════════════════════════════
# TRADING ENGINE
# ═══════════════════════════════════════════

class PonyinEngine:
    def __init__(self, balance=10.0):
        self.balance = balance
        self.start_balance = balance
        self.savings = 0.0  # A4: separate savings wallet

        self.positions: Dict[str, Position] = {}
        self.trades: deque = deque(maxlen=200)
        self.seen_mints: Set[str] = set()
        self.analyzer = PonyinAnalyzer()

        self.sol_price = 78.0
        self._sol_ts = 0.0
        self._last_pp_sym = '???'
        self._last_pp_name = ''
        self._last_copy_trade = False
        self._copy_monitor = None
        self._price_cache: Dict[str, tuple] = {}
        self._running = False

        self.wins = 0
        self.losses = 0
        self.total_trades = 0
        self.peak_balance = balance
        self.max_dd = 0.0
        self.skipped_a7 = 0
        self.skipped_bundle = 0
        
        # A7 Step 1: Gas fee tracking
        self._last_gas_fee = 0.0005  # Default mid-range
        self._gas_ts = 0.0
        # A7 Step 2 & 3: Holder analysis cache
        self._last_holder_age_flag = False
        self._last_top_holder_flag = False

        self.pp_connected = False
        self.pp_signals = 0
        self._sse: List[web.StreamResponse] = []
        self._watchlist: Dict[str, dict] = {}  # mint → {sym, name, mc_usd, ts}
        self._watchlist_skipped = 0
        self.dex_signals = 0  # DEX scanner signals (not counted in pp_sig)
        self._last_mc_update = 0.0
        self._a7_counted: Set[str] = set()  # Track which tokens we already counted A7 skip for
        self._last_copy_trade = False  # Flag for copy-trade scoring boost
        self._pp_token_cache: Dict[str, dict] = {}  # mint → {symbol, name} from PumpPortal WS
        self.copy_signals = 0  # Copy-trade signals
        self.gmgn_signals = 0  # GMGN Trenches signals
        self.trojan_signals = 0  # Trojan Trenches signals

        # State persistence (must set _state_file BEFORE _load_state)
        self._state_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'state_8082.json')
        self._load_state()

    # ═══════════════════════════════════════════
    # STATE PERSISTENCE
    # ═══════════════════════════════════════════
    def _save_state(self):
        """Save engine state to JSON for crash/restart recovery."""
        try:
            state = {
                'balance': self.balance,
                'start_balance': self.start_balance,
                'savings': self.savings,
                'wins': self.wins,
                'losses': self.losses,
                'total_trades': self.total_trades,
                'peak_balance': self.peak_balance,
                'max_dd': self.max_dd,
                'skipped_a7': self.skipped_a7,
                'skipped_bundle': self.skipped_bundle,
                'positions': {k: {
                    'mint': v.mint, 'symbol': v.symbol, 'name': v.name,
                    'entry_sol_price': v.entry_sol_price, 'entry_token_price': v.entry_token_price,
                    'amount_sol': v.amount_sol, 'amount_tokens': v.amount_tokens,
                    'entry_time': v.entry_time, 'current_price': v.current_price,
                    'mc_usd': v.mc_usd, 'liquidity': v.liquidity, 'volume_24h': v.volume_24h,
                    'fees_paid': v.fees_paid, 'audit_score': v.audit_score,
                    'audit_notes': v.audit_notes, 'entry_reasons': v.entry_reasons,
                    'phase': v.phase, 'peak_pnl': v.peak_pnl,
                } for k, v in self.positions.items()},
                'trades': [{
                    'timestamp': t.timestamp, 'action': t.action, 'symbol': t.symbol,
                    'mint': t.mint, 'amount_sol': t.amount_sol, 'price': t.price,
                    'score': t.score, 'verdict': t.verdict,
                    'pnl_pct': t.pnl_pct, 'pnl_usd': t.pnl_usd,
                } for t in list(self.trades)[-100:]],  # Last 100 trades
                'seen_mints': list(self.seen_mints),  # Save all (dedup on load)
                'saved_at': time.time(),
            }
            tmp = self._state_file + '.tmp'
            with open(tmp, 'w') as f:
                json.dump(state, f)
            os.replace(tmp, self._state_file)  # Atomic rename
        except Exception as e:
            print(f'[STATE] Save error: {e}', flush=True)

    def _load_state(self):
        """Load engine state from JSON if available."""
        if not os.path.exists(self._state_file):
            print('[STATE] No saved state, starting fresh', flush=True)
            return
        try:
            with open(self._state_file) as f:
                state = json.load(f)

            self.balance = state.get('balance', self.balance)
            self.start_balance = state.get('start_balance', self.start_balance)
            self.savings = state.get('savings', 0.0)
            self.wins = state.get('wins', 0)
            self.losses = state.get('losses', 0)
            self.total_trades = state.get('total_trades', 0)
            self.peak_balance = state.get('peak_balance', self.balance)
            self.max_dd = state.get('max_dd', 0.0)
            self.skipped_a7 = state.get('skipped_a7', 0)
            self.skipped_bundle = state.get('skipped_bundle', 0)

            # Restore positions
            for k, v in state.get('positions', {}).items():
                self.positions[k] = Position(
                    mint=v['mint'], symbol=v['symbol'], name=v['name'],
                    entry_sol_price=v['entry_sol_price'], entry_token_price=v['entry_token_price'],
                    amount_sol=v['amount_sol'], amount_tokens=v['amount_tokens'],
                    entry_time=v['entry_time'], current_price=v.get('current_price', 0),
                    mc_usd=v.get('mc_usd', 0), liquidity=v.get('liquidity', 0),
                    volume_24h=v.get('volume_24h', 0), fees_paid=v.get('fees_paid', 0),
                    audit_score=v.get('audit_score', 0), audit_notes=v.get('audit_notes', ''),
                    entry_reasons=v.get('entry_reasons', ''), phase=v.get('phase', 'full'),
                    peak_pnl=v.get('peak_pnl', 0),
                )

            # Restore trades
            for t in state.get('trades', []):
                self.trades.append(Trade(
                    timestamp=t['timestamp'], action=t['action'], symbol=t['symbol'],
                    mint=t['mint'], amount_sol=t['amount_sol'], price=t['price'],
                    score=t.get('score', 0), verdict=t.get('verdict', ''),
                    pnl_pct=t.get('pnl_pct', 0), pnl_usd=t.get('pnl_usd', 0),
                ))

            self.seen_mints = set(state.get('seen_mints', []))

            saved = state.get('saved_at', 0)
            age = time.time() - saved if saved else 0
            print(f'[STATE] ✅ Loaded: Bal={self.balance:.4f} Pos={len(self.positions)} Trades={self.total_trades} W/L={self.wins}/{self.losses} (saved {age/60:.0f}m ago)', flush=True)

        except Exception as e:
            print(f'[STATE] Load error: {e}', flush=True)

    @property
    def total_value(self):
        return self.balance + self.savings + sum(p.amount_sol for p in self.positions.values())

    async def _get_price(self, mint: str) -> Optional[float]:
        now = time.time()
        c = self._price_cache.get(mint)
        if c and now - c[1] < 8: return c[0]
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                async with s.get(f"{DEX_API}/{mint}") as r:
                    if r.status == 200:
                        data = await r.json()
                        if isinstance(data, list) and data:
                            best = max(data, key=lambda p: p.get("liquidity", {}).get("usd", 0))
                            p = float(best.get("priceUsd", 0))
                            if p > 0:
                                self._price_cache[mint] = (p, now)
                                return p
        except: pass
        # Fallback: PumpPortal bonding curve price
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                async with s.get(f"https://frontend-api-v3.pump.fun/coins/{mint}") as r:
                    if r.status == 200:
                        data = await r.json()
                        sol_r = data.get("virtual_sol_reserves", 0)
                        tok_r = data.get("virtual_token_reserves", 0)
                        if sol_r > 0 and tok_r > 0:
                            price_sol = (sol_r / 1e9) / (tok_r / 1e6)
                            p = price_sol * self.sol_price
                            if p > 0:
                                self._price_cache[mint] = (p, now)
                                return p
        except: pass
        return None

    async def _get_dex_data(self, mint: str) -> Optional[dict]:
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                async with s.get(f"{DEX_API}/{mint}") as r:
                    if r.status == 200:
                        data = await r.json()
                        # DexScreener returns {"pairs": [...]} or bare list
                        pairs = data.get("pairs", data) if isinstance(data, dict) else data
                        if isinstance(pairs, list) and pairs:
                            return max(pairs, key=lambda p: p.get("liquidity", {}).get("usd", 0))
        except: pass
        return None

    def _position_size(self, score: int = 50) -> float:
        """A4 v2: Risk-adjusted position sizing.
        High score → bigger position (more conviction).
        Low score → smaller position (less risk)."""
        base_pct = A4_RULES["position_pct"]  # 10%
        if score >= 80:
            pct = base_pct * 1.3    # +30% for high conviction
        elif score >= 70:
            pct = base_pct * 1.1    # +10%
        elif score >= 55:
            pct = base_pct          # standard
        else:
            pct = base_pct * 0.7    # -30% for low score
        return round(self.balance * pct, 4)

    def _generate_entry_reasons(self, ta: TokenAnalysis, gmgn_score: float) -> str:
        """Generate human-readable entry reasons from analysis scores."""
        reasons = []

        # Source
        if gmgn_score >= 70:
            reasons.append(f"🎯 GMGN score {gmgn_score:.0f} (high conviction)")
        elif ta.verdict == "APE":
            reasons.append(f"🚀 Verdict APE (score {ta.total_score})")
        elif ta.verdict == "WARN":
            reasons.append(f"⚠️ Verdict WARN (score {ta.total_score})")

        # MC tier
        if ta.mc_usd >= 100000:
            reasons.append(f"💎 MC ${ta.mc_usd:,.0f} (established)")
        elif ta.mc_usd >= 50000:
            reasons.append(f"📊 MC ${ta.mc_usd:,.0f} (mid-cap)")
        elif ta.mc_usd >= 10000:
            reasons.append(f"🌱 MC ${ta.mc_usd:,.0f} (early but viable)")

        # Holder analysis
        if ta.holder_score >= 75:
            reasons.append(f"👥 Holders strong ({ta.holder_score}/100)")
        elif ta.holder_score >= 60:
            reasons.append(f"👥 Holders OK ({ta.holder_score}/100)")

        # Volume & bundle
        if ta.bundle_score >= 70:
            reasons.append(f"📈 Organic volume (bundle={ta.bundle_score})")
        if ta.volume_score >= 70:
            reasons.append(f"💰 Volume healthy ({ta.volume_score}/100)")

        # Safety
        if ta.safety_score >= 80:
            reasons.append(f"🛡️ RugCheck safe ({ta.safety_score}/100)")
        elif ta.safety_score >= 60:
            reasons.append(f"🛡️ RugCheck OK ({ta.safety_score}/100)")
        if ta.rugcheck_lp_locked > 80:
            reasons.append(f"🔒 LP locked {ta.rugcheck_lp_locked:.0f}%")

        # Timing
        if ta.timing_score >= 70:
            reasons.append(f"⏱️ Good momentum ({ta.timing_score}/100)")

        # Buy pressure
        if ta.buy_sell_ratio > 1.5:
            reasons.append(f"📈 Buy pressure {ta.buy_sell_ratio:.1f}x")

        # Liquidity
        if ta.liquidity >= 10000:
            reasons.append(f"💧 Liquidity ${ta.liquidity:,.0f}")

        # No red flags
        if ta.a7_flags == 0:
            reasons.append("✅ Zero A7 flags")

        return " | ".join(reasons) if reasons else f"Score {ta.total_score}"

    def _should_buy(self, analysis: TokenAnalysis, is_copy: bool = False, gmgn_score: float = 0) -> Tuple[bool, str]:
        """Central buy decision v2: clean logic, clear reason tracking.
        Returns (allowed, decision_reason)."""
        # Blacklist
        if analysis.symbol.lower() in BLACKLIST_SYMBOLS:
            return False, "blacklist"
        # A4: Max open positions
        if len(self.positions) >= A4_RULES["max_open"]:
            return False, "max_positions"
        # A4: Dedup
        if analysis.mint in self.seen_mints:
            return False, "seen"

        # ═══ A7 Filter with source-aware leniency ═══
        if is_copy:
            max_flags = 3   # Copy-trade: proven wallet, very lenient
        elif gmgn_score >= 80:
            max_flags = 2   # High GMGN: lenient
        elif gmgn_score >= 65:
            max_flags = 2   # Mid GMGN: lenient
        else:
            max_flags = A7_RULES["max_flags"]  # Normal: strict (1 flag)

        if analysis.a7_flags >= max_flags:
            return False, f"a7({analysis.a7_flags}≥{max_flags})"

        # ═══ Score gate (GMGN boost applied before this call) ═══
        min_score = 50 if is_copy else 55
        if analysis.total_score < min_score:
            return False, f"score({analysis.total_score}<{min_score})"

        # ═══ Balance check ═══
        pos_size = self._position_size(analysis.total_score)
        # Include buy-side fees: gas + trading (0.25%)
        buy_fees = SOLANA_GAS_FEE + pos_size * 0.0025
        if self.balance < pos_size + buy_fees:
            return False, "low_balance"

        # ═══ Source tag for dashboard ═══
        if is_copy:
            return True, "copy-trade"
        elif gmgn_score >= 80:
            return True, "gmgn-high"
        elif gmgn_score >= 65:
            return True, "gmgn-mid"
        else:
            return True, "dex-scan"

    MIN_MC_USD = 10000  # Hard floor: no tokens below $10K MC

    async def buy(self, mint: str, token_price: float, mc_usd: float, dex_data: dict = None, is_retry: bool = False, gmgn_score: float = 0):
        # Early dedup — prevent race condition between pump/dex/gmgn loops
        if mint in self.seen_mints and not is_retry:
            return False
        # Hard MC floor — $10K minimum, no exceptions
        if mc_usd < self.MIN_MC_USD:
            return False
        # Skip tokens with no meaningful trading activity.
        # For PumpPortal tokens (no DexScreener data), use PP's own metrics.
        if dex_data:
            vol24 = float(dex_data.get("volume", {}).get("h24", 0))
            txns_5m = dex_data.get("txns", {}).get("m5", {})
            buys_5m = (txns_5m or {}).get("buys", 0)
            sells_5m = (txns_5m or {}).get("sells", 0)
            total_txns = buys_5m + sells_5m
            if vol24 < 50 and total_txns < 3:
                sym = dex_data.get("baseToken", {}).get("symbol", "???")
                name = dex_data.get("baseToken", {}).get("name", "")
                self._watchlist[mint] = {"sym": sym, "name": name, "mc_usd": mc_usd, "ts": time.time()}
                return False  # Queued for retry
        else:
            # No DexScreener data — this is a PumpPortal bonding curve token.
            # Allow if MC > $500 (real activity, not just deployer).
            if mc_usd < self.MIN_MC_USD:
                return False  # Below $10K floor, skip
            # Create minimal dex_data — NO fake volume/txns (inflates analysis scores)
            sym = getattr(self, '_last_pp_sym', '???')
            name = getattr(self, '_last_pp_name', '')
            dex_data = {
                "baseToken": {"symbol": sym, "name": name, "address": mint},
                "marketCap": mc_usd,
                "fdv": mc_usd,
                "priceUsd": str(token_price),
                "liquidity": {"usd": 0},  # Unknown until DexScreener picks up
            }

        # Get analysis
        analysis = await self.analyzer.analyze(mint, mc_usd, dex_data)
        analysis.symbol = dex_data.get("baseToken", {}).get("symbol", "???") if dex_data else "???"
        analysis.name = dex_data.get("baseToken", {}).get("name", "") if dex_data else ""
        
        # Fallback: look up symbol from PP cache if still ???
        if analysis.symbol == "???" and mint in self._pp_token_cache:
            cached = self._pp_token_cache[mint]
            analysis.symbol = cached["symbol"]
            analysis.name = cached.get("name", "")

        # Copy-trade boost: +25 score if signal from target wallet
        if self._last_copy_trade:
            analysis.total_score = min(100, analysis.total_score + 25)
            # Recompute verdict after boost
            if analysis.total_score >= 70:
                analysis.verdict = "APE"
            elif analysis.total_score >= 55:
                analysis.verdict = "WARN"
            print(f'[COPY-TRADE] Score boosted: {analysis.total_score} (+25)', flush=True)

        # Decision
        ok, decision_reason = self._should_buy(analysis, is_copy=self._last_copy_trade, gmgn_score=gmgn_score)
        if not ok:
            print(f'[BUY] SKIP {analysis.symbol} — {decision_reason} (a7={analysis.a7_flags}, score={analysis.total_score})', flush=True)
            if "a7" in decision_reason:
                if mint not in self._a7_counted and not is_retry:
                    self.skipped_a7 += 1
                self._a7_counted.add(mint)
            if "bundle" in decision_reason.lower(): self.skipped_bundle += 1
            return False

        self.seen_mints.add(mint)
        pos_size = self._position_size(analysis.total_score)
        tokens = pos_size * self.sol_price / token_price if token_price > 0 else 0

        # Extract market data from dex_data
        liq = float(dex_data.get("liquidity", {}).get("usd", 0)) if dex_data else 0
        vol24 = float(dex_data.get("volume", {}).get("h24", 0)) if dex_data else 0
        # Fees = Gas Fees + Trading Apps Fees (per Trojan Global Fees)
        # Gas Fees: Solana priority fee per tx (varies by network congestion)
        gas_fee_per_tx = SOLANA_GAS_FEE  # real Solana gas fee
        gas_fees = gas_fee_per_tx * 2  # buy + sell = 2 txs
        # Trading Apps Fees: 0.25% per tx (PumpSwap/Raydium/Phantom fee)
        trading_fee_rate = 0.0025
        trading_fees = pos_size * trading_fee_rate * 2  # buy + sell roundtrip
        # Our total trading cost
        our_trading_cost = gas_fees + trading_fees
        
        # Token Global Fees = 0.25% × volume_24h (DEX fees generated by this token)
        # This is the FILTER metric per Ponyin materi #2
        token_global_fees = vol24 * 0.0025  # 0.25% of 24h volume
        audit_notes = []
        audit = analysis.safety_score
        if analysis.a7_flags > 0: audit_notes.append(f"A7:{analysis.a7_flags}flags")
        if liq < 500: audit_notes.append("low-liq")
        if analysis.bundle_score < 40: audit_notes.append("bundle-risk")
        if analysis.volume_score < 30: audit_notes.append("vol-sus")
        # RugCheck-specific notes
        if analysis.rugcheck_score >= 0:
            if analysis.rugcheck_mint_auth: audit_notes.append("⚠️MINT")
            if analysis.rugcheck_freeze_auth: audit_notes.append("⚠️FREEZE")
            if analysis.rugcheck_mutable: audit_notes.append("mutable")
            if analysis.rugcheck_insiders > 0: audit_notes.append(f"insider:{analysis.rugcheck_insiders}")
            if analysis.rugcheck_lp_locked > 0: audit_notes.append(f"LP:{analysis.rugcheck_lp_locked:.0f}%")
            high_risks = [r["name"] for r in analysis.rugcheck_risks if r.get("level") == "danger"]
            if high_risks: audit_notes.extend(high_risks[:2])
        if not audit_notes: audit_notes.append("ok")

        pos = Position(
            mint=mint, symbol=analysis.symbol, name=analysis.name,
            entry_sol_price=self.sol_price, entry_token_price=token_price,
            amount_sol=pos_size, amount_tokens=tokens,
            entry_time=time.time(), current_price=token_price,
            current_sol_price=self.sol_price, analysis=analysis,
            mc_usd=mc_usd, liquidity=liq, volume_24h=vol24,
            fees_paid=round(token_global_fees, 4), audit_score=audit,
            audit_notes=", ".join(audit_notes),
            entry_reasons=self._generate_entry_reasons(analysis, gmgn_score),
        )
        self.positions[mint] = pos
        # Deduct position + buy-side fees (gas + trading)
        buy_fees = gas_fee_per_tx + pos_size * trading_fee_rate
        self.balance -= (pos_size + buy_fees)
        self.total_trades += 1
        print(f'[BUY] ✅ {analysis.symbol} — Score={analysis.total_score} MC=${mc_usd:,.0f} SOL={pos_size}', flush=True)
        print(f'[BUY] 💡 Reason: {pos.entry_reasons}', flush=True)

        # TP target computed dynamically in _price_loop based on score + MC
        trade = Trade(
            timestamp=time.time(), action="buy", symbol=analysis.symbol,
            mint=mint, amount_sol=pos_size, price=token_price,
            score=analysis.total_score, verdict=decision_reason,
        )
        self.trades.append(trade)
        self._save_state()
        await self._notify({
            "type": "buy", "symbol": analysis.symbol, "mint": mint,
            "sol": pos_size, "price": token_price, "score": analysis.total_score,
            "verdict": analysis.verdict, "mc_tier": analysis.mc_tier,
            "flags": analysis.a7_flags, "flag_details": analysis.a7_details,
            "mc": mc_usd,
        })
        self._save_state()
        return True

    async def sell(self, mint: str, reason="manual"):
        if mint not in self.positions: return False
        pos = self.positions[mint]

        price = await self._get_price(mint)
        if price and price > 0:
            pos.current_price = price
            pos.current_sol_price = self.sol_price
        else:
            # Fallback: PumpPortal bonding curve price
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                    async with s.get(f"https://frontend-api-v3.pump.fun/coins/{mint}") as r:
                        if r.status == 200:
                            pp = await r.json()
                            sol_r = pp.get("virtual_sol_reserves", 0)
                            tok_r = pp.get("virtual_token_reserves", 0)
                            if sol_r > 0 and tok_r > 0:
                                price_sol = (sol_r / 1e9) / (tok_r / 1e6)
                                pos.current_price = price_sol * self.sol_price
                                pos.current_sol_price = self.sol_price
            except: pass

        pnl_p = pos.pnl_pct()
        pnl_u = pos.pnl_usd()

        # Return SOL + profit to balance (minus sell-side fees)
        sol_return = pos.amount_sol * (1 + pnl_p / 100)
        # Sell-side fees: gas + trading (per Trojan Global Fees)
        sell_gas = SOLANA_GAS_FEE  # real Solana gas fee
        sell_trading = pos.amount_sol * 0.0025  # 0.25% trading fee
        sell_fees = sell_gas + sell_trading
        sol_return -= sell_fees
        self.balance += max(0, sol_return)

        # A4 v2: Smarter savings — only save after significant profit
        # Don't drain compounding ability on small wins
        if pnl_u > 0:
            self.wins += 1
            # Only move to savings if profit > 0.01 SOL AND total profit > 0.05 SOL
            if pnl_u / self.sol_price > 0.01 and self.savings < self.balance * 0.3:
                savings_amount = pnl_u * A4_RULES["savings_pct"] / self.sol_price
                self.savings += savings_amount
                self.balance -= savings_amount
        else:
            self.losses += 1

        action = {"tp": "sell_tp", "sl": "sell_sl", "time_exit": "sell_timeout", "trailing": "sell_trailing", "breakeven": "sell_breakeven", "blacklist": "sell_blacklist"}.get(reason, "sell_manual")
        trade = Trade(
            timestamp=time.time(), action=action, symbol=pos.symbol,
            mint=mint, amount_sol=pos.amount_sol, price=pos.current_price,
            score=pos.analysis.total_score if pos.analysis else 0,
            verdict=pos.analysis.verdict if pos.analysis else "",
            pnl_pct=pnl_p, pnl_usd=pnl_u,
        )
        self.trades.append(trade)
        await self._notify({
            "type": action, "symbol": pos.symbol, "mint": mint,
            "pnl_pct": pnl_p, "pnl_usd": pnl_u, "reason": reason,
            "score": trade.score, "verdict": trade.verdict,
        })
        del self.positions[mint]
        self._save_state()
        return True

    def state(self):
        # Use current position value (not buy price) for accurate portfolio PnL
        pos_sol = sum(p.amount_sol * (1 + p.pnl_pct() / 100) for p in self.positions.values())
        total = self.balance + self.savings + pos_sol
        pnl_sol = total - self.start_balance
        pnl_pct = (pnl_sol / self.start_balance * 100) if self.start_balance > 0 else 0
        wr = self.wins / (self.wins + self.losses) * 100 if self.wins + self.losses > 0 else 0

        if total > self.peak_balance: self.peak_balance = total
        dd = (self.peak_balance - total) / self.peak_balance * 100 if self.peak_balance > 0 else 0
        if dd > self.max_dd: self.max_dd = dd

        return {
            "balance": round(self.balance, 4),
            "savings": round(self.savings, 4),
            "start": round(self.start_balance, 4),
            "total_sol": round(total, 4),
            "pnl_sol": round(pnl_sol, 4),
            "pnl_usd": round(pnl_sol * self.sol_price, 2),
            "pnl_pct": round(pnl_pct, 2),
            "sol_price": round(self.sol_price, 2),
            "wins": self.wins, "losses": self.losses, "wr": round(wr, 1),
            "dd": round(self.max_dd, 1),
            "trades_n": self.total_trades,
            "pp_ok": self.pp_connected, "pp_sig": self.pp_signals, "dex_sig": self.dex_signals, "copy_sig": self.copy_signals, "gmgn_sig": self.gmgn_signals, "trojan_sig": self.trojan_signals,
            "seen": len(self.seen_mints),
            "skipped_a7": self.skipped_a7,
            "skipped_bundle": self.skipped_bundle,
            "watchlist": len(self._watchlist),
            "watchlist_skipped": self._watchlist_skipped,
            "last_mc_update": self._last_mc_update,
            "max_positions": A4_RULES["max_open"],
            "positions": [{
                "mint": p.mint, "sym": p.symbol,
                "entry": p.entry_token_price, "now": p.current_price,
                "pnl_p": round(p.pnl_pct(), 2),
                "pnl_u": round(p.pnl_usd(), 2),
                "is_green": p.pnl_pct() > 0,
                "sol": round(p.amount_sol, 4), "age": p.age_str,
                "score": p.analysis.total_score if p.analysis else 0,
                "verdict": p.analysis.verdict if p.analysis else "?",
                "tier": p.analysis.mc_tier if p.analysis else "?",
                "flags": p.analysis.a7_flags if p.analysis else 0,
                "mc": p.mc_usd, "liq": p.liquidity,
                "vol24": p.volume_24h,
                "gas_fees": round(SOLANA_GAS_FEE * 2, 4),
                "trading_fees": round(p.amount_sol * 0.0025 * 2, 4),  # 0.25% x 2 (our cost)
                "fees": p.fees_paid,  # Token Global Fees = 0.25% × vol24h (filter metric)
                "fees_usd": p.fees_paid * self.sol_price,
                "audit": p.audit_score, "audit_n": p.audit_notes,
                "reasons": p.entry_reasons,
            } for p in self.positions.values()],
            # Global Fees (per Trojan) — only green positions
            "global_fees": {
                "gas_fees": round(sum(SOLANA_GAS_FEE * 2 for p in self.positions.values() if p.pnl_pct() > 0), 4),
                "trading_fees": round(sum(p.amount_sol * 0.0025 * 2 for p in self.positions.values() if p.pnl_pct() > 0), 4),  # Our trading cost
                "total": round(sum(p.fees_paid for p in self.positions.values() if p.pnl_pct() > 0), 4),  # Token Global Fees aggregate
                "total_usd": round(sum(p.fees_paid for p in self.positions.values() if p.pnl_pct() > 0) * self.sol_price, 2),
                "green_count": sum(1 for p in self.positions.values() if p.pnl_pct() > 0),
                "total_count": len(self.positions),
            },
            "trades": [{
                "time": datetime.fromtimestamp(t.get("timestamp", t.get("time", 0)) if isinstance(t, dict) else t.timestamp).strftime("%H:%M:%S"),
                "act": t.get("action", "?") if isinstance(t, dict) else t.action,
                "sym": t.get("symbol", "?") if isinstance(t, dict) else t.symbol,
                "mint": (t.get("mint", "?") if isinstance(t, dict) else t.mint)[:8],
                "sol": t.get("amount_sol", 0) if isinstance(t, dict) else t.amount_sol,
                "price": t.get("price", 0) if isinstance(t, dict) else t.price,
                "pnl_p": round(t.get("pnl_pct", 0) if isinstance(t, dict) else t.pnl_pct, 2),
                "pnl_u": round(t.get("pnl_usd", 0) if isinstance(t, dict) else t.pnl_usd, 2),
                "score": t.get("score", 0) if isinstance(t, dict) else t.score,
                "verdict": t.get("verdict", "") if isinstance(t, dict) else t.verdict,
            } for t in list(self.trades)[-30:]],
        }

    async def _notify(self, data):
        payload = json.dumps(data)
        dead = []
        for c in self._sse:
            try: await c.write(f"data: {payload}\n\n".encode())
            except: dead.append(c)
        for d in dead: self._sse.remove(d)

    async def run(self):
        self._running = True
        # Start copy-trade monitor
        try:
            from copy_trade import get_copy_monitor
            monitor = get_copy_monitor()
            monitor.set_callback(self._on_copy_trade)
            await monitor.run()
            print(f'[COPY] Watching wallet {monitor.target[:16]}...', flush=True)
            self._copy_monitor = monitor
        except Exception as e:
            print(f'[COPY] Disabled: {e}', flush=True)
            self._copy_monitor = None
        # Start GMGN Trenches scraper
        try:
            from gmgn_trenches import gmgn_scraper
            await gmgn_scraper.start()
            self._gmgn = gmgn_scraper
            print('[GMGN] Trenches scraper started', flush=True)
        except Exception as e:
            print(f'[GMGN] Disabled: {e}', flush=True)
            self._gmgn = None
        # Start Trojan Trenches scraper — DISABLED (Cloudflare blocks from datacenter)
        self._trojan = None
        print('[TROJAN] Disabled (Cloudflare)', flush=True)
        # Run loops
        loops = [self._dex_loop(), self._price_loop(), self._pump_loop()]
        if self._gmgn: loops.append(self._gmgn_loop())
        if self._trojan: loops.append(self._trojan_loop())
        await asyncio.gather(*loops)

    async def _on_copy_trade(self, signal):
        """Handle copy-trade signal from target wallet."""
        from copy_trade import CopyTradeSignal
        
        # Only process buys with good confidence
        if signal.action != "buy" or signal.confidence < 0.4:
            return
        
        # Skip if we already hold this token
        if signal.mint in self.positions or signal.mint in self.seen_mints:
            return
        
        # Skip blacklisted
        if signal.symbol.lower() in BLACKLIST_SYMBOLS:
            return
        
        # Look up symbol from PP token cache (PumpPortal WS data)
        cached = self._pp_token_cache.get(signal.mint)
        if cached:
            signal.symbol = cached["symbol"]
            signal.reason = f"Target buy: {cached['name']} ({cached['symbol']})"
        
        # If still ???, use truncated mint address as fallback
        if signal.symbol == "???" and signal.mint:
            signal.symbol = f"${signal.mint[:6]}"
            signal.reason = f"Target buy: {signal.mint[:8]}..."
            
            # Also try DexScreener one more time (token may have migrated)
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                    async with s.get(f"https://api.dexscreener.com/latest/dex/tokens/{signal.mint}") as r:
                        if r.status == 200:
                            data = await r.json()
                            pairs = data.get('pairs') or []
                            if pairs:
                                best = pairs[0]
                                sym = best.get('baseToken', {}).get('symbol', '')
                                name = best.get('baseToken', {}).get('name', '')
                                if sym:
                                    signal.symbol = sym
                                    signal.reason = f"Target buy: {name} ({sym})"
                                    self._pp_token_cache[signal.mint] = {"symbol": sym, "name": name}
            except:
                pass
        
        # Use target's MC as entry MC
        mc_usd = signal.mc_usd if signal.mc_usd > 0 else 30000  # Default estimate (above MIN_MC_USD)
        
        print(f'[COPY-TRADE] 🎯 Target bought {signal.symbol} (${mc_usd:,.0f}) → analyzing...', flush=True)
        
        # Feed into existing buy system
        price = 0
        if signal.dex_data:
            price = float(signal.dex_data.get('priceUsd', 0))
        if not price or price <= 0:
            # WARNING: 1B supply assumption may be wrong — skip if no real price
            print(f'[COPY-TRADE] ⚠️ No DexScreener price for {signal.symbol}, skipping (unreliable 1B estimate)', flush=True)
            self.seen_mints.add(signal.mint)
            return
        if price <= 0:
            return
        
        # Mark as copy-trade signal for scoring boost
        self.copy_signals += 1
        self._last_copy_trade = True
        result = await self.buy(signal.mint, price, mc_usd, signal.dex_data)
        self._last_copy_trade = False
        # Track mint even if buy failed (prevents reprocessing same tx)
        if not result:
            self.seen_mints.add(signal.mint)

    async def _dex_loop(self):
        """Poll DexScreener boosted/trending + new pairs for tokens with real data."""
        self._dex_tried: Set[str] = set()  # Track tried tokens across cycles
        self._last_cleanup = time.time()
        while self._running:
            await asyncio.sleep(30)  # Every 30s
            try:
                # Periodic cleanup: prune seen_mints if too large
                if time.time() - self._last_cleanup > 3600:  # Every hour
                    if len(self.seen_mints) > 10000:
                        self.seen_mints = set(list(self.seen_mints)[-5000:])
                        print(f'[CLEANUP] Pruned seen_mints to {len(self.seen_mints)}', flush=True)
                    self._last_cleanup = time.time()

                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as s:
                    # Source 1: Boosted tokens (already popular)
                    boosted = []
                    try:
                        async with s.get("https://api.dexscreener.com/token-boosts/top/v1") as r:
                            if r.status == 200:
                                data = await r.json()
                                boosted = [t for t in data if t.get("chainId") == "solana"]
                    except: pass

                    # Source 2: New token profiles (recently created)
                    new_tokens = []
                    try:
                        async with s.get("https://api.dexscreener.com/token-profiles/latest/v1") as r:
                            if r.status == 200:
                                data = await r.json()
                                new_tokens = [t for t in data if t.get("chainId") == "solana"]
                    except: pass

                    # Combine: boosted first, then new tokens (dedup)
                    mints_seen = set()
                    candidates = []
                    for t in boosted[:10]:
                        m = t.get("tokenAddress", "")
                        if m and m not in mints_seen:
                            mints_seen.add(m)
                            candidates.append(m)
                    for t in new_tokens[:10]:
                        m = t.get("tokenAddress", "")
                        if m and m not in mints_seen:
                            mints_seen.add(m)
                            candidates.append(m)

                    # Check each candidate — skip if already tried
                    for mint in candidates[:8]:
                        if mint in self.seen_mints or mint in self._watchlist: continue
                        if mint in self._dex_tried: continue  # Already analyzed, skip

                        async with s.get(f"{DEX_API}/{mint}") as r2:
                            if r2.status != 200: continue
                            pairs = await r2.json()
                            if not pairs or not isinstance(pairs, list) or not pairs: continue
                            dex = max(pairs, key=lambda p: p.get("liquidity", {}).get("usd", 0))

                        vol24 = float(dex.get("volume", {}).get("h24", 0))
                        liq = float(dex.get("liquidity", {}).get("usd", 0))
                        mc = float(dex.get("marketCap", 0) or dex.get("fdv", 0))
                        price = float(dex.get("priceUsd", 0))
                        
                        # STRICT filters: only quality tokens
                        if vol24 < 5000 or price <= 0: continue  # Min $5K vol
                        if liq < 2000: continue  # Min $2K liquidity
                        if mc < 10000 or mc > 500000: continue  # $10K-$500K MC sweet spot (aligned with buy() MIN_MC_USD)

                        sym = dex.get("baseToken", {}).get("symbol", "???")
                        print(f'[DEX] {sym} MC=${mc:,.0f} Liq=${liq:,.0f} Vol=${vol24:,.0f}', flush=True)
                        self.dex_signals += 1
                        self._dex_tried.add(mint)  # Mark as tried
                        await self.buy(mint, price, mc, dex)
                        
                        # Cleanup old tried tokens (keep last 500)
                        if len(self._dex_tried) > 500:
                            self._dex_tried = set(list(self._dex_tried)[-300:])
            except Exception as e:
                print(f'[DEX] Error: {e}', flush=True)
                await asyncio.sleep(10)

    async def _gmgn_loop(self):
        """Scrape GMGN Trenches periodically for new tokens.
        v2: 30s interval (CloakBrowser cold start ~20s, 15s was too aggressive)."""
        while self._running:
            await asyncio.sleep(30)  # 30s (was 15s — too fast for CloakBrowser)
            # Cleanup old seen tokens every 10 cycles (~7.5 min)
            self._gmgn.cleanup_old(max_age_sec=1800)
            try:
                tokens = await self._gmgn.scrape_once()
                for t in tokens:
                    if t.address in self.seen_mints:
                        continue
                    if t.symbol.lower() in BLACKLIST_SYMBOLS:
                        continue
                    if t.mc_usd <= 0:
                        continue
                    # Early MC filter — skip below $10K before DexScreener fetch
                    if t.mc_usd < self.MIN_MC_USD:
                        self.seen_mints.add(t.address)
                        continue

                    print(f'[GMGN] 🎯 {t.symbol} MC=${t.mc_usd:,.0f} Vol=${t.volume_usd:,.0f} Age={t.age_str}', flush=True)
                    self.gmgn_signals += 1

                    # Get DexScreener data for price
                    dex_data = await self._get_dex_data(t.address)
                    price = 0
                    if dex_data:
                        price = float(dex_data.get('priceUsd', 0))
                    if not price or price <= 0:
                        # WARNING: 1B supply assumption may be wrong — skip if no real price
                        print(f'[GMGN] ⚠️ No DexScreener price for {t.symbol}, skipping', flush=True)
                        self.seen_mints.add(t.address)
                        continue
                    if price <= 0:
                        continue

                    await self.buy(t.address, price, t.mc_usd, dex_data, gmgn_score=t.score)

            except Exception as e:
                print(f'[GMGN] Error: {e}', flush=True)
                await asyncio.sleep(15)

    async def _trojan_loop(self):
        """Process Trojan Trenches signals — feed into buy engine."""
        while self._running:
            await asyncio.sleep(45)  # 45s interval (slower than GMGN)
            try:
                signals = self._trojan.get_signals(min_score=60)
                for t in signals:
                    # Trojan tokens use ticker as identifier, need contract for on-chain
                    if not t.contract or t.contract in self.seen_mints:
                        continue
                    if t.ticker.lower() in BLACKLIST_SYMBOLS:
                        continue
                    if t.mc_usd <= 0:
                        continue

                    print(f'[TROJAN] 🎯 {t.ticker} MC=${t.mc_usd:,.0f} Vol=${t.volume_usd:,.0f} Score={t.score:.0f}', flush=True)
                    self.trojan_signals += 1

                    # Get DexScreener data for price
                    dex_data = await self._get_dex_data(t.contract)
                    price = 0
                    if dex_data:
                        price = float(dex_data.get('priceUsd', 0))
                    if not price or price <= 0:
                        # WARNING: 1B supply assumption may be wrong — skip if no real price
                        print(f'[TROJAN] ⚠️ No DexScreener price for {t.ticker}, skipping', flush=True)
                        self.seen_mints.add(t.contract)
                        continue
                    if price <= 0:
                        continue

                    # Map Trojan score → gmgn_score for buy engine compatibility
                    await self.buy(t.contract, price, t.mc_usd, dex_data, gmgn_score=t.score)

            except Exception as e:
                print(f'[TROJAN] Error: {e}', flush=True)
                await asyncio.sleep(15)

    async def _pump_loop(self):
        import websockets
        while self._running:
            try:
                async with websockets.connect(PUMP_WS_URL, ping_interval=20) as ws:
                    self.pp_connected = True
                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    async for msg in ws:
                        if not self._running: break
                        try:
                            m = json.loads(msg)
                            if "signature" not in m: continue
                            mint = m.get("mint", "")
                            sym = m.get("symbol", "???")
                            name = m.get("name", "")
                            mc_sol = m.get("marketCapSol", 0)
                            if not mint or mint in self.seen_mints: continue
                            self.pp_signals += 1
                            
                            # Cache token metadata for copy-trade symbol lookup
                            if mint and sym != "???":
                                self._pp_token_cache[mint] = {"symbol": sym, "name": name}
                                # Cleanup old cache entries (keep last 2000)
                                if len(self._pp_token_cache) > 2000:
                                    old_keys = list(self._pp_token_cache.keys())[:-1000]
                                    for k in old_keys:
                                        del self._pp_token_cache[k]

                            mc_usd = mc_sol * self.sol_price if mc_sol > 0 else 0
                            price = await self._get_price(mint)
                            if not price or price <= 0:
                                if mc_usd > 0:
                                    price = mc_usd / 1_000_000_000
                                else:
                                    continue
                            
                            # Early MC filter — skip tokens below MIN_MC_USD before heavy ops
                            if mc_usd > 0 and mc_usd < self.MIN_MC_USD:
                                self.seen_mints.add(mint)
                                continue
                            
                            dex_data = await self._get_dex_data(mint)
                            # Inject PumpPortal symbol as fallback
                            if dex_data and "baseToken" in dex_data:
                                if not dex_data["baseToken"].get("symbol"):
                                    dex_data["baseToken"]["symbol"] = sym
                                    dex_data["baseToken"]["name"] = name
                            else:
                                # Minimal data — let buy() handle PumpPortal tokens properly
                                dex_data = None
                            print(f'[PP] {sym} MC=${mc_usd:,.0f} price={price:.8f} → calling buy()', flush=True)
                            
                            # ═══ A7 Steps 2 & 3: Holder analysis ═══
                            self._last_holder_age_flag = False
                            self._last_top_holder_flag = False
                            # Only use real DexScreener data for A7 analysis (fetch fresh, not from fake dex_data)
                            try:
                                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                                    async with s.get(f"{DEX_API}/{mint}") as r:
                                        if r.status == 200:
                                            _pairs = await r.json()
                                            _real_dex = None
                                            if isinstance(_pairs, list) and _pairs:
                                                _real_dex = max(_pairs, key=lambda p: p.get("liquidity", {}).get("usd", 0))
                                            elif isinstance(_pairs, dict):
                                                _p = _pairs.get("pairs", [])
                                                if _p: _real_dex = max(_p, key=lambda p: p.get("liquidity", {}).get("usd", 0))
                            except: _real_dex = None
                            if _real_dex:
                                txns5 = _real_dex.get("txns", {}).get("m5", {}) or {}
                                buys5 = txns5.get("buys", 0)
                                sells5 = txns5.get("sells", 0)
                                liq5 = float(_real_dex.get("liquidity", {}).get("usd", 0))
                                # Step 2: Zero sells = suspicious (everyone buying, no profit-taking)
                                # OR extreme ratio >10x = likely bot pump
                                if sells5 == 0 and buys5 > 3:
                                    self._last_holder_age_flag = True
                                elif sells5 > 0 and buys5 / sells5 > 10.0:
                                    self._last_holder_age_flag = True
                                # Step 3: Low liquidity + high txns = not real players
                                # Only flag if liq < $10 (not $50, PumpPortal tokens have $0 liq)
                                if liq5 < 10 and buys5 + sells5 > 10:
                                    self._last_top_holder_flag = True
                            
                            await self.buy(mint, price, mc_usd, dex_data)
                        except: pass
            except:
                self.pp_connected = False
                await asyncio.sleep(5)

    async def _price_loop(self):
        last_save = time.time()
        while self._running:
            await asyncio.sleep(5)
            # ═══ Update SOL price ═══
            now = time.time()
            if now - self._sol_ts > 60:
                try:
                    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                        async with s.get(f"{DEX_API}/{SOL_MINT}") as r:
                            if r.status == 200:
                                data = await r.json()
                                if isinstance(data, list) and data:
                                    sp = float(data[0].get("priceUsd", 0))
                                    if sp > 10: self.sol_price = sp; self._sol_ts = now
                except: pass
            
            # ═══ A7 Step 1: Gas Fee Check (Solana RPC) ═══
            if now - self._gas_ts > 15:  # Every 15s (was 30s — gas spikes fast)
                try:
                    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                        payload = {"jsonrpc":"2.0","id":1,"method":"getRecentPrioritizationFees","params":[]}
                        async with s.post("https://api.mainnet-beta.solana.com", json=payload) as r:
                            if r.status == 200:
                                resp = await r.json()
                                fees = resp.get("result", [])
                                if fees:
                                    avg_fee = sum(f.get("prioritizationFee", 0) for f in fees[-20:]) / min(len(fees), 20)
                                    self._last_gas_fee = avg_fee / 1e9  # Convert lamports to SOL
                                    self._gas_ts = now
                except: pass

            # Update positions + auto sell + market data
            for mint in list(self.positions.keys()):
                if mint not in self.positions: continue
                pos = self.positions[mint]
                # Sell blacklisted tokens immediately
                if pos.symbol.lower() in BLACKLIST_SYMBOLS:
                    await self.sell(mint, "blacklist")
                    continue

                # Fetch fresh DexScreener data (price + market data)
                dex = await self._get_dex_data(mint)
                dex_price = 0
                if dex:
                    dex_price = float(dex.get("priceUsd", 0))
                    if dex_price > 0:
                        pos.current_price = dex_price
                        pos.current_sol_price = self.sol_price
                    # Update market data from DexScreener
                    liq = float(dex.get("liquidity", {}).get("usd", 0))
                    if liq > 0: pos.liquidity = liq
                    vol24 = float(dex.get("volume", {}).get("h24", 0))
                    if vol24 > 0: pos.volume_24h = vol24
                    mc = float(dex.get("marketCap", 0) or dex.get("fdv", 0))
                    if mc > 0: pos.mc_usd = mc
                    dex_id = dex.get("dexId", "raydium")
                    fee_rate = 0.01 if dex_id == "pump-fun" else 0.0025
                    pool_fees_usd = vol24 * fee_rate if vol24 > 0 else 0
                    # DON'T overwrite pos.fees_paid — keep gas+trading fees intact
                
                # Use ONLY real DexScreener prices — no artificial simulation
                if dex_price <= 0:
                    # No DexScreener — use MC
                    mc_now = pos.mc_usd
                    if mc_now > 0:
                        new_price = mc_now / 1_000_000_000
                        pos.current_price = new_price
                        pos.current_sol_price = self.sol_price
                    try:
                        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                            async with s.get(f"https://frontend-api-v3.pump.fun/coins/{mint}") as r:
                                if r.status == 200:
                                    pp = await r.json()
                                    mc = pp.get("market_cap", 0)
                                    if mc > 0: pos.mc_usd = mc
                    except: pass

                pnl = pos.pnl_pct()
                age_min = (time.time() - pos.entry_time) / 60  # age in minutes

                # ═══ ADAPTIVE TP/SL v2: score + MC tier ═══
                score = pos.analysis.total_score if pos.analysis else 50
                mc = pos.mc_usd

                # TP: higher score + lower MC = more room to run
                if score >= 70 and mc < 50000:
                    tp_target, sl_pct = 50, -25    # High conviction micro-cap
                elif score >= 70:
                    tp_target, sl_pct = 35, -20    # High conviction mid
                elif score >= 55:
                    tp_target, sl_pct = 25, -15    # Standard
                else:
                    tp_target, sl_pct = 20, -12    # Low score: tight

                # ═══ Track peak PnL ═══
                if pnl > pos.peak_pnl:
                    pos.peak_pnl = pnl

                sold = False

                # ═══ 1. STANDARD TP — always check first ═══
                if pnl >= tp_target:
                    print(f'[TP] {pos.symbol} pnl={pnl:.1f}% >= target={tp_target}% → SELL', flush=True)
                    await self.sell(mint, "tp")
                    sold = True

                # ═══ 2. STANDARD SL ═══
                elif pnl <= sl_pct:
                    print(f'[SL] {pos.symbol} pnl={pnl:.1f}% <= stop={sl_pct}% → SELL', flush=True)
                    await self.sell(mint, "sl")
                    sold = True

                # ═══ 3. BREAKEVEN STOP — don't let winner become loser ═══
                elif pos.peak_pnl > 10 and pnl < -2:
                    print(f'[BREAKEVEN] {pos.symbol} peak={pos.peak_pnl:.1f}% now={pnl:.1f}% → SELL', flush=True)
                    await self.sell(mint, "breakeven")
                    sold = True

                # ═══ 4. TRAILING STOP — activate after +20%, trail -15% ═══
                elif pos.peak_pnl > 20:
                    trailing_sl = pos.peak_pnl - 15
                    if pnl <= trailing_sl:
                        print(f'[TRAILING] {pos.symbol} peak={pos.peak_pnl:.1f}% now={pnl:.1f}% trail={trailing_sl:.1f}% → SELL', flush=True)
                        await self.sell(mint, "trailing")
                        sold = True

                # ═══ 5. TIME EXIT — score-based patience ═══
                if not sold:
                    if score >= 70:
                        t_lose, t_flat = 30, 60    # High score: patient
                    elif score >= 55:
                        t_lose, t_flat = 20, 45    # Medium
                    else:
                        t_lose, t_flat = 15, 30    # Low score: fast cut

                    if age_min > t_lose and pnl < -3:
                        await self.sell(mint, "time_exit")
                    elif age_min > t_flat and pnl < 3:
                        await self.sell(mint, "time_exit")

            # Retry watchlist: check if tokens now have DexScreener data
            now = time.time()
            expired = [m for m, v in self._watchlist.items() if now - v["ts"] > 300]  # 5min TTL
            for m in expired:
                del self._watchlist[m]
                self._watchlist_skipped += 1

            retry_mints = list(self._watchlist.keys())[:5]  # Max 5 retries per cycle
            for mint in retry_mints:
                if mint not in self._watchlist: continue
                info = self._watchlist[mint]
                dex = await self._get_dex_data(mint)
                if not dex: continue
                vol24 = float(dex.get("volume", {}).get("h24", 0))
                txns_5m = dex.get("txns", {}).get("m5", {})
                buys = (txns_5m or {}).get("buys", 0)
                sells = (txns_5m or {}).get("sells", 0)
                total = buys + sells
                if vol24 >= 50 or total >= 3:
                    # Token now has activity — try to buy
                    price = float(dex.get("priceUsd", 0))
                    if price > 0:
                        del self._watchlist[mint]
                        await self.buy(mint, price, info["mc_usd"], dex, is_retry=True)

            # ═══ AUTO-SAVE every 60s ═══
            if now - last_save > 60:
                self._save_state()
                last_save = now


# ═══════════════════════════════════════════
# HTML DASHBOARD
# ═══════════════════════════════════════════

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>SIA Paper Trading [BACKUP — TP 25%]</title>
<link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;600&family=Space+Grotesk:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
*{margin:0;padding:0;box-sizing:border-box}
:root{
--bg:#050508;--surface:#0c0c12;--card:#111118;--elevated:#16161f;
--border:rgba(255,255,255,.04);--border2:rgba(255,255,255,.08);
--text:#f0f0f5;--text2:#a0a0b0;--text3:#606070;
--green:#00e676;--green2:#00c853;--red:#ff1744;--red2:#d50000;
--blue:#448aff;--cyan:#00e5ff;--amber:#ffc400;--purple:#e040fb;
--orange:#ff9100;
}
html{scroll-behavior:smooth}
body{background:var(--bg);color:var(--text);font-family:'Space Grotesk',system-ui,sans-serif;line-height:1.5;overflow-x:hidden}

/* Animated mesh background */
.bg-mesh{position:fixed;inset:0;z-index:-1;overflow:hidden}
.bg-mesh::before{content:'';position:absolute;width:800px;height:800px;top:-200px;left:-200px;
  background:radial-gradient(circle,rgba(0,230,118,.06) 0%,transparent 70%);
  animation:drift1 25s ease-in-out infinite}
.bg-mesh::after{content:'';position:absolute;width:600px;height:600px;bottom:-100px;right:-100px;
  background:radial-gradient(circle,rgba(68,138,255,.05) 0%,transparent 70%);
  animation:drift2 30s ease-in-out infinite}
@keyframes drift1{0%,100%{transform:translate(0,0) scale(1)}50%{transform:translate(100px,80px) scale(1.1)}}
@keyframes drift2{0%,100%{transform:translate(0,0) scale(1)}50%{transform:translate(-80px,-60px) scale(1.15)}}

.wrap{max-width:1320px;margin:0 auto;padding:16px 20px}

/* Header */
.hdr{display:flex;align-items:center;justify-content:space-between;padding:20px 0;margin-bottom:8px}
.hdr-left{display:flex;align-items:center;gap:16px}
.logo{width:48px;height:48px;border-radius:14px;
  background:linear-gradient(135deg,var(--green),var(--cyan));
  display:flex;align-items:center;justify-content:center;font-size:24px;
  box-shadow:0 0 30px rgba(0,230,118,.2)}
.hdr h1{font-size:1.5rem;font-weight:700;letter-spacing:-.5px}
.hdr h1 span{background:linear-gradient(135deg,var(--green),var(--cyan));
  -webkit-background-clip:text;-webkit-text-fill-color:transparent}
.hdr-right{display:flex;align-items:center;gap:12px}
.live-badge{display:flex;align-items:center;gap:6px;padding:6px 14px;
  border-radius:999px;background:rgba(0,230,118,.08);border:1px solid rgba(0,230,118,.15);
  font-size:.72rem;font-weight:600;color:var(--green)}
.live-dot{width:7px;height:7px;border-radius:50%;background:var(--green);
  animation:blink 1.5s ease-in-out infinite;box-shadow:0 0 8px var(--green)}
@keyframes blink{0%,100%{opacity:1}50%{opacity:.3}}

/* Chain info bar */
.chain-bar{display:flex;gap:6px;flex-wrap:wrap;margin-bottom:16px}
.chain-pill{display:flex;align-items:center;gap:6px;padding:6px 12px;
  border-radius:10px;background:var(--surface);border:1px solid var(--border);
  font-size:.7rem;font-family:'JetBrains Mono',monospace}
.chain-pill .num{font-weight:600;color:var(--text)}
.chain-pill .lbl{color:var(--text3);font-size:.6rem;text-transform:uppercase;letter-spacing:.5px}
.chain-pill.g .num{color:var(--green)}
.chain-pill.r .num{color:var(--red)}
.chain-pill.b .num{color:var(--blue)}
.chain-pill.c .num{color:var(--cyan)}

/* Metric Cards */
.metrics{display:grid;grid-template-columns:repeat(6,1fr);gap:10px;margin-bottom:16px}
@media(max-width:1000px){.metrics{grid-template-columns:repeat(3,1fr)}}
@media(max-width:600px){.metrics{grid-template-columns:repeat(2,1fr)}}
.mc{background:var(--card);border:1px solid var(--border);border-radius:14px;
  padding:18px 14px;position:relative;overflow:hidden;transition:all .25s}
.mc:hover{border-color:var(--border2);transform:translateY(-2px);
  box-shadow:0 8px 24px rgba(0,0,0,.3)}
.mc .label{font-size:.6rem;text-transform:uppercase;letter-spacing:1.2px;color:var(--text3);font-weight:500}
.mc .value{font-size:1.35rem;font-weight:700;margin-top:6px;font-family:'JetBrains Mono',monospace}
.mc .sub{font-size:.65rem;color:var(--text3);margin-top:4px}
.mc .accent{position:absolute;top:0;left:0;right:0;height:2px}
.mc .accent.green{background:linear-gradient(90deg,transparent,var(--green),transparent)}
.mc .accent.blue{background:linear-gradient(90deg,transparent,var(--blue),transparent)}
.mc .accent.cyan{background:linear-gradient(90deg,transparent,var(--cyan),transparent)}
.mc .accent.amber{background:linear-gradient(90deg,transparent,var(--amber),transparent)}
.mc .accent.purple{background:linear-gradient(90deg,transparent,var(--purple),transparent)}

.tv{color:var(--green)}.tv2{color:var(--red)}.tv3{color:var(--blue)}.tv4{color:var(--cyan)}

/* Sections */
.sec{background:var(--card);border:1px solid var(--border);border-radius:14px;margin-bottom:16px;overflow:hidden}
.sec-hdr{display:flex;align-items:center;justify-content:space-between;padding:14px 18px;
  border-bottom:1px solid var(--border);background:rgba(255,255,255,.01)}
.sec-hdr h2{font-size:.85rem;font-weight:600;display:flex;align-items:center;gap:8px}
.sec-hdr .tag{font-size:.6rem;padding:3px 8px;border-radius:6px;font-weight:600;
  background:rgba(0,230,118,.1);color:var(--green);border:1px solid rgba(0,230,118,.15)}
.sec-hdr .tag.blue{background:rgba(68,138,255,.1);color:var(--blue);border-color:rgba(68,138,255,.15)}
.sec-hdr .tag.amber{background:rgba(255,196,0,.1);color:var(--amber);border-color:rgba(255,196,0,.15)}

/* Rules */
.rules-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:1px;background:var(--border)}
@media(max-width:800px){.rules-grid{grid-template-columns:repeat(2,1fr)}}
@media(max-width:500px){.rules-grid{grid-template-columns:1fr}}
.rule-item{padding:14px 16px;background:var(--card);transition:background .2s}
.rule-item:hover{background:var(--elevated)}
.rule-item .ri{font-size:.75rem;font-weight:600;margin-bottom:4px;display:flex;align-items:center;gap:6px}
.rule-item .rd{font-size:.68rem;color:var(--text3);line-height:1.4}

/* Tables */
.tbl-wrap{overflow-x:auto;overflow-y:auto;max-height:420px}
.tbl-wrap::-webkit-scrollbar{width:4px;height:4px}
.tbl-wrap::-webkit-scrollbar-track{background:transparent}
.tbl-wrap::-webkit-scrollbar-thumb{background:var(--border2);border-radius:2px}
table{width:100%;border-collapse:collapse;white-space:nowrap}
thead{position:sticky;top:0;z-index:2}
th{padding:10px 14px;font-size:.6rem;text-transform:uppercase;letter-spacing:1px;
  color:var(--text3);font-weight:600;text-align:left;background:var(--surface);
  border-bottom:1px solid var(--border)}
td{padding:10px 14px;border-bottom:1px solid var(--border);
  font-family:'JetBrains Mono',monospace;font-size:.72rem}
tr{transition:background .15s}
tr:hover td{background:rgba(255,255,255,.02)}
tr:last-child td{border-bottom:none}

/* Badges */
.badge{padding:3px 8px;border-radius:6px;font-size:.62rem;font-weight:600;display:inline-block;
  font-family:'Space Grotesk',sans-serif}
.b-buy{background:rgba(0,230,118,.12);color:var(--green);border:1px solid rgba(0,230,118,.2)}
.b-tp{background:rgba(0,200,83,.15);color:var(--green2);border:1px solid rgba(0,200,83,.2)}
.b-sl{background:rgba(255,23,68,.12);color:var(--red);border:1px solid rgba(255,23,68,.2)}
.b-exit{background:rgba(255,145,0,.12);color:var(--orange);border:1px solid rgba(255,145,0,.2)}
.b-sell{background:rgba(255,196,0,.1);color:var(--amber);border:1px solid rgba(255,196,0,.15)}
.b-breakeven{background:rgba(0,229,255,.1);color:var(--cyan);border:1px solid rgba(0,229,255,.15)}
.b-blacklist{background:rgba(255,23,68,.15);color:var(--red);border:1px solid rgba(255,23,68,.2)}
.b-ape{background:rgba(0,230,118,.12);color:var(--green);border:1px solid rgba(0,230,118,.2)}
.b-warn{background:rgba(0,229,255,.1);color:var(--cyan);border:1px solid rgba(0,229,255,.15)}
.b-score{background:rgba(68,138,255,.1);color:var(--blue);border:1px solid rgba(68,138,255,.15)}

.pnl-pos{color:var(--green);font-weight:600}
.pnl-neg{color:var(--red);font-weight:600}
.txt-green{color:var(--green)}.txt-red{color:var(--red)}.txt-blue{color:var(--blue)}
.txt-cyan{color:var(--cyan)}.txt-amber{color:var(--amber)}.txt-dim{color:var(--text3)}

/* Copy trade grid */
.ct-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:1px;background:var(--border)}
@media(max-width:600px){.ct-grid{grid-template-columns:1fr}}
.ct-stat{background:var(--card);padding:20px;text-align:center}
.ct-stat .cs-label{font-size:.6rem;text-transform:uppercase;letter-spacing:1px;color:var(--text3)}
.ct-stat .cs-val{font-size:1.6rem;font-weight:700;margin-top:6px;font-family:'JetBrains Mono',monospace}

/* Toast */
.toast-wrap{position:fixed;bottom:20px;right:20px;z-index:999;display:flex;flex-direction:column;gap:8px;pointer-events:none}
.toast{pointer-events:auto;padding:12px 16px;border-radius:12px;font-size:.78rem;
  backdrop-filter:blur(16px);background:rgba(12,12,18,.9);border:1px solid var(--border2);
  box-shadow:0 8px 32px rgba(0,0,0,.5);animation:toastIn .4s cubic-bezier(.16,1,.3,1);
  max-width:380px;border-left:3px solid var(--green);font-family:'Space Grotesk',sans-serif}
.toast.tpn{border-left-color:var(--red)}
@keyframes toastIn{from{transform:translateX(120%);opacity:0}to{transform:translateX(0);opacity:1}}

/* Footer */
.footer{text-align:center;padding:24px 0;color:var(--text3);font-size:.65rem;
  letter-spacing:1px;text-transform:uppercase;border-top:1px solid var(--border);margin-top:8px}

/* Link styles */
a.token-link{color:var(--cyan);text-decoration:none;font-weight:600;transition:color .2s}
a.token-link:hover{color:var(--green);text-decoration:underline}
a.ext{color:var(--text3);text-decoration:none;font-size:.6rem;margin-left:4px;opacity:.5;transition:opacity .2s}
a.ext:hover{opacity:1}

/* Empty states */
.empty{text-align:center;padding:48px 20px;color:var(--text3)}
.empty .icon{font-size:2.5rem;margin-bottom:12px;opacity:.3}
.empty .msg{font-size:.82rem}
</style>
</head>
<body>
<div class="bg-mesh"></div>
<div class="wrap">

<!-- Header -->
<div class="hdr">
  <div class="hdr-left">
    <div class="logo">🔥</div>
    <div>
      <h1><span>SIA</span> Paper Trading</h1>
      <div style="font-size:.7rem;color:var(--text3);margin-top:2px">Ponyin Strategy · A7 Filter · Copy-Trade</div>
    </div>
  </div>
  <div class="hdr-right">
    <div class="live-badge"><span class="live-dot"></span> LIVE</div>
  </div>
</div>

<!-- Chain Bar -->
<div class="chain-bar">
  <div class="chain-pill"><span class="num" id="x-sig">0</span><span class="lbl">PP</span></div>
  <div class="chain-pill"><span class="num" id="x-dex">0</span><span class="lbl">DEX</span></div>
  <div class="chain-pill g"><span class="num" id="x-gmgn">0</span><span class="lbl">GMGN</span></div>
  <div class="chain-pill g"><span class="num" id="x-copy">0</span><span class="lbl">COPY</span></div>
  <div class="chain-pill r"><span class="num" id="x-a7">0</span><span class="lbl">SKIP</span></div>
  <div class="chain-pill b"><span class="num">$<span id="x-sol">—</span></span><span class="lbl">SOL</span></div>
  <div class="chain-pill"><span class="num" id="x-pos">0</span>/<span class="num" id="x-max">15</span><span class="lbl">POS</span></div>
  <div class="chain-pill" id="mc-pill"><span class="num" id="x-mc-age">—</span><span class="lbl">MC AGE</span></div>
  <button onclick="doRefresh()" id="refresh-btn" style="padding:6px 14px;border-radius:10px;background:rgba(255,145,0,.1);border:1px solid rgba(255,145,0,.3);color:#ff9100;font-size:.7rem;font-weight:600;cursor:pointer;font-family:inherit;transition:all .2s" onmouseover="this.style.background='rgba(255,145,0,.2)'" onmouseout="this.style.background='rgba(255,145,0,.1)'">🔄 Refresh MC</button>
</div>

<!-- Metrics -->
<div class="metrics">
  <div class="mc"><div class="accent green"></div><div class="label">Balance</div><div class="value tv3" id="v-bal">—</div></div>
  <div class="mc"><div class="accent green"></div><div class="label">Savings</div><div class="value txt-green" id="v-sav">—</div></div>
  <div class="mc"><div class="accent blue"></div><div class="label">Portfolio</div><div class="value" id="v-pf">—</div></div>
  <div class="mc"><div class="accent cyan"></div><div class="label">P&L</div><div class="value" id="v-pnl">—</div></div>
  <div class="mc"><div class="accent amber"></div><div class="label">Win Rate</div><div class="value" id="v-wr">—</div></div>
  <div class="mc"><div class="accent purple"></div><div class="label">Max DD</div><div class="value" id="v-dd">—</div></div>
</div>

<!-- Global Fees (Trojan-style) -->
<div class="sec">
  <div class="sec-hdr"><h2>Global Fees <span class="tag blue" id="gf-green">0/0 green</span></h2></div>
  <div class="metrics" style="grid-template-columns:repeat(4,1fr)">
    <div class="mc"><div class="accent blue"></div><div class="label">Our Gas Fees</div><div class="value" id="v-gf-gas" style="color:#60a5fa">—</div></div>
    <div class="mc"><div class="accent blue"></div><div class="label">Our Trading Fees</div><div class="value" id="v-gf-trading" style="color:#60a5fa">—</div></div>
    <div class="mc"><div class="accent green"></div><div class="label">Token Global Fees (SOL)</div><div class="value" id="v-gf-total" style="color:#34d399">—</div></div>
    <div class="mc"><div class="accent amber"></div><div class="label">Token Global Fees (USD)</div><div class="value" id="v-gf-usd" style="color:#fbbf24">—</div></div>
  </div>
  <div class="empty" id="gf-empty"><div class="icon">⛽</div><div class="msg">No green positions yet</div></div>
</div>

<!-- Rules -->
<div class="sec">
  <div class="sec-hdr"><h2>Strategy Rules</h2></div>
  <div class="rules-grid">
    <div class="rule-item"><div class="ri">RugCheck</div><div class="rd">mint/freeze authority, LP lock, insiders, risk flags</div></div>
    <div class="rule-item"><div class="ri">Gas Check</div><div class="rd">High gas = crowded = skip</div></div>
    <div class="rule-item"><div class="ri">Wallet Age</div><div class="rd">Funded &lt;24h = suspicious</div></div>
    <div class="rule-item"><div class="ri">Top Holder</div><div class="rd">&lt;0.2 SOL = not serious</div></div>
    <div class="rule-item"><div class="ri">Entry MC</div><div class="rd">&gt;$10K at deploy = late entry</div></div>
    <div class="rule-item"><div class="ri">3 Confirm</div><div class="rd">Dip1→skip, Bounce→10%, Dip2→full</div></div>
    <div class="rule-item"><div class="ri">Money Mgmt</div><div class="rd">15% balance, 50% target, 35% savings</div></div>
    <div class="rule-item"><div class="ri">Copy-Trade</div><div class="rd">Mirror ponyin.sol + score boost</div></div>
  </div>
</div>

<!-- Positions -->
<div class="sec">
  <div class="sec-hdr">
    <h2>Open Positions <span class="tag" id="pc">0</span></h2>
    <span class="tag blue" id="pos-summary">0 SOL deployed</span>
  </div>
  <div class="tbl-wrap">
    <table>
      <thead><tr>
        <th>Token</th><th>Score</th><th>MC</th><th>Liq</th><th>Vol24h</th>
        <th>Fees</th><th>Audit</th><th>Why</th><th>Entry</th><th>Now</th><th>P&L</th><th>SOL</th><th>Age</th>
      </tr></thead>
      <tbody id="pb"></tbody>
    </table>
  </div>
  <div class="empty" id="pb-empty"><div class="icon">📡</div><div class="msg">Waiting for signals...</div></div>
</div>

<!-- History -->
<div class="sec">
  <div class="sec-hdr"><h2>Trade History</h2></div>
  <div class="tbl-wrap">
    <table>
      <thead><tr>
        <th>Time</th><th>Action</th><th>Symbol</th><th>Score</th><th>SOL</th><th>P&L %</th><th>P&L $</th>
      </tr></thead>
      <tbody id="tb"></tbody>
    </table>
  </div>
  <div class="empty" id="tb-empty"><div class="icon">📋</div><div class="msg">No trades yet</div></div>
</div>

<!-- Copy Trade -->
<div class="sec">
  <div class="sec-hdr">
    <h2>Copy-Trade <span class="tag amber">ponyin.sol</span></h2>
    <span class="txt-dim" style="font-size:.65rem">3Ntxe...mWJ</span>
  </div>
  <div class="ct-grid">
    <div class="ct-stat"><div class="cs-label">Target Buys</div><div class="cs-val" id="ct-buys">0</div></div>
    <div class="ct-stat"><div class="cs-label">Our Copies</div><div class="cs-val txt-green" id="ct-copies">0</div></div>
    <div class="ct-stat"><div class="cs-label">Win Rate</div><div class="cs-val" id="ct-wr">—</div></div>
  </div>
  <div class="tbl-wrap">
    <table>
      <thead><tr>
        <th>Time</th><th>Action</th><th>Token</th><th>MC</th><th>SOL</th><th>Confidence</th><th>Result</th>
      </tr></thead>
      <tbody id="ctb"></tbody>
    </table>
  </div>
  <div class="empty" id="ctb-empty"><div class="icon">🔭</div><div class="msg">Watching target wallet...</div></div>
</div>

<div class="footer">SIA Paper · Ponyin Strategy · No real funds · v3</div>
</div>

<div class="toast-wrap" id="toast"></div>

<script>
const f=(n,d=2)=>n!=null?n.toFixed(d):'—';
const fs=n=>n>=1e6?(n/1e6).toFixed(1)+'M':n>=1e3?(n/1e3).toFixed(1)+'k':n.toFixed(0);
const fm=n=>n>=1e6?(n/1e6).toFixed(1)+'M':n>=1e3?(n/1e3).toFixed(1)+'k':n>=1?n.toFixed(0):n>0?'<1':'0';
const bc=a=>a==='buy'?'b-buy':a==='sell_tp'?'b-tp':a==='sell_sl'?'b-sl':a==='sell_timeout'?'b-exit':a==='sell_breakeven'?'b-breakeven':a==='sell_blacklist'?'b-blacklist':'b-sell';
const bl=a=>a==='buy'?'BUY':a==='sell_tp'?'TP':a==='sell_sl'?'SL':a==='sell_timeout'?'EXIT':a==='sell_breakeven'?'BE':a==='sell_blacklist'?'RUG':'SELL';
const vc=v=>v==='APE'?'b-ape':v==='WARN'?'b-warn':'b-score';

function toast(m,c,n){
  const e=document.createElement('div');e.className='toast'+(n?' tpn':'');
  e.textContent=m;document.getElementById('toast').appendChild(e);
  setTimeout(()=>e.remove(),5000);
}

function tl(m,s){
  return `<a class="token-link" href="https://trojan.com/terminal?token=${m}" target="_blank" title="Open on Trojan">$${s}</a>
  <a class="ext" href="https://dexscreener.com/solana/${m}" target="_blank" title="DexScreener">📊</a>
  <a class="ext" href="https://birdeye.so/token/${m}?chain=solana" target="_blank" title="Birdeye">🦅</a>`;
}

function rp(p){
  const c=p.pnl_p>=0?'pnl-pos':'pnl-neg';
  const s=p.pnl_p>=0?'+':'';
  const reasons=p.reasons||'';
  return `<tr>
    <td>${tl(p.mint,p.sym)}</td>
    <td><span class="badge ${vc(p.verdict)}" title="${reasons.replace(/"/g,'&quot;')}">${p.score}</span></td>
    <td>$${fm(p.mc)}</td><td>$${fm(p.liq)}</td><td>$${fm(p.vol24)}</td><td style="font-size:.65em" title="Gas: $${fm(p.gas_fees||0)} SOL + Trading: $${fm(p.trading_fees||0)} SOL">$${fm(p.fees)}</td>
    <td><span class="badge ${p.audit>=70?'b-ape':p.audit>=50?'b-warn':'b-sl'}" title="${p.audit_n}">${p.audit}</span></td>
    <td style="max-width:180px;font-size:0.7em;line-height:1.2;word-wrap:break-word" title="${reasons.replace(/"/g,'&quot;')}">${reasons.split(' | ').map(r=>`<div>${r}</div>`).join('')}</td>
    <td>$${p.entry>0?p.entry.toExponential(2):'0'}</td><td>$${p.now>0?p.now.toExponential(2):'0'}</td>
    <td class="${c}">${s}${f(p.pnl_p)}%</td>
    <td>${f(p.sol,4)}</td><td>${p.age}</td></tr>`;
}

function rt(t){
  const c=t.pnl_p>=0?'pnl-pos':'pnl-neg';
  const s=t.pnl_p>=0?'+':'';
  const pl=t.act!=='buy'?`<td class="${c}">${s}${f(t.pnl_p)}%</td><td class="${c}">${s}$${f(t.pnl_u)}</td>`:'<td class="txt-dim">—</td><td class="txt-dim">—</td>';
  return `<tr><td>${t.time}</td>
    <td><span class="badge ${bc(t.act)}">${bl(t.act)}</span></td>
    <td><b>$${t.sym}</b></td>
    <td><span class="badge ${vc(t.verdict)}">${t.score}</span></td>
    <td>${f(t.sol,4)}</td>${pl}</tr>`;
}

async function doRefresh(){
  const btn=document.getElementById('refresh-btn');
  btn.textContent='⏳ Refreshing...';btn.disabled=true;btn.style.opacity='.5';
  try{await fetch('/api/refresh',{method:'POST'})}catch(e){}
  setTimeout(()=>{poll();btn.textContent='🔄 Refresh MC';btn.disabled=false;btn.style.opacity='1'},2000);
}
async function poll(){
  try{
    const r=await fetch('/api/state');const d=await r.json();
    document.getElementById('v-bal').textContent=f(d.balance,4)+' SOL';
    document.getElementById('v-sav').textContent=f(d.savings,4)+' SOL';
    document.getElementById('v-pf').textContent='$'+fs(d.total_sol*d.sol_price);
    const pe=document.getElementById('v-pnl');const ps=d.pnl_usd>=0?'+':'';
    pe.textContent=ps+'$'+f(d.pnl_usd)+' ('+ps+f(d.pnl_pct)+'%)';
    pe.className='value '+(d.pnl_usd>=0?'pnl-pos':'pnl-neg');
    document.getElementById('v-wr').textContent=f(d.wr,0)+'%  ('+d.wins+'W/'+d.losses+'L)';
    document.getElementById('v-dd').textContent=f(d.dd,1)+'%';
    document.getElementById('x-sig').textContent=d.pp_sig;
    document.getElementById('x-dex').textContent=d.dex_sig;
    document.getElementById('x-gmgn').textContent=d.gmgn_sig||0;
    document.getElementById('x-copy').textContent=d.copy_sig||0;
    document.getElementById('x-a7').textContent=d.skipped_a7;
    document.getElementById('x-sol').textContent=f(d.sol_price,0);
    document.getElementById('x-pos').textContent=d.positions.length;
    document.getElementById('x-max').textContent=d.max_positions;

    // MC Age
    const mcAge = d.last_mc_update ? Math.round(Date.now()/1000 - d.last_mc_update) : -1;
    const mcEl = document.getElementById('x-mc-age');
    const mcPill = document.getElementById('mc-pill');
    if(mcAge >= 0) {
      mcEl.textContent = mcAge < 60 ? mcAge+'s' : Math.round(mcAge/60)+'m';
      mcPill.className = 'chain-pill' + (mcAge > 30 ? ' r' : ' g');
    } else {
      mcEl.textContent = '—';
      mcPill.className = 'chain-pill';
    }

    // Global Fees (Trojan-style)
    if(d.global_fees){
      const gf=d.global_fees;
      document.getElementById('v-gf-gas').textContent=f(gf.gas_fees,4)+' SOL';
      document.getElementById('v-gf-trading').textContent=f(gf.trading_fees,4)+' SOL';
      document.getElementById('v-gf-total').textContent=f(gf.total,4)+' SOL';
      document.getElementById('v-gf-usd').textContent='$'+f(gf.total_usd,2);
      document.getElementById('gf-green').textContent=gf.green_count+'/'+gf.total_count+' green';
      document.getElementById('gf-empty').style.display=gf.green_count>0?'none':'block';
    }

    document.getElementById('pc').textContent=d.positions.length;
    const ps2=d.positions.reduce((a,p)=>a+p.sol,0);
    document.getElementById('pos-summary').textContent=f(ps2,2)+' SOL deployed';

    const pb=document.getElementById('pb');
    const pbE=document.getElementById('pb-empty');
    if(d.positions.length){pb.innerHTML=d.positions.sort((a,b)=>b.score-a.score).map(rp).join('');pbE.style.display='none'}
    else{pb.innerHTML='';pbE.style.display='block'}

    const tb=document.getElementById('tb');
    const tbE=document.getElementById('tb-empty');
    if(d.trades.length){tb.innerHTML=d.trades.slice().reverse().map(rt).join('');tbE.style.display='none'}
    else{tb.innerHTML='';tbE.style.display='block'}

    if(d.ct_stats){
      document.getElementById('ct-buys').textContent=d.ct_stats.total_buys||0;
      document.getElementById('ct-copies').textContent=d.copy_sig||0;
      // Win rate: use actual W/L from engine (not buy-sell/buy which is wrong)
      const ct_wr=d.ct_stats.total_buys>0?(d.wins/(d.wins+d.losses)*100):0;
      document.getElementById('ct-wr').textContent=ct_wr>0?f(ct_wr,0)+'%':'—';
    }
  }catch(e){console.error("Poll error:",e)}
}

const es=new EventSource('/api/events');
es.onmessage=e=>{
  const d=JSON.parse(e.data);
  if(d.type==='buy')toast(`BUY $${d.symbol} [${d.score}|${d.verdict}] ${d.sol} SOL`);
  if(d.type==='sell_tp')toast(`TP $${d.symbol} +${f(d.pnl_pct)}% (+$${f(d.pnl_usd)})`);
  if(d.type==='sell_sl')toast(`SL $${d.symbol} ${f(d.pnl_pct)}% ($${f(d.pnl_usd)})`,1);
  poll();
};
setInterval(poll,3000);poll();
</script>
</body>
</html>"""

# ═══════════════════════════════════════════
# WEB SERVER
# ═══════════════════════════════════════════

engine: PonyinEngine = None

async def index(r): return web.Response(text=HTML, content_type='text/html')
async def api_reset(r):
    """Reset paper trading balance and positions."""
    global engine
    engine.balance = 0.1
    engine.start_balance = 0.1
    engine.savings = 0.0
    engine.positions.clear()
    engine.seen_mints.clear()
    engine.trades.clear()
    engine.wins = 0
    engine.losses = 0
    engine.total_trades = 0
    engine.peak_balance = 0.1
    engine.max_dd = 0.0
    engine._a7_counted.clear()
    engine._watchlist.clear()
    if hasattr(engine, '_dex_tried'): engine._dex_tried.clear()
    engine.skipped_a7 = 0
    engine.skipped_bundle = 0
    engine.pp_signals = 0
    engine.dex_signals = 0
    engine.copy_signals = 0
    engine.gmgn_signals = 0
    print(f'[RESET] Balance reset to 0.1 SOL', flush=True)
    return web.json_response({"ok": True, "balance": 0.1})

async def api_refresh(r):
    """Force refresh MC batch data."""
    global engine
    engine._mc_ts = 0  # Reset timer to trigger immediate batch fetch
    engine._last_mc_update = time.time()
    # Force fetch if we have positions
    if engine.positions:
        try:
            all_mints = list(engine.positions.keys())
            # Fetch DexScreener data for each position
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                for mint in all_mints:
                    try:
                        async with session.get(f"{DEX_API}/{mint}") as resp:
                            if resp.status == 200:
                                data = await resp.json()
                                if isinstance(data, list) and data:
                                    if not hasattr(engine, '_batch_cache'):
                                        engine._batch_cache = {}
                                    engine._batch_cache[mint] = data[0]
                    except: pass
            print(f'[REFRESH] Manual MC fetch: {len(engine._batch_cache)} tokens', flush=True)
        except Exception as e:
            print(f'[REFRESH] Error: {e}', flush=True)
    return web.json_response({"ok": True, "mc_age": 0})

async def api_state(r):
    st = engine.state()
    if hasattr(engine, '_copy_monitor') and engine._copy_monitor:
        try:
            st['ct_stats'] = engine._copy_monitor.get_stats()
        except: st['ct_stats'] = {}
    else:
        st['ct_stats'] = {}
    return web.json_response(st)
async def api_events(r):
    resp = web.StreamResponse()
    resp.content_type = 'text/event-stream'
    resp.headers['Cache-Control'] = 'no-cache'
    resp.headers['X-Accel-Buffering'] = 'no'
    await resp.prepare(r)
    engine._sse.append(resp)
    try:
        while True: await asyncio.sleep(15); await resp.write(b": ka\n\n")
    except: pass
    finally:
        if resp in engine._sse: engine._sse.remove(resp)
    return resp

async def start(app): app['t'] = asyncio.create_task(engine.run())
async def stop(app):
    engine._running = False
    app['t'].cancel()
    try: await app['t']
    except (asyncio.CancelledError, Exception): pass

async def health(r): return web.Response(text="ok", status=200)

def main():
    global engine
    engine = PonyinEngine(balance=0.1)  # Start small: 0.1 SOL
    app = web.Application()
    app.router.add_get('/', index)
    # /login handled by auth_middleware — no route needed
    app.router.add_get('/health', health)
    app.router.add_get('/api/state', api_state)
    app.router.add_get('/api/events', api_events)
    app.router.add_post('/api/reset', api_reset)
    app.router.add_post('/api/refresh', api_refresh)
    app.on_startup.append(start)
    app.on_cleanup.append(stop)
    print("🔥 SIA Paper v3 — Ponyin Strategy — http://0.0.0.0:8082")
    print(f"🔐 Auth: {AUTH_USER} / ***hidden***")
    web.run_app(app, host='0.0.0.0', port=8082)

if __name__ == "__main__": main()
