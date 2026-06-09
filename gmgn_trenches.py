#!/usr/bin/env python3
"""
GMGN Trenches — async scraper for paper trading bot integration.
Includes scoring: social presence, volume/MC ratio, holders, age.
"""
import asyncio
import json
import time
import re
from typing import List, Dict, Optional, Tuple
from dataclasses import dataclass

@dataclass
class GmgnToken:
    """Token data from GMGN Trenches."""
    address: str
    name: str
    symbol: str
    mc_usd: float
    volume_usd: float
    age_str: str
    social_handle: str
    holders: int
    pump_url: str
    timestamp: float = 0.0
    score: float = 0.0
    score_breakdown: str = ""

    def __post_init__(self):
        if self.timestamp == 0.0:
            self.timestamp = time.time()

    def to_dict(self) -> dict:
        return {
            'address': self.address,
            'name': self.name,
            'symbol': self.symbol,
            'mc_usd': self.mc_usd,
            'volume_usd': self.volume_usd,
            'age_str': self.age_str,
            'social_handle': self.social_handle,
            'holders': self.holders,
            'pump_url': self.pump_url,
            'timestamp': self.timestamp,
            'score': self.score,
            'score_breakdown': self.score_breakdown,
        }


def parse_mc(mc_str: str) -> float:
    """Parse market cap string like '$216.2K' to float."""
    if not mc_str:
        return 0.0
    mc_str = mc_str.replace('$', '').replace(',', '').strip()
    multipliers = {'K': 1000, 'M': 1000000, 'B': 1000000000}
    for suffix, mult in multipliers.items():
        if mc_str.endswith(suffix):
            try:
                return float(mc_str[:-1]) * mult
            except ValueError:
                return 0.0
    try:
        return float(mc_str)
    except ValueError:
        return 0.0


def parse_age_seconds(age_str: str) -> int:
    """Parse age string like '18h', '3m', '7s' to seconds."""
    if not age_str:
        return 999999
    match = re.match(r'(\d+)([smh])', age_str)
    if not match:
        return 999999
    val = int(match.group(1))
    unit = match.group(2)
    if unit == 's': return val
    if unit == 'm': return val * 60
    if unit == 'h': return val * 3600
    return val


def score_gmgn_token(token: 'GmgnToken') -> Tuple[float, str]:
    """
    Score a GMGN token 0-100. Must have minimum quality to pass.
    
    Scoring criteria:
    1. Volume/MC ratio — higher = more trading activity (0-25)
    2. Social presence — has Twitter/social = real team (0-15)
    3. Holders — more holders = more distributed (0-15)
    4. MC sweet spot — $10K-$100K ideal (0-15)
    5. Age — sweet spot 10min-24h (0-15)
    6. Volume absolute — minimum $500 to be real (0-15)
    """
    score = 0
    reasons = []
    
    # 1. Volume/MC ratio (0-25)
    if token.mc_usd > 0 and token.volume_usd > 0:
        vol_mc_ratio = token.volume_usd / token.mc_usd
        if vol_mc_ratio >= 2.0:
            score += 25
            reasons.append(f"vol/mc={vol_mc_ratio:.1f}✓✓")
        elif vol_mc_ratio >= 1.0:
            score += 20
            reasons.append(f"vol/mc={vol_mc_ratio:.1f}✓")
        elif vol_mc_ratio >= 0.5:
            score += 10
            reasons.append(f"vol/mc={vol_mc_ratio:.1f}")
        else:
            reasons.append(f"vol/mc={vol_mc_ratio:.1f}✗")
    else:
        reasons.append("no_vol_data")
    
    # 2. Social presence (0-15)
    if token.social_handle and token.social_handle.startswith('@'):
        score += 15
        reasons.append(f"social={token.social_handle}✓")
    elif token.social_handle:
        score += 5
        reasons.append("social=partial")
    else:
        reasons.append("no_social✗")
    
    # 3. Holders (0-15)
    if token.holders >= 100:
        score += 15
        reasons.append(f"holders={token.holders}✓✓")
    elif token.holders >= 30:
        score += 10
        reasons.append(f"holders={token.holders}✓")
    elif token.holders >= 10:
        score += 5
        reasons.append(f"holders={token.holders}")
    else:
        reasons.append(f"holders={token.holders}✗")
    
    # 4. MC sweet spot (0-15)
    if 10000 <= token.mc_usd <= 100000:
        score += 15
        reasons.append(f"mc=${token.mc_usd:,.0f}✓✓")
    elif 5000 <= token.mc_usd <= 200000:
        score += 10
        reasons.append(f"mc=${token.mc_usd:,.0f}✓")
    elif token.mc_usd > 200000:
        score += 3
        reasons.append(f"mc=${token.mc_usd:,.0f}(late)")
    else:
        reasons.append(f"mc=${token.mc_usd:,.0f}✗")
    
    # 5. Age (0-15) — sweet spot 10min-24h
    age_sec = parse_age_seconds(token.age_str)
    if 600 <= age_sec <= 86400:  # 10min - 24h
        score += 15
        reasons.append(f"age={token.age_str}✓✓")
    elif 60 <= age_sec < 600:  # 1min - 10min
        score += 10
        reasons.append(f"age={token.age_str}✓")
    elif 86400 < age_sec <= 259200:  # 24h-72h
        score += 5
        reasons.append(f"age={token.age_str}(old)")
    else:
        reasons.append(f"age={token.age_str}✗")
    
    # 6. Absolute volume (0-15)
    if token.volume_usd >= 10000:
        score += 15
        reasons.append(f"vol=${token.volume_usd:,.0f}✓✓")
    elif token.volume_usd >= 1000:
        score += 10
        reasons.append(f"vol=${token.volume_usd:,.0f}✓")
    elif token.volume_usd >= 500:
        score += 5
        reasons.append(f"vol=${token.volume_usd:,.0f}")
    else:
        reasons.append(f"vol=${token.volume_usd:,.0f}✗")
    
    breakdown = " | ".join(reasons)
    return score, breakdown


EXTRACT_JS = r"""() => {
    const results = [];
    const links = document.querySelectorAll('a[href*="pump.fun/coin/"]');
    
    for (const link of links) {
        const href = link.getAttribute('href') || '';
        const addrMatch = href.match(/pump\.fun\/coin\/([1-9A-HJ-NP-Za-km-z]{32,44})/);
        if (!addrMatch) continue;
        
        const address = addrMatch[1];
        
        let container = link;
        
        for (let i = 0; i < 10; i++) {
            container = container.parentElement;
            if (!container) break;
            
            const text = container.innerText || '';
            const lines = text.split('\n').map(s => s.trim()).filter(s => s.length > 0);
            
            const mcIndex = lines.findIndex(l => l === 'MC');
            if (mcIndex >= 0 && mcIndex + 1 < lines.length) {
                const mc = lines[mcIndex + 1];
                
                let name = '';
                let volume = '';
                let age = '';
                let social = '';
                let holders = 0;
                
                for (let j = 0; j < lines.length; j++) {
                    const line = lines[j];
                    
                    if (line === 'V' && j + 1 < lines.length) {
                        volume = lines[j + 1];
                    }
                    
                    if (line.match(/^\d+[smh]$/)) {
                        age = line;
                    }
                    
                    if (line.startsWith('@')) {
                        social = line;
                    }
                    
                    if (line.match(/^\d+$/) && parseInt(line) > 0 && parseInt(line) < 1000000) {
                        holders = parseInt(line);
                    }
                    
                    if (!name && line.length > 1 && line.length < 20 && 
                        !line.startsWith('$') && !line.startsWith('0.') &&
                        line !== 'MC' && line !== 'V' && line !== 'F' && line !== 'N' &&
                        line !== 'CA' && line !== 'DS' && line !== 'TX' &&
                        !line.match(/^\d/) && !line.startsWith('+') &&
                        !line.startsWith('LIVE')) {
                        name = line;
                    }
                }
                
                results.push({
                    address: address,
                    name: name,
                    mc: mc,
                    volume: volume,
                    age: age,
                    social: social,
                    holders: holders,
                    pump_url: href
                });
                break;
            }
        }
    }
    
    const seen = new Set();
    return results.filter(t => {
        if (seen.has(t.address)) return false;
        seen.add(t.address);
        return true;
    });
}"""


class GmgnScraper:
    """Scrapes GMGN Trenches for new Solana tokens using CloakBrowser."""

    def __init__(self, min_score: float = 50.0):
        self.seen_tokens: Dict[str, float] = {}
        self._browser = None
        self._page = None
        self._last_scrape = 0.0
        self._scrape_interval = 30.0
        self._active = False
        self.min_score = min_score  # Minimum GMGN score to pass

    async def start(self):
        """Initialize — just check CloakBrowser import, don't launch yet."""
        try:
            from cloakbrowser import launch
            self._active = True
            print('[GMGN] CloakBrowser ready (lazy launch)', flush=True)
        except ImportError:
            print('[GMGN] CloakBrowser not installed', flush=True)
            self._active = False

    def _launch_browser(self):
        """Launch a fresh browser instance only if not already alive."""
        from cloakbrowser import launch
        if self._browser:
            try:
                # Check if browser is still alive
                self._browser.contexts
                return  # reuse existing
            except:
                try: self._browser.close()
                except: pass
                self._browser = None
        self._browser = launch(headless=True, humanize=True)
        self._page = self._browser.new_page()

    def _close_browser(self):
        """Close browser instance."""
        if self._browser:
            try:
                self._browser.close()
            except:
                pass
            self._browser = None
            self._page = None

    async def scrape_once(self) -> List[GmgnToken]:
        """Scrape GMGN Trenches once, score tokens, return only qualifying ones."""
        if not self._active:
            return []

        now = time.time()
        if now - self._last_scrape < self._scrape_interval:
            return []

        self._last_scrape = now

        for attempt in range(2):
            try:
                loop = asyncio.get_event_loop()
                tokens = await loop.run_in_executor(None, self._scrape_sync)
                return tokens
            except Exception as e:
                print(f'[GMGN] Scrape error (attempt {attempt+1}): {e}', flush=True)
                self._close_browser()
                if attempt < 1:
                    time.sleep(3)
        return []

    def _scrape_sync(self) -> List[GmgnToken]:
        """Synchronous scrape + score using CloakBrowser."""
        try:
            self._launch_browser()
            page = self._page

            print('[GMGN] Loading Trenches...', flush=True)
            page.goto('https://gmgn.ai/trenches/sol', wait_until='domcontentloaded', timeout=60000)
            time.sleep(20)

            try:
                page.keyboard.press('Escape')
                time.sleep(2)
            except:
                pass

            time.sleep(5)

            raw_tokens = page.evaluate(EXTRACT_JS)
            if not raw_tokens:
                raw_tokens = []
            print(f'[GMGN] Found {len(raw_tokens)} raw tokens', flush=True)

            new_tokens = []
            for t in raw_tokens:
                address = t.get('address', '')
                if not address or address in self.seen_tokens:
                    continue

                self.seen_tokens[address] = time.time()
                token = GmgnToken(
                    address=address,
                    name=t.get('name', 'Unknown'),
                    symbol=t.get('name', '???').split()[0] if t.get('name') else '???',
                    mc_usd=parse_mc(t.get('mc', '')),
                    volume_usd=parse_mc(t.get('volume', '')),
                    age_str=t.get('age', ''),
                    social_handle=t.get('social', ''),
                    holders=t.get('holders', 0),
                    pump_url=t.get('pump_url', ''),
                )

                # Score the token
                score, breakdown = score_gmgn_token(token)
                token.score = score
                token.score_breakdown = breakdown

                if score >= self.min_score:
                    new_tokens.append(token)
                    print(f'[GMGN] ✅ {token.symbol} score={score} | {breakdown}', flush=True)
                else:
                    print(f'[GMGN] ❌ {token.symbol} score={score} | {breakdown}', flush=True)

            print(f'[GMGN] Qualified: {len(new_tokens)}/{len(raw_tokens)}', flush=True)
            return new_tokens

        except Exception as e:
            print(f'[GMGN] Sync scrape error: {e}', flush=True)
            return []
        finally:
            self._close_browser()

    def cleanup_old(self, max_age_sec: float = 3600):
        """Remove tokens older than max_age_sec from seen set."""
        now = time.time()
        old = [addr for addr, ts in self.seen_tokens.items() if now - ts > max_age_sec]
        for addr in old:
            del self.seen_tokens[addr]
        # Hard cap: if still too large, keep only last 1000
        if len(self.seen_tokens) > 1000:
            sorted_items = sorted(self.seen_tokens.items(), key=lambda x: x[1], reverse=True)
            self.seen_tokens = dict(sorted_items[:1000])


# Singleton instance — min_score=50 means only tokens with decent social/vol/holders pass
gmgn_scraper = GmgnScraper(min_score=50.0)
