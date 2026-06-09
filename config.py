"""SIA Clone — Config"""
import os
from dotenv import load_dotenv

load_dotenv()

# RPC
SOLANA_RPC = os.getenv("SOLANA_RPC", "https://api.mainnet-beta.solana.com")
SOLANA_WS = os.getenv("SOLANA_WS", "wss://api.mainnet-beta.solana.com")

# Telegram
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "")

# Thresholds
APE_THRESHOLD = int(os.getenv("APE_THRESHOLD", "70"))
WARN_THRESHOLD = int(os.getenv("WARN_THRESHOLD", "40"))

# Scanner
SCAN_INTERVAL = int(os.getenv("SCAN_INTERVAL", "5"))
MAX_CONCURRENT_ANALYSIS = int(os.getenv("MAX_CONCURRENT_ANALYSIS", "10"))

# API endpoints
DEXSCREENER_API = "https://api.dexscreener.com/latest/dex"
DEXSCREENER_PAIRS = "https://api.dexscreener.com/latest/dex/pairs/solana"
PUMP_PORTAL_WS = "wss://pumpportal.fun/api/data"
GOPLUS_API = "https://api.gopluslabs.io/api/v1"

# Solana program IDs
PUMP_FUN_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"

# Web UI
WEB_HOST = "0.0.0.0"
WEB_PORT = 8080
