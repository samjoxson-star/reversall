#!/usr/bin/env python3
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).parent / "hl_scanner"

FOLDERS = [
    "data", "data/parquet", "data/cache", "logs",
    "src", "src/collector", "src/database", "src/analyzer", "src/models",
]

FILES = {
    "requirements.txt": "polars>=0.20.0\nnumpy>=1.26.0\naiohttp>=3.9.0\npyyaml>=6.0.1\npython-dotenv>=1.0.0\nloguru>=0.7.0\nrich>=13.0.0\ntqdm>=4.66.0\naiolimiter>=1.1.0\n",
    ".gitignore": "*.pyc\n__pycache__/\n*.db\n*.parquet\nlogs/\n.env\ndata/\n",
    "config.yaml": "scanner:\n  min_trades: 500\n  score_threshold: 70\n  max_wallets_to_scan: 500\ndatabase:\n  path: data/database.db\n  parquet_path: data/parquet\nlogging:\n  level: INFO\n  file: logs/scanner.log\nhyperliquid:\n  base_url: https://api.hyperliquid.xyz\n",
    ".env": "HYPERLIQUID_API_KEY=\n",
    "src/__init__.py": "",
    "src/collector/__init__.py": "",
    "src/database/__init__.py": "",
    "src/analyzer/__init__.py": "",
    "src/models/__init__.py": "",
    
    "src/config.py": "import yaml\nfrom pathlib import Path\nfrom typing import Any\n\nclass Config:\n    _instance = None\n    def __new__(cls):\n        if cls._instance is None:\n            cls._instance = super().__new__(cls)\n            cls._instance._load_config()\n        return cls._instance\n    def _load_config(self):\n        config_path = Path(__file__).parent.parent / \"config.yaml\"\n        with open(config_path, \"r\", encoding=\"utf-8\") as f:\n            self._config = yaml.safe_load(f)\n    def get(self, key: str, default: Any = None) -> Any:\n        keys = key.split(\".\")\n        value = self._config\n        for k in keys:\n            if isinstance(value, dict) and k in value:\n                value = value[k]\n            else:\n                return default\n        return value\nconfig = Config()\n",

    "src/logger.py": "import sys\nfrom pathlib import Path\nfrom loguru import logger\nfrom src.config import config\n\ndef setup_logger():\n    log_file = Path(__file__).parent.parent / config.get(\"logging.file\", \"logs/scanner.log\")\n    log_file.parent.mkdir(parents=True, exist_ok=True)\n    log_level = config.get(\"logging.level\", \"INFO\")\n    logger.remove()\n    logger.add(sys.stdout, format=\"<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan> - <level>{message}</level>\", level=log_level, colorize=True)\n    logger.add(log_file, format=\"{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name} - {message}\", level=log_level, rotation=\"10 MB\")\n    return logger\nlog = setup_logger()\n",

    "src/collector/api.py": "import aiohttp\nimport asyncio\nfrom typing import List, Dict, Optional\nfrom aiolimiter import AsyncLimiter\nfrom src.logger import log\nfrom src.config import config\n\nclass HyperliquidAPI:\n    def __init__(self, rate_limit: float = 5):\n        self.base_url = config.get(\"hyperliquid.base_url\")\n        self.session: Optional[aiohttp.ClientSession] = None\n        self.limiter = AsyncLimiter(rate_limit, 1)\n    async def __aenter__(self):\n        self.session = aiohttp.ClientSession()\n        return self\n    async def __aexit__(self, exc_type, exc_val, exc_tb):\n        if self.session: await self.session.close()\n    async def get_user_fills(self, address: str, limit: int = 2000) -> List[Dict]:\n        async with self.limiter:\n            url = f\"{self.base_url}/info\"\n            try:\n                payload = {\"type\": \"userFills\", \"user\": address, \"limit\": limit}\n                async with self.session.post(url, json=payload, timeout=30) as response:\n                    if response.status == 200:\n                        data = await response.json()\n                        if isinstance(data, list): return self._process_fills(data)\n            except Exception as e: log.error(f\"API Error: {e}\")\n        return []\n    async def get_recent_trades(self, limit: int = 500) -> List[Dict]:\n        async with self.limiter:\n            url = f\"{self.base_url}/info\"\n            try:\n                payload = {\"type\": \"recentTrades\", \"limit\": limit}\n                async with self.session.post(url, json=payload, timeout=30) as response:\n                    if response.status == 200:\n                        data = await response.json()\n                        if isinstance(data, list): return data\n            except Exception as e: log.error(f\"Error: {e}\")\n        return []\n    def _process_fills(self, fills: List[Dict]) -> List[Dict]:\n        processed = []\n        for f in fills:\n            if not isinstance(f, dict): continue\n            try:\n                pnl_raw = f.get('closedPnl')\n                pnl = float(pnl_raw) if pnl_raw else 0.0\n                size = float(f.get('sz', 0))\n                price = float(f.get('px', 0))\n                if size <= 0 or price <= 0: continue\n                side = f.get('side', '')\n                direction = f.get('dir', '')\n                is_liq = f.get('liq', False) or 'Liquidation' in direction\n                processed.append({'hash': f.get('hash', ''), 'time': int(f.get('time', 0)), 'coin': f.get('coin', 'UNKNOWN'), 'side': 'LONG' if side == 'A' else 'SHORT', 'size': size, 'price': price, 'pnl': pnl, 'fee': float(f.get('fee', 0)), 'is_liquidation': is_liq, 'is_closing': bool(pnl_raw)})\n            except: continue\n        return processed\n    async def get_active_wallets(self, limit: int = 100) -> List[str]:\n        trades = await self.get_recent_trades(limit=500)\n        wallets = set(t.get('user', '') for t in trades if t.get('user'))\n        log.info(f\"Found {len(wallets)} active wallets\")\n        return list(wallets)[:limit]\n",

    "src/database/manager.py": "import sqlite3\nimport polars as pl\nfrom pathlib import Path\nfrom typing import List, Dict\nfrom src.logger import log\nfrom src.config import config\n\nclass DatabaseManager:\n    def __init__(self):\n        db_path = Path(config.get(\"database.path\", \"data/database.db\"))\n        db_path.parent.mkdir(parents=True, exist_ok=True)\n        self.db_path = str(db_path)\n        self.parquet_path = Path(config.get(\"database.parquet_path\", \"data/parquet\"))\n        self.parquet_path.mkdir(parents=True, exist_ok=True)\n        self._init_db()\n    def _init_db(self):\n        with sqlite3.connect(self.db_path) as conn:\n            conn.execute(\"PRAGMA journal_mode=WAL\")\n            cursor = conn.cursor()\n            cursor.execute('CREATE TABLE IF NOT EXISTS wallets (address TEXT PRIMARY KEY, total_trades INTEGER, loser_score REAL, pnl_total REAL, winrate REAL, updated_at INTEGER)')\n            conn.commit()\n            log.info(\"Database initialized\")\n    def save_wallet(self, address: str, trades: int, score: float, pnl: float, winrate: float):\n        with sqlite3.connect(self.db_path) as conn:\n            cursor = conn.cursor()\n            cursor.execute('INSERT OR REPLACE INTO wallets (address, total_trades, loser_score, pnl_total, winrate, updated_at) VALUES (?, ?, ?, ?, ?, strftime(\"%s\",\"now\"))', (address, trades, score, pnl, winrate))\n            conn.commit()\n    def save_fills_parquet(self, fills: List[Dict], wallet: str):\n        if not fills: return\n        filepath = self.parquet_path / f\"fills_{wallet.lower()}.parquet\"\n        try:\n            df = pl.DataFrame(fills)\n            df.write_parquet(filepath)\n        except Exception as e: log.error(f\"Save error: {e}\")\n    def load_fills_parquet(self, wallet: str) -> List[Dict]:\n        filepath = self.parquet_path / f\"fills_{wallet.lower()}.parquet\"\n        if filepath.exists():\n            try: return pl.read_parquet(filepath).to_dicts()\n            except: pass\n        return []\ndb = DatabaseManager()\n",

    "src/analyzer/metrics.py": "import polars as pl\nfrom typing import List, Dict\ndef calculate_metrics(fills: List[Dict]) -> Dict:\n    if not fills or len(fills) < 100: return {}\n    df = pl.DataFrame(fills)\n    closing = df.filter(pl.col('is_closing') == True)\n    if len(closing) < 100: return {}\n    total_pnl = float(closing['pnl'].sum())\n    wins = closing.filter(pl.col('pnl') > 0)\n    losses = closing.filter(pl.col('pnl') < 0)\n    winrate = len(wins) / len(closing) if len(closing) > 0 else 0\n    avg_win = float(wins['pnl'].mean()) if len(wins) > 0 else 0\n    avg_loss = float(losses['pnl'].mean()) if len(losses) > 0 else 0\n    expectancy = (winrate * avg_win) - ((1 - winrate) * abs(avg_loss)) if avg_loss else 0\n    liq_rate = int(closing['is_liquidation'].sum()) / len(closing) if len(closing) > 0 else 0\n    total_fees = float(df['fee'].sum())\n    funding_ratio = abs(total_fees) / abs(total_pnl) if total_pnl != 0 else 0\n    score = 0\n    if expectancy < -0.05: score += 25\n    if winrate < 0.45: score += 20\n    if liq_rate > 0.02: score += 15\n    if funding_ratio > 0.2: score += 10\n    if total_pnl < -100: score += 15\n    return {'total_trades': len(closing), 'total_pnl': total_pnl, 'winrate': winrate, 'loser_score': min(100, score)}\n",

    "src/analyzer/scanner.py": "import asyncio\nfrom typing import List, Dict\nfrom src.logger import log\nfrom src.config import config\nfrom src.collector.api import HyperliquidAPI\nfrom src.database.manager import db\nfrom src.analyzer.metrics import calculate_metrics\n\nclass Scanner:\n    def __init__(self):\n        self.max_wallets = config.get(\"scanner.max_wallets_to_scan\", 500)\n        self.min_trades = config.get(\"scanner.min_trades\", 500)\n        self.score_threshold = config.get(\"scanner.score_threshold\", 70)\n    async def run(self):\n        log.info(\"Starting Hyperliquid Loser Scanner\")\n        async with HyperliquidAPI(rate_limit=5) as api:\n            log.info(\"Searching for active wallets...\")\n            wallets = await api.get_active_wallets(limit=self.max_wallets)\n            log.info(f\"Found {len(wallets)} wallets\")\n            if not wallets: return []\n            results = []\n            for i, wallet in enumerate(wallets, 1):\n                log.info(f\"[{i}/{len(wallets)}] Scanning {wallet[:10]}...\")\n                fills = db.load_fills_parquet(wallet)\n                if not fills:\n                    fills = await api.get_user_fills(wallet, limit=2000)\n                    if fills: db.save_fills_parquet(fills, wallet)\n                if len(fills) < self.min_trades: continue\n                metrics = calculate_metrics(fills)\n                if not metrics or metrics.get('loser_score', 0) < self.score_threshold: continue\n                db.save_wallet(address=wallet, trades=metrics['total_trades'], score=metrics['loser_score'], pnl=metrics['total_pnl'], winrate=metrics['winrate'])\n                results.append({'address': wallet, 'score': metrics['loser_score'], 'pnl': metrics['total_pnl']})\n                log.info(f\"LOSER FOUND: {wallet[:10]}... | Score: {metrics['loser_score']} | PnL: ${metrics['total_pnl']:.2f}\")\n            log.info(\"=\" * 60)\n            log.info(f\"TOTAL FOUND: {len(results)} candidates\")\n            if results:\n                log.info(\"TOP-5 LOSERS:\")\n                for i, r in enumerate(sorted(results, key=lambda x: x['score'], reverse=True)[:5], 1):\n                    log.info(f\"  {i}. {r['address'][:12]}... | Score: {r['score']}\")\n            return results\n\nasync def main():\n    scanner = Scanner()\n    await scanner.run()\n\nif __name__ == \"__main__\":\n    asyncio.run(main())\n",

    "main.py": "import asyncio\nfrom src.logger import log\nif __name__ == \"__main__\":\n    log.info(\"=\" * 60)\n    log.info(\"HYPERLIQUID LOSER SCANNER v1.0\")\n    log.info(\"=\" * 60)\n    from src.analyzer.scanner import main as scanner_main\n    asyncio.run(scanner_main())\n",
}

def create_project():
    print("=" * 60)
    print("HYPERLIQUID LOSER SCANNER - INSTALLATION")
    print("=" * 60)
    print("\nCreating folders...")
    for folder in FOLDERS:
        folder_path = PROJECT_ROOT / folder
        folder_path.mkdir(parents=True, exist_ok=True)
        print(f"  [OK] {folder}")
    print("\nCreating files...")
    for filepath, content in FILES.items():
        file_path = PROJECT_ROOT / filepath
        file_path.parent.mkdir(parents=True, exist_ok=True)
        with open(file_path, "w", encoding="utf-8") as f:
            f.write(content)
        print(f"  [OK] {filepath}")
    print("\n" + "=" * 60)
    print("DONE!")
    print("=" * 60)
    print(f"\nProject path: {PROJECT_ROOT}")
    print("\nNEXT STEPS:")
    print(f"  1. cd {PROJECT_ROOT}")
    print("  2. pip install -r requirements.txt")
    print("  3. python main.py")
    print("=" * 60)

if __name__ == "__main__":
    create_project()