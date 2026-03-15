import sqlite3
import polars as pl
from pathlib import Path
from typing import List, Dict
from src.logger import log
from src.config import config

class DatabaseManager:
    def __init__(self):
        db_path = Path(config.get("database.path", "data/database.db"))
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.db_path = str(db_path)
        self.parquet_path = Path(config.get("database.parquet_path", "data/parquet"))
        self.parquet_path.mkdir(parents=True, exist_ok=True)
        self._init_db()
    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            cursor = conn.cursor()
            cursor.execute('CREATE TABLE IF NOT EXISTS wallets (address TEXT PRIMARY KEY, total_trades INTEGER, loser_score REAL, pnl_total REAL, winrate REAL, updated_at INTEGER)')
            conn.commit()
            log.info("Database initialized")
    def save_wallet(self, address: str, trades: int, score: float, pnl: float, winrate: float):
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.cursor()
            cursor.execute('INSERT OR REPLACE INTO wallets (address, total_trades, loser_score, pnl_total, winrate, updated_at) VALUES (?, ?, ?, ?, ?, strftime("%s","now"))', (address, trades, score, pnl, winrate))
            conn.commit()
    def save_fills_parquet(self, fills: List[Dict], wallet: str):
        if not fills: return
        filepath = self.parquet_path / f"fills_{wallet.lower()}.parquet"
        try:
            df = pl.DataFrame(fills)
            df.write_parquet(filepath)
        except Exception as e: log.error(f"Save error: {e}")
    def load_fills_parquet(self, wallet: str) -> List[Dict]:
        filepath = self.parquet_path / f"fills_{wallet.lower()}.parquet"
        if filepath.exists():
            try: return pl.read_parquet(filepath).to_dicts()
            except: pass
        return []
db = DatabaseManager()
