from typing import List, Dict
from src.logger import log
from src.config import config
from src.collector.api import HyperliquidWS
from src.database.manager import db
from src.analyzer.metrics import calculate_metrics
import time

class BlockchainScanner:
    """
    Массовый сканер блокчейна Hyperliquid для поиска систематических лузеров.
    """
    
    def __init__(self):
        self.target_wallets = config.get("scanner.max_wallets_to_scan", 500)
        self.min_trades = config.get("scanner.min_trades", 500)
        self.score_threshold = config.get("scanner.score_threshold", 70)
        self.ws: HyperliquidWS = None
        
        # Статистика сканирования
        self.stats = {
            'total_scanned': 0,
            'empty_wallets': 0,
            'insufficient_trades': 0,
            'low_score': 0,
            'losers_found': 0,
            'errors': 0
        }
    
    def run(self) -> List[Dict]:
        """Запуск полного цикла сканирования"""
        log.info("=" * 80)
        log.info("HYPERLIQUID BLOCKCHAIN LOSER SCANNER v3.0 (Production)")
        log.info("=" * 80)
        log.info(f"Target wallets: {self.target_wallets}")
        log.info(f"Minimum trades: {self.min_trades}")
        log.info(f"Score threshold: {self.score_threshold}")
        log.info(f"Started at: {time.strftime('%Y-%m-%d %H:%M:%S')}")
        log.info("=" * 80)
        
        # Инициализация WebSocket
        self.ws = HyperliquidWS()
        
        # ШАГ 1: Сбор активных адресов
        log.info("")
        log.info("📡 STEP 1: Collecting active addresses from blockchain...")
        log.info("-" * 80)
        all_wallets = self.ws.get_active_wallets(limit=self.target_wallets, timeout=30)
        
        if not all_wallets:
            log.error("❌ No addresses found. Cannot continue.")
            return []
        
        log.info(f"✅ Total addresses to process: {len(all_wallets)}")
        
        # ШАГ 2: Предварительная фильтрация пустых кошельков
        log.info("")
        log.info("🔍 STEP 2: Pre-filtering empty wallets (quick check)...")
        log.info("-" * 80)
        valid_wallets = []
        
        for i, wallet in enumerate(all_wallets, 1):
            log.debug(f"[{i}/{len(all_wallets)}] Checking {wallet[:10]}...")
            has_data, count = self.ws.check_wallet_has_data(wallet)
            
            if has_data:
                valid_wallets.append(wallet)
            else:
                self.stats['empty_wallets'] += 1
                log.debug(f"  ⏭️ Skipped (empty): {wallet[:10]}")
        
        log.info(f"✅ Wallets with data: {len(valid_wallets)}")
        log.info(f"⏭️ Empty wallets skipped: {self.stats['empty_wallets']}")
        
        if not valid_wallets:
            log.warning("⚠️ No wallets with data found. Cannot continue.")
            return []
        
        # ШАГ 3: Полное скачивание и анализ
        log.info("")
        log.info("📊 STEP 3: Downloading and analyzing wallet histories...")
        log.info("-" * 80)
        results = []
        
        for i, wallet in enumerate(valid_wallets, 1):
            self.stats['total_scanned'] += 1
            log.info(f"[{i}/{len(valid_wallets)}] Scanning {wallet}...")
            
            try:
                # Загрузка из кэша или скачивание
                fills = db.load_fills_parquet(wallet)
                
                if not fills:
                    fills = self.ws.get_user_fills(wallet)
                    if fills:
                        db.save_fills_parquet(fills, wallet)
                
                # Проверка количества сделок
                if len(fills) < self.min_trades:
                    log.info(f"  ⏭️ Skipped: only {len(fills)} trades (need {self.min_trades})")
                    self.stats['insufficient_trades'] += 1
                    continue
                
                # Расчёт метрик
                metrics = calculate_metrics(fills)
                
                if not metrics:
                    log.info(f"  ⏭️ Skipped: failed to calculate metrics")
                    self.stats['errors'] += 1
                    continue
                
                # Проверка порога скоринга
                if metrics.get('loser_score', 0) < self.score_threshold:
                    log.info(f"  ⏭️ Skipped: score {metrics.get('loser_score', 0)} (need {self.score_threshold})")
                    self.stats['low_score'] += 1
                    continue
                
                # Сохранение лузера
                db.save_wallet(
                    address=wallet,
                    trades=metrics['total_trades'],
                    score=metrics['loser_score'],
                    pnl=metrics['total_pnl'],
                    winrate=metrics['winrate']
                )
                
                results.append({
                    'address': wallet,
                    'score': metrics['loser_score'],
                    'trades': metrics['total_trades'],
                    'pnl': metrics['total_pnl'],
                    'winrate': metrics['winrate'],
                    'expectancy': metrics.get('expectancy', 0),
                    'liq_rate': metrics.get('liq_rate', 0)
                })
                
                self.stats['losers_found'] += 1
                log.info(f"  🎯 LOSER FOUND! Score: {metrics['loser_score']} | PnL: ${metrics['total_pnl']:,.2f} | Trades: {len(fills)} | WR: {metrics['winrate']:.1%}")
                
            except Exception as e:
                log.error(f"  ❌ Error processing {wallet[:10]}: {e}")
                self.stats['errors'] += 1
        
        # ШАГ 4: Итоговая статистика
        log.info("")
        log.info("=" * 80)
        log.info("📈 SCAN COMPLETE - FINAL STATISTICS")
        log.info("=" * 80)
        log.info(f"Total wallets scanned:     {self.stats['total_scanned']}")
        log.info(f"Empty wallets skipped:     {self.stats['empty_wallets']}")
        log.info(f"Insufficient trades:       {self.stats['insufficient_trades']}")
        log.info(f"Low score skipped:         {self.stats['low_score']}")
        log.info(f"Errors:                    {self.stats['errors']}")
        log.info("-" * 80)
        log.info(f"🎯 LOSERS FOUND:           {self.stats['losers_found']}")
        log.info("=" * 80)
        
        # ТОП лузеров
        if results:
            log.info("")
            log.info("🏆 TOP-10 LOSERS:")
            log.info("-" * 80)
            sorted_results = sorted(results, key=lambda x: x['score'], reverse=True)
            for i, r in enumerate(sorted_results[:10], 1):
                log.info(f"  {i}. {r['address']}")
                log.info(f"     Score: {r['score']} | PnL: ${r['pnl']:>12,.2f} | Trades: {r['trades']:>5} | WR: {r['winrate']:>6.1%}")
        
        # Статистика WebSocket
        ws_stats = self.ws.get_statistics()
        log.info("")
        log.info("📡 WebSocket Statistics:")
        log.info(f"   Wallets collected:  {ws_stats['wallets_collected']}")
        log.info(f"   Messages received:  {ws_stats['messages_received']}")
        log.info(f"   Trades processed:   {ws_stats['trades_processed']}")
        
        # Закрытие
        if self.ws:
            self.ws.close()
        
        log.info("")
        log.info(f"Finished at: {time.strftime('%Y-%m-%d %H:%M:%S')}")
        log.info("=" * 80)
        
        return results

def main():
    scanner = BlockchainScanner()
    scanner.run()

if __name__ == "__main__":
    main()