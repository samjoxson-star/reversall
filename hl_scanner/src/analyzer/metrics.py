import polars as pl
from typing import List, Dict
def calculate_metrics(fills: List[Dict]) -> Dict:
    if not fills or len(fills) < 100: return {}
    df = pl.DataFrame(fills)
    closing = df.filter(pl.col('is_closing') == True)
    if len(closing) < 100: return {}
    total_pnl = float(closing['pnl'].sum())
    wins = closing.filter(pl.col('pnl') > 0)
    losses = closing.filter(pl.col('pnl') < 0)
    winrate = len(wins) / len(closing) if len(closing) > 0 else 0
    avg_win = float(wins['pnl'].mean()) if len(wins) > 0 else 0
    avg_loss = float(losses['pnl'].mean()) if len(losses) > 0 else 0
    expectancy = (winrate * avg_win) - ((1 - winrate) * abs(avg_loss)) if avg_loss else 0
    liq_rate = int(closing['is_liquidation'].sum()) / len(closing) if len(closing) > 0 else 0
    total_fees = float(df['fee'].sum())
    funding_ratio = abs(total_fees) / abs(total_pnl) if total_pnl != 0 else 0
    score = 0
    if expectancy < -0.05: score += 25
    if winrate < 0.45: score += 20
    if liq_rate > 0.02: score += 15
    if funding_ratio > 0.2: score += 10
    if total_pnl < -100: score += 15
    return {'total_trades': len(closing), 'total_pnl': total_pnl, 'winrate': winrate, 'loser_score': min(100, score)}
