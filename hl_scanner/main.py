from src.logger import log
from src.analyzer.scanner import main

if __name__ == "__main__":
    log.info("=" * 70)
    log.info("HYPERLIQUID BLOCKCHAIN LOSER SCANNER v2.0 (WebSocket)")
    log.info("=" * 70)
    main()