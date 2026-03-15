import sys
from pathlib import Path
from loguru import logger
from src.config import config

def setup_logger():
    log_file = Path(__file__).parent.parent / config.get("logging.file", "logs/scanner.log")
    log_file.parent.mkdir(parents=True, exist_ok=True)
    log_level = config.get("logging.level", "INFO")
    logger.remove()
    logger.add(sys.stdout, format="<green>{time:HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan> - <level>{message}</level>", level=log_level, colorize=True)
    logger.add(log_file, format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name} - {message}", level=log_level, rotation="10 MB")
    return logger
log = setup_logger()
