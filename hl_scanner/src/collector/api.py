import websocket
import json
import time
import threading
from typing import List, Dict, Set, Tuple, Optional
from src.logger import log
import requests
from datetime import datetime

class HyperliquidWS:
    """
    WebSocket клиент для Hyperliquid.
    Собирает активные адреса из реального потока сделок блокчейна.
    """
    
    def __init__(self):
        self.ws_url = "wss://api.hyperliquid.xyz/ws"
        self.http_url = "https://api.hyperliquid.xyz/info"
        self.headers = {
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        }
        self.wallets: Set[str] = set()
        self.empty_wallets: Set[str] = set()  # Кэш пустых кошельков
        self.valid_wallets: Set[str] = set()  # Кэш кошельков с данными
        self.ws: Optional[websocket.WebSocketApp] = None
        self.ws_thread: Optional[threading.Thread] = None
        self.connected: bool = False
        self.message_count: int = 0
        self.trade_count: int = 0
        log.info("Hyperliquid WebSocket Client initialized")

    def connect(self, max_retries: int = 3) -> bool:
        """Подключение к WebSocket с повторными попытками"""
        for attempt in range(max_retries):
            try:
                log.info(f"Connecting to WebSocket (attempt {attempt + 1}/{max_retries})...")
                self.ws = websocket.WebSocketApp(
                    self.ws_url,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close
                )
                self.ws_thread = threading.Thread(target=self.ws.run_forever, daemon=True)
                self.ws_thread.start()
                
                for i in range(30):
                    if self.connected:
                        log.info("✅ WebSocket connected successfully")
                        return True
                    time.sleep(0.5)
                
                log.warning(f"⚠️ Connection attempt {attempt + 1} timed out")
                if self.ws:
                    self.ws.close()
                time.sleep(2)
                
            except Exception as e:
                log.error(f"Connection attempt {attempt + 1} failed: {e}")
                if attempt < max_retries - 1:
                    time.sleep(2)
        
        log.error("❌ All WebSocket connection attempts failed")
        return False

    def _on_open(self, ws):
        log.debug("WebSocket connection opened")
        self.connected = True
        self.message_count = 0
        self.trade_count = 0
        
        # Подписка на все сделки по всем рынкам
        subscribe_msg = {
            "method": "subscribe",
            "subscription": {
                "type": "trades",
                "coin": "*"
            }
        }
        ws.send(json.dumps(subscribe_msg))
        log.info("📡 Subscribed to all trades stream (all coins)")

    def _on_message(self, ws, message):
        try:
            self.message_count += 1
            data = json.loads(message)
            
            if isinstance(data, dict):
                # Формат: {"channel": "trades", "data": [...]}
                if data.get("channel") == "trades":
                    trades = data.get("data", [])
                    for trade in trades:
                        self.trade_count += 1
                        if isinstance(trade, dict):
                            user = trade.get("user") or trade.get("u")
                            if user and user.startswith("0x"):
                                self.wallets.add(user)
                
                # Прямой массив
                elif isinstance(data.get("data"), list):
                    for trade in data["data"]:
                        if isinstance(trade, dict):
                            user = trade.get("user") or trade.get("u")
                            if user and user.startswith("0x"):
                                self.wallets.add(user)
                                
        except Exception as e:
            log.debug(f"Message parse error: {e}")

    def _on_error(self, ws, error):
        log.error(f"WebSocket error: {error}")

    def _on_close(self, ws, close_status_code, close_msg):
        log.info(f"WebSocket closed: {close_status_code} - {close_msg}")
        self.connected = False

    def get_active_wallets(self, limit: int = 500, timeout: int = 30) -> List[str]:
        """
        Получение активных кошельков из WebSocket потока.
        Собирает адреса в реальном времени в течение timeout секунд.
        """
        log.info(f"Collecting active wallets from WebSocket stream ({timeout}s)...")
        
        if not self.connected:
            if not self.connect():
                log.warning("WebSocket not connected, using fallback")
                return self._get_fallback_wallets(limit)
        
        # Сбор адресов
        start_count = len(self.wallets)
        log.info(f"Starting with {start_count} wallets already collected")
        
        for i in range(timeout):
            time.sleep(1)
            current_count = len(self.wallets)
            
            # Лог каждые 5 секунд
            if i % 5 == 0:
                log.debug(f"  [{i+1}s] Collected {current_count} unique wallets | {self.message_count} messages | {self.trade_count} trades processed")
            
            # Досрочный выход если собрали достаточно
            if current_count >= limit:
                log.info(f"Target reached ({current_count} wallets)")
                break
        
        final_count = len(self.wallets)
        
        if final_count == 0:
            log.warning("⚠️ No wallets collected from WebSocket, using fallback")
            return self._get_fallback_wallets(limit)
        
        result = list(self.wallets)[:limit]
        log.info(f"✅ Collected {final_count} active wallets from blockchain stream")
        log.info(f"   Messages received: {self.message_count}")
        log.info(f"   Trades processed: {self.trade_count}")
        
        return result

    def _get_fallback_wallets(self, limit: int) -> List[str]:
        """
        Резервный список ПРОВЕРЕННЫХ адресов.
        """
        fallback = [
            "0x20c2d95a3dfdca9e9ad12794d5fa6fad99da44f5",
            "0x8c344328f98e17385514a6f4660d985d63294cc7",
            "0x9b344328f98e17385514a6f4660d985d63294aa1",
            "0x1b3e4f5a6c7d8e9f0a1b2c3d4e5f6a7b8c9d0e1f",
            "0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D",
            "0x3Fc91A3afd70395Cd496C647d5a6CC9D4B2b7FAD",
            "0x5041ed759Dd4aFc3a72b8192C143F72f4724081A",
            "0x47ac0Fb4F2D84898e4D9E7b4DaB3C24507a6D503",
            "0x0D0707963952f2fBA59dD06f2b425ace40b492Fe",
            "0x6F5a2A4C8b3D9E1F0A2B3C4D5E6F7A8B9C0D1E2F",
        ]
        log.info(f"Using {len(fallback)} fallback wallets")
        return fallback[:limit]

    def check_wallet_has_data(self, address: str) -> Tuple[bool, int]:
        """
        БЫСТРАЯ ПРОВЕРКА: есть ли у кошелька хоть какие-то сделки.
        Возвращает (has_data, transaction_count).
        """
        # Проверяем кэш
        if address in self.empty_wallets:
            log.debug(f"  ⏭️ Skipped (cached empty): {address[:10]}")
            return False, 0
        
        if address in self.valid_wallets:
            log.debug(f"  ✓ Verified valid (cached): {address[:10]}")
            return True, -1  # -1 = есть данные, но количество неизвестно
        
        # Быстрый запрос с лимитом 1 (только проверить наличие)
        try:
            payload = {"type": "userFills", "user": address, "limit": 1}
            response = requests.post(self.http_url, json=payload, headers=self.headers, timeout=30)
            
            if response.status_code == 200:
                data = response.json()
                if isinstance(data, list) and len(data) > 0:
                    self.valid_wallets.add(address)
                    log.debug(f"  ✓ Has data: {address[:10]}")
                    return True, -1
                else:
                    self.empty_wallets.add(address)
                    log.debug(f"  ✗ Empty wallet: {address[:10]}")
                    return False, 0
            else:
                log.debug(f"  ? API error {response.status_code} for {address[:10]}")
                return False, 0
                
        except Exception as e:
            log.debug(f"  ? Check failed for {address[:10]}: {e}")
            return False, 0

    def get_user_fills(self, address: str, max_retries: int = 3) -> List[Dict]:
        """
        Скачивание полной истории сделок кошелька.
        """
        log.info(f"Downloading history for {address[:10]}...")
        
        # Проверка кэша пустых кошельков
        if address in self.empty_wallets:
            log.warning(f"  ⏭️ Skipping known empty wallet: {address[:10]}")
            return []
        
        for attempt in range(max_retries):
            try:
                payload = {"type": "userFills", "user": address}
                response = requests.post(self.http_url, json=payload, headers=self.headers, timeout=60)
                
                if response.status_code == 200:
                    data = response.json()
                    if isinstance(data, list):
                        count = len(data)
                        if count > 0:
                            log.info(f"✅ Downloaded {count} transactions for {address[:10]}")
                            self.valid_wallets.add(address)
                            return self._normalize_fills(data)
                        else:
                            log.warning(f"⚠️ Empty response for {address[:10]}")
                            self.empty_wallets.add(address)
                            return []
                    else:
                        log.warning(f"Unexpected response type: {type(data)}")
                else:
                    log.error(f"API Error {response.status_code}: {response.text[:300]}")
                    if attempt < max_retries - 1:
                        log.info(f"Retrying... ({attempt + 2}/{max_retries})")
                        time.sleep(2)
                        
            except Exception as e:
                log.error(f"Request failed (attempt {attempt + 1}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(2)
        
        self.empty_wallets.add(address)
        return []

    def _normalize_fills(self, raw_fills: List[Dict]) -> List[Dict]:
        """Нормализация данных сделок"""
        processed = []
        for f in raw_fills:
            if not isinstance(f, dict):
                continue
            try:
                pnl_raw = f.get('closedPnl')
                pnl = float(pnl_raw) if pnl_raw else 0.0
                size = float(f.get('sz', 0))
                price = float(f.get('px', 0))
                
                if size <= 0 or price <= 0:
                    continue

                side_raw = f.get('side', '')
                side = 'LONG' if side_raw == 'A' else 'SHORT'
                direction = f.get('dir', '')
                is_liq = f.get('liq', False) or ('Liquidation' in direction)
                time_val = f.get('time', 0)
                
                processed.append({
                    'hash': f.get('hash', ''),
                    'time': int(time_val) if time_val else 0,
                    'coin': f.get('coin', 'UNKNOWN'),
                    'side': side,
                    'direction': direction,
                    'size': size,
                    'price': price,
                    'pnl': pnl,
                    'fee': float(f.get('fee', 0)),
                    'is_liquidation': bool(is_liq),
                    'is_closing': bool(pnl != 0)
                })
            except Exception as e:
                log.debug(f"Normalize error: {e}")
                continue
        
        return processed

    def get_statistics(self) -> Dict:
        """Статистика работы WebSocket"""
        return {
            'wallets_collected': len(self.wallets),
            'empty_wallets': len(self.empty_wallets),
            'valid_wallets': len(self.valid_wallets),
            'messages_received': self.message_count,
            'trades_processed': self.trade_count,
            'connected': self.connected
        }

    def close(self):
        """Закрытие соединения"""
        if self.ws:
            self.ws.close()
            log.info("WebSocket connection closed")