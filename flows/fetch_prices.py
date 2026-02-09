# -*- coding: utf-8 -*-
"""
幣價抓取模組（Prefect Task/Flow）
================================

這個模組負責從外部 API 抓取加密貨幣的即時價格。

職責：
1. 對多個幣種併發抓取即時價格（優先 Binance，失敗降級 CoinGecko）
2. 內建 Prefect 的重試與快取機制，降低暫時性 API 失敗的影響
3. 回傳結構化資料給下游流程處理

學習重點：
1. 非同步程式設計（async/await）
2. httpx 非同步 HTTP 客戶端
3. Prefect Task 裝飾器和重試機制
4. 錯誤處理和降級策略（fallback）
5. asyncio.gather() 併發執行

主要輸出結構：
    [
        {"symbol": "BTC", "price": 50000.0, "timestamp": "2024-01-01T00:00:00Z"},
        {"symbol": "ETH", "price": 3000.0, "timestamp": "2024-01-01T00:00:00Z"}
    ]
"""

# ============================================================================
# 標準庫匯入
# ============================================================================

# asyncio: Python 非同步程式設計模組
# 用於處理非同步操作和併發執行
import asyncio

# os: 作業系統介面
# 用於讀取環境變數（雖然這個檔案沒用到，但其他模組會用到）
import os

# datetime: 日期和時間處理
# timezone: 時區處理，確保時間戳是 UTC 時區
from datetime import datetime, timezone

# typing: 型別提示
# Dict: 字典型別
# List: 列表型別
from typing import Dict, List

# ============================================================================
# 第三方套件匯入
# ============================================================================

# httpx: 現代化的 HTTP 客戶端庫
# AsyncClient: 非同步 HTTP 客戶端，適合高併發請求
# 比 requests 更適合非同步場景
import httpx

# Prefect: 工作流編排框架
# @flow: 定義工作流程
# @task: 定義任務（可重試、可快取）
# get_run_logger: 取得日誌記錄器
# task_input_hash: 用於任務快取的輸入雜湊函數
from prefect import flow, get_run_logger, task
from prefect.tasks import task_input_hash

# ============================================================================
# 常數定義
# ============================================================================

# 要抓取的加密貨幣代號列表
# 目前支援 BTC（比特幣）和 ETH（以太幣）
SYMBOLS = ["BTC", "ETH"]

# Binance API 端點
# Binance 是全球最大的加密貨幣交易所之一
# 優點：速度快、流動性高、資料準確
BINANCE_ENDPOINT = "https://api.binance.com/api/v3/ticker/price"

# CoinGecko API 端點
# CoinGecko 是加密貨幣資料聚合平台
# 優點：資料來源多、穩定
# 用途：作為 Binance 的備援（fallback）
COINGECKO_ENDPOINT = "https://api.coingecko.com/api/v3/simple/price"


# ============================================================================
# 輔助函數：從 Binance 抓取價格
# ============================================================================
async def _fetch_binance(client: httpx.AsyncClient, symbol: str) -> float:
    """
    從 Binance API 抓取指定幣種的價格
    
    參數：
        client: httpx 非同步客戶端（用於發送 HTTP 請求）
        symbol: 幣種代號（"BTC" 或 "ETH"）
    
    回傳：
        float: 幣種價格（以 USDT 計價）
    
    範例：
        price = await _fetch_binance(client, "BTC")
        # 回傳：50000.0
    
    錯誤處理：
        如果 API 請求失敗，會拋出異常
        上層函數會捕獲異常並使用 CoinGecko 作為備援
    """
    # ========================================================================
    # 發送 GET 請求到 Binance API
    # ========================================================================
    # client.get(): 發送非同步 GET 請求
    # params: URL 查詢參數
    #   - symbol: "BTCUSDT" 或 "ETHUSDT"（Binance 的格式）
    # timeout: 請求超時時間（10 秒）
    resp = await client.get(
        BINANCE_ENDPOINT, 
        params={"symbol": f"{symbol}USDT"},  # f-string 格式化字串
        timeout=10.0
    )
    
    # ========================================================================
    # 檢查 HTTP 回應狀態
    # ========================================================================
    # raise_for_status(): 如果 HTTP 狀態碼表示錯誤（4xx, 5xx），會拋出異常
    # 例如：404 Not Found, 500 Internal Server Error
    resp.raise_for_status()
    
    # ========================================================================
    # 解析 JSON 回應
    # ========================================================================
    # resp.json(): 將 HTTP 回應的 JSON 內容解析為 Python 字典
    # Binance API 回應格式：
    #   {"symbol": "BTCUSDT", "price": "50000.00"}
    data = resp.json()
    
    # ========================================================================
    # 提取價格並轉換為浮點數
    # ========================================================================
    # data["price"]: 從字典中取得 "price" 鍵的值（字串格式）
    # float(): 將字串轉換為浮點數
    # 例如："50000.00" → 50000.0
    return float(data["price"])


# ============================================================================
# 輔助函數：從 CoinGecko 抓取價格（備援方案）
# ============================================================================
async def _fetch_coingecko(client: httpx.AsyncClient, symbol: str) -> float:
    """
    從 CoinGecko API 抓取指定幣種的價格（備援方案）
    
    當 Binance API 失敗時，會使用這個函數作為降級方案。
    
    參數：
        client: httpx 非同步客戶端
        symbol: 幣種代號（"BTC" 或 "ETH"）
    
    回傳：
        float: 幣種價格（以 USD 計價）
    
    注意：
        CoinGecko 使用不同的幣種識別符（bitcoin, ethereum）
        而不是交易對格式（BTCUSDT）
    """
    # ========================================================================
    # 幣種代號映射表
    # ========================================================================
    # CoinGecko 使用全名而不是代號
    # 需要將 "BTC" 映射到 "bitcoin"
    mapping = {"BTC": "bitcoin", "ETH": "ethereum"}
    
    # ========================================================================
    # 發送 GET 請求到 CoinGecko API
    # ========================================================================
    resp = await client.get(
        COINGECKO_ENDPOINT,
        params={
            "ids": mapping[symbol],      # CoinGecko 的幣種 ID
            "vs_currencies": "usd"       # 計價貨幣（美元）
        },
        timeout=10.0
    )
    
    # 檢查 HTTP 狀態
    resp.raise_for_status()
    
    # ========================================================================
    # 解析 JSON 回應
    # ========================================================================
    # CoinGecko API 回應格式：
    #   {"bitcoin": {"usd": 50000.0}, "ethereum": {"usd": 3000.0}}
    data = resp.json()
    
    # ========================================================================
    # 提取價格
    # ========================================================================
    # data[mapping[symbol]]: 取得對應幣種的資料
    # ["usd"]: 取得美元價格
    # float(): 轉換為浮點數
    return float(data[mapping[symbol]]["usd"])


# ============================================================================
# Prefect Task：抓取單一幣種價格
# ============================================================================
"""
@task 裝飾器說明：

這是 Prefect 的任務裝飾器，用於定義一個可追蹤、可重試的任務。

參數說明：
1. retries=2: 如果任務失敗，自動重試 2 次
   - 適合處理暫時性的網路錯誤
   - 例如：API 暫時不可用、網路延遲

2. retry_delay_seconds=5: 重試前等待 5 秒
   - 給 API 伺服器時間恢復
   - 避免立即重試造成伺服器壓力

3. cache_key_fn=task_input_hash: 使用輸入參數的雜湊值作為快取鍵
   - 如果相同的輸入已經執行過，直接返回快取結果
   - 避免重複的 API 請求，節省時間和資源

4. cache_expiration=None: 快取永不過期
   - 在同一個流程執行中，相同的輸入只會執行一次

async def: 非同步函數
- 使用 async/await 語法
- 可以在等待 I/O 操作（如 HTTP 請求）時讓出控制權
- 實現真正的併發執行
"""
@task(
    retries=2,  # 失敗時自動重試 2 次
    retry_delay_seconds=5,  # 重試前等待 5 秒
    cache_key_fn=task_input_hash,  # 使用輸入參數的雜湊值作為快取鍵
    cache_expiration=None,  # 快取永不過期（在同一個流程執行中）
)
async def fetch_price(symbol: str) -> Dict[str, float]:
    """
    抓取單一幣種的即時價格
    
    這個函數實現了「優先使用 Binance，失敗則降級到 CoinGecko」的策略。
    
    參數：
        symbol: 幣種代號（"BTC" 或 "ETH"）
    
    回傳：
        dict: 包含幣種代號、價格和時間戳
        {
            "symbol": "BTC",
            "price": 50000.0,
            "timestamp": "2024-01-01T00:00:00Z"
        }
    
    執行流程：
        1. 嘗試從 Binance 抓取價格
        2. 如果失敗（任何異常），降級到 CoinGecko
        3. 返回結構化資料
    """
    # ========================================================================
    # 建立非同步 HTTP 客戶端
    # ========================================================================
    # httpx.AsyncClient(): 建立非同步 HTTP 客戶端
    # async with: 上下文管理器，確保客戶端正確關閉
    # 類似於：with open() as f: 確保檔案正確關閉
    async with httpx.AsyncClient() as client:
        try:
            # ================================================================
            # 優先方案：從 Binance 抓取價格
            # ================================================================
            # await: 等待非同步操作完成
            # 在等待期間，Python 可以執行其他任務（真正的併發）
            price = await _fetch_binance(client, symbol)
            
        except Exception:
            # ================================================================
            # 降級方案：如果 Binance 失敗，使用 CoinGecko
            # ================================================================
            # 捕獲任何異常（網路錯誤、API 錯誤等）
            # 使用 CoinGecko 作為備援
            price = await _fetch_coingecko(client, symbol)
    
    # ========================================================================
    # 建立回傳資料結構
    # ========================================================================
    # datetime.now(timezone.utc): 取得當前 UTC 時間
    # .isoformat(): 轉換為 ISO 8601 格式字串
    # 例如："2024-01-01T00:00:00+00:00"
    return {
        "symbol": symbol,
        "price": price,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


# ============================================================================
# Prefect Flow：批次抓取多個幣種價格
# ============================================================================
"""
@flow 裝飾器：
- 定義一個工作流程
- Prefect 會追蹤整個流程的執行狀態

async def: 非同步流程
- 可以在流程中使用 await 等待非同步任務
"""
@flow(name="fetch-prices")
async def fetch_prices(symbols: List[str] = SYMBOLS) -> List[Dict[str, float]]:
    """
    批次抓取多個幣種的價格（併發執行）
    
    這個函數使用 asyncio.gather() 實現真正的併發抓取。
    多個幣種的價格會同時抓取，而不是一個接一個。
    
    參數：
        symbols: 要抓取的幣種列表（預設：["BTC", "ETH"]）
    
    回傳：
        List[Dict]: 每個幣種的價格資料列表
        [
            {"symbol": "BTC", "price": 50000.0, "timestamp": "..."},
            {"symbol": "ETH", "price": 3000.0, "timestamp": "..."}
        ]
    
    併發執行說明：
        傳統順序執行：
            BTC 價格（2 秒）→ ETH 價格（2 秒）= 總共 4 秒
        
        併發執行：
            BTC 價格（2 秒）}
            ETH 價格（2 秒）} 同時執行 = 總共 2 秒
    """
    # ========================================================================
    # 取得日誌記錄器
    # ========================================================================
    logger = get_run_logger()
    
    # ========================================================================
    # 併發提交所有任務
    # ========================================================================
    """
    asyncio.gather() 說明：
    - 同時提交多個非同步任務
    - 等待所有任務完成
    - 返回所有任務的結果（按順序）
    
    語法解析：
    - *(fetch_price.submit(symbol) for symbol in symbols)
      * 是解包運算子（unpacking operator）
      - fetch_price.submit(symbol): 提交任務但不等待（返回 Future）
      - for symbol in symbols: 生成器表達式，為每個幣種建立任務
      - *: 將生成器展開為多個參數傳給 gather()
    
    範例：
        symbols = ["BTC", "ETH"]
        gather() 會同時執行：
        - fetch_price.submit("BTC")
        - fetch_price.submit("ETH")
    """
    results = await asyncio.gather(
        *(fetch_price.submit(symbol) for symbol in symbols)
    )
    
    # ========================================================================
    # 取得任務結果
    # ========================================================================
    """
    Prefect 的 submit() 返回 Future 物件，需要 await result() 才能取得實際結果。
    
    列表推導式（List Comprehension）：
    [await r.result() for r in results]
    - 等價於：
      resolved = []
      for r in results:
          resolved.append(await r.result())
    - 但更簡潔、更 Pythonic
    """
    resolved = [await r.result() for r in results]
    
    # ========================================================================
    # 記錄日誌
    # ========================================================================
    logger.info("Fetched prices: %s", resolved)
    
    # ========================================================================
    # 回傳結果
    # ========================================================================
    return resolved


# ========================================================================
# 主程式入口（用於測試）
# ========================================================================
"""
如果直接執行這個檔案，會執行 fetch_prices() 進行測試。

使用方式：
    python flows/fetch_prices.py
"""
if __name__ == "__main__":
    # asyncio.run(): 在同步環境中執行非同步函數
    asyncio.run(fetch_prices())
