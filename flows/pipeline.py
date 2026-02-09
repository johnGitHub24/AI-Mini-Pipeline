# -*- coding: utf-8 -*-
"""
主流程編排（Prefect Flow）
========================

這個檔案是整個管道的核心，負責協調所有步驟的執行順序。

職責：
1. 呼叫 fetch_prices 併發抓取加密貨幣價格（async）
2. 呼叫 process_data 驗證資料並計算漲跌幅
3. 呼叫 save_to_db 將資料寫入 SQLite 資料庫
4. 呼叫 send_notifications 根據閾值發送 LINE/Slack 通知

學習重點：
1. Prefect Flow 裝飾器 - 定義工作流程
2. asyncio.run() - 在同步函數中執行非同步函數
3. 模組匯入和路徑處理
4. 函數式編程 - 資料在函數間流動

使用說明：
    # 專案根目錄執行（會自動注入 ROOT 進 sys.path）
    python flows/pipeline.py
    # 或模組方式執行
    python -m flows.pipeline
"""

# ============================================================================
# 標準庫匯入
# ============================================================================

# asyncio: Python 非同步程式設計模組
# 用於處理非同步操作（如併發 HTTP 請求）
import asyncio

# sys: 系統相關參數和函數
# 用於修改 Python 的模組搜尋路徑（sys.path）
import sys

# pathlib.Path: 現代化的路徑處理
# 用於處理檔案和目錄路徑，比 os.path 更直觀
from pathlib import Path

# typing: 型別提示（Type Hints）
# 用於標註函數參數和回傳值的型別，提高程式碼可讀性
from typing import Any, Dict, List

# ============================================================================
# 第三方套件匯入
# ============================================================================

# pandas: 資料分析和處理庫
# DataFrame 是 pandas 的核心資料結構，類似 Excel 表格
import pandas as pd

# Prefect: 工作流編排框架
# @flow: 定義工作流程的裝飾器
# get_run_logger: 取得 Prefect 的日誌記錄器
from prefect import flow, get_run_logger

# ============================================================================
# 路徑處理：確保模組可以正確匯入
# ============================================================================
"""
為什麼需要這段程式碼？

問題情境：
- 當你執行 `python flows/pipeline.py` 時，Python 的模組搜尋路徑（sys.path）
  可能不包含專案根目錄
- 如果 sys.path 中沒有專案根目錄，`from flows.xxx import ...` 會失敗
  錯誤：ModuleNotFoundError: No module named 'flows'

解決方法：
1. Path(__file__).resolve().parents[1]
   - __file__: 當前檔案的路徑（pipeline.py）
   - .resolve(): 解析為絕對路徑
   - .parents[1]: 往上兩層目錄（從 flows/ 到專案根目錄）

2. sys.path.insert(0, str(ROOT))
   - 將專案根目錄插入到 sys.path 的最前面
   - 這樣 Python 就能找到 flows 模組了

範例：
   專案結構：
   AI_Mini_Pipeline/
   ├── flows/
   │   └── pipeline.py  ← 當前檔案
   └── models/
       └── price_schema.py
   
   執行 pipeline.py 時：
   - __file__ = "D:/MCP/AI Mini Pipeline/flows/pipeline.py"
   - ROOT = "D:/MCP/AI Mini Pipeline"
   - 將 ROOT 加入 sys.path，就能 import flows.xxx 了
"""
ROOT = Path(__file__).resolve().parents[1]  # 取得專案根目錄
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))  # 將根目錄加入模組搜尋路徑

# ============================================================================
# 匯入專案模組
# ============================================================================
"""
這些是我們專案中的其他模組，每個模組負責不同的功能：

1. fetch_prices: 抓取加密貨幣價格
   - 功能：從 Binance 或 CoinGecko API 抓取 BTC/ETH 價格
   - 特點：非同步併發抓取，速度快

2. process_data: 資料處理和驗證
   - 功能：驗證資料格式、計算漲跌幅
   - 特點：使用 Pydantic 驗證，使用 Pandas 計算

3. save_to_db: 資料庫儲存
   - 功能：將處理後的資料寫入 SQLite
   - 特點：使用 SQLAlchemy ORM，自動管理連線

4. notify: 通知發送
   - 功能：根據漲跌幅閾值發送 LINE/Slack 通知
   - 特點：支援多種通知管道，可選配置
"""
from flows.fetch_prices import fetch_prices  # async price fetcher (Binance→CoinGecko)
from flows.process_data import process_data  # validation + change% computation
from flows.save_to_db import save_to_db  # SQLite persistence
from flows.notify import send_notifications  # LINE/Slack alerting


# ============================================================================
# Prefect Flow 裝飾器
# ============================================================================
"""
@flow 裝飾器：
- 這是 Prefect 框架的核心裝飾器
- 用於定義一個工作流程（workflow）
- Prefect 會自動追蹤流程的執行狀態、日誌、重試等

name 參數：
- 為流程命名，方便在 Prefect UI 中識別
- 如果不指定，會使用函數名稱

Prefect 的優勢：
1. 自動重試失敗的任務
2. 視覺化流程執行狀態
3. 日誌記錄和監控
4. 任務快取和並行執行
"""
@flow(name="mini-crypto-pipeline")
def mini_crypto_pipeline():
    """
    主流程函數：加密貨幣價格監控管道
    
    這個函數定義了整個管道的執行順序：
    1. 抓取價格 → 2. 處理資料 → 3. 儲存資料庫 → 4. 發送通知
    
    流程說明：
    ┌─────────────┐
    │ 抓取價格    │ ← fetch_prices() (非同步併發)
    └──────┬──────┘
           ↓
    ┌─────────────┐
    │ 處理資料    │ ← process_data() (驗證 + 計算漲跌幅)
    └──────┬──────┘
           ↓
    ┌─────────────┐
    │ 儲存資料庫  │ ← save_to_db() (SQLite)
    └──────┬──────┘
           ↓
    ┌─────────────┐
    │ 發送通知    │ ← send_notifications() (LINE/Slack)
    └─────────────┘
    
    回傳值：
        dict: 包含處理的資料筆數和通知數量
        {
            'rows': 2,        # 處理的資料筆數
            'alerts': [...]   # 發送的通知列表
        }
    """
    
    # ========================================================================
    # 取得 Prefect 日誌記錄器
    # ========================================================================
    # get_run_logger(): 取得 Prefect 的日誌記錄器
    # 這個日誌器會自動記錄到 Prefect 的日誌系統
    # 可以在 Prefect UI 中查看執行日誌
    logger = get_run_logger()
    
    # ========================================================================
    # Step 1: 抓取加密貨幣價格（非同步併發）
    # ========================================================================
    """
    asyncio.run() 說明：
    - fetch_prices() 是一個非同步函數（async def）
    - 但 mini_crypto_pipeline() 是同步函數（def）
    - 要在同步函數中執行非同步函數，需要使用 asyncio.run()
    
    為什麼需要非同步？
    - 併發抓取多個幣種的價格，速度更快
    - 不需要等待一個 API 回應後才抓下一個
    
    回傳格式範例：
    [
        {"symbol": "BTC", "price": 50000.0, "timestamp": "2024-01-01T00:00:00Z"},
        {"symbol": "ETH", "price": 3000.0, "timestamp": "2024-01-01T00:00:00Z"}
    ]
    """
    price_records: List[Dict[str, Any]] = asyncio.run(fetch_prices())
    
    # ========================================================================
    # Step 2: 驗證資料並計算漲跌幅
    # ========================================================================
    """
    process_data() 功能：
    1. 使用 Pydantic 驗證資料格式
    2. 轉換為 Pandas DataFrame
    3. 計算漲跌幅（change_percent）
    
    回傳值：
        pd.DataFrame: 包含以下欄位
        - symbol: 幣種代號（BTC/ETH）
        - price: 價格
        - timestamp: 時間戳（UTC）
        - change_percent: 漲跌幅百分比
    """
    df: pd.DataFrame = process_data(price_records)
    
    # ========================================================================
    # Step 3: 將資料寫入 SQLite 資料庫
    # ========================================================================
    """
    save_to_db() 功能：
    1. 初始化資料庫（如果不存在則建立）
    2. 將 DataFrame 轉換為 ORM 物件
    3. 使用 SQLAlchemy 寫入資料庫
    
    特點：
    - 冪等性：重複執行不會出錯
    - 自動管理資料庫連線
    - 支援事務（transaction）
    """
    save_to_db(df)
    
    # ========================================================================
    # Step 4: 根據漲跌幅閾值發送通知
    # ========================================================================
    """
    send_notifications() 功能：
    1. 檢查每筆資料的漲跌幅
    2. 如果超過閾值（預設 3%），發送通知
    3. 支援 LINE 和 Slack 兩種通知管道
    
    特點：
    - 未設定的通知管道會自動跳過
    - 使用 fire-and-forget 模式，不阻塞主流程
    - 支援重試機制（Prefect 自動處理）
    
    回傳值：
        List[str]: 發送的通知訊息列表
    """
    alerts = send_notifications(df)
    
    # ========================================================================
    # 記錄完成日誌並回傳結果
    # ========================================================================
    # logger.info(): 記錄資訊級別的日誌
    # %s 是字串格式化佔位符，類似 f-string 的 {variable}
    logger.info("Pipeline completed with %s alerts", len(alerts))
    
    # 回傳處理結果
    return {"rows": len(df), "alerts": alerts}


# ========================================================================
# 主程式入口
# ========================================================================
"""
if __name__ == "__main__": 的作用

這是 Python 的慣用寫法，用於區分：
1. 直接執行這個檔案：python flows/pipeline.py
   - __name__ == "__main__" 為 True
   - 會執行 mini_crypto_pipeline()

2. 作為模組匯入：from flows.pipeline import mini_crypto_pipeline
   - __name__ == "flows.pipeline"
   - 不會執行 mini_crypto_pipeline()
   - 只會匯入函數定義

這樣設計的好處：
- 可以單獨測試這個檔案
- 也可以作為模組被其他程式使用
"""
if __name__ == "__main__":
    mini_crypto_pipeline()
