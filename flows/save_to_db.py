# -*- coding: utf-8 -*-
"""
資料落庫模組（SQLite + SQLAlchemy）
==================================

這個模組負責將處理後的資料儲存到資料庫。

職責：
1. 將處理後的 DataFrame 轉換為 ORM 物件
2. 透過 SQLAlchemy Session 寫入 SQLite
3. 保證 init_db 冪等建立資料表（重複執行不會出錯）

學習重點：
1. SQLAlchemy ORM - 物件關聯映射
2. 上下文管理器（context manager）- with 語句
3. 資料庫事務（transaction）- commit/rollback
4. 列表推導式建立物件
5. DataFrame 迭代（iterrows()）

資料流程：
    DataFrame（Pandas）
        ↓
    ORM 物件（SQLAlchemy）
        ↓
    資料庫（SQLite）
"""

# ============================================================================
# 標準庫匯入
# ============================================================================

# typing: 型別提示
# List: 列表型別
from typing import List

# ============================================================================
# 第三方套件匯入
# ============================================================================

# pandas: 資料分析和處理庫
# DataFrame: 二維表格資料結構
import pandas as pd

# Prefect: 工作流編排框架
# @flow: 定義工作流程
# @task: 定義任務
# get_run_logger: 取得日誌記錄器
from prefect import flow, get_run_logger, task

# ============================================================================
# 專案模組匯入
# ============================================================================

# 從 db.database 模組匯入：
# - Price: SQLAlchemy ORM 模型（對應資料庫的 prices 表）
# - get_session: 取得資料庫 session 的上下文管理器
# - init_db: 初始化資料庫（建立資料表）
from db.database import Price, get_session, init_db


# ============================================================================
# Prefect Task：將 DataFrame 儲存到資料庫
# ============================================================================
@task
def persist_dataframe(df: pd.DataFrame) -> int:
    """
    將 DataFrame 的資料寫入 SQLite 資料庫
    
    這個函數執行以下操作：
    1. 初始化資料庫（如果資料表不存在則建立）
    2. 將 DataFrame 的每一行轉換為 ORM 物件
    3. 使用 SQLAlchemy session 批次插入資料
    4. 提交事務（commit）
    
    參數：
        df: 包含價格資料的 DataFrame
        必須包含以下欄位：
        - symbol: 幣種代號
        - price: 價格
        - timestamp: 時間戳（Pandas Timestamp）
        - change_percent: 漲跌幅百分比
    
    回傳：
        int: 成功插入的資料筆數
    
    資料庫操作說明：
        1. init_db(): 確保資料表存在（冪等操作）
        2. get_session(): 取得資料庫 session（上下文管理器）
        3. 建立 ORM 物件列表
        4. session.add_all(): 批次加入 session
        5. session.commit(): 提交事務（實際寫入資料庫）
        6. 如果發生錯誤，自動 rollback（回滾）
    """
    # ========================================================================
    # 初始化資料庫
    # ========================================================================
    """
    init_db() 說明：
    - 檢查資料表是否存在
    - 如果不存在，自動建立
    - 如果已存在，不做任何事（冪等操作）
    
    冪等性（Idempotent）：
    - 多次執行相同的操作，結果都一樣
    - 重複執行不會出錯
    - 適合在流程開始時執行
    """
    init_db()
    
    # ========================================================================
    # 使用上下文管理器取得資料庫 session
    # ========================================================================
    """
    with get_session() as session:
    這是 Python 的上下文管理器（Context Manager）語法。
    
    工作原理：
    1. 進入 with 區塊時：呼叫 get_session()，取得 session
    2. 執行 with 區塊內的程式碼
    3. 離開 with 區塊時：自動呼叫 session.close()
    
    好處：
    - 自動管理資源（確保 session 正確關閉）
    - 即使發生異常，也會正確清理資源
    - 類似於 try-finally，但更簡潔
    
    等價於：
        session = get_session().__enter__()
        try:
            # 執行操作
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()
    """
    with get_session() as session:
        # ====================================================================
        # 將 DataFrame 轉換為 ORM 物件列表
        # ====================================================================
        """
        列表推導式建立 ORM 物件：
        [Price(...) for _, row in df.iterrows()]
        
        df.iterrows(): 迭代 DataFrame 的每一行
        - 返回 (index, row) 元組
        - index: 行的索引（這裡用 _ 忽略）
        - row: 行的資料（Pandas Series）
        
        Price(...): 建立 SQLAlchemy ORM 物件
        - symbol: 幣種代號（字串）
        - price: 價格（浮點數）
        - timestamp: 時間戳（datetime 物件）
        - change_percent: 漲跌幅（浮點數）
        
        範例：
            row = {"symbol": "BTC", "price": 50000.0, ...}
            Price(symbol="BTC", price=50000.0, ...)
        """
        rows = [
            Price(
                symbol=row["symbol"],  # 從 DataFrame 取得幣種代號
                price=float(row["price"]),  # 轉換為浮點數
                timestamp=row["timestamp"].to_pydatetime(),  # 轉換為 Python datetime
                change_percent=float(row["change_percent"]),  # 轉換為浮點數
            )
            for _, row in df.iterrows()  # 迭代 DataFrame 的每一行
        ]
        
        # ====================================================================
        # 批次加入 session
        # ====================================================================
        """
        session.add_all(): 將多個物件加入 session
        
        這不會立即寫入資料庫，只是將物件加入 session 的待處理列表。
        實際寫入資料庫是在 commit() 時執行。
        
        好處：
        - 批次操作，效率高
        - 可以一次提交多筆資料
        - 如果任何一筆失敗，整個事務會回滾
        """
        session.add_all(rows)
        
        # ====================================================================
        # 回傳插入的資料筆數
        # ====================================================================
        # len(rows): 取得物件列表的長度（資料筆數）
        # 注意：這裡還沒有 commit，但因為使用了上下文管理器，
        # 離開 with 區塊時會自動 commit
        return len(rows)


# ============================================================================
# Prefect Flow：資料庫儲存流程
# ============================================================================
@flow(name="save-to-db")
def save_to_db(df: pd.DataFrame) -> int:
    """
    資料庫儲存流程
    
    這是資料庫儲存的主要入口函數。
    
    參數：
        df: 要儲存的 DataFrame（從 process_data 取得）
    
    回傳：
        int: 成功插入的資料筆數
    
    執行流程：
        1. persist_dataframe(): 將 DataFrame 寫入資料庫
        2. 記錄日誌
        3. 回傳插入筆數
    
    錯誤處理：
        - 如果資料庫操作失敗，會自動回滾（rollback）
        - Prefect 會記錄錯誤並可以重試
    """
    # ========================================================================
    # 取得日誌記錄器
    # ========================================================================
    logger = get_run_logger()
    
    # ========================================================================
    # 執行資料庫儲存
    # ========================================================================
    inserted = persist_dataframe(df)
    
    # ========================================================================
    # 記錄日誌
    # ========================================================================
    # %s 是字串格式化佔位符
    # 等價於：f"Inserted {inserted} rows into SQLite"
    logger.info("Inserted %s rows into SQLite", inserted)
    
    # ========================================================================
    # 回傳插入筆數
    # ========================================================================
    return inserted


# ========================================================================
# 主程式入口（用於測試）
# ========================================================================
"""
如果直接執行這個檔案，會使用範例資料進行測試。

使用方式：
    python flows/save_to_db.py
"""
if __name__ == "__main__":
    # 建立範例 DataFrame
    demo = pd.DataFrame(
        [
            {
                "symbol": "BTC",
                "price": 50000,
                "timestamp": pd.Timestamp.utcnow(),  # 當前 UTC 時間
                "change_percent": 0,  # 漲跌幅為 0
            },
        ]
    )
    
    # 執行資料庫儲存
    result = save_to_db(demo)
    
    # 顯示結果
    print(f"Inserted {result} rows")
