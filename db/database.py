# -*- coding: utf-8 -*-
"""
資料庫設定模組（SQLAlchemy ORM）
===============================

這個檔案定義了資料庫的設定和 ORM 模型。

職責：
1. 定義資料庫連線設定
2. 定義 Price 模型（對應 prices 表）
3. 提供資料庫初始化和 session 管理功能

學習重點：
1. SQLAlchemy ORM - 物件關聯映射
2. 上下文管理器（context manager）
3. 環境變數的使用
4. 資料庫連線管理

資料庫支援：
- 預設：SQLite（本地檔案資料庫）
- 可切換：PostgreSQL、MySQL 等（透過 DATABASE_URL）
"""

# ============================================================================
# 標準庫匯入
# ============================================================================

# os: 作業系統介面
# 用於讀取環境變數
import os

# contextlib: 上下文管理器工具
# contextmanager: 裝飾器，用於建立自訂的上下文管理器
from contextlib import contextmanager

# pathlib: 現代化路徑處理
# Path: 路徑物件，比 os.path 更直觀
from pathlib import Path

# ============================================================================
# 第三方套件匯入
# ============================================================================

# SQLAlchemy: Python 的 ORM 框架
# Column: 定義資料表欄位
# DateTime, Float, Integer, String: 欄位型別
# create_engine: 建立資料庫引擎
# func: SQL 函數（如 now()）
from sqlalchemy import Column, DateTime, Float, Integer, String, create_engine, func

# declarative_base: 建立 ORM 模型的基類
# sessionmaker: 建立 session 工廠
from sqlalchemy.orm import declarative_base, sessionmaker

# ============================================================================
# 資料庫路徑設定
# ============================================================================
"""
資料庫路徑的決定順序：
1. 環境變數 PRICE_DB_PATH（如果設定）
2. 預設路徑：專案根目錄下的 prices.sqlite

Path(__file__).resolve().parent.parent 說明：
- __file__: 當前檔案（database.py）
- .resolve(): 解析為絕對路徑
- .parent: 上一層目錄（db/）
- .parent: 再上一層（專案根目錄）
- / "prices.sqlite": 拼接檔案名稱

範例：
    專案結構：
    AI_Mini_Pipeline/
    ├── db/
    │   └── database.py  ← 當前檔案
    └── prices.sqlite    ← 預設資料庫位置
"""
DB_PATH = Path(
    os.getenv(
        "PRICE_DB_PATH",  # 環境變數（可選）
        Path(__file__).resolve().parent.parent / "prices.sqlite"  # 預設路徑
    )
)

# ============================================================================
# 資料庫 URL 設定
# ============================================================================
"""
SQLALCHEMY_DATABASE_URL 說明：

資料庫 URL 格式：
- SQLite: sqlite:///路徑
- PostgreSQL: postgresql://user:password@host:port/dbname
- MySQL: mysql://user:password@host:port/dbname

環境變數優先級：
1. DATABASE_URL（如果設定，使用這個）
2. 預設：SQLite（本地檔案）

為什麼要支援環境變數？
- 開發環境：使用 SQLite（簡單）
- 生產環境：使用 PostgreSQL（效能好、功能強）
- 測試環境：使用臨時 SQLite（自動清理）

切換資料庫範例：
    # 使用 PostgreSQL
    export DATABASE_URL="postgresql://user:pass@localhost/mydb"
    
    # 使用 MySQL
    export DATABASE_URL="mysql://user:pass@localhost/mydb"
"""
SQLALCHEMY_DATABASE_URL = os.getenv("DATABASE_URL", f"sqlite:///{DB_PATH}")

# ============================================================================
# 資料庫引擎設定
# ============================================================================
"""
create_engine() 說明：

這是 SQLAlchemy 的核心，用於建立資料庫連線。

參數說明：
- SQLALCHEMY_DATABASE_URL: 資料庫連線字串
- connect_args: SQLite 專用參數
  - check_same_thread=False: 允許多執行緒使用（SQLite 預設不允許）

為什麼需要 check_same_thread=False？
- SQLite 預設只允許建立連線的執行緒使用
- Prefect 可能在不同執行緒中使用資料庫
- 設定為 False 允許多執行緒使用
"""
engine = create_engine(
    SQLALCHEMY_DATABASE_URL,
    connect_args={"check_same_thread": False}  # SQLite 多執行緒支援
)

# ============================================================================
# Session 工廠設定
# ============================================================================
"""
sessionmaker() 說明：

建立一個 Session 工廠，用於產生資料庫 session。

參數說明：
- bind=engine: 綁定到指定的資料庫引擎
- autoflush=False: 不自動 flush（手動控制）
- autocommit=False: 不自動 commit（手動控制）

Session 的作用：
- Session 是 SQLAlchemy 與資料庫互動的主要介面
- 所有資料庫操作（查詢、插入、更新、刪除）都透過 Session
- Session 管理事務（transaction）

為什麼要手動控制 flush 和 commit？
- 更好的控制資料庫操作時機
- 可以批次操作後再 commit（提高效率）
- 可以 rollback 整個事務（錯誤處理）
"""
SessionLocal = sessionmaker(
    bind=engine,
    autoflush=False,  # 不自動 flush
    autocommit=False  # 不自動 commit
)

# ============================================================================
# ORM 基類
# ============================================================================
"""
declarative_base() 說明：

建立 ORM 模型的基類。所有資料模型都應該繼承這個基類。

使用方式：
    class MyModel(Base):
        __tablename__ = "my_table"
        id = Column(Integer, primary_key=True)
"""
Base = declarative_base()


# ============================================================================
# Price 資料模型
# ============================================================================
class Price(Base):
    """
    價格資料模型（對應資料庫的 prices 表）
    
    這個類別定義了 prices 資料表的結構。
    使用 SQLAlchemy ORM，可以用 Python 物件操作資料庫，不需要寫 SQL。
    
    欄位說明：
    1. id: 主鍵（自動遞增）
    2. symbol: 幣種代號（建立索引，加快查詢）
    3. price: 價格（浮點數）
    4. timestamp: 時間戳（時區感知，建立索引）
    5. change_percent: 漲跌幅百分比（浮點數）
    """
    
    # ========================================================================
    # 資料表名稱
    # ========================================================================
    # __tablename__: 指定對應的資料表名稱
    # 如果不指定，SQLAlchemy 會使用類別名稱（Price → price）
    __tablename__ = "prices"
    
    # ========================================================================
    # id: 主鍵
    # ========================================================================
    """
    Column 參數說明：
    - Integer: 整數型別
    - primary_key=True: 設為主鍵（唯一識別）
    - index=True: 建立索引（加快查詢速度）
    
    主鍵的作用：
    - 每筆資料的唯一識別碼
    - 自動遞增（1, 2, 3, ...）
    - 用於關聯其他資料表
    """
    id = Column(Integer, primary_key=True, index=True)
    
    # ========================================================================
    # symbol: 幣種代號
    # ========================================================================
    """
    Column 參數說明：
    - String: 字串型別（SQLAlchemy 會自動決定長度）
    - index=True: 建立索引（加快查詢速度）
    - nullable=False: 不允許 NULL 值（必填欄位）
    
    索引的作用：
    - 加快查詢速度
    - 例如：查詢所有 BTC 的價格時，使用索引會快很多
    """
    symbol = Column(String, index=True, nullable=False)
    
    # ========================================================================
    # price: 價格
    # ========================================================================
    """
    Column 參數說明：
    - Float: 浮點數型別
    - nullable=False: 不允許 NULL 值（必填欄位）
    """
    price = Column(Float, nullable=False)
    
    # ========================================================================
    # timestamp: 時間戳
    # ========================================================================
    """
    Column 參數說明：
    - DateTime(timezone=True): 時區感知的日期時間型別
    - server_default=func.now(): 伺服器預設值為當前時間
      - 如果插入資料時沒有提供 timestamp，資料庫會自動填入當前時間
    - index=True: 建立索引（加快時間範圍查詢）
    
    時區感知的好處：
    - 儲存 UTC 時間，避免時區混亂
    - 查詢時可以正確轉換時區
    """
    timestamp = Column(DateTime(timezone=True), server_default=func.now(), index=True)
    
    # ========================================================================
    # change_percent: 漲跌幅百分比
    # ========================================================================
    """
    Column 參數說明：
    - Float: 浮點數型別
    - nullable=False: 不允許 NULL 值
    - default=0.0: 預設值為 0.0
      - 如果插入資料時沒有提供 change_percent，使用 0.0
    """
    change_percent = Column(Float, nullable=False, default=0.0)


# ============================================================================
# 資料庫初始化函數
# ============================================================================
def init_db() -> None:
    """
    初始化資料庫（建立資料表）
    
    這個函數會檢查資料表是否存在，如果不存在則建立。
    這是冪等操作，可以安全地多次呼叫。
    
    冪等性（Idempotent）說明：
    - 多次執行相同的操作，結果都一樣
    - 如果資料表已存在，不會重複建立
    - 如果資料表不存在，會建立新的資料表
    
    使用場景：
    - 應用程式啟動時呼叫
    - 確保資料表存在
    - 開發環境中很方便（不需要手動建立資料表）
    
    執行流程：
    1. Base.metadata.create_all() 檢查所有繼承 Base 的模型
    2. 檢查對應的資料表是否存在
    3. 如果不存在，建立資料表
    4. 如果已存在，不做任何事
    """
    # Base.metadata.create_all(): 建立所有定義的資料表
    # bind=engine: 指定要使用的資料庫引擎
    Base.metadata.create_all(bind=engine)


# ============================================================================
# Session 上下文管理器
# ============================================================================
"""
@contextmanager 裝飾器說明：

這個裝飾器讓我們可以建立自訂的上下文管理器（context manager）。

上下文管理器的作用：
- 自動管理資源的取得和釋放
- 確保資源正確清理
- 即使發生異常，也會正確清理

使用方式：
    with get_session() as session:
        # 使用 session
        session.add(data)
        # 離開 with 區塊時，自動 commit 和 close
"""
@contextmanager
def get_session():
    """
    取得資料庫 session 的上下文管理器
    
    這個函數提供了一個安全的方式來使用資料庫 session。
    使用 with 語句可以確保 session 正確關閉，即使發生異常。
    
    使用範例：
        with get_session() as session:
            price = Price(symbol="BTC", price=50000.0)
            session.add(price)
            # 離開 with 區塊時，自動 commit 和 close
    
    執行流程：
    1. 進入 with 區塊：建立 session
    2. 執行 with 區塊內的程式碼
    3. 如果成功：commit（提交事務）
    4. 如果失敗：rollback（回滾事務）
    5. 離開 with 區塊：close（關閉 session）
    
    事務管理說明：
    - commit(): 提交事務，將變更寫入資料庫
    - rollback(): 回滾事務，取消所有變更
    - 如果發生異常，自動 rollback，確保資料一致性
    """
    # ========================================================================
    # 建立 session
    # ========================================================================
    # SessionLocal(): 使用 session 工廠建立新的 session
    session = SessionLocal()
    
    try:
        # ====================================================================
        # yield: 將控制權交給 with 區塊
        # ====================================================================
        # yield 是生成器語法，但在上下文管理器中用於：
        # 1. 返回資源（session）給 with 區塊使用
        # 2. 等待 with 區塊執行完畢
        # 3. 繼續執行 finally 區塊
        yield session
        
        # ====================================================================
        # 如果沒有異常，提交事務
        # ====================================================================
        # commit(): 將所有變更寫入資料庫
        # 只有在這裡 commit，變更才會真正儲存
        session.commit()
        
    except Exception:
        # ====================================================================
        # 如果發生異常，回滾事務
        # ====================================================================
        # rollback(): 取消所有未提交的變更
        # 確保資料庫的一致性
        session.rollback()
        
        # ====================================================================
        # 重新拋出異常
        # ====================================================================
        # raise: 重新拋出異常，讓上層處理
        # 這樣可以讓 Prefect 知道任務失敗，觸發重試機制
        raise
        
    finally:
        # ====================================================================
        # 無論成功或失敗，都要關閉 session
        # ====================================================================
        # close(): 關閉 session，釋放資料庫連線
        # finally 區塊確保一定會執行，即使發生異常
        session.close()

# ============================================================================
# 使用範例
# ============================================================================
"""
使用 Price 模型操作資料庫：

# 範例 1：插入資料
with get_session() as session:
    price = Price(
        symbol="BTC",
        price=50000.0,
        timestamp=datetime.now(timezone.utc),
        change_percent=3.5
    )
    session.add(price)
    # 離開 with 區塊時，自動 commit

# 範例 2：查詢資料
with get_session() as session:
    prices = session.query(Price).filter(Price.symbol == "BTC").all()
    for price in prices:
        print(price.price)

# 範例 3：批次插入
with get_session() as session:
    prices = [
        Price(symbol="BTC", price=50000.0, ...),
        Price(symbol="ETH", price=3000.0, ...),
    ]
    session.add_all(prices)
    # 離開 with 區塊時，自動 commit
"""
