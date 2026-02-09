# -*- coding: utf-8 -*-
"""
價格資料模型（Pydantic Schema）
=============================

這個檔案定義了價格資料的結構和驗證規則。
使用 Pydantic 確保從 API 抓取的資料符合預期的格式和型別。

學習重點：
1. Pydantic BaseModel - 資料驗證基類
2. Field 驗證器 - 欄位級別的驗證規則
3. Literal 型別 - 限制值只能是特定選項
4. 預設值設定 - 可選欄位的預設值

用途：
- 驗證 API 回傳的價格資料
- 確保資料型別正確
- 提供清晰的錯誤訊息
"""

# ============================================================================
# 標準庫匯入
# ============================================================================

# datetime: 日期和時間處理
# 用於處理時間戳欄位
from datetime import datetime

# typing: 型別提示
# Literal: 限制值只能是特定的幾個選項
from typing import Literal

# ============================================================================
# 第三方套件匯入
# ============================================================================

# Pydantic: 資料驗證庫
# BaseModel: Pydantic 的基類，用於定義資料模型
# Field: 欄位驗證器，用於設定驗證規則
from pydantic import BaseModel, Field


# ============================================================================
# PricePayload 資料模型
# ============================================================================
"""
這個類別定義了價格資料的結構和驗證規則。

當你建立 PricePayload 物件時，Pydantic 會自動：
1. 驗證每個欄位的型別
2. 檢查欄位是否符合驗證規則
3. 如果驗證失敗，拋出 ValidationError 並提供詳細錯誤訊息
4. 自動進行型別轉換（例如：字串 → datetime）

使用範例：
    # 正確的資料
    payload = PricePayload(
        symbol="BTC",
        price=50000.0,
        timestamp="2024-01-01T00:00:00Z"
    )
    # ✅ 驗證通過

    # 錯誤的資料
    payload = PricePayload(
        symbol="BTC",
        price=-100.0,  # 負數，不符合 gt=0 規則
        timestamp="2024-01-01T00:00:00Z"
    )
    # ❌ 驗證失敗，拋出 ValidationError
"""
class PricePayload(BaseModel):
    """
    價格資料載荷模型
    
    這個模型定義了從 API 抓取的價格資料應該包含哪些欄位，
    以及每個欄位應該符合什麼規則。
    
    欄位說明：
    1. symbol: 幣種代號（必須是 "BTC" 或 "ETH"）
    2. price: 價格（必須是正數）
    3. timestamp: 時間戳（必須是有效的 datetime）
    4. change_percent: 漲跌幅（預設為 0.0，後續會計算）
    """
    
    # ========================================================================
    # symbol: 幣種代號
    # ========================================================================
    """
    Literal["BTC", "ETH"] 說明：
    - Literal 是 Python 的型別提示
    - 限制 symbol 的值只能是 "BTC" 或 "ETH"
    - 如果傳入其他值（如 "DOGE"），會拋出 ValidationError
    
    為什麼要限制？
    - 確保資料的一致性
    - 避免 API 回傳意外的幣種代號
    - 提高程式碼的可讀性和安全性
    
    範例：
        symbol="BTC"  ✅ 正確
        symbol="ETH"  ✅ 正確
        symbol="DOGE" ❌ 錯誤，會拋出異常
    """
    symbol: Literal["BTC", "ETH"]
    
    # ========================================================================
    # price: 價格
    # ========================================================================
    """
    Field(gt=0) 說明：
    - Field 是 Pydantic 的欄位驗證器
    - gt=0 表示價格必須大於 0（Greater Than）
    - 如果價格 <= 0，會拋出 ValidationError
    
    其他 Field 驗證器：
    - gt: 大於（Greater Than）
    - ge: 大於等於（Greater or Equal）
    - lt: 小於（Less Than）
    - le: 小於等於（Less or Equal）
    - min_length: 最小長度（用於字串）
    - max_length: 最大長度（用於字串）
    
    範例：
        price=50000.0  ✅ 正確
        price=0.0     ❌ 錯誤（必須 > 0）
        price=-100.0  ❌ 錯誤（必須 > 0）
    """
    price: float = Field(gt=0)
    
    # ========================================================================
    # timestamp: 時間戳
    # ========================================================================
    """
    datetime 型別說明：
    - Pydantic 會自動將字串轉換為 datetime 物件
    - 支援多種時間格式：
      - ISO 8601: "2024-01-01T00:00:00Z"
      - 標準格式: "2024-01-01 00:00:00"
      - Unix 時間戳: 1704067200
    
    自動型別轉換：
    - 如果傳入字串，Pydantic 會自動解析
    - 如果傳入 datetime 物件，直接使用
    - 如果格式錯誤，會拋出 ValidationError
    
    範例：
        timestamp="2024-01-01T00:00:00Z"  ✅ 自動轉換為 datetime
        timestamp=datetime.now()          ✅ 直接使用
        timestamp="invalid"               ❌ 格式錯誤，拋出異常
    """
    timestamp: datetime
    
    # ========================================================================
    # change_percent: 漲跌幅百分比
    # ========================================================================
    """
    預設值說明：
    - change_percent: float = 0.0
    - 如果建立物件時沒有提供這個欄位，會使用預設值 0.0
    - 這個欄位在 fetch_prices 階段是 0.0
    - 在 process_data 階段會計算實際的漲跌幅並覆蓋
    
    為什麼有預設值？
    - 在抓取價格時，還沒有前一筆資料可以比較
    - 所以先設為 0.0，後續再計算
    
    範例：
        # 不提供 change_percent（使用預設值）
        payload = PricePayload(
            symbol="BTC",
            price=50000.0,
            timestamp="2024-01-01T00:00:00Z"
        )
        # change_percent 自動設為 0.0
        
        # 提供 change_percent
        payload = PricePayload(
            symbol="BTC",
            price=50000.0,
            timestamp="2024-01-01T00:00:00Z",
            change_percent=3.5
        )
        # change_percent 為 3.5
    """
    change_percent: float = 0.0

# ============================================================================
# 使用範例
# ============================================================================
"""
建立和驗證資料：

# 範例 1：正確的資料
payload = PricePayload(
    symbol="BTC",
    price=50000.0,
    timestamp="2024-01-01T00:00:00Z"
)
print(payload.symbol)  # "BTC"
print(payload.price)   # 50000.0

# 範例 2：從字典建立（常用於 API 資料）
data = {
    "symbol": "ETH",
    "price": 3000.0,
    "timestamp": "2024-01-01T00:00:00Z"
}
payload = PricePayload(**data)  # ** 解包字典

# 範例 3：轉換為字典（用於儲存或傳遞）
payload_dict = payload.model_dump()
# {"symbol": "BTC", "price": 50000.0, ...}

# 範例 4：驗證失敗
try:
    payload = PricePayload(
        symbol="DOGE",  # 不是 BTC 或 ETH
        price=50000.0,
        timestamp="2024-01-01T00:00:00Z"
    )
except ValidationError as e:
    print(e)  # 顯示詳細的錯誤訊息
"""
