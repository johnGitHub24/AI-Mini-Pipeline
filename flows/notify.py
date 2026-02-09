# -*- coding: utf-8 -*-
"""
通知模組（LINE Messaging API / Slack Webhook）
============================================

這個模組負責根據漲跌幅閾值發送通知。

職責：
1. 依漲跌幅閾值觸發通知（預設 3%）
2. 支援 LINE Messaging API 推播
3. 支援 Slack Webhook 推播
4. 使用 Prefect task 包裝，預設重試 2 次

學習重點：
1. HTTP 請求（httpx）
2. 環境變數（os.getenv）
3. Prefect Task 的重試機制
4. fire-and-forget 模式（submit）
5. DataFrame 迭代（iterrows()）

環境變數設定：
    LINE_CHANNEL_TOKEN: LINE channel access token
    LINE_USER_ID: 接收者 userId（或 groupId/roomId）
    SLACK_WEBHOOK: Slack webhook URL

通知流程：
    DataFrame（包含漲跌幅）
        ↓
    檢查漲跌幅是否超過閾值
        ↓
    超過閾值 → 發送通知（LINE/Slack）
    未超過 → 跳過
"""

# ============================================================================
# 標準庫匯入
# ============================================================================

# os: 作業系統介面
# getenv: 取得環境變數
import os

# typing: 型別提示
# List: 列表型別
# Optional: 可選型別（可能是 None）
from typing import List, Optional

# ============================================================================
# 第三方套件匯入
# ============================================================================

# httpx: 現代化的 HTTP 客戶端庫
# 用於發送 HTTP 請求到 LINE 和 Slack API
import httpx

# pandas: 資料分析和處理庫
# DataFrame: 二維表格資料結構
import pandas as pd

# Prefect: 工作流編排框架
# @flow: 定義工作流程
# @task: 定義任務
# get_run_logger: 取得日誌記錄器
from prefect import flow, get_run_logger, task


# ============================================================================
# Prefect Task：發送 LINE 通知
# ============================================================================
"""
@task 裝飾器參數說明：

retries=2: 如果任務失敗，自動重試 2 次
- 適合處理暫時性的網路錯誤
- 例如：LINE API 暫時不可用、網路延遲

retry_delay_seconds=2: 重試前等待 2 秒
- 給 API 伺服器時間恢復
- 避免立即重試造成伺服器壓力
"""
@task(retries=2, retry_delay_seconds=2)
def notify_line(message: str) -> Optional[str]:
    """
    發送 LINE Messaging API 推播
    
    這個函數使用 LINE Messaging API 發送文字訊息。
    
    參數：
        message: 要發送的訊息內容
        範例："BTC price change 3.5% at 2024-01-01T00:00:00Z"
    
    回傳：
        Optional[str]: 
        - 成功：返回 API 回應的文字
        - 失敗或未設定環境變數：返回 None
    
    環境變數：
        LINE_CHANNEL_TOKEN: LINE channel access token
            - 從 LINE Developers Console 取得
            - 用於驗證 API 請求
        
        LINE_USER_ID: 接收者的 userId
            - 可以是個人 userId、群組 groupId 或房間 roomId
            - 用於指定訊息發送對象
    
    LINE API 說明：
        - 端點：https://api.line.me/v2/bot/message/push
        - 方法：POST
        - 認證：Bearer Token（在 Authorization header 中）
        - 請求體：JSON 格式，包含接收者和訊息內容
    """
    # ========================================================================
    # 取得環境變數
    # ========================================================================
    """
    os.getenv(): 取得環境變數的值
    
    環境變數設定方式：
    1. 在系統環境變數中設定
    2. 使用 .env 檔案（需要 python-dotenv）
    3. 在執行時設定：LINE_CHANNEL_TOKEN=xxx python script.py
    
    如果環境變數不存在，getenv() 返回 None
    """
    token = os.getenv("LINE_CHANNEL_TOKEN")
    to_user = os.getenv("LINE_USER_ID")
    
    # ========================================================================
    # 檢查環境變數是否設定
    # ========================================================================
    """
    if not token or not to_user:
        return None
    
    如果環境變數未設定，直接返回 None，不發送通知。
    這樣設計的好處：
    - 通知是可選功能，未設定不會導致程式崩潰
    - 可以只設定 LINE 或只設定 Slack
    """
    if not token or not to_user:
        return None
    
    # ========================================================================
    # 發送 HTTP POST 請求到 LINE API
    # ========================================================================
    """
    httpx.post(): 發送 HTTP POST 請求
    
    參數說明：
    1. URL: LINE API 的端點
    2. headers: HTTP 請求標頭
       - Authorization: Bearer Token 認證
       - Content-Type: 指定請求體為 JSON
    3. json: 請求體（自動轉換為 JSON）
       - to: 接收者的 userId
       - messages: 訊息列表（可以發送多則訊息）
    4. timeout: 請求超時時間（10 秒）
    
    LINE API 請求格式：
    {
        "to": "U1234567890abcdef",
        "messages": [
            {
                "type": "text",
                "text": "BTC price change 3.5%"
            }
        ]
    }
    """
    resp = httpx.post(
        "https://api.line.me/v2/bot/message/push",  # LINE API 端點
        headers={
            "Authorization": f"Bearer {token}",  # Bearer Token 認證
            "Content-Type": "application/json",  # JSON 格式
        },
        json={
            "to": to_user,  # 接收者
            "messages": [{"type": "text", "text": message}],  # 訊息內容
        },
        timeout=10.0,  # 10 秒超時
    )
    
    # ========================================================================
    # 檢查 HTTP 回應狀態
    # ========================================================================
    """
    resp.raise_for_status(): 檢查 HTTP 狀態碼
    
    如果狀態碼表示錯誤（4xx, 5xx），會拋出 httpx.HTTPStatusError
    例如：
    - 401 Unauthorized: Token 無效
    - 400 Bad Request: 請求格式錯誤
    - 500 Internal Server Error: 伺服器錯誤
    
    如果狀態碼是 2xx（成功），不會拋出異常
    """
    resp.raise_for_status()
    
    # ========================================================================
    # 回傳 API 回應內容
    # ========================================================================
    # resp.text: 取得回應的文字內容
    return resp.text


# ============================================================================
# Prefect Task：發送 Slack 通知
# ============================================================================
@task(retries=2, retry_delay_seconds=2)
def notify_slack(message: str) -> Optional[str]:
    """
    發送 Slack Webhook 通知
    
    這個函數使用 Slack Incoming Webhook 發送訊息。
    
    參數：
        message: 要發送的訊息內容
    
    回傳：
        Optional[str]: 
        - 成功：返回 API 回應的文字
        - 失敗或未設定環境變數：返回 None
    
    環境變數：
        SLACK_WEBHOOK: Slack webhook URL
            - 從 Slack App 設定中取得
            - 格式：https://hooks.slack.com/services/...
    
    Slack Webhook 說明：
        - 比 LINE API 更簡單
        - 只需要 POST 到 webhook URL
        - 不需要認證 header
        - 請求體只需要包含訊息內容
    """
    # ========================================================================
    # 取得環境變數
    # ========================================================================
    webhook = os.getenv("SLACK_WEBHOOK")
    
    # ========================================================================
    # 檢查環境變數是否設定
    # ========================================================================
    if not webhook:
        return None
    
    # ========================================================================
    # 發送 HTTP POST 請求到 Slack Webhook
    # ========================================================================
    """
    Slack Webhook 請求格式：
    {
        "text": "BTC price change 3.5%"
    }
    
    比 LINE API 更簡單，只需要訊息內容。
    """
    resp = httpx.post(
        webhook,  # Slack webhook URL
        json={"text": message},  # 訊息內容
        timeout=10.0,  # 10 秒超時
    )
    
    # ========================================================================
    # 檢查 HTTP 回應狀態
    # ========================================================================
    resp.raise_for_status()
    
    # ========================================================================
    # 回傳 API 回應內容
    # ========================================================================
    return resp.text


# ============================================================================
# Prefect Flow：發送通知流程
# ============================================================================
@flow(name="notify")
def send_notifications(df: pd.DataFrame, threshold: float = 3.0) -> List[str]:
    """
    根據漲跌幅閾值發送通知
    
    這個函數檢查每筆資料的漲跌幅，如果超過閾值就發送通知。
    
    參數：
        df: 包含價格和漲跌幅的 DataFrame
        必須包含以下欄位：
        - symbol: 幣種代號
        - change_percent: 漲跌幅百分比
        - timestamp: 時間戳
        
        threshold: 漲跌幅閾值（預設 3.0，即 3%）
        - 如果漲跌幅的絕對值 >= threshold，就發送通知
        - 例如：threshold=3.0，漲幅 3.5% 或跌幅 -3.2% 都會觸發通知
    
    回傳：
        List[str]: 發送的通知訊息列表
    
    通知策略：
        - 支援 LINE 和 Slack 兩種管道
        - 未設定的管道會自動跳過（不會報錯）
        - 使用 fire-and-forget 模式，不阻塞主流程
        - 支援自動重試（Prefect 處理）
    
    fire-and-forget 說明：
        submit() 方法會立即返回，不等待任務完成。
        任務會在背景執行，不會阻塞主流程。
        適合用於通知這種「發送即可，不需要等待結果」的場景。
    """
    # ========================================================================
    # 取得日誌記錄器
    # ========================================================================
    logger = get_run_logger()
    
    # ========================================================================
    # 初始化通知列表
    # ========================================================================
    alerts = []
    
    # ========================================================================
    # 迭代 DataFrame 的每一行
    # ========================================================================
    """
    df.iterrows(): 迭代 DataFrame 的每一行
    
    返回 (index, row) 元組：
    - index: 行的索引（這裡用 _ 忽略）
    - row: 行的資料（Pandas Series）
    
    範例：
        for _, row in df.iterrows():
            row["symbol"]  # 取得 symbol 欄位的值
            row["change_percent"]  # 取得 change_percent 欄位的值
    """
    for _, row in df.iterrows():
        # ====================================================================
        # 檢查漲跌幅是否超過閾值
        # ====================================================================
        """
        abs(): 取得絕對值
        - abs(3.5) = 3.5
        - abs(-3.2) = 3.2
        
        使用絕對值的原因：
        - 漲幅和跌幅都要通知
        - 例如：threshold=3.0
          - 漲幅 3.5% → 觸發通知
          - 跌幅 -3.2% → 觸發通知
          - 漲幅 2.0% → 不觸發
        """
        if abs(row["change_percent"]) >= threshold:
            # ================================================================
            # 建立通知訊息
            # ================================================================
            """
            f-string: 格式化字串（Python 3.6+）
            
            語法：f"文字 {變數} 文字"
            
            範例：
                symbol = "BTC"
                change_percent = 3.5
                timestamp = "2024-01-01T00:00:00Z"
                
                msg = f"{symbol} price change {change_percent:.2f}% at {timestamp}"
                # 結果："BTC price change 3.50% at 2024-01-01T00:00:00Z"
            
            :.2f 說明：
                - .2: 保留 2 位小數
                - f: 浮點數格式
                - 例如：3.5 → "3.50"
            """
            msg = f"{row['symbol']} price change {row['change_percent']:.2f}% at {row['timestamp']}"
            
            # ================================================================
            # 加入通知列表
            # ================================================================
            alerts.append(msg)
            
            # ================================================================
            # 發送通知（fire-and-forget 模式）
            # ================================================================
            """
            submit() 方法說明：
            - 這是 Prefect 的 fire-and-forget 模式
            - 立即返回，不等待任務完成
            - 任務會在背景執行
            - 如果任務失敗，Prefect 會自動重試（根據 @task 設定）
            
            為什麼使用 fire-and-forget？
            - 通知不需要等待結果
            - 不阻塞主流程
            - 即使通知失敗，也不影響資料處理
            
            如果使用普通呼叫（notify_line(msg)）：
            - 會等待通知完成才繼續
            - 如果通知慢或失敗，會影響整個流程
            """
            notify_line.submit(msg)   # 發送到 LINE（如果已設定）
            notify_slack.submit(msg)  # 發送到 Slack（如果已設定）
            
            # ================================================================
            # 記錄警告日誌
            # ================================================================
            logger.warning(msg)
    
    # ========================================================================
    # 回傳通知列表
    # ========================================================================
    return alerts


# ========================================================================
# 主程式入口（用於測試）
# ========================================================================
"""
如果直接執行這個檔案，會使用範例資料進行測試。

使用方式：
    python flows/notify.py
"""
if __name__ == "__main__":
    # 建立範例 DataFrame
    sample = pd.DataFrame(
        [
            {
                "symbol": "BTC",
                "price": 50000,
                "timestamp": pd.Timestamp.utcnow(),  # 當前 UTC 時間
                "change_percent": 3.5,  # 漲幅 3.5%，超過閾值 3.0%
            }
        ]
    )
    
    # 執行通知流程
    result = send_notifications(sample)
    
    # 顯示結果
    print(f"Sent {len(result)} alerts")
