# 🚀 AI Mini Pipeline - 加密貨幣價格監控管道

一個使用 **Prefect** 工作流框架建立的加密貨幣價格監控管道專案，展示現代 Python 資料處理管道的設計模式。

## 📋 專案簡介

這個專案實現了一個完整的資料處理管道，從 API 抓取資料到儲存和通知，展示了：

- 🔄 **工作流編排**：使用 Prefect 管理複雜的資料處理流程
- ⚡ **非同步程式設計**：併發抓取多個幣種的價格
- ✅ **資料驗證**：使用 Pydantic 確保資料品質
- 📊 **資料處理**：使用 Pandas 計算和分析
- 💾 **資料持久化**：使用 SQLAlchemy ORM 儲存資料
- 📱 **即時通知**：根據閾值發送 LINE/Slack 通知

## 🎯 主要功能

1. **併發抓取價格**
   - 從 Binance API 抓取 BTC/ETH 價格
   - 失敗時自動降級到 CoinGecko API
   - 非同步併發執行，速度快

2. **資料驗證和處理**
   - 使用 Pydantic 驗證資料格式
   - 計算漲跌幅百分比
   - 統一時間格式（UTC）

3. **資料庫儲存**
   - 使用 SQLAlchemy ORM
   - 自動管理資料庫連線
   - 支援 SQLite（可切換到其他資料庫）

4. **智慧通知**
   - 根據漲跌幅閾值觸發通知
   - 支援 LINE 和 Slack 兩種管道
   - fire-and-forget 模式，不阻塞主流程

## 🏗️ 專案結構

```
AI_Mini_Pipeline/
├── flows/                    # 工作流程模組
│   ├── pipeline.py          # 主流程編排 ⭐
│   ├── fetch_prices.py      # 價格抓取（非同步）
│   ├── process_data.py      # 資料處理
│   ├── save_to_db.py        # 資料庫儲存
│   └── notify.py             # 通知發送
├── models/                   # 資料模型
│   └── price_schema.py      # Pydantic 驗證模型
├── db/                       # 資料庫設定
│   └── database.py          # SQLAlchemy ORM
├── tests/                    # 測試檔案
├── docs/                     # 文件
├── requirements.txt          # 依賴套件
└── 快速學習路徑.md           # 學習指南 ⭐
```

## 🚀 快速開始

### 1. 安裝依賴

```bash
pip install -r requirements.txt
```

### 2. 設定環境變數（可選）

```bash
# LINE 通知（可選）
export LINE_CHANNEL_TOKEN="your_token"
export LINE_USER_ID="your_user_id"

# Slack 通知（可選）
export SLACK_WEBHOOK="your_webhook_url"
```

### 3. 執行管道

```bash
# 方式 1：直接執行
python flows/pipeline.py

# 方式 2：模組方式
python -m flows.pipeline
```

### 4. 查看結果

- 資料會儲存到 `prices.sqlite`
- 如果漲跌幅超過 3%，會發送通知（如果已設定）

## 📚 學習資源

### 🎓 初學者必讀

1. **[快速學習路徑.md](快速學習路徑.md)** ⭐ **先看這個！**
   - 7 個階段的詳細學習指南
   - Library 介紹和程式技巧
   - 預估時間：2-3 小時

2. **程式碼註解**
   - 所有 Python 檔案都有詳細的中文註解
   - 解釋每個語法和概念
   - 適合初學者學習

### 📖 推薦閱讀順序

```
1. 快速學習路徑.md          ← 了解整體架構和學習路徑
2. flows/pipeline.py         ← 主流程（了解整體運作）
3. flows/fetch_prices.py    ← 非同步程式設計
4. flows/process_data.py    ← 資料處理
5. flows/save_to_db.py      ← 資料庫操作
6. flows/notify.py           ← 通知機制
```

## 🛠️ 使用的技術

### 核心框架
- **Prefect 2.10+** - 工作流編排框架

### 資料處理
- **Pandas 2.2+** - 資料分析和處理
- **Pydantic 2.8+** - 資料驗證

### 資料庫
- **SQLAlchemy 2.0+** - ORM 框架
- **SQLite** - 輕量級資料庫（可切換）

### HTTP 請求
- **httpx 0.27+** - 現代化 HTTP 客戶端（支援非同步）

### Python 特性
- **asyncio** - 非同步程式設計
- **typing** - 型別提示

## 🎓 學習重點

### 1. Prefect 工作流
- `@flow` 裝飾器定義工作流程
- `@task` 裝飾器定義任務（可重試、可快取）
- 自動日誌記錄和監控

### 2. 非同步程式設計
- `async/await` 語法
- `asyncio.run()` 和 `asyncio.gather()`
- 併發執行提高效率

### 3. 資料處理
- Pandas DataFrame 操作
- 資料驗證（Pydantic）
- 時間處理和計算

### 4. 資料庫操作
- SQLAlchemy ORM
- 上下文管理器（`with` 語句）
- 事務管理

## 📊 資料流程

```
API 抓取（Binance/CoinGecko）
    ↓
資料驗證（Pydantic）
    ↓
資料處理（Pandas）
    ↓
計算漲跌幅
    ↓
資料庫儲存（SQLite）
    ↓
通知檢查（LINE/Slack）
```

## 🔧 擴充建議

- [ ] 新增更多幣種
- [ ] 新增更多資料來源
- [ ] 新增資料視覺化
- [ ] 使用 Prefect UI 監控
- [ ] 新增排程功能
- [ ] 新增更多通知管道（Email、Telegram）

## 📝 授權

本專案僅供學習使用。

---

**開始學習**：打開 [快速學習路徑.md](快速學習路徑.md) 開始你的學習之旅！🚀

























