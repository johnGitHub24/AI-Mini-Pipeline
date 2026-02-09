# 🎨 Prefect UI 啟動指南

## ✅ 是的，Prefect 有 UI！

Prefect 3.x 提供了圖形化介面（UI），可以視覺化查看 Flow 的執行狀態。

---

## 🚀 快速啟動（3 步驟）

### 步驟 1：啟動 Prefect Server

在**終端視窗 1**中執行：

```bash
cd D:\MCP\AI Mini Pipeline
prefect server start
```

**你會看到類似訊息**：
```
Starting Prefect server...
The Prefect UI is available at http://127.0.0.1:4200
```

**重要**：讓這個終端視窗保持運行，不要關閉！

---

### 步驟 2：打開 Prefect UI

有兩種方式：

#### 方式 A：自動打開瀏覽器（推薦）

在**新的終端視窗 2**中執行：

```bash
cd D:\MCP\AI Mini Pipeline
prefect dashboard open
```

這會自動在瀏覽器中打開 Prefect UI。

#### 方式 B：手動打開瀏覽器

直接訪問：
```
http://127.0.0.1:4200
```

或

```
http://localhost:4200
```

---

### 步驟 3：執行 Flow

在**終端視窗 3**中執行：

```bash
cd D:\MCP\AI Mini Pipeline
python flows/pipeline.py
```

**現在回到 Prefect UI 瀏覽器**，你應該可以看到：
- ✅ Flow 執行記錄
- ✅ Task 執行狀態
- ✅ 執行日誌
- ✅ 執行時間

---

## 📋 完整操作流程圖

```
終端 1: prefect server start
    ↓
等待看到 "The Prefect UI is available at..."
    ↓
終端 2: prefect dashboard open
    ↓
瀏覽器自動打開 http://127.0.0.1:4200
    ↓
終端 3: python flows/pipeline.py
    ↓
在瀏覽器中查看 Flow 執行結果
```

---

## 🎯 Prefect UI 功能

在 Prefect UI 中，你可以：

1. **Flow Runs（Flow 執行記錄）**
   - 查看所有 Flow 的執行歷史
   - 查看執行狀態（成功/失敗）
   - 查看執行時間

2. **Flow Run Details（執行詳情）**
   - 點擊單個 Flow Run 查看詳細資訊
   - 查看每個 Task 的執行狀態
   - 查看執行日誌
   - 查看錯誤訊息（如果有）

3. **Flows（Flow 定義）**
   - 查看已註冊的 Flow
   - 查看 Flow 的結構

4. **Deployments（部署）**
   - 查看部署配置
   - 管理排程

---

## ❓ 常見問題

### Q1: 為什麼看不到 Flow？

**原因**：你可能是先執行了 Flow，後啟動 Server。

**解決**：
1. **先啟動 Server**（終端 1）：`prefect server start`
2. **再執行 Flow**（終端 3）：`python flows/pipeline.py`

**順序很重要！**

---

### Q2: Server 啟動後沒有看到 UI 訊息？

**檢查**：
1. 訪問 `http://127.0.0.1:4200` 看看是否能打開
2. 使用 `prefect dashboard open` 命令

---

### Q3: 如何停止 Server？

在運行 Server 的終端視窗中按 `Ctrl+C`

---

### Q4: 端口 4200 被占用？

**解決**：
```bash
# 檢查端口占用
netstat -ano | findstr :4200

# 或使用其他端口（需要設定環境變數）
set PREFECT_UI_PORT=4201
prefect server start
```

---

## 🎬 實際操作示範

### 第一次使用

```bash
# === 終端 1：啟動 Server ===
cd D:\MCP\AI Mini Pipeline
prefect server start

# 等待看到：
# "The Prefect UI is available at http://127.0.0.1:4200"
# 讓這個終端保持運行！

# === 終端 2：打開 UI ===
cd D:\MCP\AI Mini Pipeline
prefect dashboard open

# 瀏覽器會自動打開 Prefect UI

# === 終端 3：執行 Flow ===
cd D:\MCP\AI Mini Pipeline
python flows/pipeline.py

# 回到瀏覽器，點擊 "Flow Runs" 或 "Runs"
# 你應該可以看到剛才執行的 Flow！
```

---

## 📸 預期看到的畫面

在 Prefect UI 中，你應該看到：

1. **主頁面**：
   - 左側選單：Flow Runs, Flows, Deployments 等
   - 中間：Flow 執行列表
   - 右側：執行詳情

2. **Flow Run 列表**：
   - Flow 名稱：`mini-crypto-pipeline`
   - 狀態：`Completed`（成功）或 `Failed`（失敗）
   - 執行時間
   - 點擊可以查看詳情

3. **Flow Run 詳情**：
   - Task 列表：`fetch_prices`, `process_data`, `save_to_db`, `send_notifications`
   - 每個 Task 的狀態
   - 執行日誌

---

## ✅ 檢查清單

- [ ] Prefect Server 是否正在運行？（終端 1）
- [ ] 是否訪問了 `http://127.0.0.1:4200`？
- [ ] 是否在 Server 啟動**之後**執行 Flow？
- [ ] 瀏覽器中是否看到 Flow Runs？

---

## 🆘 還是有問題？

如果還是看不到 Flow，請：

1. **確認 Server 正在運行**：
   ```bash
   # 檢查端口
   netstat -ano | findstr :4200
   ```

2. **重新啟動**：
   ```bash
   # 停止 Server（Ctrl+C）
   # 重新啟動
   prefect server start
   ```

3. **檢查 Prefect 版本**：
   ```bash
   prefect version
   ```
   應該顯示 `3.6.5` 或更高版本

4. **查看 Server 日誌**：
   在 Server 運行的終端中查看錯誤訊息

---

**現在試試看：按照上面的步驟，你應該就能看到 Prefect UI 了！** 🎉

























