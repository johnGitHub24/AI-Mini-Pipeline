# 🔍 如何查看 Prefect Flow

## 問題說明

從你的輸出可以看到：
```
18:29:24.976 | INFO    | prefect - Starting temporary server on http://127.0.0.1:8666
```

這表示 Prefect 啟動了**臨時伺服器**，但這**不是 Prefect UI**。

## 解決方案

### 方法 1：啟動 Prefect UI（推薦）⭐

**注意**：你使用的是 **Prefect 3.6.5**，UI 啟動方式與 Prefect 2.x 不同。

#### 步驟 1：啟動 Prefect Server 和 UI

在**新的終端視窗**中執行：

```bash
# Windows PowerShell
cd D:\MCP\AI Mini Pipeline
prefect server start
```

**Prefect 3.x 會自動啟動 UI**，你會看到類似訊息：
```
The Prefect UI is available at http://127.0.0.1:4200
```

#### 步驟 2：訪問 Prefect UI

打開瀏覽器，訪問：

```
http://127.0.0.1:4200
```

或

```
http://localhost:4200
```

**如果看不到 UI 訊息**，可以手動啟動：

```bash
# 啟動 Prefect UI（單獨啟動）
prefect ui start
```

預設端口是 **4200**。

#### 步驟 3：執行 Flow

在**另一個終端視窗**中執行你的 Flow：

```bash
cd D:\MCP\AI Mini Pipeline
python flows/pipeline.py
```

現在你應該可以在 Prefect UI 中看到：
- ✅ Flow 執行記錄
- ✅ Task 執行狀態
- ✅ 執行日誌
- ✅ 執行時間和結果

---

### 方法 2：使用 Prefect Cloud（可選）

如果你有 Prefect Cloud 帳號：

```bash
# 登入 Prefect Cloud
prefect cloud login

# 設定 API key
prefect cloud workspace set --workspace your-workspace
```

---

### 方法 3：查看臨時伺服器的 API（進階）

臨時伺服器在 `http://127.0.0.1:8666`，你可以：

1. **使用 API 查看 Flow**：

```bash
# 查看所有 Flow Runs
curl http://127.0.0.1:8666/api/flow_runs
```

2. **使用 Python 查看**：

```python
from prefect import get_client

async with get_client() as client:
    flow_runs = await client.read_flow_runs()
    for run in flow_runs:
        print(f"Flow: {run.name}, Status: {run.state_type}")
```

---

## 常見問題

### Q1: 為什麼看不到 Flow？

**原因**：
- Prefect UI 沒有啟動
- Flow 沒有正確註冊到 Prefect Server
- 使用了臨時伺服器（ephemeral server，沒有持久化）

**解決**：
- 啟動 Prefect Server：`prefect server start`（Prefect 3.x 會自動啟動 UI）
- 訪問 UI：`http://127.0.0.1:4200`
- 確保在 Server 啟動**之後**再執行 Flow

---

### Q2: 如何確認 Prefect Server 正在運行？

檢查端口是否被占用：

```bash
# Windows PowerShell
netstat -ano | findstr :4200

# 或
netstat -ano | findstr :8666
```

---

### Q3: 如何停止 Prefect Server？

在運行 Prefect Server 的終端視窗中按 `Ctrl+C`

---

### Q4: Flow 執行了但 UI 中看不到？

**可能原因**：
1. Flow 執行時 Prefect Server 沒有運行
2. Flow 沒有正確註冊

**解決方法**：

```bash
# 1. 確保 Prefect Server 正在運行
prefect server start

# 2. 在另一個終端執行 Flow
python flows/pipeline.py

# 3. 檢查 Flow 是否註冊
prefect flow ls
```

---

## 完整操作流程

### 第一次使用（Prefect 3.x）

```bash
# 1. 啟動 Prefect Server（終端 1）
cd D:\MCP\AI Mini Pipeline
prefect server start

# 2. 等待看到 "The Prefect UI is available at http://127.0.0.1:4200"
#    （Prefect 3.x 會自動啟動 UI）

# 3. 打開瀏覽器訪問 http://127.0.0.1:4200

# 4. 執行 Flow（終端 2，新的終端視窗）
cd D:\MCP\AI Mini Pipeline
python flows/pipeline.py

# 5. 在 Prefect UI 中查看執行結果
#    點擊 "Flow Runs" 或 "Runs" 標籤
```

**重要**：必須先啟動 Prefect Server，再執行 Flow，否則 Flow 會使用臨時伺服器，不會出現在 UI 中。

---

## Prefect UI 功能

在 Prefect UI 中，你可以：

1. **Flow Runs** - 查看所有 Flow 執行記錄
2. **Flow Run Details** - 查看單次執行的詳細資訊
   - Task 執行狀態
   - 執行日誌
   - 執行時間
   - 錯誤訊息（如果有）
3. **Flow** - 查看已註冊的 Flow
4. **Deployments** - 查看部署配置
5. **Work Queues** - 查看工作佇列

---

## 快速檢查清單

- [ ] Prefect Server 是否正在運行？
- [ ] 瀏覽器是否訪問了 `http://127.0.0.1:4200`？
- [ ] Flow 是否在 Prefect Server 運行後執行？
- [ ] 是否有錯誤訊息？

---

## 需要幫助？

如果還是看不到 Flow，請檢查：

1. **Prefect 版本**：
   ```bash
   prefect version
   ```
   應該顯示 `2.10.0` 或更高版本

2. **檢查日誌**：
   查看終端中的錯誤訊息

3. **重新啟動**：
   ```bash
   # 停止所有 Prefect 進程
   # 然後重新啟動
   prefect server start
   ```

---

**現在試試看：啟動 Prefect Server，然後執行 Flow，應該就能在 UI 中看到了！** 🚀

