# ⚡ 快速啟動 Prefect UI（1 分鐘）

## ✅ 是的，Prefect 有 UI！

---

## 🚀 3 個步驟就能看到 Flow

### 步驟 1：啟動 Server（終端 1）

```bash
cd D:\MCP\AI Mini Pipeline
prefect server start
```

**等待看到**：
```
The Prefect UI is available at http://127.0.0.1:4200
```

**重要**：讓這個終端保持運行！

---

### 步驟 2：打開瀏覽器（終端 2）

```bash
cd D:\MCP\AI Mini Pipeline
prefect dashboard open
```

**或手動訪問**：`http://127.0.0.1:4200`

---

### 步驟 3：執行 Flow（終端 3）

```bash
cd D:\MCP\AI Mini Pipeline
python flows/pipeline.py
```

**回到瀏覽器**，點擊 **"Flow Runs"** 或 **"Runs"**，就能看到你的 Flow 了！

---

## ⚠️ 重要提醒

**順序很重要**：
1. ✅ **先**啟動 Server
2. ✅ **再**執行 Flow

如果順序錯了，Flow 會使用臨時伺服器，不會出現在 UI 中。

---

## 🎯 在 UI 中你會看到

- Flow 執行列表
- 每個 Task 的狀態
- 執行日誌
- 執行時間
- 錯誤訊息（如果有）

---

**就是這麼簡單！現在試試看吧！** 🎉

























