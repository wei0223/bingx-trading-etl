# 📊 BingX 交易資料 ETL 系統

本專案為一個以 Python 開發的 ETL（Extract, Transform, Load）資料處理流程，
用於從 BingX Standard Futures API 擷取交易資料，並寫入 MySQL 資料庫，供後續分析與應用。

---

## 🚀 專案介紹

此專案主要實現：

- 自動抓取交易所訂單資料（Orders）
- 同步持倉資料（Positions）
- 模擬未成交訂單（Open Orders）
- 建立可持續更新的資料庫

並透過 ETL 流程設計，實現「增量更新」與「高效資料同步」。

---

## ⚙️ 使用技術

- Python
- MySQL
- REST API（BingX）
- requests
- PyMySQL
- dotenv

---

## 🔄 資料流程（Data Pipeline）

BingX API → 資料擷取 → 資料轉換 → MySQL資料庫（Upsert）

---

## ✨ 核心功能

### 🔹 增量資料同步（Incremental Sync）
- 使用 `etl_state` 紀錄最後同步時間
- 避免每次全量抓取
- 提升效能與實務可用性

---

### 🔹 滑動時間窗口（Sliding Window）
- 依時間區間分段抓取資料（最多7天）
- 避免 API 限制與資料過大問題

---

### 🔹 API 重試與退避機制（Retry & Backoff）
- 自動處理 API 429（速率限制）
- 自動重試 5xx 錯誤
- 提升系統穩定性

---

### 🔹 批次寫入資料庫（Batch Upsert）
- 使用 `executemany` 批次寫入
- 降低 DB 負載，提高效率

---

### 🔹 Open Orders 模擬
- 透過 `allOrders` 重建未成交訂單
- 自動去重（取最新 updateTime）

---

### 🔹 最近資料回刷（Tail Rescan）
- 重新抓取近期資料
- 修正訂單狀態變化（如 NEW → FILLED）

---

## 📁 專案結構

.
├── bingx_standard_etl.py   # ETL 主程式
├── schema.sql              # 資料庫結構
├── .env.example            # 環境變數範例

---

## 🛠️ 使用方式

### 1️⃣ 下載專案

git clone https://github.com/你的帳號/你的repo.git
cd 你的repo

---

### 2️⃣ 安裝套件

pip install -r requirements.txt

---

### 3️⃣ 設定環境變數

複製 `.env.example`：

cp .env.example .env

填入你的資訊：

BINGX_API_KEY=你的API_KEY
BINGX_SECRET=你的SECRET
MYSQL_HOST=localhost
MYSQL_USER=root
MYSQL_PWD=你的密碼
MYSQL_DB=你的資料庫

---

### 4️⃣ 建立資料庫

mysql -u root -p 你的資料庫 < schema.sql

---

### 5️⃣ 執行程式

python bingx_standard_etl.py

---

## 📌 注意事項

- `.env` 不應上傳至 GitHub（避免洩漏敏感資訊）
- 本專案為個人作品集用途
- 請勿公開 API Key

---

## 🎯 未來優化方向

- 模組化架構（拆分為多檔案）
- 加入 logging 系統（log file / structured logging）
- 串接視覺化工具（Power BI / Streamlit）
- 排程系統（Airflow / cron）

---

## 👤 作者

此專案為個人資料工程（Data Engineering）作品，用於展示 ETL 流程設計與 API 整合能力。
