# MoviePilot 資料庫瘦身清理 (`DbPruner`)

MoviePilot v3 專用插件，針對長期運行後容易膨脹至數 GB 的 SQLite 資料庫日誌／稽核表進行安全分批清理，並自動執行 `WAL` 檢查點、`VACUUM` 壓縮與 `ANALYZE` 最佳化，避免資料庫備份過慢與讀寫卡頓。

## 功能特色

- **分級安全清理策略**：
  - **高成長日誌表（預設保留 7 天）**：清理已完成或非執行中的 `subscribeactivity`、`outboxmessage`（此兩表長期累積往往佔整體 DB 80% 以上空間）。
  - **一般日誌／稽核表（預設保留 30 天）**：清理 `message`、`agentchat`、已完成之 `subscriptionsearchbatch`／`subscriptionsearchtask`、`transfersettlementreceipt` 與已完成之 `transferexecutionstep`。
  - **可選歷史表（預設關閉，若開啟則預設保留 180 天）**：可依需求選擇清理舊的 `transferhistory` 與 `siteuserdata`。
- **分批刪除 + 執行緒保護**：每次以 `5000` 筆為批次送出（搭配 `busy_timeout = 60s`），避免長時間鎖死資料庫或影響進行中的訂閱與通知寫入。
- **空間完整回收**：支援刪除後自動執行 `PRAGMA wal_checkpoint(TRUNCATE)`、`VACUUM` 與 `ANALYZE`。
- **試跑預覽模式（Dry-Run）**：開啟後僅統計各資料表將被清理的筆數，不實際刪除或執行壓縮，方便先確認影響範圍。
- **排程與手動控制**：預設每週日凌晨 `04:30`（`30 4 * * 0`，於每日 03:00 自動備份之後）執行，亦可手動「立即執行一次」，並於插件頁即時檢視 `user.db` 體積、前 5 大資料表與最近 20 次清理紀錄。

## 安裝方式

於 MoviePilot **設定 → 系統 → 進階設定 → 插件市場倉庫 (`PLUGIN_MARKET`)** 加入：

```text
https://github.com/fAfaqewfqaf/MoviePilot-DbPruner/
```

接著前往 **插件 → 插件市場** 搜尋 **「資料庫瘦身清理」** 並安裝啟用即可。
