# POE2 通貨行情

每小時從 Grinding Gear Games 官方 Path of Exile 2 通貨交易所 API 抓成交資料，
做成每個商品的 K 線、投資排行、三角套利與買賣價差，並用 GitHub Pages 發佈成網站。

- 網站：由 `.github/workflows/update.yml` 每小時自動更新
- 本機版：Windows 雙擊 `啟動行情.bat`（需要 Python 3.10+），詳見 `使用說明.md`
- 換賽季：修改 `cx.py` 裡 `DEFAULT_CONFIG` 的 `league` 與 `backfill_from`

本工具為個人用途，非 Grinding Gear Games 官方產品，不構成投資建議。
圖表使用 TradingView Lightweight Charts™（Apache 2.0）。
