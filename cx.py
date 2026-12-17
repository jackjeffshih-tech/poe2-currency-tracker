# -*- coding: utf-8 -*-
"""
POE2 通貨行情系統
- 每小時從 GGG 官方通貨交易所 API 抓資料（免登入）
- 存進 SQLite，算出每個商品的每小時 K 線（以崇高石計價）
- 找出上漲趨勢商品、三角套利、買賣價差
- 內建網頁儀表板 http://127.0.0.1:8765

用法：
  python cx.py run        # 收集資料 + 開儀表板（平常用這個）
  python cx.py collect    # 只補抓資料到最新，抓完就結束
  python cx.py serve      # 只開儀表板，不抓資料
  python cx.py rebuild    # 用已存的原始資料重算全部 K 線
  python cx.py build site # 補抓 + 輸出靜態網站到 site/（GitHub Actions 用）
"""
import calendar
import gzip
import json
import math
import os
import re
import sqlite3
import sys
import threading
import time
import traceback
import urllib.parse
import urllib.error
import urllib.request
import webbrowser
from datetime import datetime, timezone
from html import unescape as html_unescape
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
WEB_DIR = os.path.join(HERE, "web")
DB_PATH = os.path.join(HERE, "data", "cx.db")
LOG_PATH = os.path.join(HERE, "data", "cx.log")
CONFIG_PATH = os.path.join(HERE, "config.json")

API = "https://web.poecdn.com/api/currency-exchange/poe2/{}"
UA = "poe2-cx-local/1.0 (personal hourly price tracker)"

EXALT = "Metadata/Items/Currency/CurrencyAddModToRare"
DIVINE = "Metadata/Items/Currency/CurrencyModValues"
CHAOS = "Metadata/Items/Currency/CurrencyRerollRare"
ANCHORS = [EXALT, DIVINE, CHAOS]
MODEL_VERSION = "3"
NAMES_VERSION = "2"  # 名稱來源有更新時遞增，會重抓全部商品名稱
EE2_NAMES = ("https://raw.githubusercontent.com/Kvan7/Exiled-Exchange-2/master/"
             "renderer/public/data/cmn-Hant/items.ndjson")  # 價格計算方式改版時遞增，會自動用已存的原始資料重算 K 線

DEFAULT_CONFIG = {
    "league": "Conquerors of Wraeclast",
    "backfill_from": "2026-12-11T00:00:00Z",
    "port": 8765,
    "open_browser": True,
    "request_delay_sec": 1.0,
    # 套利 / 價差門檻
    "arb_min_profit_pct": 2.0,
    "arb_min_leg_volume_ex": 100,
    "spread_min_volume_ex": 200,
    # 投資排行最低流動性（24 小時成交額，崇高石）
    "invest_min_volume_24h_ex": 300,
}

_write_lock = threading.Lock()


# ----------------------------------------------------------------- 共用工具
def load_config():
    cfg = dict(DEFAULT_CONFIG)
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg.update(json.load(f))
    else:
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(DEFAULT_CONFIG, f, ensure_ascii=False, indent=2)
    return cfg


def log(msg):
    line = "[{}] {}".format(datetime.now().strftime("%Y-%m-%d %H:%M:%S"), msg)
    try:
        print(line, flush=True)
    except Exception:
        pass
    try:
        os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
        if os.path.exists(LOG_PATH) and os.path.getsize(LOG_PATH) > 5_000_000:
            os.replace(LOG_PATH, LOG_PATH + ".old")
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def iso_to_ts(s):
    return calendar.timegm(time.strptime(s.replace("Z", ""), "%Y-%m-%dT%H:%M:%S"))


def http_get(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            data = gzip.decompress(data)
        return data


def http_json(url, timeout=60):
    return json.loads(http_get(url, timeout).decode("utf-8"))


# ----------------------------------------------------------------- 資料庫
SCHEMA = """
CREATE TABLE IF NOT EXISTS market (
  ts INTEGER NOT NULL, a TEXT NOT NULL, b TEXT NOT NULL,
  vol_a REAL, vol_b REAL,
  lo_a REAL, lo_b REAL, hi_a REAL, hi_b REAL,
  lst_a REAL, lst_b REAL, hst_a REAL, hst_b REAL,
  PRIMARY KEY (ts, a, b)
);
CREATE INDEX IF NOT EXISTS market_a ON market(a, ts);
CREATE INDEX IF NOT EXISTS market_b ON market(b, ts);
CREATE TABLE IF NOT EXISTS candle (
  item TEXT NOT NULL, ts INTEGER NOT NULL,
  o REAL, h REAL, l REAL, c REAL, vol_ex REAL,
  PRIMARY KEY (item, ts)
);
CREATE INDEX IF NOT EXISTS candle_ts ON candle(ts);
CREATE TABLE IF NOT EXISTS hour_done (ts INTEGER PRIMARY KEY, n INTEGER);
CREATE TABLE IF NOT EXISTS state (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS item (
  id TEXT PRIMARY KEY, en TEXT, zh TEXT, icon TEXT, cat TEXT
);
"""


def db_connect():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=60, check_same_thread=False)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.executescript(SCHEMA)
    return con


def state_get(con, k, default=None):
    r = con.execute("SELECT v FROM state WHERE k=?", (k,)).fetchone()
    return r[0] if r else default


def state_set(con, k, v):
    con.execute("INSERT OR REPLACE INTO state(k,v) VALUES(?,?)", (k, str(v)))


# ----------------------------------------------------------------- K 線計算
def _ratio_price(ratio_anchor, ratio_x, p_anchor):
    if ratio_anchor and ratio_x and ratio_anchor > 0 and ratio_x > 0:
        return ratio_anchor / ratio_x * p_anchor
    return None


def compute_hour_prices(rows):
    """rows: list of market tuples (a,b,vol_a,vol_b,lo_a,lo_b,hi_a,hi_b,...)
    回傳 {item: (vwap_ex, high, low, vol_ex)}，以崇高石計價。"""
    by_item = {}
    for r in rows:
        a, b = r[0], r[1]
        by_item.setdefault(a, []).append(r)
        by_item.setdefault(b, []).append(r)

    known = {EXALT: 1.0}

    def routes_for(x):
        out = []  # (price, weight_ex, implied_prices)
        for r in by_item.get(x, []):
            a, b, va, vb, loa, lob, hia, hib = r[:8]
            if a == x:
                other, vx, vo, lx, lo_, hx, ho = b, va, vb, loa, lob, hia, hib
            else:
                other, vx, vo, lx, lo_, hx, ho = a, vb, va, lob, loa, hib, hia
            if other not in known or not vx or not vo or vx <= 0 or vo <= 0:
                continue
            pa = known[other]
            p = vo / vx * pa
            w = vo * pa
            implied = [q for q in (_ratio_price(lo_, lx, pa), _ratio_price(ho, hx, pa)) if q]
            out.append((p, w, implied, other))
        return out

    result = {}

    def settle(x):
        rs = routes_for(x)
        if not rs:
            return False
        wsum = sum(r_[1] for r_ in rs)
        if wsum <= 0:
            return False
        # 優先用跟崇高石直接交易的市場（最主要的計價貨幣）；
        # 沒有或量太小時，才用成交額最大的那條換算路線，避免冷門市場的怪價格把均價拉歪
        biggest = max(rs, key=lambda r_: r_[1])
        direct = [r_ for r_ in rs if r_[3] == EXALT and r_[1] >= 20 and r_[1] >= 0.3 * biggest[1]]
        best = direct[0] if direct else biggest
        p = best[0]
        imps = [q for r_ in rs for q in r_[2] if p / 2 <= q <= p * 2]
        hi = max(imps + [p])
        lo = min(imps + [p])
        result[x] = (p, hi, lo, wsum)
        return True

    # 先定神聖石、混沌石（只用崇高石直接市場）
    for anchor in (DIVINE, CHAOS):
        if settle(anchor):
            known[anchor] = result[anchor][0]
    # 其他所有商品：透過 崇高 / 神聖 / 混沌 市場加權平均
    for x in by_item:
        if x in ANCHORS:
            continue
        settle(x)
    # 崇高石本身的成交額
    ex_vol = sum(w for x, (_, _, _, w) in result.items())
    result[EXALT] = (1.0, 1.0, 1.0, ex_vol)
    return result


def build_candles_for_hour(con, ts):
    rows = con.execute(
        "SELECT a,b,vol_a,vol_b,lo_a,lo_b,hi_a,hi_b FROM market WHERE ts=?", (ts,)
    ).fetchall()
    prices = compute_hour_prices(rows)
    out = []
    for item, (c, h, l, v) in prices.items():
        hist = con.execute(
            "SELECT c, vol_ex FROM candle WHERE item=? AND ts<? AND ts>=? ORDER BY ts DESC",
            (item, ts, ts - 24 * 3600),
        ).fetchall()
        o = hist[0][0] if hist and hist[0] else c
        if len(hist) >= 4:
            # 小量的離譜成交（相對近期中位數差 2.5 倍以上、成交額又低於平常）不採用，沿用前一小時價格
            med_c = sorted(x[0] for x in hist[:6])[len(hist[:6]) // 2]
            med_v = sorted(x[1] for x in hist)[len(hist) // 2]
            if med_c > 0 and (c > med_c * 2.5 or c < med_c / 2.5) and v < med_v:
                c = o
            band_lo, band_hi = med_c / 2.5, med_c * 2.5
            h = min(h, band_hi)
            l = max(l, band_lo)
        out.append((item, ts, o, max(h, o, c), min(l, o, c), c, v))
    con.execute("DELETE FROM candle WHERE ts=?", (ts,))
    con.executemany("INSERT INTO candle VALUES (?,?,?,?,?,?,?)", out)
    return len(out)


# ----------------------------------------------------------------- 收集器
def ingest(con, ts, markets, league):
    rows = []
    for m in markets:
        if m.get("league") != league:
            continue
        pair = m.get("market_pair") or m.get("market_id", "").split("|")
        if len(pair) != 2:
            continue
        a, b = pair
        g = lambda key, k: (m.get(key) or {}).get(k)
        rows.append((
            ts, a, b,
            g("volume_traded", a), g("volume_traded", b),
            g("lowest_ratio", a), g("lowest_ratio", b),
            g("highest_ratio", a), g("highest_ratio", b),
            g("lowest_stock", a), g("lowest_stock", b),
            g("highest_stock", a), g("highest_stock", b),
        ))
    with _write_lock:
        con.execute("DELETE FROM market WHERE ts=?", (ts,))
        con.executemany("INSERT OR REPLACE INTO market VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        n = build_candles_for_hour(con, ts)
        con.execute("INSERT OR REPLACE INTO hour_done VALUES (?,?)", (ts, len(rows)))
        con.commit()
    return len(rows), n


def collect_until_current(con, cfg, stop_event=None, max_seconds=None):
    """從上次停下的時間一路抓到最新。回傳新抓到的小時數。"""
    league = cfg["league"]
    t0 = time.time()
    nid = state_get(con, "next_id")
    if nid is None:
        nid = iso_to_ts(cfg["backfill_from"])
    nid = int(nid)
    got = 0
    fails = 0
    while not (stop_event and stop_event.is_set()):
        if max_seconds and time.time() - t0 > max_seconds:
            log("達到本次執行時間上限，下次再繼續補抓")
            break
        try:
            data = http_json(API.format(nid))
            fails = 0
        except urllib.error.HTTPError as e:
            if e.code == 404:
                break  # 這一小時官方還沒出資料，已追到最新
            fails += 1
            log("抓取失敗 {}：{}（稍後重試）".format(nid, e))
            if max_seconds and fails >= 5:
                break
            time.sleep(30)
            continue
        except Exception as e:
            fails += 1
            log("抓取失敗 {}：{}（稍後重試）".format(nid, e))
            if max_seconds and fails >= 5:
                break
            time.sleep(30)
            continue
        nxt = int(data.get("next_change_id") or nid)
        if nxt <= nid:
            break  # 已追到最新
        nm, nc = ingest(con, nid, data.get("markets") or [], league)
        with _write_lock:
            state_set(con, "next_id", nxt)
            state_set(con, "last_ok", int(time.time()))
            con.commit()
        got += 1
        log("已存 {} UTC：{} 個交易對、{} 個商品".format(
            datetime.fromtimestamp(nid, timezone.utc).strftime("%m-%d %H:00"), nm, nc))
        nid = nxt
        time.sleep(float(cfg.get("request_delay_sec", 1.0)))
    if got:
        invalidate_cache()
    return got


def collector_loop(cfg, stop_event):
    con = db_connect()
    ensure_model(con)
    last_names = 0
    while not stop_event.is_set():
        try:
            got = collect_until_current(con, cfg, stop_event)
            if got or time.time() - last_names > 24 * 3600:
                refresh_names(con)
                last_names = time.time()
        except Exception:
            log("收集器錯誤：\n" + traceback.format_exc())
        # 下一筆資料在下個整點後才會出來，整點過 5 分再試；沒出來就每 10 分鐘再試
        now = time.time()
        nxt = (int(now) // 3600 + 1) * 3600 + 300
        wait = min(nxt - now, 600) if got == 0 else nxt - now
        stop_event.wait(max(60, wait))


# ----------------------------------------------------------------- 商品名稱（英文 + 繁中 + 圖示）
def _icon_path(url):
    """官方圖示網址裡有一段 base64，解開後是遊戲內的美術路徑（例如 .../Lineage/VoranasSiege）"""
    import base64
    try:
        seg = url.split("/gen/image/", 1)[1].split("/", 1)[0]
        seg += "=" * (-len(seg) % 4)
        return base64.urlsafe_b64decode(seg).decode("utf-8", "ignore")
    except Exception:
        return ""


def refresh_names(con):
    new_ids = [r[0] for r in con.execute(
        "SELECT DISTINCT item FROM candle WHERE item NOT IN (SELECT id FROM item)")]
    retry = time.time() - float(state_get(con, "names_try", 0) or 0) > 24 * 3600
    ids = new_ids
    if state_get(con, "names_version") != NAMES_VERSION:
        ids = [r[0] for r in con.execute("SELECT DISTINCT item FROM candle")]
    elif retry:
        ids = [r[0] for r in con.execute(
            "SELECT DISTINCT item FROM candle WHERE item NOT IN "
            "(SELECT id FROM item WHERE zh IS NOT NULL AND zh<>'')")]
    if not ids:
        return
    with _write_lock:
        state_set(con, "names_try", int(time.time()))
        state_set(con, "names_version", NAMES_VERSION)
        con.commit()
    log("更新商品名稱：{} 個".format(len(ids)))
    en_by_id = {}
    try:
        base = http_json("https://repoe-fork.github.io/poe2/base_items.min.json", 120)
        for k, v in base.items():
            if v.get("name"):
                en_by_id[k] = v["name"]
    except Exception as e:
        log("英文名稱下載失敗：{}".format(e))

    # 交易網站的靜態資料：英文名 -> 交易代號 -> 繁中名、圖示
    trade_en, trade_zh = {}, {}
    for url, dest in (("https://www.pathofexile.com/api/trade2/data/static", trade_en),
                      ("https://pathofexile.tw/api/trade2/data/static", trade_zh)):
        try:
            for grp in http_json(url, 60).get("result", []):
                for e in grp.get("entries", []):
                    dest[e["id"]] = (e.get("text"), e.get("image"), grp.get("label") or grp.get("id"))
        except Exception as e:
            log("交易靜態資料下載失敗 {}：{}".format(url, e))
    en_to_trade = {v[0]: k for k, v in trade_en.items() if v[0]}

    # 備援：Exiled Exchange 2 的繁中物品資料（含技能/族裔寶石的中文名與圖示）
    ee2 = {}
    try:
        for line in http_get(EE2_NAMES, 120).decode("utf-8").splitlines():
            if not line.strip():
                continue
            d = json.loads(line)
            if d.get("refName") and d.get("name"):
                ee2.setdefault(d["refName"], (d["name"], d.get("icon"), d.get("namespace")))
    except Exception as e:
        log("繁中物品資料下載失敗：{}".format(e))

    rows = []
    for i in ids:
        en = en_by_id.get(i) or i.rsplit("/", 1)[-1]
        tid = en_to_trade.get(en)
        zh, icon, cat = None, None, None
        if tid:
            icon = trade_en[tid][1]
            cat = trade_en[tid][2]
            if tid in trade_zh:
                zh = trade_zh[tid][0]
                cat = trade_zh[tid][2] or cat
        if icon and icon.startswith("/"):
            icon = "https://web.poecdn.com" + icon
        if en in ee2:
            e_zh, e_icon, _ = ee2[en]
            zh = zh or e_zh
            icon = icon or e_icon
        if icon and "/Lineage/" in _icon_path(icon):
            cat = "族裔寶石"
        rows.append((i, en, zh, icon, cat))
    with _write_lock:
        con.executemany("INSERT OR REPLACE INTO item VALUES (?,?,?,?,?)", rows)
        con.commit()
    invalidate_cache()


# ----------------------------------------------------------------- 分析
_cache = {}
_cache_lock = threading.Lock()


def invalidate_cache():
    with _cache_lock:
        _cache.clear()


def cached(key, fn):
    with _cache_lock:
        if key in _cache:
            return _cache[key]
    val = fn()
    with _cache_lock:
        _cache[key] = val
    return val


POE2DB_GOLD = "https://poe2db.tw/tw/Currency_Exchange"


def _slug_key(x):
    """把 poe2db 網址或英文名正規化：Silas' Hunger、/tw/Silas_Hunger -> silashunger"""
    x = urllib.parse.unquote(x or "").rsplit("/", 1)[-1]
    return re.sub(r"[^a-z0-9]", "", x.lower())


def refresh_gold_fees(con, force=False):
    """交易所金幣手續費（每個物品固定金幣，依收到的物品收費）。來源 poe2db.tw 的 Currency_Exchange 頁，一天抓一次。"""
    last = int(state_get(con, "gold_fetched", 0) or 0)
    if not force and time.time() - last < 86400 and state_get(con, "gold_fees"):
        return
    try:
        html = http_get(POE2DB_GOLD, 60).decode("utf-8", "replace")
    except Exception as e:
        log("金幣手續費下載失敗（沿用舊資料）：{}".format(e))
        return
    fees = {}
    for href, zh, gold in re.findall(r'<a [^>]*href="([^"]+)"[^>]*>([^<]+)</a>\s*<span>([\d,]+)</span>', html):
        fees.setdefault(_slug_key(href), [html_unescape(zh.strip()), int(gold.replace(",", ""))])
    if len(fees) < 100:
        log("金幣手續費解析結果太少（{} 筆），沿用舊資料".format(len(fees)))
        return
    state_set(con, "gold_fees", json.dumps(fees, ensure_ascii=False))
    state_set(con, "gold_fetched", int(time.time()))
    log("金幣手續費更新：{} 筆".format(len(fees)))


def gold_fees(con):
    try:
        return json.loads(state_get(con, "gold_fees") or "{}")
    except Exception:
        return {}


def item_names(con):
    return {r[0]: {"en": r[1], "zh": r[2], "icon": r[3], "cat": r[4]}
            for r in con.execute("SELECT id,en,zh,icon,cat FROM item")}


def display_name(names, i):
    n = names.get(i) or {}
    return n.get("zh") or n.get("en") or i.rsplit("/", 1)[-1]


def latest_ts(con):
    r = con.execute("SELECT MAX(ts) FROM candle").fetchone()
    return r[0]


def _r(x):
    if x is None:
        return None
    return float("{:.6g}".format(x))


def _linreg(ys):
    n = len(ys)
    if n < 3:
        return 0.0, 0.0
    xs = range(n)
    mx = (n - 1) / 2
    my = sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    syy = sum((y - my) ** 2 for y in ys)
    slope = sxy / sxx if sxx else 0.0
    r2 = (sxy * sxy) / (sxx * syy) if sxx and syy else 0.0
    return slope, r2


def compute_overview(con, cfg):
    last = latest_ts(con)
    if not last:
        return {"ts": None, "items": []}
    names = item_names(con)
    start = last - 8 * 24 * 3600
    series = {}
    for item, ts, c, v in con.execute(
        "SELECT item, ts, c, vol_ex FROM candle WHERE ts>=? ORDER BY ts", (start,)
    ):
        series.setdefault(item, []).append((ts, c, v))

    div_now = None
    out = []
    for item, pts in series.items():
        # 補齊缺的小時（沿用前一個價格，成交量 0）
        filled = []
        d = {ts: (c, v) for ts, c, v in pts}
        lastc = None
        for t in range(pts[0][0], last + 1, 3600):
            if t in d:
                lastc = d[t][0]
                filled.append((t, d[t][0], d[t][1]))
            elif lastc is not None:
                filled.append((t, lastc, 0.0))
        if not filled:
            continue
        closes = [c for _, c, _ in filled]
        vols = [v for _, _, v in filled]
        price = closes[-1]
        if item == DIVINE:
            div_now = price

        def chg(h):
            if len(closes) > h and closes[-1 - h] > 0:
                return (price / closes[-1 - h] - 1) * 100
            return None

        vol24 = sum(vols[-24:])
        prev_days = [sum(vols[-24 * (k + 1):-24 * k]) for k in range(1, 7) if len(vols) >= 24 * (k + 1)]
        avg_prev = sum(prev_days) / len(prev_days) if prev_days else None
        vol_surge = vol24 / avg_prev if avg_prev else None

        ma6 = sum(closes[-6:]) / min(6, len(closes))
        ma24 = sum(closes[-24:]) / min(24, len(closes))
        cross = None
        if len(closes) >= 27:
            for k in range(0, 3):
                f_now = sum(closes[len(closes) - 6 - k:len(closes) - k]) / 6
                s_now = sum(closes[len(closes) - 24 - k:len(closes) - k]) / 24
                f_prev = sum(closes[len(closes) - 7 - k:len(closes) - 1 - k]) / 6
                s_prev = sum(closes[len(closes) - 25 - k:len(closes) - 1 - k]) / 24
                if f_prev <= s_prev and f_now > s_now:
                    cross = "golden"
                    break
                if f_prev >= s_prev and f_now < s_now:
                    cross = "death"
                    break

        logs = [math.log(c) for c in closes[-48:] if c > 0]
        slope, r2 = _linreg(logs)
        trend_day = (math.exp(slope * 24) - 1) * 100  # 每日趨勢 %

        hours_with_trades = sum(1 for v in vols[-24:] if v > 0)
        score = trend_day * r2
        if cross == "golden":
            score += 2
        if vol_surge and vol_surge > 1.5:
            score += min(3, (vol_surge - 1))
        if hours_with_trades < 12:
            score *= 0.5

        out.append({
            "id": item,
            "name": display_name(names, item),
            "en": (names.get(item) or {}).get("en"),
            "cat": (names.get(item) or {}).get("cat"),
            "icon": (names.get(item) or {}).get("icon"),
            "price": price,
            "chg1h": chg(1), "chg24h": chg(24), "chg7d": chg(24 * 7),
            "c7d": closes[-1 - 24 * 7] if len(closes) > 24 * 7 else None,
            "volSurgeRaw": vol_surge,
            "vol24": vol24, "volSurge": vol_surge,
            "ma6": ma6, "ma24": ma24, "cross": cross,
            "trendDay": trend_day, "r2": r2,
            "active": hours_with_trades,
            "score": score,
            "spark": [round(c, 6) for c in closes[-72:]],
        })
    for o in out:
        o["priceDiv"] = o["price"] / div_now if div_now else None
        o["liquid"] = o["vol24"] >= cfg["invest_min_volume_24h_ex"]
    out.sort(key=lambda o: -o["vol24"])
    return {"ts": last, "divine": div_now, "items": out}


def _edges_for_hour(con, ts, min_leg_ex, px):
    """回傳 {(a,b): rate_a_to_b}（用 1 個 a 換得多少 b，用成交均價）"""
    edges = {}
    for a, b, va, vb in con.execute("SELECT a,b,vol_a,vol_b FROM market WHERE ts=?", (ts,)):
        # 兩邊成交數量都要夠多，避免整數四捨五入造成的假價差
        if not va or not vb or va < 5 or vb < 5:
            continue
        vol_ex = max(va * px.get(a, 0), vb * px.get(b, 0))
        if vol_ex < min_leg_ex:
            continue
        edges[(a, b)] = vb / va
        edges[(b, a)] = va / vb
    return edges


def _edge_volumes(con, ts, px):
    vols = {}
    for a, b, va, vb in con.execute("SELECT a,b,vol_a,vol_b FROM market WHERE ts=?", (ts,)):
        v = max((va or 0) * px.get(a, 0), (vb or 0) * px.get(b, 0))
        vols[(a, b)] = vols[(b, a)] = v
    return vols


def _prices_at(con, ts):
    return {i: c for i, c in con.execute("SELECT item, c FROM candle WHERE ts=?", (ts,))}


def compute_arbitrage(con, cfg):
    last = latest_ts(con)
    if not last:
        return {"ts": None, "cycles": [], "spreads": []}
    names = item_names(con)
    min_leg = cfg["arb_min_leg_volume_ex"]
    thr = cfg["arb_min_profit_pct"] / 100

    hours = [last - k * 3600 for k in range(6)]
    edge_sets = {}
    for t in hours:
        edge_sets[t] = _edges_for_hour(con, t, min_leg, _prices_at(con, t))
    edges = edge_sets[last]
    edge_vol = _edge_volumes(con, last, _prices_at(con, last))

    adj = {}
    for (a, b) in edges:
        adj.setdefault(a, set()).add(b)

    def cycle_profit(es, a, b, c):
        try:
            return es[(a, b)] * es[(b, c)] * es[(c, a)]
        except KeyError:
            return None

    cycles = []
    nodes = sorted(adj)
    for a in nodes:
        for b in adj[a]:
            if b <= a:
                continue
            for c in adj[a] & adj[b]:
                if c <= b:
                    continue
                p = cycle_profit(edges, a, b, c)
                if p is None:
                    continue
                path = (a, b, c) if p >= 1 else (a, c, b)
                prof = p if p >= 1 else 1 / p
                if prof - 1 < thr:
                    continue
                # 從崇高石 / 神聖石出發比較直覺
                for anchor in (EXALT, DIVINE, CHAOS):
                    if anchor in path:
                        k = path.index(anchor)
                        path = path[k:] + path[:k]
                        break
                persist = 0
                for t in hours:
                    pp = cycle_profit(edge_sets[t], *path)
                    if pp is not None and pp - 1 >= thr:
                        persist += 1
                    else:
                        break
                legs = []
                for x, y in zip(path, path[1:] + path[:1]):
                    legs.append({"from": display_name(names, x), "to": display_name(names, y),
                                 "rate": edges[(x, y)], "volEx": edge_vol[(x, y)]})
                min_vol = min(l["volEx"] for l in legs)
                cycles.append({
                    "path": [display_name(names, x) for x in path],
                    "ids": list(path),
                    "profitPct": (prof - 1) * 100,
                    "persistHours": persist,
                    "minLegVolEx": min_vol,
                    # 估計每小時可賺：利潤率 × 最小那段的成交額（不可能比市場實際成交量更多）
                    "estProfitEx": (prof - 1) * min_vol,
                    "suspect": (prof - 1) > 0.5,
                    "legs": legs,
                })
    cycles.sort(key=lambda c: (c["suspect"], -min(c["persistHours"], 3), -c["estProfitEx"]))

    # 掛單低買高賣建議：同一交易對一小時內的成交價範圍
    px = _prices_at(con, last)
    spreads = []
    for a, b, va, vb, loa, lob, hia, hib in con.execute(
        "SELECT a,b,vol_a,vol_b,lo_a,lo_b,hi_a,hi_b FROM market WHERE ts=?", (last,)
    ):
        if not va or not vb or va < 20 or vb < 20:
            continue
        # 決定「商品」與「計價貨幣」：計價用 崇高/混沌/神聖 中較便宜的那個
        anchors = [x for x in (a, b) if x in ANCHORS]
        if not anchors:
            continue
        if len(anchors) == 2:
            quote = min(anchors, key=lambda x: px.get(x, 1e9))
        else:
            quote = anchors[0]
        goods = b if quote == a else a
        vq, vg = (va, vb) if quote == a else (vb, va)
        rq_lo, rg_lo = (loa, lob) if quote == a else (lob, loa)
        rq_hi, rg_hi = (hia, hib) if quote == a else (hib, hia)
        pq = px.get(quote)
        if not pq:
            continue
        vol_ex = vq * pq
        if vol_ex < cfg["spread_min_volume_ex"]:
            continue
        mid = vq / vg  # 1 個商品 = mid 個計價貨幣
        qs = []
        for rq, rg in ((rq_lo, rg_lo), (rq_hi, rg_hi)):
            # 比例是整數（例如 1:1、3:2），數字太小時精度不夠，略過
            if rq and rg and rq > 0 and rg > 0 and max(rq, rg) >= 10:
                q = rq / rg
                if mid / 2 <= q <= mid * 2:
                    qs.append(q)
        if len(qs) < 2:
            continue
        lo, hi = min(qs), max(qs)
        # 建議價：收購價取「最低成交價～均價」中間，賣出價取「均價～最高成交價」中間，比較容易成交
        buy = (lo + mid) / 2
        sell = (mid + hi) / 2
        if sell <= buy * 1.02:
            continue
        unit_ex = (sell - buy) * pq
        qty = max(1, int(vg * 0.1))  # 每輪數量：這一小時成交量的 1/10，避免自己吃掉整個市場
        spreads.append({
            "goods": display_name(names, goods), "quote": display_name(names, quote),
            "goodsId": goods, "quoteId": quote,
            "icon": (names.get(goods) or {}).get("icon"),
            "mid": mid, "low": lo, "high": hi, "buy": buy, "sell": sell,
            "marginPct": (sell / buy - 1) * 100,
            "unitProfitEx": unit_ex, "qty": qty,
            "roundProfitEx": unit_ex * qty,
            "capitalEx": buy * pq * qty,
            "hourUnits": vg, "volEx": vol_ex,
        })
    spreads.sort(key=lambda s: -s["roundProfitEx"])

    # 最新一小時完整兌換圖（給「我的持倉」找最佳換匯路線用）：[a 索引, b 索引, 1 個 a 換幾個 b, 成交額(崇高)]
    gids, gidx, graph = [], {}, []
    for a, b, va, vb in con.execute("SELECT a,b,vol_a,vol_b FROM market WHERE ts=?", (last,)):
        if not va or not vb or va < 1 or vb < 1:
            continue
        for x in (a, b):
            if x not in gidx:
                gidx[x] = len(gids)
                gids.append(x)
        graph.append([gidx[a], gidx[b], _r(vb / va), round(max(va * px.get(a, 0), vb * px.get(b, 0)))])
    return {"ts": last, "cycles": cycles[:300], "spreads": spreads[:200],
            "graphIds": gids, "graph": graph}


def get_candles(con, item, tf):
    rows = con.execute(
        "SELECT ts,o,h,l,c,vol_ex FROM candle WHERE item=? ORDER BY ts", (item,)
    ).fetchall()
    step = {"1h": 1, "4h": 4, "1d": 24}.get(tf, 1) * 3600
    if step == 3600:
        return [{"t": t, "o": o, "h": h, "l": l, "c": c, "v": v} for t, o, h, l, c, v in rows]
    out = []
    cur = None
    for t, o, h, l, c, v in rows:
        b = t - t % step
        if cur is None or cur["t"] != b:
            cur = {"t": b, "o": o, "h": h, "l": l, "c": c, "v": v}
            out.append(cur)
        else:
            cur["h"] = max(cur["h"], h)
            cur["l"] = min(cur["l"], l)
            cur["c"] = c
            cur["v"] += v
    return out


def get_markets_of(con, item):
    last = latest_ts(con)
    names = item_names(con)
    px = _prices_at(con, last) if last else {}
    out = []
    for a, b, va, vb in con.execute(
        "SELECT a,b,vol_a,vol_b FROM market WHERE ts=? AND (a=? OR b=?)", (last, item, item)
    ):
        other = b if a == item else a
        vx, vo = (va, vb) if a == item else (vb, va)
        if not vx or not vo:
            continue
        out.append({"other": display_name(names, other), "otherId": other,
                    "rate": vo / vx, "volEx": vo * px.get(other, 0)})
    out.sort(key=lambda m: -m["volEx"])
    return out



# ----------------------------------------------------------------- 靜態網站輸出（GitHub Pages 用）
def item_file(item):
    import hashlib
    return hashlib.sha1(item.encode("utf-8")).hexdigest()[:12]


def export_site(con, cfg, out_dir):
    import shutil
    if os.path.exists(out_dir):
        shutil.rmtree(out_dir)
    shutil.copytree(WEB_DIR, out_dir)
    ddir = os.path.join(out_dir, "data")
    idir = os.path.join(ddir, "items")
    os.makedirs(idir, exist_ok=True)

    def dump(path, obj):
        with open(path, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))

    refresh_gold_fees(con)
    fees = gold_fees(con)
    ov = compute_overview(con, cfg)
    for o in ov["items"]:
        o["f"] = item_file(o["id"])
        g = fees.get(_slug_key(o.get("en")))
        if g:
            o["gold"] = g[1]
            if o["name"] == o.get("en") and g[0]:
                o["name"] = g[0]  # 沒有繁中名稱的（例如部分族裔寶石）用 poe2db 的國際服繁中名
    arb = compute_arbitrage(con, cfg)
    names = item_names(con)
    for o in ov["items"]:
        rows = con.execute(
            "SELECT ts,o,h,l,c,vol_ex FROM candle WHERE item=? ORDER BY ts", (o["id"],)
        ).fetchall()
        dump(os.path.join(idir, o["f"] + ".json"), {
            "item": o["id"], "name": o["name"], "info": names.get(o["id"]),
            "candles": [[t, _r(a), _r(b), _r(c), _r(d), _r(v)] for t, a, b, c, d, v in rows],
            "markets": get_markets_of(con, o["id"])[:60],
        })
    nid = state_get(con, "next_id")
    dump(os.path.join(ddir, "status.json"), {
        "league": cfg["league"], "latest": latest_ts(con),
        "nextId": int(nid) if nid else None,
        "lastOk": int(state_get(con, "last_ok", 0) or 0),
        "hours": con.execute("SELECT COUNT(*) FROM hour_done").fetchone()[0],
        "built": int(time.time()),
    })
    dump(os.path.join(ddir, "overview.json"), ov)
    dump(os.path.join(ddir, "arb.json"), arb)
    log("網站輸出完成：{} 個商品 -> {}".format(len(ov["items"]), out_dir))


def rebuild_candles(con):
    ts_list = [r[0] for r in con.execute("SELECT DISTINCT ts FROM market ORDER BY ts")]
    for t in ts_list:
        with _write_lock:
            build_candles_for_hour(con, t)
            con.commit()
    with _write_lock:
        state_set(con, "model_version", MODEL_VERSION)
        con.commit()
    log("K 線重算完成：{} 小時".format(len(ts_list)))


def ensure_model(con):
    if state_get(con, "model_version") != MODEL_VERSION:
        log("計算方式有更新，重算 K 線")
        rebuild_candles(con)


def prune_markets(con, keep_days):
    """原始交易對資料只留最近幾天（K 線另外存，不受影響），讓資料庫保持小。"""
    last = latest_ts(con)
    if not last or not keep_days:
        return
    with _write_lock:
        con.execute("DELETE FROM market WHERE ts < ?", (last - int(keep_days) * 86400,))
        con.commit()


# ----------------------------------------------------------------- 網頁伺服器
class Handler(SimpleHTTPRequestHandler):
    cfg = None

    def __init__(self, *a, **kw):
        super().__init__(*a, directory=WEB_DIR, **kw)

    def log_message(self, *a):
        pass

    def _json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        if not u.path.startswith("/api/"):
            return super().do_GET()
        q = urllib.parse.parse_qs(u.query)
        con = db_connect()
        try:
            cfg = Handler.cfg
            if u.path == "/api/status":
                last = latest_ts(con)
                nid = state_get(con, "next_id")
                self._json({
                    "league": cfg["league"], "latest": last,
                    "nextId": int(nid) if nid else None,
                    "lastOk": int(state_get(con, "last_ok", 0) or 0),
                    "hours": con.execute("SELECT COUNT(*) FROM hour_done").fetchone()[0],
                })
            elif u.path == "/api/overview":
                last = latest_ts(con)
                self._json(cached(("ov", last), lambda: compute_overview(con, cfg)))
            elif u.path == "/api/arb":
                last = latest_ts(con)
                self._json(cached(("arb", last), lambda: compute_arbitrage(con, cfg)))
            elif u.path == "/api/candles":
                item = q.get("item", [""])[0]
                tf = q.get("tf", ["1h"])[0]
                names = item_names(con)
                self._json({"item": item, "name": display_name(names, item),
                            "info": names.get(item),
                            "candles": get_candles(con, item, tf),
                            "markets": get_markets_of(con, item)})
            else:
                self._json({"error": "not found"}, 404)
        except Exception as e:
            log("API 錯誤：\n" + traceback.format_exc())
            self._json({"error": str(e)}, 500)
        finally:
            con.close()


def serve(cfg, open_browser):
    Handler.cfg = cfg
    srv = ThreadingHTTPServer(("127.0.0.1", int(cfg["port"])), Handler)
    url = "http://127.0.0.1:{}/".format(cfg["port"])
    log("儀表板：" + url)
    if open_browser:
        threading.Timer(1.5, lambda: webbrowser.open(url)).start()
    srv.serve_forever()


# ----------------------------------------------------------------- 進入點
def main():
    cfg = load_config()
    cmd = sys.argv[1] if len(sys.argv) > 1 else "run"
    if cmd == "collect":
        con = db_connect()
        n = collect_until_current(con, cfg)
        refresh_names(con)
        log("完成，新增 {} 小時".format(n))
    elif cmd == "build":
        # GitHub Actions 用：補抓（有時間上限）→ 更新名稱 → 清舊原始資料 → 輸出靜態網站
        out = sys.argv[2] if len(sys.argv) > 2 else os.path.join(HERE, "site")
        con = db_connect()
        ensure_model(con)
        n = collect_until_current(con, cfg, max_seconds=int(cfg.get("build_max_minutes", 40)) * 60)
        try:
            refresh_names(con)
        except Exception:
            log("名稱更新失敗：\n" + traceback.format_exc())
        prune_markets(con, cfg.get("prune_market_days", 8))
        con.execute("VACUUM") if n > 50 else None
        export_site(con, cfg, out)
        log("完成，新增 {} 小時".format(n))
    elif cmd == "rebuild":
        rebuild_candles(db_connect())
    elif cmd == "serve":
        serve(cfg, cfg.get("open_browser", True))
    elif cmd == "run":
        stop = threading.Event()
        th = threading.Thread(target=collector_loop, args=(cfg, stop), daemon=True)
        th.start()
        try:
            serve(cfg, cfg.get("open_browser", True) and "--no-browser" not in sys.argv)
        except OSError as e:
            log("儀表板埠號 {} 被占用（可能已經在執行）：{}".format(cfg["port"], e))
            stop.set()
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
