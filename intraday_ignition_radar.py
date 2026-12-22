import os
import time
from collections import deque
from datetime import datetime, time as dt_time, timedelta, timezone
import pandas as pd
import requests

# ================= 設定區 =================
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

# 強制設定台灣時區 (UTC+8)
TW_TZ = timezone(timedelta(hours=8))

# 監控池設定（官方 OpenAPI 前一日成交量前 N 名）
TOP_N_PER_MARKET = 45
POLL_INTERVAL_SECONDS = 120  # 盤中輪詢間隔（秒）

# 官方 OpenAPI 失敗時的精準備援池（寫死正確市場前綴，減少一半無效查詢）
FALLBACK_WATCHLIST = [
    # 上市 (tse)
    "tse_7765.tw", "tse_3029.tw", "tse_3189.tw", "tse_3037.tw", "tse_8046.tw",
    "tse_2382.tw", "tse_3231.tw", "tse_2317.tw", "tse_2330.tw", "tse_2454.tw",
    "tse_2303.tw", "tse_2308.tw", "tse_2603.tw", "tse_2609.tw", "tse_2615.tw",
    "tse_3017.tw", "tse_2356.tw", "tse_6669.tw", "tse_3661.tw", "tse_3008.tw",
    "tse_2379.tw", "tse_2408.tw", "tse_3443.tw", "tse_2345.tw", "tse_1513.tw",
    "tse_3450.tw",
    # 上櫃 (otc)
    "otc_6690.tw", "otc_3363.tw", "otc_4979.tw", "otc_3293.tw",
]

# 基礎濾網（若想納入中高價股，可將 MAX_PRICE 調高至 1000.0）
MIN_PRICE = 30.0
MAX_PRICE = 600.0
MIN_TOTAL_VOLUME = 1500

# 模組 A：09:20 早盤強勢股參數
MORN_MIN_PCT = 2.5
MORN_MAX_PCT = 5.5
MORN_MAX_VWAP_DIST = 2.0

# 模組 B：盤中急拉點火偵測參數
IGNITION_JUMP_PCT = 1.5
IGNITION_MIN_DELTA_VOL = 150
IGNITION_VOL_SPIKE_RATIO = 2.5
IGNITION_MAX_PCT = 8.2
IGNITION_COOLDOWN_MINUTES = 30

# 模組 C：主力逐步進場／緩步墊高偵測參數
ACCUM_MIN_PCT = 1.5
ACCUM_MAX_PCT = 7.0
ACCUM_MIN_VWAP_DIST = 0.3
ACCUM_MAX_VWAP_DIST = 2.5
ACCUM_TREND_GAIN_PCT = 0.8
ACCUM_MIN_DELTA_VOL = 200
ACCUM_COOLDOWN_MINUTES = 45

# 模組 D：跌深反彈（搶價差）偵測參數
REBOUND_MIN_DROP_PCT = -4.0
REBOUND_MIN_BOUNCE_PCT = 1.2
REBOUND_CUR_MIN_PCT = -6.0
REBOUND_CUR_MAX_PCT = -1.0
REBOUND_MIN_DELTA_VOL = 100
REBOUND_COOLDOWN_MINUTES = 45

# 模組 E：大盤（加權指數 tse_t00.tw）大漲/大跌偵測參數
MARKET_SYMBOL = "tse_t00.tw"
MARKET_SURGE_POINTS = 100.0        # 近 2~3 輪（約 4~6 分鐘）急拉/急殺 >= 100 點
MARKET_BIG_UP_LEVELS = [300, 500, 800]     # 當日大漲門檻（依序只通知一次）
MARKET_BIG_DOWN_LEVELS = [-300, -500, -800] # 當日大跌門檻（依序只通知一次）
MARKET_COOLDOWN_MINUTES = 25       # 大盤急拉/急殺警報冷卻時間（分鐘）
# ==========================================

stock_history = {}
alert_cooldown = {}
accumulation_cooldown = {}
rebound_cooldown = {}

# 大盤專屬狀態紀錄
market_history = deque(maxlen=4)
market_surge_cooldown = {"up": None, "down": None}
market_levels_notified = set()

morning_scan_done_date = None
heartbeat_done_date = None
rank_error_notified = False
quote_error_notified = False


def get_tw_now() -> datetime:
    """取得台灣標準時間"""
    return datetime.now(TW_TZ)


def log(msg: str):
    """即時輸出日誌到 GitHub Actions（關閉緩衝）"""
    print(msg, flush=True)


def send_telegram_msg(message: str):
    """發送訊息至 Telegram（Markdown 失敗時自動降級純文字重送）"""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        log("【未設定 Telegram 環境變數，僅在終端機顯示】\n" + message)
        return

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "Markdown",
    }
    try:
        resp = requests.post(url, json=payload, timeout=10)
        if resp.status_code == 400:
            payload.pop("parse_mode", None)
            resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
    except Exception as e:
        log(f"Telegram 發送失敗: {e}")


def to_valid_float(val):
    """安全轉換正數浮點數，過濾 None、空字串、逗號與 '-'"""
    if val is None:
        return None
    s = str(val).replace(",", "").strip()
    if s in ("", "-", "--"):
        return None
    try:
        num = float(s)
        return num if num > 0 else None
    except (TypeError, ValueError):
        return None


def get_market_hot_stocks(top_n: int = 45) -> tuple:
    """透過證交所（TWSE）與櫃買中心（TPEx）官方 OpenAPI 抓取前一交易日成交量排行"""
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json",
    }
    errors = []
    tse_ranked = []
    otc_ranked = []

    try:
        twse_url = "https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL"
        resp = requests.get(twse_url, headers=headers, timeout=20)
        if resp.status_code == 200:
            data = resp.json()
            for item in data:
                code = str(item.get("Code", "")).strip()
                if len(code) != 4 or code.startswith("00"):
                    continue
                price = to_valid_float(item.get("ClosingPrice"))
                vol = to_valid_float(item.get("TradeVolume")) or 0
                if price is not None and MIN_PRICE <= price <= MAX_PRICE:
                    tse_ranked.append((f"tse_{code}.tw", vol))
            tse_ranked.sort(key=lambda x: x[1], reverse=True)
            log(f"✅ TWSE 官方 OpenAPI 取得 {len(tse_ranked)} 檔符合價位區間的上市股")
        else:
            errors.append(f"TWSE HTTP {resp.status_code}")
            log(f"TWSE OpenAPI HTTP 異常: {resp.status_code}")
    except Exception as e:
        errors.append(f"TWSE 例外: {type(e).__name__}")
        log(f"TWSE OpenAPI 抓取失敗: {e}")

    try:
        tpex_url = "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes"
        resp = requests.get(tpex_url, headers=headers, timeout=20)
        if resp.status_code == 200:
            data = resp.json()
            for item in data:
                code = str(item.get("SecuritiesCompanyCode", "")).strip()
                if len(code) != 4 or code.startswith("00"):
                    continue
                price = to_valid_float(item.get("Close"))
                vol = to_valid_float(item.get("TradingShares")) or 0
                if price is not None and MIN_PRICE <= price <= MAX_PRICE:
                    otc_ranked.append((f"otc_{code}.tw", vol))
            otc_ranked.sort(key=lambda x: x[1], reverse=True)
            log(f"✅ TPEx 官方 OpenAPI 取得 {len(otc_ranked)} 檔符合價位區間的上櫃股")
        else:
            errors.append(f"TPEx HTTP {resp.status_code}")
            log(f"TPEx OpenAPI HTTP 異常: {resp.status_code}")
    except Exception as e:
        errors.append(f"TPEx 例外: {type(e).__name__}")
        log(f"TPEx OpenAPI 抓取失敗: {e}")

    hot_ex_ch = [x[0] for x in tse_ranked[:top_n]] + [x[0] for x in otc_ranked[:top_n]]
    hot_ex_ch = list(dict.fromkeys(hot_ex_ch))

    if not hot_ex_ch:
        log("⚠️ 官方 OpenAPI 無有效資料，切換為內建精準備援觀察池。")
        return FALLBACK_WATCHLIST, "; ".join(errors) or "無符合資料"

    return hot_ex_ch, "; ".join(errors)


def create_twse_session() -> requests.Session:
    """建立帶有 Referer 與 Cookie 的證交所 MIS Session"""
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
        "Referer": "https://mis.twse.com.tw/stock/fibest.jsp",
    })
    try:
        session.get("https://mis.twse.com.tw/stock/index.jsp", timeout=15)
    except Exception as e:
        log(f"初始化 MIS Session 提示: {e}")
    return session


def get_market_index_quote(session: requests.Session):
    """抓取加權指數即時報價（tse_t00.tw）"""
    url = f"https://mis.twse.com.tw/stock/api/getStockInfo.jsp?ex_ch={MARKET_SYMBOL}&json=1&delay=0"
    for attempt in range(2):
        try:
            resp = session.get(url, timeout=15)
            if resp.status_code == 200:
                data = resp.json()
                items = data.get("msgArray", [])
                if items:
                    item = items[0]
                    price = to_valid_float(item.get("z"))
                    prev_close = to_valid_float(item.get("y"))
                    if price is not None and prev_close is not None:
                        diff = price - prev_close
                        pct = (diff / prev_close) * 100
                        return {
                            "price": round(price, 2),
                            "prev_close": round(prev_close, 2),
                            "diff": round(diff, 2),
                            "pct": round(pct, 2),
                        }
        except Exception as e:
            if attempt == 0:
                time.sleep(1.0)
            else:
                log(f"加權指數抓取異常: {e}")
    return None


def monitor_market_index(session: requests.Session, now: datetime) -> int:
    """模組 E：大盤大漲/大跌與盤中急拉/急殺監控"""
    idx = get_market_index_quote(session)
    if not idx:
        return 0

    price = idx["price"]
    diff = idx["diff"]
    pct = idx["pct"]
    alerts_sent = 0

    # 1. 檢查整數點位大漲 / 大跌門檻（每日每個關卡通知一次）
    for lvl in MARKET_BIG_UP_LEVELS:
        if diff >= lvl and lvl not in market_levels_notified:
            market_levels_notified.add(lvl)
            alerts_sent += 1
            send_telegram_msg(
                f"🚀 *大盤大漲突破 +{lvl} 點* ({now.strftime('%H:%M:%S')})\n"
                f"加權指數：`{price}` ({diff:+.2f} 點 / `{pct:+.2f}%`)\n"
                "💡 盤勢偏多，留意權值股與強勢族群是否維持高檔不墜。"
            )

    for lvl in MARKET_BIG_DOWN_LEVELS:
        if diff <= lvl and lvl not in market_levels_notified:
            market_levels_notified.add(lvl)
            alerts_sent += 1
            send_telegram_msg(
                f"📉 *大盤重挫跌破 {lvl} 點* ({now.strftime('%H:%M:%S')})\n"
                f"加權指數：`{price}` ({diff:+.2f} 點 / `{pct:+.2f}%`)\n"
                "⚠️ 系統性賣壓加重，做多當沖務必嚴守停損，避免逆勢攤平！"
            )

    # 2. 檢查短線急拉 / 急殺（比較約 4~6 分鐘前）
    if len(market_history) >= 2:
        # 優先拿最早一筆（最多 4 輪前，時間跨度約 4~6 分鐘）比對斜率
        oldest = market_history[0]
        elapsed_sec = (now - oldest["ts"]).total_seconds()
        if 60 <= elapsed_sec <= 600:
            delta_pts = price - oldest["price"]
            mins = round(elapsed_sec / 60, 1)

            if delta_pts >= MARKET_SURGE_POINTS:
                last_up = market_surge_cooldown["up"]
                if not last_up or (now - last_up).total_seconds() >= MARKET_COOLDOWN_MINUTES * 60:
                    market_surge_cooldown["up"] = now
                    alerts_sent += 1
                    send_telegram_msg(
                        f"⚡ *大盤盤中急拉通知* ({now.strftime('%H:%M:%S')})\n"
                        f"加權指數約 {mins} 分鐘內急拉 `+{delta_pts:.2f}` 點！\n"
                        f"目前指數：`{price}` (當日 `{diff:+.2f}` 點 / `{pct:+.2f}%`)\n"
                        "💡 可能有權值股集體點火，觀察強勢股與急拉股訊號。"
                    )

            elif delta_pts <= -MARKET_SURGE_POINTS:
                last_down = market_surge_cooldown["down"]
                if not last_down or (now - last_down).total_seconds() >= MARKET_COOLDOWN_MINUTES * 60:
                    market_surge_cooldown["down"] = now
                    alerts_sent += 1
                    send_telegram_msg(
                        f"🔻 *大盤盤中急殺警報* ({now.strftime('%H:%M:%S')})\n"
                        f"加權指數約 {mins} 分鐘內急殺 `{delta_pts:.2f}` 點！\n"
                        f"目前指數：`{price}` (當日 `{diff:+.2f}` 點 / `{pct:+.2f}%`)\n"
                        "⚠️ 注意追高風險！手上有多單請檢查是否跌破均價線防守。"
                    )

    market_history.append({"ts": now, "price": price, "diff": diff})
    return alerts_sent


def get_realtime_quotes(ex_ch_list: list, session: requests.Session) -> tuple:
    """透過證交所 MIS 介面抓取個股即時報價"""
    results = []
    errors = []
    batch_size = 15

    for i in range(0, len(ex_ch_list), batch_size):
        batch = "|".join(ex_ch_list[i : i + batch_size])
        url = (
            "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"
            f"?ex_ch={batch}&json=1&delay=0"
        )
        success = False
        for attempt in range(2):
            try:
                resp = session.get(url, timeout=20)
                if resp.status_code == 200:
                    data = resp.json()
                    if "msgArray" in data:
                        results.extend(data["msgArray"])
                        success = True
                        break
                    else:
                        log(f"MIS 回傳異常格式: {str(data)[:120]}")
                else:
                    log(f"MIS 報價 HTTP 異常: {resp.status_code}")
            except Exception as e:
                if attempt == 0:
                    time.sleep(1.5)
                else:
                    errors.append(f"MIS 例外: {type(e).__name__}")
                    log(f"MIS 批次 {i//batch_size + 1} 抓取異常: {e}")
        if not success and not errors:
            errors.append(f"批次 {i//batch_size + 1} 失敗")
        time.sleep(0.8)

    parsed_rows = []
    seen_codes = set()

    for item in results:
        code = item.get("c")
        name = item.get("n")
        if not code or not name or code in seen_codes:
            continue

        prev_close = to_valid_float(item.get("y"))
        if prev_close is None:
            continue

        price = to_valid_float(item.get("z"))
        if price is None:
            price = to_valid_float(item.get("pz"))
        if price is None:
            b_field = item.get("b", "")
            if isinstance(b_field, str) and b_field not in ("", "-"):
                price = to_valid_float(b_field.split("_")[0])
        if price is None:
            a_field = item.get("a", "")
            if isinstance(a_field, str) and a_field not in ("", "-"):
                price = to_valid_float(a_field.split("_")[0])
        if price is None:
            continue

        open_p = to_valid_float(item.get("o")) or price
        high_p = to_valid_float(item.get("h")) or price
        low_p = to_valid_float(item.get("l")) or price
        raw_v = item.get("v")
        try:
            volume = int(float(raw_v)) if raw_v not in (None, "", "-") else 0
        except (TypeError, ValueError):
            volume = 0

        pct_change = ((price - prev_close) / prev_close) * 100
        approx_vwap = (open_p + high_p + low_p + price * 2) / 5
        vwap_dist = ((price - approx_vwap) / approx_vwap) * 100

        seen_codes.add(code)
        parsed_rows.append({
            "code": code,
            "name": name,
            "price": price,
            "prev_close": prev_close,
            "open": open_p,
            "high": high_p,
            "low": low_p,
            "volume": volume,
            "pct_change": round(pct_change, 2),
            "vwap": round(approx_vwap, 2),
            "vwap_dist": round(vwap_dist, 2),
        })

    return pd.DataFrame(parsed_rows), "; ".join(list(dict.fromkeys(errors)))


def update_stock_history(df: pd.DataFrame, now: datetime):
    """統一更新每檔股票的歷史快照"""
    for _, row in df.iterrows():
        code = row["code"]
        price = row["price"]
        vol = row["volume"]
        pct = row["pct_change"]

        if not (MIN_PRICE <= price <= MAX_PRICE):
            continue

        if code not in stock_history:
            stock_history[code] = deque(maxlen=6)

        stock_history[code].append({
            "ts": now,
            "price": price,
            "vol": vol,
            "pct": pct,
        })


def run_0920_morning_scan(df: pd.DataFrame, now: datetime):
    """模組 A：09:20 早盤強勢股定期掃描"""
    cond = (
        (df["price"] >= MIN_PRICE)
        & (df["price"] <= MAX_PRICE)
        & (df["volume"] >= MIN_TOTAL_VOLUME)
        & (df["pct_change"] >= MORN_MIN_PCT)
        & (df["pct_change"] <= MORN_MAX_PCT)
        & (df["price"] >= df["vwap"])
        & (df["vwap_dist"] <= MORN_MAX_VWAP_DIST)
        & (df["price"] >= df["open"])
    )
    candidates = df[cond].sort_values(by="volume", ascending=False).head(8)

    if candidates.empty:
        msg = (
            f"☀️ *09:20 早盤掃描完成* ({now.strftime('%H:%M')})\n"
            f"已成功抓取 `{len(df)}` 檔有效報價，目前暫無符合「量≥{MIN_TOTAL_VOLUME}張、漲幅{MORN_MIN_PCT}~{MORN_MAX_PCT}%、站穩均價」的標的，建議先觀望並等待盤中通知。"
        )
        send_telegram_msg(msg)
        return

    lines = [
        f"☀️ *09:20 早盤強勢選股* ({now.strftime('%H:%M')})",
        f"已掃描 {len(df)} 檔 | 量≥{MIN_TOTAL_VOLUME}張 | 漲幅{MORN_MIN_PCT}~{MORN_MAX_PCT}% | 站穩均價",
        "--------------------------------",
    ]
    for _, row in candidates.iterrows():
        stop_loss = round(row["vwap"] * 0.995, 2)
        lines.append(
            f"🔹 *{row['name']} ({row['code']})* 現價 `{row['price']}` (+{row['pct_change']}%)\n"
            f"   均價 `{row['vwap']}` | 量 `{row['volume']}` 張 | 防守 `{stop_loss}`"
        )
    send_telegram_msg("\n".join(lines))


def detect_intraday_ignition(df: pd.DataFrame, now: datetime) -> int:
    """模組 B：盤中急拉點火偵測器"""
    ignited_list = []

    for _, row in df.iterrows():
        code = row["code"]
        price = row["price"]
        vol = row["volume"]
        pct = row["pct_change"]
        vwap = row["vwap"]
        high_p = row["high"]

        if not (MIN_PRICE <= price <= MAX_PRICE):
            continue
        if vol < MIN_TOTAL_VOLUME or pct > IGNITION_MAX_PCT:
            continue

        hist = stock_history.get(code)
        if not hist or len(hist) < 3:
            continue

        prev_snap = hist[-2]
        if (now - prev_snap["ts"]).total_seconds() > 360:
            continue

        delta_pct = pct - prev_snap["pct"]
        delta_vol = vol - prev_snap["vol"]

        past_deltas = [
            hist[i]["vol"] - hist[i - 1]["vol"]
            for i in range(1, len(hist) - 1)
            if hist[i]["vol"] >= hist[i - 1]["vol"]
        ]
        avg_delta_vol = (sum(past_deltas) / len(past_deltas)) if past_deltas else 10
        avg_delta_vol = max(avg_delta_vol, 10)
        vol_spike_ratio = delta_vol / avg_delta_vol

        is_price_jump = delta_pct >= IGNITION_JUMP_PCT
        is_vol_burst = (delta_vol >= IGNITION_MIN_DELTA_VOL) and (
            vol_spike_ratio >= IGNITION_VOL_SPIKE_RATIO
        )
        is_above_vwap = price > vwap
        is_near_high = price >= (high_p * 0.995)

        if is_price_jump and is_vol_burst and is_above_vwap and is_near_high:
            last_alert = alert_cooldown.get(code)
            if (
                not last_alert
                or (now - last_alert).total_seconds() >= IGNITION_COOLDOWN_MINUTES * 60
            ):
                alert_cooldown[code] = now
                ignited_list.append({
                    "code": code,
                    "name": row["name"],
                    "price": price,
                    "pct": pct,
                    "delta_pct": round(delta_pct, 2),
                    "delta_vol": delta_vol,
                    "vol_ratio": round(vol_spike_ratio, 1),
                    "vwap": vwap,
                    "total_vol": vol,
                })

    if ignited_list:
        lines = [
            f"🚨 *盤中急拉點火警報* ({now.strftime('%H:%M:%S')})",
            "偵測到主力大單瞬間掃貨、突破均價與日高：",
            "--------------------------------",
        ]
        for item in ignited_list:
            stop_loss = round(max(item["vwap"], item["price"] * 0.985), 2)
            lines.append(
                f"🔥 *{item['name']} ({item['code']})*\n"
                f"   現價：`{item['price']}` (當日 `{item['pct']:+.2f}%`)\n"
                f"   爆發力：急拉 `+{item['delta_pct']}%` | 爆量 `+{item['delta_vol']}` 張 (`{item['vol_ratio']}x` 均量)\n"
                f"   均價線：`{item['vwap']}` | 總量：`{item['total_vol']}` 張\n"
                f"   🛡️ 建議停損防守：`{stop_loss}`"
            )
        lines.append("--------------------------------")
        lines.append(
            "⚡ 動作指引：立即開啟 App 確認「大戶買賣力紅柱跳增」與「外盤大單連續敲進」，切勿追高超過 +8%。"
        )
        send_telegram_msg("\n".join(lines))

    return len(ignited_list)


def detect_steady_accumulation(df: pd.DataFrame, now: datetime) -> int:
    """模組 C：主力逐步進場／緩步墊高偵測"""
    steady_list = []

    for _, row in df.iterrows():
        code = row["code"]
        price = row["price"]
        vol = row["volume"]
        pct = row["pct_change"]
        vwap = row["vwap"]
        vwap_dist = row["vwap_dist"]

        if not (MIN_PRICE <= price <= MAX_PRICE):
            continue
        if vol < MIN_TOTAL_VOLUME or not (ACCUM_MIN_PCT <= pct <= ACCUM_MAX_PCT):
            continue
        if not (price >= vwap and ACCUM_MIN_VWAP_DIST <= vwap_dist <= ACCUM_MAX_VWAP_DIST):
            continue

        hist = stock_history.get(code)
        if not hist or len(hist) < 4:
            continue

        recent = list(hist)[-4:]
        if (recent[-1]["ts"] - recent[0]["ts"]).total_seconds() > 1080:
            continue

        prices = [x["price"] for x in recent]
        vols = [x["vol"] for x in recent]

        is_rising_trend = (
            prices[0] <= prices[1] <= prices[2] <= prices[3]
            and prices[3] > prices[0]
        )
        trend_gain_pct = ((prices[3] - prices[0]) / prices[0]) * 100
        delta_vol_sum = vols[3] - vols[0]

        if (
            is_rising_trend
            and trend_gain_pct >= ACCUM_TREND_GAIN_PCT
            and delta_vol_sum >= ACCUM_MIN_DELTA_VOL
        ):
            last_alert = accumulation_cooldown.get(code)
            if (
                not last_alert
                or (now - last_alert).total_seconds() >= ACCUM_COOLDOWN_MINUTES * 60
            ):
                accumulation_cooldown[code] = now
                steady_list.append({
                    "code": code,
                    "name": row["name"],
                    "price": price,
                    "pct": pct,
                    "trend_gain": round(trend_gain_pct, 2),
                    "delta_vol_sum": delta_vol_sum,
                    "vwap": vwap,
                    "total_vol": vol,
                })

    if steady_list:
        lines = [
            f"📈 *主力逐步進場／緩步墊高通知* ({now.strftime('%H:%M:%S')})",
            "偵測到連續 4 輪「底底高＋站穩均價＋買盤遞增」：",
            "--------------------------------",
        ]
        for item in steady_list:
            stop_loss = round(item["vwap"] * 0.995, 2)
            lines.append(
                f"🟢 *{item['name']} ({item['code']})*\n"
                f"   現價：`{item['price']}` (當日 `{item['pct']:+.2f}%`)\n"
                f"   近期推升：`+{item['trend_gain']}%` | 區間量：`+{item['delta_vol_sum']}` 張\n"
                f"   均價線：`{item['vwap']}` | 總量：`{item['total_vol']}` 張\n"
                f"   🛡️ 參考防守（均價下緣）：`{stop_loss}`"
            )
        lines.append("--------------------------------")
        lines.append(
            "💡 動作指引：打開券商 App 確認「大戶累積買超」是否同步墊高，若符合即可順勢低接。"
        )
        send_telegram_msg("\n".join(lines))

    return len(steady_list)


def detect_oversold_rebound(df: pd.DataFrame, now: datetime) -> int:
    """模組 D：跌深反彈偵測"""
    rebound_list = []

    for _, row in df.iterrows():
        code = row["code"]
        price = row["price"]
        prev_close = row["prev_close"]
        low_p = row["low"]
        vol = row["volume"]
        pct = row["pct_change"]
        vwap = row["vwap"]

        if not (MIN_PRICE <= price <= MAX_PRICE) or vol < MIN_TOTAL_VOLUME:
            continue

        low_drop_pct = ((low_p - prev_close) / prev_close) * 100
        bounce_from_low_pct = ((price - low_p) / low_p) * 100

        if low_drop_pct > REBOUND_MIN_DROP_PCT:
            continue
        if bounce_from_low_pct < REBOUND_MIN_BOUNCE_PCT:
            continue
        if not (REBOUND_CUR_MIN_PCT <= pct <= REBOUND_CUR_MAX_PCT):
            continue

        hist = stock_history.get(code)
        if not hist or len(hist) < 3:
            continue

        recent = list(hist)[-3:]
        if (recent[-1]["ts"] - recent[0]["ts"]).total_seconds() > 600:
            continue

        prices = [x["price"] for x in recent]
        delta_vol = recent[-1]["vol"] - recent[-2]["vol"]

        is_turning_up = (prices[2] > prices[1]) and (prices[2] >= prices[0])
        has_buy_volume = delta_vol >= REBOUND_MIN_DELTA_VOL

        if is_turning_up and has_buy_volume:
            last_alert = rebound_cooldown.get(code)
            if (
                not last_alert
                or (now - last_alert).total_seconds() >= REBOUND_COOLDOWN_MINUTES * 60
            ):
                rebound_cooldown[code] = now
                rebound_list.append({
                    "code": code,
                    "name": row["name"],
                    "price": price,
                    "pct": pct,
                    "low_p": low_p,
                    "low_drop_pct": round(low_drop_pct, 2),
                    "bounce_pct": round(bounce_from_low_pct, 2),
                    "delta_vol": delta_vol,
                    "vwap": vwap,
                    "total_vol": vol,
                })

    if rebound_list:
        lines = [
            f"🪃 *跌深反彈搶價差通知* ({now.strftime('%H:%M:%S')})",
            "偵測到早盤急殺後出量止跌、勾頭反彈：",
            "--------------------------------",
        ]
        for item in rebound_list:
            stop_loss = item["low_p"]
            target_price = round(item["vwap"], 2)
            lines.append(
                f"🟡 *{item['name']} ({item['code']})*\n"
                f"   現價：`{item['price']}` (當日 `{item['pct']:+.2f}%`)\n"
                f"   反彈力：日低 `{item['low_p']}` ({item['low_drop_pct']}%) → 已反彈 `+{item['bounce_pct']}%` | 單輪量 `+{item['delta_vol']}` 張\n"
                f"   🎯 第一目標（均價線）：`{target_price}` | 總量：`{item['total_vol']}` 張\n"
                f"   🛑 絕對停損（破日低必砍）：`{stop_loss}`"
            )
        lines.append("--------------------------------")
        lines.append(
            "⚡ 操作鐵律：搶反彈屬逆勢單，見均價線或平盤有壓即先獲利了結，跌破今日低點無條件停損，絕不攤平！"
        )
        send_telegram_msg("\n".join(lines))

    return len(rebound_list)


def main_loop():
    """GitHub Actions 專用主控循環（五合一完全體：含大盤通知）"""
    global morning_scan_done_date, heartbeat_done_date
    global rank_error_notified, quote_error_notified

    start_now = get_tw_now()
    log(f"🚀 [{start_now.strftime('%Y-%m-%d %H:%M:%S')}] 雲端台股盤中雷達啟動...")

    if start_now.weekday() >= 5:
        log("今日為週末非交易日，程式自動結束。")
        return

    # 盤後手動測試模式
    if start_now.time() > dt_time(13, 30):
        log("目前時間已超過 13:30 收盤，執行大盤指數、官方 OpenAPI 與 MIS 連線快速測試。")
        test_stocks, rank_err = get_market_hot_stocks(10)
        test_session = create_twse_session()
        test_idx = get_market_index_quote(test_session)
        test_df, quote_err = get_realtime_quotes(test_stocks[:15], test_session)
        idx_status = (
            f"✅ {test_idx['price']} ({test_idx['diff']:+.2f} 點)"
            if test_idx
            else "⚠️ 未取得指數"
        )
        status_lines = [
            f"🤖 *雲端雷達連線測試 (五合一含大盤版)* ({start_now.strftime('%H:%M')})",
            f"• 加權指數 (`tse_t00.tw`)：{idx_status}",
            f"• 熱門排行來源：{'⚠️ 部分異常（' + rank_err + '）' if rank_err else f'✅ 正常（取得 {len(test_stocks)} 檔熱門股）'}",
            f"• 證交所 MIS 報價：{'⚠️ ' + quote_err if quote_err else f'✅ 成功取得 {len(test_df)}/15 檔報價'}",
            "目前為非盤中時段，測試完成已自動結束。",
        ]
        send_telegram_msg("\n".join(status_lines))
        return

    send_telegram_msg(
        f"🟢 *台股盤中雷達已於雲端啟動* ({start_now.strftime('%H:%M')})\n"
        "來源：加權指數 ＋ 證交所/櫃買官方 OpenAPI 熱門池\n"
        "模式：早盤掃描 ＋ 急拉點火 ＋ 緩步墊高 ＋ 跌深反彈 ＋ 大盤通知"
    )

    hot_stocks, rank_err = get_market_hot_stocks(TOP_N_PER_MARKET)
    if rank_err and not rank_error_notified:
        rank_error_notified = True
        send_telegram_msg(
            f"⚠️ *官方 OpenAPI 排行通知*\n訊息：`{rank_err}`\n目前監控清單共 `{len(hot_stocks)}` 檔。"
        )

    session = create_twse_session()
    consecutive_empty_quotes = 0
    ignited_total = 0
    accum_total = 0
    rebound_total = 0
    market_alert_total = 0

    while True:
        now = get_tw_now()
        cur_time = now.time()

        if cur_time > dt_time(13, 30):
            log(f"[{now.strftime('%H:%M:%S')}] 台股已收盤，今日監控結束。")
            send_telegram_msg(
                f"🏁 *今日盤中監控結束* ({now.strftime('%H:%M')})\n"
                f"• 大盤急拉/急殺通知：`{market_alert_total}` 次\n"
                f"• 急拉點火警報：`{ignited_total}` 次\n"
                f"• 主力緩步墊高：`{accum_total}` 次\n"
                f"• 跌深反彈通知：`{rebound_total}` 次\n"
                "雲端機器人已自動關機。"
            )
            break

        if cur_time < dt_time(9, 0):
            log(f"[{now.strftime('%H:%M:%S')}] 等待 09:00 開盤中...")
            time.sleep(30)
            continue

        # 模組 E：盤中優先監控大盤（09:00 ~ 13:25）
        if dt_time(9, 0) <= cur_time <= dt_time(13, 25):
            market_alert_total += monitor_market_index(session, now)

        valid_count = 0
        if hot_stocks:
            df, quote_err = get_realtime_quotes(hot_stocks, session)
            valid_count = len(df)

            if df.empty:
                consecutive_empty_quotes += 1
                if consecutive_empty_quotes == 3 and cur_time >= dt_time(9, 5):
                    session = create_twse_session()
                    if not quote_error_notified:
                        quote_error_notified = True
                        send_telegram_msg(
                            f"⚠️ *證交所 MIS 報價異常*\n已連續 3 輪未取得有效報價。\n細節：`{quote_err or '可能被雲端 IP 限流'}`"
                        )
            else:
                consecutive_empty_quotes = 0

                if dt_time(9, 10) <= cur_time <= dt_time(12, 45):
                    update_stock_history(df, now)

                if (
                    dt_time(9, 20) <= cur_time <= dt_time(10, 0)
                    and morning_scan_done_date != now.date()
                ):
                    run_0920_morning_scan(df, now)
                    morning_scan_done_date = now.date()

                if dt_time(9, 10) <= cur_time <= dt_time(12, 45):
                    ignited_total += detect_intraday_ignition(df, now)

                if dt_time(9, 20) <= cur_time <= dt_time(12, 45):
                    accum_total += detect_steady_accumulation(df, now)

                if dt_time(9, 15) <= cur_time <= dt_time(12, 30):
                    rebound_total += detect_oversold_rebound(df, now)

            if (
                dt_time(11, 0) <= cur_time <= dt_time(11, 15)
                and heartbeat_done_date != now.date()
            ):
                heartbeat_done_date = now.date()
                idx_line = (
                    f"{market_history[-1]['price']} ({market_history[-1]['diff']:+.2f} 點)"
                    if market_history
                    else "暫無資料"
                )
                send_telegram_msg(
                    f"💓 *盤中雷達狀態回報* ({now.strftime('%H:%M')})\n"
                    f"加權指數：`{idx_line}`\n"
                    f"有效報價：`{valid_count}/{len(hot_stocks)}` 檔 | 追蹤佇列：`{len(stock_history)}` 檔\n"
                    f"今日通知：大盤 `{market_alert_total}` / 急拉 `{ignited_total}` / 緩步 `{accum_total}` / 反彈 `{rebound_total}`"
                )

        log(
            f"[{now.strftime('%H:%M:%S')}] 本輪完成（名單 {len(hot_stocks)} 檔 / 有效報價 {valid_count} 檔 / 追蹤 {len(stock_history)} 檔），等待 {POLL_INTERVAL_SECONDS} 秒..."
        )
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main_loop()
