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

# 監控池設定
TOP_N_PER_MARKET = 60
POLL_INTERVAL_SECONDS = 120  # 盤中輪詢間隔（秒）

# Yahoo 排行 API 無法取得名單時的備援觀察池（確保不會監控 0 檔）
# 注意：實際掃描仍會套用下方 MIN_PRICE ~ MAX_PRICE 股價區間濾網
FALLBACK_WATCHLIST = [
    "7765", "6690", "3029", "3189", "3037", "8046",
    "3363", "3450", "4979", "2382", "3231", "2317",
    "2330", "2454", "2303", "2308", "2603", "2609",
    "2615", "3017", "2356", "6669", "3661", "3008",
    "2379", "3293", "2408", "3443", "2345", "1513",
]

# 基礎濾網
MIN_PRICE = 30.0
MAX_PRICE = 600.0          # 若也想監控超過 600 元的權值/高價股可調高此值
MIN_TOTAL_VOLUME = 1500

# 模組 A：早盤強勢股參數
MORN_MIN_PCT = 2.5
MORN_MAX_PCT = 5.5
MORN_MAX_VWAP_DIST = 2.0

# 模組 B：盤中急拉點火偵測參數（想收到更多提醒可將 JUMP 降為 1.2、SPIKE 降為 2.0）
IGNITION_JUMP_PCT = 1.5
IGNITION_MIN_DELTA_VOL = 150
IGNITION_VOL_SPIKE_RATIO = 2.5
IGNITION_MAX_PCT = 8.2
COOLDOWN_MINUTES = 30
# ==========================================

stock_history = {}
alert_cooldown = {}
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
        if resp.status_code != 200:
            log(f"Telegram 回應異常 HTTP {resp.status_code}: {resp.text[:200]}")
        resp.raise_for_status()
    except Exception as e:
        log(f"Telegram 發送失敗: {e}")


def to_valid_float(val):
    """安全轉換正數浮點數，過濾 None、空字串與 '-'"""
    if val is None or val == "" or val == "-":
        return None
    try:
        num = float(val)
        return num if num > 0 else None
    except (TypeError, ValueError):
        return None


def extract_yahoo_items(data) -> list:
    """相容不同 Yahoo 排行 JSON 結構"""
    if not isinstance(data, dict):
        return []
    inner = data.get("data")
    if isinstance(inner, dict) and isinstance(inner.get("list"), list):
        return inner["list"]
    if isinstance(inner, list):
        return inner
    if isinstance(data.get("list"), list):
        return data["list"]
    finance = data.get("finance")
    if isinstance(finance, dict):
        results = finance.get("result")
        if (
            isinstance(results, list)
            and results
            and isinstance(results[0], dict)
            and isinstance(results[0].get("quotes"), list)
        ):
            return results[0]["quotes"]
    return []


def get_market_hot_stocks(top_n: int = 60) -> tuple:
    """
    抓取全市場熱門普通股。
    回傳: (清單 list, 錯誤訊息 str, 是否切換為備援 bool)
    """
    hot_ex_ch = []
    errors = []
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json",
        "Referer": "https://tw.stock.yahoo.com/rank/volume",
    }

    endpoints = [
        (
            "tse",
            "https://tw.stock.yahoo.com/_td-stock/api/resource/StockServices.rank;exchange=TAI;limit=100;offset=0;period=1d;rankType=volume",
        ),
        (
            "otc",
            "https://tw.stock.yahoo.com/_td-stock/api/resource/StockServices.rank;exchange=TWO;limit=100;offset=0;period=1d;rankType=volume",
        ),
    ]

    for market_prefix, url in endpoints:
        try:
            resp = requests.get(url, headers=headers, timeout=10)
            if resp.status_code != 200:
                errors.append(f"{market_prefix} HTTP {resp.status_code}")
                log(f"抓取 {market_prefix} 熱門排行 HTTP 異常: {resp.status_code} | {resp.text[:150]}")
                continue

            try:
                data = resp.json()
            except ValueError:
                errors.append(f"{market_prefix} 非JSON回應")
                log(f"抓取 {market_prefix} 熱門排行非 JSON 回應：{resp.text[:200]}")
                continue

            list_items = extract_yahoo_items(data)
            if not list_items:
                errors.append(f"{market_prefix} 空清單")
                log(f"抓取 {market_prefix} 熱門排行回傳空清單，回應內容：{str(data)[:200]}")
                continue

            count = 0
            for item in list_items:
                if not isinstance(item, dict):
                    continue
                symbol = str(item.get("symbol") or item.get("ticker") or "").strip()
                code = symbol.split(".")[0].strip()
                if len(code) == 4 and code.isdigit() and not code.startswith("00"):
                    hot_ex_ch.append(f"{market_prefix}_{code}.tw")
                    count += 1
                    if count >= top_n:
                        break

            if count == 0:
                errors.append(f"{market_prefix} 過濾後 0 檔")
                log(
                    f"抓取 {market_prefix} 排行有 {len(list_items)} 筆，"
                    f"但過濾後為 0 檔，首筆格式：{str(list_items[0])[:200]}"
                )
        except Exception as e:
            errors.append(f"{market_prefix} 例外: {type(e).__name__}")
            log(f"抓取 {market_prefix} 熱門排行失敗: {e}")

    hot_ex_ch = list(dict.fromkeys(hot_ex_ch))

    if not hot_ex_ch:
        log("⚠️ 熱門排行 API 無有效資料，自動切換為內建備援觀察池。")
        fallback_list = []
        for code in FALLBACK_WATCHLIST:
            fallback_list.append(f"tse_{code}.tw")
            fallback_list.append(f"otc_{code}.tw")
        return fallback_list, "; ".join(errors) or "未知原因", True

    return hot_ex_ch, "; ".join(errors), False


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
        session.get("https://mis.twse.com.tw/stock/index.jsp", timeout=10)
    except Exception as e:
        log(f"初始化 MIS Session 提示: {e}")
    return session


def get_realtime_quotes(ex_ch_list: list, session: requests.Session) -> tuple:
    """
    透過證交所 MIS 介面抓取即時報價（含 z=='-' 備援取值）。
    回傳: (報價 DataFrame, 錯誤訊息 str, 原始 msgArray 筆數 int)
    """
    results = []
    errors = []
    batch_size = 50

    for i in range(0, len(ex_ch_list), batch_size):
        batch = "|".join(ex_ch_list[i : i + batch_size])
        url = (
            "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"
            f"?ex_ch={batch}&json=1&delay=0"
        )
        try:
            resp = session.get(url, timeout=10)
            if resp.status_code != 200:
                errors.append(f"MIS HTTP {resp.status_code}")
                log(f"MIS 報價 HTTP 異常: {resp.status_code}")
                continue
            data = resp.json()
            if "msgArray" in data and isinstance(data["msgArray"], list):
                results.extend(data["msgArray"])
            else:
                errors.append("MIS 缺少 msgArray")
                log(f"MIS 回傳異常格式: {str(data)[:200]}")
        except Exception as e:
            errors.append(f"MIS 例外: {type(e).__name__}")
            log(f"MIS 報價抓取異常: {e}")
        time.sleep(0.3)

    parsed_rows = []
    seen_codes = set()

    for item in results:
        if not isinstance(item, dict):
            continue
        code = item.get("c")
        name = item.get("n")
        if not code or not name or code in seen_codes:
            continue

        prev_close = to_valid_float(item.get("y"))
        if prev_close is None:
            continue

        # 最新成交價若為 '-'，依序改用試算/最佳委買/最佳委賣第一檔，避免漏掉標的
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

    return pd.DataFrame(parsed_rows), "; ".join(errors), len(results)


def run_0920_morning_scan(df: pd.DataFrame, now: datetime):
    """模組 A：早盤強勢股定期掃描（無論有無結果都發送報告）"""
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
            f"☀️ *早盤掃描完成* ({now.strftime('%H:%M')})\n"
            f"已成功抓取 `{len(df)}` 檔有效報價，目前暫無符合「量≥{MIN_TOTAL_VOLUME}張、漲幅{MORN_MIN_PCT}~{MORN_MAX_PCT}%、站穩均價」的標的，建議先觀望並等待盤中點火通知。"
        )
        send_telegram_msg(msg)
        return

    lines = [
        f"☀️ *早盤強勢選股* ({now.strftime('%H:%M')})",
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
    """模組 B：盤中急拉點火偵測器（含過舊快照防護）"""
    ignited_list = []
    max_valid_gap = POLL_INTERVAL_SECONDS * 2.2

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

        if code not in stock_history:
            stock_history[code] = deque(maxlen=6)

        hist = stock_history[code]

        if len(hist) >= 2:
            prev_snap = hist[-1]
            elapsed_sec = (now - prev_snap["ts"]).total_seconds()
            is_fresh_gap = 60 <= elapsed_sec <= max_valid_gap

            if is_fresh_gap and prev_snap["vol"] > 0:
                delta_pct = pct - prev_snap["pct"]
                delta_vol = vol - prev_snap["vol"]

                past_deltas = []
                for i in range(1, len(hist)):
                    gap = (hist[i]["ts"] - hist[i - 1]["ts"]).total_seconds()
                    dv = hist[i]["vol"] - hist[i - 1]["vol"]
                    if 60 <= gap <= max_valid_gap and dv >= 0:
                        past_deltas.append(dv)

                avg_delta_vol = (
                    (sum(past_deltas) / len(past_deltas)) if past_deltas else 10.0
                )
                avg_delta_vol = max(avg_delta_vol, 10.0)
                vol_spike_ratio = delta_vol / avg_delta_vol

                is_price_jump = delta_pct >= IGNITION_JUMP_PCT
                is_vol_burst = (delta_vol >= IGNITION_MIN_DELTA_VOL) and (
                    vol_spike_ratio >= IGNITION_VOL_SPIKE_RATIO
                )
                is_above_vwap = price > vwap
                is_near_high = price >= (high_p * 0.995)

                if (
                    is_price_jump
                    and is_vol_burst
                    and is_above_vwap
                    and is_near_high
                ):
                    last_alert = alert_cooldown.get(code)
                    if (
                        not last_alert
                        or (now - last_alert).total_seconds()
                        >= COOLDOWN_MINUTES * 60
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
                            "elapsed_min": round(elapsed_sec / 60, 1),
                            "vwap": vwap,
                            "total_vol": vol,
                        })

        hist.append({"ts": now, "price": price, "vol": vol, "pct": pct})

    if ignited_list:
        lines = [
            f"🚨 *盤中急拉點火警報* ({now.strftime('%H:%M:%S')})",
            "偵測到主力大單短線急拉、突破均價與日高：",
            "--------------------------------",
        ]
        for item in ignited_list:
            stop_loss = round(max(item["vwap"], item["price"] * 0.985), 2)
            lines.append(
                f"🔥 *{item['name']} ({item['code']})*\n"
                f"   現價：`{item['price']}` (當日 `{item['pct']:+.2f}%`)\n"
                f"   爆發力：{item['elapsed_min']}分鐘急拉 `+{item['delta_pct']}%` | 爆量 `+{item['delta_vol']}` 張 (`{item['vol_ratio']}x` 均量)\n"
                f"   均價線：`{item['vwap']}` | 總量：`{item['total_vol']}` 張\n"
                f"   🛡️ 參考停損防守：`{stop_loss}`"
            )
        lines.append("--------------------------------")
        lines.append(
            "⚡ 動作指引：開啟 App 確認「大戶買賣力紅柱跳增」與「外盤大單連續敲進」，切勿追高超過 +8%。"
        )
        send_telegram_msg("\n".join(lines))

    return len(ignited_list)


def main_loop():
    """GitHub Actions 專用主控循環（強化診斷與備援版）"""
    global morning_scan_done_date, heartbeat_done_date
    global rank_error_notified, quote_error_notified

    start_now = get_tw_now()
    log(f"🚀 [{start_now.strftime('%Y-%m-%d %H:%M:%S')}] 雲端台股盤中雷達啟動...")

    if start_now.weekday() >= 5:
        log("今日為週末非交易日，程式自動結束。")
        return

    # 盤後手動觸發時，立刻執行連線與 API 狀態診斷後結束
    if start_now.time() > dt_time(13, 30):
        log("目前時間已超過 13:30 收盤，執行連線與 API 狀態快速測試。")
        test_stocks, rank_err, used_fallback = get_market_hot_stocks(5)
        test_session = create_twse_session()
        test_df, quote_err, raw_count = get_realtime_quotes(test_stocks[:20], test_session)

        if used_fallback:
            rank_status = f"⚠️ 切換備援（{rank_err}）"
        elif rank_err:
            rank_status = f"⚠️ 部分正常（{rank_err}）"
        else:
            rank_status = f"✅ 正常（Yahoo 取得 {len(test_stocks)} 檔）"

        if quote_err:
            quote_status = f"⚠️ {quote_err}"
        elif not test_df.empty:
            samples = [
                f"{r['name']}({r['code']}) {r['price']}"
                for _, r in test_df.head(3).iterrows()
            ]
            quote_status = f"✅ 取得 {len(test_df)} 檔有效價（原始 {raw_count} 筆）\n  範例：{'、'.join(samples)}"
        else:
            quote_status = f"ℹ️ 已連線（原始 {raw_count} 筆），盤後暫無即時成交價"

        status_lines = [
            f"🤖 *雲端雷達連線測試* ({start_now.strftime('%H:%M')})",
            f"• 熱門排行來源：{rank_status}",
            f"• 證交所 MIS 報價：{quote_status}",
            "目前為非盤中時段，測試完成已自動結束。",
        ]
        send_telegram_msg("\n".join(status_lines))
        return

    send_telegram_msg(
        f"🟢 *台股盤中雷達已於雲端啟動* ({start_now.strftime('%H:%M')})\n"
        "將於 09:00～13:30 自動監控（已啟用早盤必回報、11:00 心跳與異常告警）。"
    )

    session = create_twse_session()
    hot_stocks = []
    last_rank_fetch_ts = 0
    consecutive_empty_quotes = 0
    ignited_total = 0

    while True:
        now = get_tw_now()
        cur_time = now.time()

        if cur_time > dt_time(13, 30):
            log(f"[{now.strftime('%H:%M:%S')}] 台股已收盤，今日監控結束。")
            send_telegram_msg(
                f"🏁 *今日盤中監控結束* ({now.strftime('%H:%M')})\n"
                f"今日累計發出 `{ignited_total}` 次盤中急拉點火警報，雲端機器人已自動關機。"
            )
            break

        if cur_time < dt_time(9, 0):
            log(f"[{now.strftime('%H:%M:%S')}] 等待 09:00 開盤中...")
            time.sleep(30)
            continue

        # 每 15 分鐘更新熱門清單
        if time.time() - last_rank_fetch_ts >= 900 or not hot_stocks:
            log(f"[{now.strftime('%H:%M:%S')}] 更新上市櫃成交量前 {TOP_N_PER_MARKET} 名清單...")
            hot_stocks, rank_err, used_fallback = get_market_hot_stocks(TOP_N_PER_MARKET)
            last_rank_fetch_ts = time.time()
            if rank_err and not rank_error_notified:
                rank_error_notified = True
                if used_fallback:
                    send_telegram_msg(
                        f"⚠️ *熱門排行 API 異常通知*\n原因：`{rank_err}`\n"
                        f"已自動切換為內建 {len(FALLBACK_WATCHLIST)} 檔備援觀察池繼續監控。"
                    )
                else:
                    send_telegram_msg(
                        f"⚠️ *熱門排行部分異常通知*\n原因：`{rank_err}`\n"
                        f"目前使用已抓到的 `{len(hot_stocks)}` 檔清單繼續監控。"
                    )

        valid_count = 0
        if hot_stocks:
            df, quote_err, _ = get_realtime_quotes(hot_stocks, session)
            valid_count = len(df)

            if df.empty:
                consecutive_empty_quotes += 1
                if consecutive_empty_quotes == 3 and cur_time >= dt_time(9, 5):
                    session = create_twse_session()
                    if not quote_error_notified:
                        quote_error_notified = True
                        send_telegram_msg(
                            f"⚠️ *證交所 MIS 報價異常*\n已連續 3 輪未取得有效報價。\n"
                            f"細節：`{quote_err or '可能受雲端 IP 限流或當下無成交資料'}`"
                        )
            else:
                consecutive_empty_quotes = 0

                # 1. 09:20 ~ 10:00 早盤例行掃描（放寬窗口緩衝排程延遲）
                if (
                    dt_time(9, 20) <= cur_time <= dt_time(10, 0)
                    and morning_scan_done_date != now.date()
                ):
                    run_0920_morning_scan(df, now)
                    morning_scan_done_date = now.date()

                # 2. 09:10 ~ 12:45 盤中急拉點火偵測
                if dt_time(9, 10) <= cur_time <= dt_time(12, 45):
                    ignited_total += detect_intraday_ignition(df, now)

            # 3. 11:00 ~ 11:15 心跳狀態回報
            if (
                dt_time(11, 0) <= cur_time <= dt_time(11, 15)
                and heartbeat_done_date != now.date()
            ):
                heartbeat_done_date = now.date()
                send_telegram_msg(
                    f"💓 *盤中雷達狀態回報* ({now.strftime('%H:%M')})\n"
                    f"有效報價：`{valid_count}` 檔 | 追蹤點火佇列：`{len(stock_history)}` 檔 | 今日已發警報：`{ignited_total}` 次"
                )

        log(
            f"[{now.strftime('%H:%M:%S')}] 本輪完成（名單 {len(hot_stocks)} 筆 / 有效報價 {valid_count} 檔 / 追蹤 {len(stock_history)} 檔），等待 {POLL_INTERVAL_SECONDS} 秒..."
        )
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main_loop()
