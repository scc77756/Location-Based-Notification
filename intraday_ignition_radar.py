import os
import time
from collections import deque
from datetime import datetime, time as dt_time, timedelta, timezone
import pandas as pd
import requests

# ================= 設定區 =================
# 從 GitHub Secrets (環境變數) 讀取，避免明碼外洩
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

# 強制設定台灣時區 (UTC+8)
TW_TZ = timezone(timedelta(hours=8))

# 監控池設定：自動抓取上市前 N 名 + 上櫃前 N 名熱門普通股
TOP_N_PER_MARKET = 60
POLL_INTERVAL_SECONDS = 120  # 盤中輪詢間隔（秒）

# 基礎濾網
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
COOLDOWN_MINUTES = 30
# ==========================================

stock_history = {}
alert_cooldown = {}
morning_scan_done_date = None


def get_tw_now() -> datetime:
    """取得台灣標準時間"""
    return datetime.now(TW_TZ)


def send_telegram_msg(message: str):
    """發送訊息至 Telegram"""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("【未設定 Telegram 環境變數，僅在終端機顯示】\n" + message)
        return

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "Markdown",
    }
    try:
        resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
    except Exception as e:
        print(f"Telegram 發送失敗: {e}")


def get_market_hot_stocks(top_n: int = 60) -> list:
    """自動抓取全市場（上市 TWSE + 上櫃 TPEx）當下成交量前 N 名普通股"""
    hot_ex_ch = []
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        )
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
            data = resp.json()
            list_items = data.get("data", {}).get("list", [])
            count = 0
            for item in list_items:
                symbol = item.get("symbol", "")
                code = symbol.split(".")[0]
                if len(code) == 4 and not code.startswith("00"):
                    hot_ex_ch.append(f"{market_prefix}_{code}.tw")
                    count += 1
                    if count >= top_n:
                        break
        except Exception as e:
            print(f"抓取 {market_prefix} 熱門排行失敗: {e}")

    return list(dict.fromkeys(hot_ex_ch))


def get_realtime_quotes(ex_ch_list: list) -> pd.DataFrame:
    """透過證交所 MIS 介面抓取即時報價與計算均價"""
    results = []
    batch_size = 50
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        )
    }

    for i in range(0, len(ex_ch_list), batch_size):
        batch = "|".join(ex_ch_list[i : i + batch_size])
        url = f"https://mis.twse.com.tw/stock/api/getStockInfo.jsp?ex_ch={batch}"
        try:
            resp = requests.get(url, headers=headers, timeout=10)
            data = resp.json()
            if "msgArray" in data:
                results.extend(data["msgArray"])
        except Exception as e:
            print(f"MIS 報價抓取異常: {e}")
        time.sleep(0.25)

    parsed_rows = []
    for item in results:
        try:
            code = item.get("c")
            name = item.get("n")
            z_price = item.get("z")
            y_close = item.get("y")
            o_price = item.get("o")
            h_price = item.get("h")
            l_price = item.get("l")
            v_lots = item.get("v")

            if not z_price or z_price == "-" or not y_close or y_close == "-":
                continue

            price = float(z_price)
            prev_close = float(y_close)
            open_p = float(o_price) if o_price != "-" else price
            high_p = float(h_price) if h_price != "-" else price
            low_p = float(l_price) if l_price != "-" else price
            volume = int(v_lots) if v_lots != "-" else 0

            pct_change = ((price - prev_close) / prev_close) * 100
            approx_vwap = (open_p + high_p + low_p + price * 2) / 5
            vwap_dist = ((price - approx_vwap) / approx_vwap) * 100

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
        except ValueError:
            continue

    return pd.DataFrame(parsed_rows)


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
        return

    lines = [
        f"☀️ *09:20 早盤強勢選股* ({now.strftime('%H:%M')})",
        "條件：量≥1500張 | 漲幅2.5~5.5% | 站穩均價",
        "--------------------------------",
    ]
    for _, row in candidates.iterrows():
        stop_loss = round(row["vwap"] * 0.995, 2)
        lines.append(
            f"🔹 *{row['name']} ({row['code']})* 現價 `{row['price']}` (+{row['pct_change']}%)\n"
            f"   均價 `{row['vwap']}` | 量 `{row['volume']}` 張 | 防守 `{stop_loss}`"
        )
    send_telegram_msg("\n".join(lines))


def detect_intraday_ignition(df: pd.DataFrame, now: datetime):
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

        if code not in stock_history:
            stock_history[code] = deque(maxlen=6)

        hist = stock_history[code]

        if len(hist) >= 2:
            prev_snap = hist[-1]
            delta_pct = pct - prev_snap["pct"]
            delta_vol = vol - prev_snap["vol"]

            past_deltas = [
                hist[i]["vol"] - hist[i - 1]["vol"]
                for i in range(1, len(hist))
                if hist[i]["vol"] >= hist[i - 1]["vol"]
            ]
            avg_delta_vol = (
                (sum(past_deltas) / len(past_deltas)) if past_deltas else 1
            )
            avg_delta_vol = max(avg_delta_vol, 10)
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
                        "vwap": vwap,
                        "total_vol": vol,
                    })

        hist.append({"ts": now, "price": price, "vol": vol, "pct": pct})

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
                f"   爆發力：2分鐘急拉 `+{item['delta_pct']}%` | 爆量 `+{item['delta_vol']}` 張 (`{item['vol_ratio']}x` 均量)\n"
                f"   均價線：`{item['vwap']}` | 總量：`{item['total_vol']}` 張\n"
                f"   🛡️ 建議停損防守：`{stop_loss}`"
            )
        lines.append("--------------------------------")
        lines.append(
            "⚡ 動作指引：立即開啟 App 確認「大戶買賣力紅柱跳增」與「外盤大單連續敲進」，切勿追高超過 +8%。"
        )
        send_telegram_msg("\n".join(lines))


def main_loop():
    """GitHub Actions 專用主控循環（開盤前等待 -> 盤中監控 -> 13:30 自動結束）"""
    global morning_scan_done_date
    start_now = get_tw_now()
    print(f"🚀 [{start_now.strftime('%Y-%m-%d %H:%M:%S')}] 雲端台股盤中雷達啟動...")

    # 若為週末直接結束，避免空轉
    if start_now.weekday() >= 5:
        print("今日為週末非交易日，程式自動結束。")
        return

    # 若手動觸發時已超過收盤時間，發送一則測試通知後結束
    if start_now.time() > dt_time(13, 30):
        print("目前時間已超過 13:30 收盤，程式結束。")
        send_telegram_msg(f"🤖 雲端雷達連線測試成功（目前時間 {start_now.strftime('%H:%M')} 為非盤中時段，已自動結束）。")
        return

    send_telegram_msg(f"🟢 *台股盤中雷達已於雲端啟動* ({start_now.strftime('%H:%M')})\n將於 09:00～13:30 自動監控全市場急拉點火標的。")

    hot_stocks = []
    last_rank_fetch_ts = 0

    while True:
        now = get_tw_now()
        cur_time = now.time()

        # 超過 13:30 收盤，跳出迴圈結束 GitHub Actions 任務
        if cur_time > dt_time(13, 30):
            print(f"[{now.strftime('%H:%M:%S')}] 台股已收盤，今日監控結束。")
            send_telegram_msg(f"🏁 *今日盤中監控結束* ({now.strftime('%H:%M')})，雲端機器人已自動關機。")
            break

        # 09:00 前先短暫等待開盤
        if cur_time < dt_time(9, 0):
            print(f"[{now.strftime('%H:%M:%S')}] 等待 09:00 開盤中...")
            time.sleep(30)
            continue

        # 盤中交易時段：09:00 ~ 13:30
        if time.time() - last_rank_fetch_ts >= 900 or not hot_stocks:
            print(f"[{now.strftime('%H:%M:%S')}] 更新上市櫃成交量前 {TOP_N_PER_MARKET} 名清單...")
            hot_stocks = get_market_hot_stocks(TOP_N_PER_MARKET)
            last_rank_fetch_ts = time.time()

        if hot_stocks:
            df = get_realtime_quotes(hot_stocks)
            if not df.empty:
                # 1. 09:20 ~ 09:22 早盤例行掃描
                if (
                    dt_time(9, 20) <= cur_time <= dt_time(9, 22)
                    and morning_scan_done_date != now.date()
                ):
                    run_0920_morning_scan(df, now)
                    morning_scan_done_date = now.date()

                # 2. 09:10 ~ 12:45 盤中急拉點火偵測
                if dt_time(9, 10) <= cur_time <= dt_time(12, 45):
                    detect_intraday_ignition(df, now)

        print(f"[{now.strftime('%H:%M:%S')}] 完成本輪掃描（監控 {len(hot_stocks)} 檔），等待 {POLL_INTERVAL_SECONDS} 秒...")
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main_loop()
