import os
from datetime import datetime, timedelta, timezone
import requests

# ================= 設定區 =================
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

TW_TZ = timezone(timedelta(hours=8))

# 篩選門檻
MIN_PRICE = 30.0
MAX_PRICE = 600.0
MIN_VOLUME_SHARES = 3000 * 1000  # 最低成交量：3,000 張（API 單位為股）
MIN_PCT_CHANGE = 2.0             # 當日至少上漲 2.0%
MAX_UPPER_SHADOW_PCT = 1.5       # 收盤價距離當日最高價不得超過 1.5%（強勢收高）
TOP_K = 5                        # 選出前 5 檔
# ==========================================

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
}


def to_float(val):
    if val is None:
        return None
    s = str(val).replace(",", "").strip()
    if s in ("", "-", "--", "X0.00"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def send_telegram_msg(message: str):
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
        if resp.status_code == 400:
            payload.pop("parse_mode", None)
            resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
    except Exception as e:
        print(f"Telegram 發送失敗: {e}")


def fetch_twse_institutional_map() -> dict:
    """抓取上市三大法人買賣超 (T86)，回傳 {代號: 合計買賣超張數}"""
    inst_map = {}
    url = "https://www.twse.com.tw/rwd/zh/fund/T86?response=json&selectType=ALLBUT0999"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=20)
        if resp.status_code == 200:
            data = resp.json()
            for row in data.get("data", []):
                if len(row) < 19:
                    continue
                code = str(row[0]).strip()
                if len(code) != 4 or code.startswith("00"):
                    continue
                # T86 最後一欄 (index 18) 為三大法人買賣超股數
                net_shares = to_float(row[18]) or 0
                inst_map[code] = round(net_shares / 1000, 1)  # 轉成張數
    except Exception as e:
        print(f"TWSE T86 法人資料抓取異常: {e}")
    return inst_map


def fetch_twse_candidates(inst_map: dict) -> list:
    """從 TWSE 官方 OpenAPI 篩選強勢收高上市股"""
    candidates = []
    url = "https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=20)
        if resp.status_code != 200:
            return candidates
        for item in resp.json():
            code = str(item.get("Code", "")).strip()
            name = str(item.get("Name", "")).strip()
            if len(code) != 4 or code.startswith("00"):
                continue

            close_p = to_float(item.get("ClosingPrice"))
            high_p = to_float(item.get("HighestPrice"))
            change = to_float(item.get("Change"))
            vol_shares = to_float(item.get("TradeVolume")) or 0

            if not close_p or not high_p or change is None:
                continue
            if not (MIN_PRICE <= close_p <= MAX_PRICE) or vol_shares < MIN_VOLUME_SHARES:
                continue

            prev_close = close_p - change
            if prev_close <= 0:
                continue

            pct_change = (change / prev_close) * 100
            upper_shadow_pct = ((high_p - close_p) / high_p) * 100
            inst_net_lots = inst_map.get(code, 0.0)

            if pct_change >= MIN_PCT_CHANGE and upper_shadow_pct <= MAX_UPPER_SHADOW_PCT:
                # 評分公式：收盤越接近最高、漲幅健康(3~9%)、三大法人買超越多，分數越高
                score = (inst_net_lots * 0.05) + (pct_change * 2.0) - (upper_shadow_pct * 3.0)
                candidates.append({
                    "market": "上市",
                    "code": code,
                    "name": name,
                    "close": close_p,
                    "pct": round(pct_change, 2),
                    "vol_lots": int(vol_shares / 1000),
                    "inst_net": inst_net_lots,
                    "upper_shadow": round(upper_shadow_pct, 2),
                    "score": score,
                })
    except Exception as e:
        print(f"TWSE OpenAPI 抓取異常: {e}")
    return candidates


def fetch_tpex_candidates() -> list:
    """從 TPEx 官方 OpenAPI 篩選強勢收高上櫃股"""
    candidates = []
    url = "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=20)
        if resp.status_code != 200:
            return candidates
        for item in resp.json():
            code = str(item.get("SecuritiesCompanyCode", "")).strip()
            name = str(item.get("CompanyName", "")).strip()
            if len(code) != 4 or code.startswith("00"):
                continue

            close_p = to_float(item.get("Close"))
            high_p = to_float(item.get("High"))
            change = to_float(item.get("Change"))
            vol_shares = to_float(item.get("TradingShares")) or 0

            if not close_p or not high_p or change is None:
                continue
            if not (MIN_PRICE <= close_p <= MAX_PRICE) or vol_shares < MIN_VOLUME_SHARES:
                continue

            prev_close = close_p - change
            if prev_close <= 0:
                continue

            pct_change = (change / prev_close) * 100
            upper_shadow_pct = ((high_p - close_p) / high_p) * 100

            if pct_change >= MIN_PCT_CHANGE and upper_shadow_pct <= MAX_UPPER_SHADOW_PCT:
                score = (pct_change * 2.0) - (upper_shadow_pct * 3.0)
                candidates.append({
                    "market": "上櫃",
                    "code": code,
                    "name": name,
                    "close": close_p,
                    "pct": round(pct_change, 2),
                    "vol_lots": int(vol_shares / 1000),
                    "inst_net": None,  # TPEx OpenAPI 日行情不含法人欄位
                    "upper_shadow": round(upper_shadow_pct, 2),
                    "score": score,
                })
    except Exception as e:
        print(f"TPEx OpenAPI 抓取異常: {e}")
    return candidates


def main():
    now = datetime.now(TW_TZ)
    print(f"[{now.strftime('%Y-%m-%d %H:%M:%S')}] 開始執行盤後隔日開高選股...")

    if now.weekday() >= 5:
        print("今日為週末非交易日，程式自動結束。")
        return

    inst_map = fetch_twse_institutional_map()
    all_candidates = fetch_twse_candidates(inst_map) + fetch_tpex_candidates()

    # 優先篩選：若上市股有法人買超資料，排除法人大賣超（< -300 張）的個股
    filtered = [
        c for c in all_candidates
        if c["inst_net"] is None or c["inst_net"] >= -300
    ]
    filtered.sort(key=lambda x: x["score"], reverse=True)
    top5 = filtered[:TOP_K]

    if not top5:
        send_telegram_msg(
            f"🌙 *盤後隔日開高選股* ({now.strftime('%Y-%m-%d')})\n"
            "今日符合「爆量＋強勢收高＋法人未大賣」的標的較少，建議明日開盤先保守觀望。"
        )
        return

    lines = [
        f"🌙 *盤後精選：5 檔明日有機會開高標的* ({now.strftime('%Y-%m-%d')})",
        "條件：量≥3000張 | 漲≥2% | 強勢收高(上影線≤1.5%)",
        "--------------------------------",
    ]
    for i, item in enumerate(top5, 1):
        inst_str = (
            f"法人 `{item['inst_net']:+.0f}` 張"
            if item["inst_net"] is not None
            else "上櫃強勢量價"
        )
        lines.append(
            f"{i}. *[{item['market']}] {item['name']} ({item['code']})*\n"
            f"   收盤：`{item['close']}` (`{item['pct']:+.2f}%`) | 量：`{item['vol_lots']}` 張\n"
            f"   籌碼：{inst_str} | 距日高：`-{item['upper_shadow']}%`"
        )
    lines.append("--------------------------------")
    lines.append(
        "💡 隔日操作提醒：開盤若直接跳空超過 +4% 勿盲目追高，等 09:20 回測均價線（VWAP）有守再切入。"
    )

    send_telegram_msg("\n".join(lines))
    print("盤後選股完成並已推播至 Telegram！")


if __name__ == "__main__":
    main()
