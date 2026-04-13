# 命令列參數解析
import argparse
# 非同步執行核心
import asyncio
# 讀取環境變數
import os
# 合約快取時間戳
import time
# 日誌輸出
import logging
# 關閉特定 SSL 警告
import urllib3
# 時間處理（UTC / 本地轉換）
from datetime import datetime, timezone
# 分組資料結構
from collections import defaultdict
# 型別註解
from typing import Any, Dict, List, Optional, Tuple
# 專案目錄下的 .env
from pathlib import Path

# Telegram HTTP 發送
import aiohttp
# 交易所 API（非同步）
import ccxt.async_support as ccxt

# [配置] 基礎設定
urllib3.disable_warnings(urllib3.exceptions.NotOpenSSLWarning)
logging.basicConfig(level=logging.INFO, format="%(asctime)s - [%(levelname)s] - %(message)s")
logger = logging.getLogger(__name__)


def _load_env_file_manual(path: Path) -> None:
    # 無 python-dotenv 時的簡易 .env 解析（KEY=VALUE，不覆寫已存在環境變數）
    if not path.is_file():
        return
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError:
        return
    for line in raw.splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        if "=" not in s:
            continue
        key, _, val = s.partition("=")
        key = key.strip()
        if not key or key in os.environ:
            continue
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
            val = val[1:-1]
        os.environ[key] = val


_env_path = Path(__file__).resolve().parent / ".env"
try:
    from dotenv import load_dotenv

    load_dotenv(_env_path)
except ImportError:
    _load_env_file_manual(_env_path)
    logger.warning("未安裝 python-dotenv，已用簡易方式讀取 .env；建議執行 pip install -r requirements.txt")

# 支援批次抓 funding 的交易所
BULK_FUNDING_EXCHANGES: Tuple[str, ...] = ("binance", "bybit", "bitget", "gateio", "okx")
# 需逐檔抓 funding 的交易所
ASYNC_FUNDING_EXCHANGES: Tuple[str, ...] = ("mexc",)
# 以「交易所+symbol」記錄前一次 funding 時間，用於推導 interval
FUNDING_TS_CACHE: Dict[Tuple[str, str], float] = {}
# 幣安 exchangeInfo 快取（避免每次驗證都拉整包）
_BINANCE_EXINFO_CACHE: Optional[Tuple[float, Dict[str, dict]]] = None
# exchangeInfo 快取秒數
_BINANCE_EXINFO_TTL_SEC = 3600
# --- 以下：觸發通知前「跨所商品一致性」驗證（各所公開 REST；CoinGecko 僅作第三方參考）---
# 正規化合約型態：目前腳本只交易 USDT 本位線性永續，跨所須同為此型態才通過
CONTRACT_KIND_LINEAR_USDT_PERPETUAL = "linear_usdt_perpetual"


def _parse_base_quote(unified_symbol: str) -> Optional[Tuple[str, str]]:
    # 從 ccxt 統一格式 BASE/QUOTE:SETTLE 取出標的幣與報價幣
    left = unified_symbol.split(":")[0]
    parts = left.split("/")
    if len(parts) != 2:
        return None
    return parts[0].strip().upper(), parts[1].strip().upper()


def _tg_escape_html(text: str) -> str:
    # Telegram HTML 需跳脫特殊字元
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


async def _binance_symbol_map(session: aiohttp.ClientSession) -> Dict[str, dict]:
    # 拉取並快取幣安 USDM 全量 exchangeInfo，依 symbol 查單檔
    global _BINANCE_EXINFO_CACHE
    now = time.time()
    if _BINANCE_EXINFO_CACHE and (now - _BINANCE_EXINFO_CACHE[0]) < _BINANCE_EXINFO_TTL_SEC:
        return _BINANCE_EXINFO_CACHE[1]
    url = "https://fapi.binance.com/fapi/v1/exchangeInfo"
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=45)) as resp:
        resp.raise_for_status()
        data = await resp.json()
    out: Dict[str, dict] = {}
    for row in data.get("symbols") or []:
        sym = row.get("symbol")
        if sym:
            out[sym] = row
    _BINANCE_EXINFO_CACHE = (now, out)
    return out


async def _fetch_meta_binance(session: aiohttp.ClientSession, base: str, quote: str) -> dict:
    sym = f"{base}{quote}"
    m = await _binance_symbol_map(session)
    row = m.get(sym)
    if not row:
        return {"exchange": "binance", "error": "not_found", "native_id": sym}
    if row.get("contractType") != "PERPETUAL":
        return {"exchange": "binance", "error": "not_perpetual", "native_id": sym}
    ba, qa = row.get("baseAsset"), row.get("quoteAsset")
    sub = row.get("underlyingSubType") or []
    sub_s = ",".join(sub) if isinstance(sub, list) else str(sub)
    label = f"{ba}/{qa} USDT-M 永續"
    # 幣安多半僅回傳代號，無專案全名
    token_label = f"代幣：{ba}（API 僅提供代號）｜{label}"
    return {
        "exchange": "binance",
        "native_id": sym,
        "base_asset": ba,
        "quote_asset": qa,
        "display_name": label,
        "extra": f"underlyingType={row.get('underlyingType')}, sub={sub_s}",
        "contract_kind": CONTRACT_KIND_LINEAR_USDT_PERPETUAL,
        "token_label": token_label,
        "is_linear_usdt_perp": True,
    }


async def _fetch_meta_bybit(session: aiohttp.ClientSession, base: str, quote: str) -> dict:
    sym = f"{base}{quote}"
    url = "https://api.bybit.com/v5/market/instruments-info"
    params = {"category": "linear", "symbol": sym}
    async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=15)) as resp:
        j = await resp.json()
    lst = (j.get("result") or {}).get("list") or []
    if not lst:
        return {"exchange": "bybit", "error": "not_found", "native_id": sym}
    row = lst[0]
    if row.get("contractType") != "LinearPerpetual":
        return {"exchange": "bybit", "error": "not_linear_perp", "native_id": sym}
    ba, qa = row.get("baseCoin"), row.get("quoteCoin")
    if str(row.get("settleCoin", "")).upper() != "USDT":
        return {"exchange": "bybit", "error": "not_usdt_settle", "native_id": sym}
    token_label = f"代幣：{ba}｜{ba}/{qa} USDT 線性永續"
    return {
        "exchange": "bybit",
        "native_id": sym,
        "base_asset": ba,
        "quote_asset": qa,
        "display_name": f"{ba}/{qa} 線性永續",
        "extra": f"settleCoin={row.get('settleCoin')}, status={row.get('status')}",
        "contract_kind": CONTRACT_KIND_LINEAR_USDT_PERPETUAL,
        "token_label": token_label,
        "is_linear_usdt_perp": True,
    }


async def _fetch_meta_okx(session: aiohttp.ClientSession, base: str, quote: str) -> dict:
    inst_id = f"{base}-{quote}-SWAP"
    url = "https://www.okx.com/api/v5/public/instruments"
    params = {"instType": "SWAP", "instId": inst_id}
    async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=15)) as resp:
        j = await resp.json()
    if j.get("code") != "0" or not j.get("data"):
        return {"exchange": "okx", "error": "not_found_or_inactive", "native_id": inst_id}
    row = j["data"][0]
    if row.get("state") != "live":
        return {"exchange": "okx", "error": "not_live", "native_id": inst_id}
    ct = str(row.get("ctType", "")).lower()
    settle = str(row.get("settleCcy", "")).upper()
    is_lin = ct == "linear" and settle == "USDT"
    # OKX 線性永續以 ctValCcy 為標的幣（uly 多為「BASE-QUOTE」組合字串）
    base_sym = str(row.get("ctValCcy") or base).upper()
    if not is_lin:
        return {"exchange": "okx", "error": "not_linear_usdt_swap", "native_id": inst_id}
    inst = row.get("instId") or inst_id
    token_label = f"代幣：{base_sym}｜{inst}（USDT 線性 SWAP）"
    return {
        "exchange": "okx",
        "native_id": inst_id,
        "base_asset": base_sym,
        "quote_asset": quote,
        "display_name": f"{inst} USDT 線性 SWAP",
        "extra": f"settleCcy={settle}, ctType={row.get('ctType')}, uly={row.get('uly')}",
        "contract_kind": CONTRACT_KIND_LINEAR_USDT_PERPETUAL,
        "token_label": token_label,
        "is_linear_usdt_perp": True,
    }


async def _fetch_meta_gate(session: aiohttp.ClientSession, base: str, quote: str) -> dict:
    cid = f"{base}_{quote}"
    url = f"https://api.gateio.ws/api/v4/futures/usdt/contracts/{cid}"
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
        if resp.status == 404:
            return {"exchange": "gateio", "error": "not_found", "native_id": cid}
        row = await resp.json()
    if str(row.get("status", "")).lower() != "trading":
        return {"exchange": "gateio", "error": "not_trading", "native_id": cid}
    gname = row.get("name", cid)
    token_label = f"代幣：{base}｜合約名：{gname}（USDT 永續）"
    return {
        "exchange": "gateio",
        "native_id": cid,
        "base_asset": base,
        "quote_asset": quote,
        "display_name": f"{gname} USDT 永續",
        "extra": f"in_delisting={row.get('in_delisting')}, type={row.get('type')}",
        "contract_kind": CONTRACT_KIND_LINEAR_USDT_PERPETUAL,
        "token_label": token_label,
        "is_linear_usdt_perp": True,
    }


async def _fetch_meta_bitget(session: aiohttp.ClientSession, base: str, quote: str) -> dict:
    sym = f"{base}{quote}"
    url = "https://api.bitget.com/api/v2/mix/market/contracts"
    params = {"productType": "USDT-FUTURES", "symbol": sym}
    async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=15)) as resp:
        j = await resp.json()
    if not isinstance(j, dict) or str(j.get("code", "")) != "00000":
        return {"exchange": "bitget", "error": "api_error", "native_id": sym}
    data = j.get("data")
    if not data:
        return {"exchange": "bitget", "error": "not_found", "native_id": sym}
    row = data[0] if isinstance(data, list) else data
    if str(row.get("symbolStatus", "")).lower() != "normal":
        return {"exchange": "bitget", "error": "not_normal", "native_id": sym}
    if str(row.get("symbolType", "")).lower() != "perpetual":
        return {"exchange": "bitget", "error": "not_perpetual", "native_id": sym}
    ba, qa = row.get("baseCoin"), row.get("quoteCoin")
    if str(qa).upper() != "USDT":
        return {"exchange": "bitget", "error": "not_usdt_quote", "native_id": sym}
    token_label = f"代幣：{ba}｜{ba}/{qa} USDT 永續（Bitget）"
    return {
        "exchange": "bitget",
        "native_id": sym,
        "base_asset": ba,
        "quote_asset": qa,
        "display_name": f"{ba}/{qa} USDT 永續（Bitget）",
        "extra": f"symbolType={row.get('symbolType')}",
        "contract_kind": CONTRACT_KIND_LINEAR_USDT_PERPETUAL,
        "token_label": token_label,
        "is_linear_usdt_perp": True,
    }


async def _fetch_meta_mexc(session: aiohttp.ClientSession, base: str, quote: str) -> dict:
    cid = f"{base}_{quote}"
    url = "https://contract.mexc.com/api/v1/contract/detail"
    params = {"symbol": cid}
    async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=15)) as resp:
        j = await resp.json()
    if not j.get("success") or not j.get("data"):
        return {"exchange": "mexc", "error": "not_found", "native_id": cid}
    row = j["data"]
    if int(row.get("state", -1)) != 0:
        return {"exchange": "mexc", "error": "not_listed", "native_id": cid}
    ba = row.get("baseCoin") or row.get("baseCoinName")
    qa = row.get("quoteCoin") or row.get("quoteCoinName")
    if str(row.get("settleCoin", "")).upper() != "USDT":
        return {"exchange": "mexc", "error": "not_usdt_settle", "native_id": cid}
    dn = row.get("displayNameEn") or row.get("displayName") or cid
    bcn = row.get("baseCoinName") or ba
    idx = row.get("indexOrigin") or []
    idx_s = ",".join(idx) if isinstance(idx, list) else str(idx)
    # 名稱與代號相同時不重複括號
    if str(bcn).upper() == str(ba).upper():
        token_label = f"代幣：{ba}｜顯示：{dn}"
    else:
        token_label = f"代幣：{bcn}（代號 {ba}）｜顯示：{dn}"
    return {
        "exchange": "mexc",
        "native_id": cid,
        "base_asset": ba,
        "quote_asset": qa,
        "display_name": str(dn),
        "extra": f"indexOrigin={idx_s}",
        "contract_kind": CONTRACT_KIND_LINEAR_USDT_PERPETUAL,
        "token_label": token_label,
        "is_linear_usdt_perp": True,
    }


async def _fetch_exchange_product_meta(session: aiohttp.ClientSession, exchange_id: str, base: str, quote: str) -> dict:
    # 依交易所呼叫對應公開 API，回傳統一格式的合約描述
    handlers = {
        "binance": _fetch_meta_binance,
        "bybit": _fetch_meta_bybit,
        "bitget": _fetch_meta_bitget,
        "gateio": _fetch_meta_gate,
        "okx": _fetch_meta_okx,
        "mexc": _fetch_meta_mexc,
    }
    fn = handlers.get(exchange_id)
    if not fn:
        return {"exchange": exchange_id, "error": "unsupported_exchange"}
    return await fn(session, base, quote)


async def _coingecko_reference_name(session: aiohttp.ClientSession, ticker: str) -> str:
    # 以 ticker 搜尋 CoinGecko，取同 ticker 中市值排名最佳者作為參考全名
    url = "https://api.coingecko.com/api/v3/search"
    try:
        async with session.get(url, params={"query": ticker}, timeout=aiohttp.ClientTimeout(total=12)) as resp:
            if resp.status != 200:
                return f"{ticker}（CoinGecko 查詢失敗 HTTP {resp.status}）"
            j = await resp.json()
    except Exception as e:
        return f"{ticker}（CoinGecko 異常: {e}）"
    coins = j.get("coins") or []
    want = ticker.upper()
    matches = [c for c in coins if str(c.get("symbol", "")).upper() == want]
    if not matches:
        return f"{ticker}（CoinGecko 無同 ticker 精確匹配）"

    def _rank_key(c: dict) -> Tuple[bool, int]:
        r = c.get("market_cap_rank")
        if r is None:
            return (True, 999999)
        try:
            return (False, int(r))
        except (TypeError, ValueError):
            return (True, 999999)

    matches.sort(key=_rank_key)
    top = matches[0]
    name = top.get("name") or ticker
    cid = top.get("id") or ""
    return f"{name}（CG id: {cid}）"


async def verify_cross_exchange_product(
    session: aiohttp.ClientSession, unified_symbol: str, exchange_a: str, exchange_b: str
) -> Tuple[bool, str]:
    """
    觸發通知前：過濾「代號相同但合約型態不同」，並要求兩所皆為 USDT 本位線性永續。
    通過時回傳可插入訊息的 HTML（含各所代幣／商品名稱）；失敗時為日誌用簡短原因。
    """
    parsed = _parse_base_quote(unified_symbol)
    if not parsed:
        return False, "無法解析統一 symbol"
    base, quote = parsed
    if quote != "USDT":
        return False, "僅支援 USDT 本位驗證"

    ma, mb = await asyncio.gather(
        _fetch_exchange_product_meta(session, exchange_a, base, quote),
        _fetch_exchange_product_meta(session, exchange_b, base, quote),
    )
    if ma.get("error"):
        return False, f"{exchange_a} 元資料失敗: {ma.get('error')}"
    if mb.get("error"):
        return False, f"{exchange_b} 元資料失敗: {mb.get('error')}"

    ba = str(ma.get("base_asset", "")).upper()
    bb = str(mb.get("base_asset", "")).upper()
    if not ba or ba != bb or ba != base:
        return False, f"底層幣不一致: {ba} vs {bb}（預期 {base}）"

    ka = ma.get("contract_kind")
    kb = mb.get("contract_kind")
    if not ka or not kb or ka != kb:
        return False, f"合約型態不一致: {ka!r} vs {kb!r}（已過濾代號相同但型態不同）"

    # 精簡排版：不呼叫 CoinGecko；若要恢復第三方參考名可取消下一行註解並一併還原下方註解區的訊息列
    # cg_line = await _coingecko_reference_name(session, base)
    ex_a = _display_ex(exchange_a)
    ex_b = _display_ex(exchange_b)
    # 與使用者約定之簡潔版面（標題列仍由主訊息 _display_symbol 提供）
    lines = [
        "━━━━━━━━━━━━━━━━\n" 
        "✅ <b>合約型態一致</b>\n"
        "(價差大於5%時商品可能不同)\n"]
    return True, "\n".join(lines)

# [TG 配置] 於 quant_trading_bot/.env 設定，或匯出環境變數
TG_BOT_TOKEN = (os.getenv("TG_BOT_TOKEN") or "").strip()
TG_CHAT_ID = (os.getenv("TG_CHAT_ID") or "").strip()

async def send_telegram_msg(text: str):
    # 未配置 token 時直接略過（避免測試環境報錯）
    if not TG_BOT_TOKEN or "請在這裡貼上" in TG_BOT_TOKEN:
        return
    # Telegram 發送端點
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    # 使用 HTML 讓訊息可加粗排版
    params = {"chat_id": TG_CHAT_ID, "text": text, "parse_mode": "HTML"}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, params=params) as resp:
                if resp.status != 200:
                    logger.error(f"TG 發送失敗: {await resp.text()}")
    except Exception as e:
        logger.error(f"TG 連線異常: {e}")

def _normalize_check_symbol(raw: str) -> str:
    # 支援 /check NTRN 或 /check NTRN/USDT 兩種輸入
    s = raw.strip().upper()
    if ":" in s and "/" in s:
        return s
    if "/" in s:
        return f"{s}:USDT"
    return f"{s}/USDT:USDT"

def _fmt_millions(v: float) -> str:
    return f"{v / 1_000_000:.2f}M"

def _build_check_report_header(symbol: str, min_local_volume: float, max_abs_price_spread: float, target_spread: float, max_alert_hours: float) -> List[str]:
    return [
        "🔎 <b>單幣檢查報告</b>",
        f"幣種：<b>{_display_symbol(symbol)}</b>",
        f"時間：{datetime.now().strftime('%Y-%m-%d %H:%M')}",
        "",
        "⚙️ <b>參數</b>",
        f"- 單所最低成交額：{min_local_volume:,.0f} 美元",
        f"- 最大允許絕對價差：{max_abs_price_spread * 100:.2f}%",
        f"- 目標利差門檻：{target_spread * 100:.2f}%",
        f"- 最晚提醒時窗：{max_alert_hours:.1f} 小時",
        "",
    ]

async def _diagnose_symbol_report(
    symbol: str,
    target_spread: float,
    min_local_volume: float,
    max_alert_hours: float,
    max_abs_price_spread: float,
) -> str:
    lines = _build_check_report_header(symbol, min_local_volume, max_abs_price_spread, target_spread, max_alert_hours)
    scan_exchanges = list(BULK_FUNDING_EXCHANGES) + ["mexc"]

    rows: List[dict] = []
    volume_blocked: List[Tuple[str, float]] = []
    status_lines: List[str] = []
    reason_lines: List[str] = []

    for exid in scan_exchanges:
        ex = getattr(ccxt, exid)(_exchange_config(exid))
        try:
            await asyncio.wait_for(ex.load_markets(), timeout=20.0)
            market = ex.markets.get(symbol)
            if not market:
                status_lines.append(f"- {_display_ex(exid)}：❌ 無此合約")
                continue
            tradable = _is_market_tradable(market)
            raw_status = market.get("status") or market.get("info", {}).get("status") or "N/A"
            if not tradable:
                status_lines.append(f"- {_display_ex(exid)}：❌ 擋掉（status={raw_status}）")
                continue
            status_lines.append(f"- {_display_ex(exid)}：✅ 可交易")

            fr = None
            tk = None
            try:
                if exid in BULK_FUNDING_EXCHANGES:
                    all_fr = await asyncio.wait_for(ex.fetch_funding_rates(), timeout=40.0)
                    if isinstance(all_fr, dict):
                        fr = all_fr.get(symbol)
                    all_tk = await asyncio.wait_for(ex.fetch_tickers(), timeout=40.0)
                    if isinstance(all_tk, dict):
                        tk = all_tk.get(symbol)
                else:
                    fr, tk = await asyncio.gather(
                        asyncio.wait_for(ex.fetch_funding_rate(symbol), timeout=20.0),
                        asyncio.wait_for(ex.fetch_ticker(symbol), timeout=20.0),
                    )
            except Exception as fe:
                reason_lines.append(f"- {_display_ex(exid)}：資料抓取失敗（{fe}）")
                continue

            if not fr or not tk:
                reason_lines.append(f"- {_display_ex(exid)}：缺少 funding 或 ticker")
                continue

            est = _est_usd_volume(tk)
            if est < min_local_volume:
                volume_blocked.append((_display_ex(exid), est))
                continue

            row = _funding_row(exid, symbol, fr, tk, min_local_volume)
            if not row:
                reason_lines.append(f"- {_display_ex(exid)}：未通過 funding/timestamp 檢查")
                continue
            rows.append(row)
        except Exception as e:
            reason_lines.append(f"- {_display_ex(exid)}：檢查失敗（{e}）")
        finally:
            await ex.close()

    lines.append("1) 市場可交易狀態檢查")
    lines.extend(status_lines or ["- 無資料"])
    lines.append("")

    lines.append("2) 成交額門檻檢查")
    if volume_blocked:
        for exn, v in volume_blocked:
            lines.append(f"- {exn}：{_fmt_millions(v)} USD ❌（低於 {_fmt_millions(min_local_volume)}）")
        ex_list = " / ".join([exn for exn, _ in volume_blocked])
        v_list = " / ".join([_fmt_millions(v) for _, v in volume_blocked])
        lines.append(f"- 摘要：其他有資料的腿（{ex_list}）被 {min_local_volume :,.0f} USD 擋掉，成交額不足")
        lines.append(f"- 估算成交額：{v_list}")
    else:
        lines.append("- 成交額門檻通過")
    lines.append("")

    lines.append("3) 價差上限檢查")
    price_filter_hits: List[str] = []
    has_pair = False
    if len(rows) >= 2:
        has_pair = True
        time_groups = defaultdict(list)
        for r in rows:
            time_groups[round(r["hours_left"])].append(r)
        for _, g in time_groups.items():
            if len(g) < 2:
                continue
            s_leg = max(g, key=lambda x: x["rate"])
            l_leg = min(g, key=lambda x: x["rate"])
            ps = (s_leg["last_price"] - l_leg["last_price"]) / ((s_leg["last_price"] + l_leg["last_price"]) / 2)
            if max_abs_price_spread > 0 and abs(ps) > max_abs_price_spread:
                price_filter_hits.append(
                    f"- 同結算：abs(price_spread)={abs(ps) * 100:.2f}% > {max_abs_price_spread * 100:.2f}% ❌"
                )

        t = sorted(rows, key=lambda x: x["hours_left"])[0]
        hedges = [r for r in rows if r["hours_left"] > t["hours_left"]]
        if hedges:
            if t["rate"] > 0:
                h = min(hedges, key=lambda x: x["rate"])
                long_leg, short_leg = h, t
            else:
                h = max(hedges, key=lambda x: x["rate"])
                long_leg, short_leg = t, h
            ps = (short_leg["last_price"] - long_leg["last_price"]) / (
                (short_leg["last_price"] + long_leg["last_price"]) / 2
            )
            if max_abs_price_spread > 0 and abs(ps) > max_abs_price_spread:
                price_filter_hits.append(
                    f"- 跨時狙擊：abs(price_spread)={abs(ps) * 100:.2f}% > {max_abs_price_spread * 100:.2f}% ❌"
                )

    if not has_pair:
        lines.append("- 無可用配對（前一步已清空腿）")
    elif price_filter_hits:
        lines.extend(price_filter_hits)
    else:
        lines.append("- 價差上限未觸發")
    lines.append("")

    lines.append("4) 商品驗證（合約型態 / 底層）")
    if len(rows) < 2:
        lines.append("- 本輪未觸發（無可用配對）")
    else:
        # 只做快速可行性檢查，不重複模擬完整策略選腿
        a = rows[0]["exchange"]
        b = rows[1]["exchange"]
        async with aiohttp.ClientSession() as s:
            ok, payload = await verify_cross_exchange_product(s, symbol, a, b)
        if ok:
            lines.append(f"- 驗證可通過（示例腿：{_display_ex(a)} / {_display_ex(b)}）")
        else:
            lines.append(f"- 驗證未通過：{payload}")
    lines.append("")

    lines.append("🧾 <b>最終結論</b>")
    if len(rows) < 2:
        lines.append("- 本輪未產生通知")
        lines.append("- 主因：交易所可交易狀態 + 成交額門檻")
    elif price_filter_hits:
        lines.append("- 本輪未產生通知")
        lines.append("- 主因：價差超過上限門檻")
    else:
        lines.append("- 已通過前置檢查，可進入正常策略判斷")

    if reason_lines:
        lines.append("")
        lines.append("（補充）其他資料錯誤")
        lines.extend(reason_lines[:6])

    return "\n".join(lines)

async def _handle_tg_check_once(
    tg_offset: int,
    target_spread: float,
    min_local_volume: float,
    max_alert_hours: float,
    max_abs_price_spread: float,
) -> int:
    # 讀取 Telegram 指令：/check 幣種
    if not TG_BOT_TOKEN or "請在這裡貼上" in TG_BOT_TOKEN:
        return tg_offset
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/getUpdates"
    params = {"timeout": 1, "offset": tg_offset}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, params=params) as resp:
                data = await resp.json()
    except Exception as e:
        logger.warning(f"[TG 指令輪詢失敗] {e}")
        return tg_offset

    updates = data.get("result") or []
    next_offset = tg_offset
    for upd in updates:
        uid = upd.get("update_id")
        if isinstance(uid, int):
            next_offset = max(next_offset, uid + 1)
        msg = upd.get("message") or {}
        text = str(msg.get("text") or "").strip()
        chat_id = str((msg.get("chat") or {}).get("id") or "")
        if not text.startswith("/check"):
            continue
        if TG_CHAT_ID and chat_id and chat_id != str(TG_CHAT_ID):
            continue
        parts = text.split()
        if len(parts) < 2:
            await send_telegram_msg("請使用：/check 幣種代號，例如 /check NTRN")
            continue
        symbol = _normalize_check_symbol(parts[1])
        report = await _diagnose_symbol_report(
            symbol,
            target_spread=target_spread,
            min_local_volume=min_local_volume,
            max_alert_hours=max_alert_hours,
            max_abs_price_spread=max_abs_price_spread,
        )
        await send_telegram_msg(report)
    return next_offset


async def _run_tg_check_daemon(args: argparse.Namespace) -> None:
    # 常駐僅處理 Telegram /check，不執行全市場掃描（掃描交給 cron）
    logger.info("[TG /check] 常駐模式：僅輪詢指令，不執行全市場掃描")
    tg_offset = await _init_tg_offset_from_latest()
    while True:
        tg_offset = await _handle_tg_check_once(
            tg_offset,
            target_spread=args.target_spread,
            min_local_volume=args.min_local_volume,
            max_alert_hours=args.max_alert_hours,
            max_abs_price_spread=args.max_abs_price_spread,
        )
        await asyncio.sleep(2)


async def _init_tg_offset_from_latest() -> int:
    # 啟動時將 offset 對齊到「目前最新」update，避免重啟後重播舊 /check 指令
    if not TG_BOT_TOKEN or "請在這裡貼上" in TG_BOT_TOKEN:
        return 0
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/getUpdates"
    params = {"timeout": 0, "limit": 1, "offset": -1}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                data = await resp.json()
        updates = data.get("result") or []
        if not updates:
            logger.info("[TG /check] 啟動初始化：無歷史 update，offset=0")
            return 0
        uid = updates[-1].get("update_id")
        if isinstance(uid, int):
            init_offset = uid + 1
            logger.info(f"[TG /check] 啟動初始化：offset={init_offset}（僅處理啟動後新訊息）")
            return init_offset
    except Exception as e:
        logger.warning(f"[TG /check] offset 初始化失敗，將從 0 開始：{e}")
    return 0

def _exchange_config(exchange_id: str) -> dict:
    # 統一啟用限頻，避免被 API 封鎖
    cfg: Dict[str, Any] = {"enableRateLimit": True}
    # 幣安用 future，其餘用 swap
    cfg["options"] = {"defaultType": "future" if exchange_id == "binance" else "swap"}
    return cfg

def _est_usd_volume(ticker: dict) -> float:
    v_quote = ticker.get("quoteVolume") or 0
    v_base = ticker.get("baseVolume") or 0
    last_price = ticker.get("last") or 1
    return float(max(v_quote, v_base * last_price))

def _normalize_symbol(symbol: str) -> str:
    return symbol.replace("/", "").split(":")[0].upper()

def _is_market_tradable(market: Optional[dict]) -> bool:
    if not market or market.get("active") is False:
        return False
    status = str(market.get("status") or market.get("info", {}).get("status") or "").upper()
    if status and status not in {"TRADING", "OPEN", "LISTED", "ONLINE", "NORMAL"}:
        return False
    return True

def _infer_interval(exchange_id: str, symbol: str, current_ts: Optional[float]) -> Optional[str]:
    # 無時間戳無法推導
    if not current_ts:
        return None
    key = (exchange_id, _normalize_symbol(symbol))
    prev_ts = FUNDING_TS_CACHE.get(key)
    FUNDING_TS_CACHE[key] = current_ts
    if not prev_ts:
        return None
    delta_hours = abs(current_ts - prev_ts) / 3600000.0
    # 用前後兩次 funding 時間差推導常見週期
    for h in (1, 2, 4, 8, 12):
        if abs(delta_hours - h) <= 0.5:
            return f"{h}h"
    return None

def _funding_row(exchange_id: str, symbol: str, funding: dict, ticker: dict, min_local_volume: float) -> Optional[dict]:
    # 單所流動性過低時不納入機會計算
    est_usd_volume = _est_usd_volume(ticker)
    if est_usd_volume < min_local_volume:
        return None

    # 沒有 funding 或價格異常時略過
    rate = funding.get("fundingRate")
    last_price = float(ticker.get("last") or 0)
    if rate is None or last_price <= 0:
        return None

    # 下次結算時間缺失時略過
    next_time = funding.get("fundingTimestamp")
    if not next_time:
        return None

    # 只保留未結算的資料
    hours_left = (next_time - datetime.now(timezone.utc).timestamp() * 1000) / 3600000.0
    if hours_left <= 0:
        return None

    # 優先用 API 回傳 interval，沒有再用時間差推導
    interval_value = funding.get("interval") or _infer_interval(exchange_id, symbol, next_time)

    return {
        "exchange": exchange_id,
        "rate": rate,
        "hours_left": hours_left,
        "funding_timestamp": next_time,
        "funding_interval": interval_value,
        "last_price": last_price,
        "error": None,
    }

def _display_ex(exchange_id: str) -> str:
    return exchange_id.replace("kucoinfutures", "kucoin").upper()

def _display_symbol(symbol: str) -> str:
    return symbol.split(":")[0]

def _format_time(timestamp_ms: Optional[float]) -> str:
    if not timestamp_ms:
        return "N/A"
    return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc).astimezone().strftime("%H:%M")

def _format_intv(interval_value: Optional[str]) -> str:
    if not interval_value:
        return "每?小時"
    raw = str(interval_value).strip().lower()
    return f"每{raw[:-1]}小時" if raw.endswith("h") else f"每{raw}小時"


def _price_spread_ratio(p_short: float, p_long: float) -> float:
    # 與策略一致：(做空腿價 - 做多腿價) / 均價
    avg = (p_short + p_long) / 2
    if avg <= 0:
        return 0.0
    return (p_short - p_long) / avg


async def _fetch_1m_ohlcv_closes(exchange_id: str, symbol: str, limit: int = 40) -> Optional[List[float]]:
    # 拉 1 分 K 收盤價（時間遞增），需至少 32 根以對應 [-31]/[-16]/[-1]
    ex = getattr(ccxt, exchange_id)(_exchange_config(exchange_id))
    try:
        await asyncio.wait_for(ex.load_markets(), timeout=20.0)
        ohlcv = await asyncio.wait_for(ex.fetch_ohlcv(symbol, timeframe="1m", limit=limit), timeout=25.0)
        if not ohlcv or len(ohlcv) < 32:
            return None
        return [float(c[4]) for c in ohlcv]
    except Exception as e:
        logger.warning(f"[OHLCV] {exchange_id} {symbol}: {e}")
        return None
    finally:
        await ex.close()


async def _price_converge_30m_15m_now(short_ex: str, long_ex: str, symbol: str) -> Tuple[bool, str, str]:
    """
    1m 收盤：[-31][-16][-1] 三點價差比須嚴格遞減 r30 > r15 > r_now。
    回傳 (是否通過, Telegram 短句, logger 用詳情)。
    """
    cshort, clong = await asyncio.gather(
        _fetch_1m_ohlcv_closes(short_ex, symbol),
        _fetch_1m_ohlcv_closes(long_ex, symbol),
    )
    if not cshort or not clong or len(cshort) < 32 or len(clong) < 32:
        detail = "K 線不足或抓取失敗"
        return False, "❌ 價格未收斂", detail
    ps = cshort[-31], cshort[-16], cshort[-1]
    pl = clong[-31], clong[-16], clong[-1]
    if min(ps + pl) <= 0:
        detail = "價格<=0"
        return False, "❌ 價格未收斂", detail
    r30 = _price_spread_ratio(ps[0], pl[0])
    r15 = _price_spread_ratio(ps[1], pl[1])
    r_now = _price_spread_ratio(ps[2], pl[2])
    detail = (
        f"{_display_ex(short_ex)}/{_display_ex(long_ex)} "
        f"r30={r30 * 100:.4f}% r15={r15 * 100:.4f}% r_now={r_now * 100:.4f}%"
    )
    if r30 > r15 > r_now:
        return True, "⭕️ 價格有收斂", detail
    return False, "❌ 價格未收斂", detail


async def _price_converge_suffix_for_alert(symbol: str, require: bool, short_ex: str, long_ex: str) -> str:
    # 套利通知專用：與 /check 報告無關；通過與否皆記錄 logger.info，並回傳供主訊息行尾附註
    if not require:
        return ""
    ok, short_line, detail = await _price_converge_30m_15m_now(short_ex, long_ex, symbol)
    sym_d = _display_symbol(symbol)
    logger.info(f"[價格收斂 1mK] {sym_d} {short_line} | {detail}")
    return "（⭕️ 有收斂）" if ok else "（❌ 未收斂）"


async def get_symbols_by_volume(min_volume_usd: float = 3_000_000):
    # 以 Binance 作為全市場流動性篩選基準
    exchange = ccxt.binance(_exchange_config("binance"))
    try:
        logger.info(f"連線篩選 24H 交易額 > {min_volume_usd / 1e6:.0f}M 美金的合約")
        await asyncio.wait_for(exchange.load_markets(), timeout=5.0)
        tickers = await asyncio.wait_for(exchange.fetch_tickers(), timeout=10.0)
        # 僅保留：USDT 永續 + 成交量達標 + 市場可交易
        qualified = [
            {"symbol": t["symbol"], "vol": t["quoteVolume"]}
            for s, t in tickers.items()
            if s.endswith(":USDT")
            and t.get("quoteVolume")
            and t["quoteVolume"] >= min_volume_usd
            and _is_market_tradable(exchange.markets.get(s))
        ]
        qualified.sort(key=lambda x: x["vol"], reverse=True)
        return [item["symbol"] for item in qualified]
    except Exception as e:
        logger.error(f"[獲取清單失敗] {e}")
        return []
    finally:
        await exchange.close()

async def _prefetch_bulk(exchange_id: str) -> Tuple[str, Dict[str, dict], Dict[str, dict]]:
    # 批次預取：單次拿到該交易所的 funding 與 ticker
    ex = getattr(ccxt, exchange_id)(_exchange_config(exchange_id))
    fmap, tmap = {}, {}
    try:
        await asyncio.wait_for(ex.load_markets(), timeout=30.0)
        raw_rates = await asyncio.wait_for(ex.fetch_funding_rates(), timeout=60.0)
        raw_tickers = await asyncio.wait_for(ex.fetch_tickers(), timeout=60.0)

        # Binance 額外拉 interval，補齊每幾小時結算
        raw_intervals = {}
        if exchange_id == "binance":
            try:
                raw_intervals = await asyncio.wait_for(ex.fetch_funding_intervals(), timeout=60.0)
            except Exception:
                pass

        if isinstance(raw_rates, dict):
            for sym, fr in raw_rates.items():
                if isinstance(fr, dict) and fr.get("fundingRate") is not None and _is_market_tradable(ex.markets.get(sym)):
                    # 若原始 funding 無 interval，優先用 interval API 回填
                    if exchange_id == "binance" and raw_intervals:
                        ientry = raw_intervals.get(sym) or raw_intervals.get(_normalize_symbol(sym))
                        if isinstance(ientry, dict) and ientry.get("interval"):
                            fr["interval"] = ientry["interval"]
                    fmap[sym] = fr
        if isinstance(raw_tickers, dict):
            tmap = raw_tickers
    except Exception as e:
        logger.warning(f"[批次失敗] {exchange_id}: {e}")
    finally:
        await ex.close()
    return exchange_id, fmap, tmap

async def _prefetch_mexc(symbols: List[str], min_vol: float, sem: asyncio.Semaphore) -> Dict[str, Optional[dict]]:
    # MEXC 走逐檔抓取（用 semaphore 限制併發）
    out, ex = {}, ccxt.mexc(_exchange_config("mexc"))
    if not symbols:
        return out
    try:
        await asyncio.wait_for(ex.load_markets(), timeout=30.0)

        async def one(sym: str):
            async with sem:
                try:
                    if not _is_market_tradable(ex.markets.get(sym)):
                        return sym, None
                    fr, tk = await asyncio.gather(ex.fetch_funding_rate(sym), ex.fetch_ticker(sym))
                    return sym, _funding_row("mexc", sym, fr, tk, min_vol)
                except Exception:
                    return sym, None

        for sym, row in await asyncio.gather(*[one(s) for s in symbols]):
            out[sym] = row
    except Exception as e:
        logger.warning(f"[MEXC 失敗] {e}")
    finally:
        await ex.close()
    return out

async def _run_sniper_logic(
    symbol: str,
    valid_data: List[dict],
    target_spread: float,
    max_alert_hours: float,
    product_verify: bool = True,
    max_abs_price_spread: float = 0.05,
    require_price_converge_30m: bool = True,
) -> None:
    # 少於兩腿無法組合套利
    if len(valid_data) < 2:
        return

    # 先按「結算剩餘小時（四捨五入）」分組，優先找同時結算機會
    time_groups = defaultdict(list)
    for r in valid_data:
        time_groups[round(r["hours_left"])].append(r)

    best_logic1 = None
    for _, group in time_groups.items():
        if len(group) < 2:
            continue
        best_short = max(group, key=lambda x: x["rate"])
        best_long = min(group, key=lambda x: x["rate"])
        # funding 差益（主收益之一）
        funding_spread = best_short["rate"] - best_long["rate"]
        p_short, p_long = best_short["last_price"], best_long["last_price"]
        avg_price = (p_short + p_long) / 2
        # 價差收斂收益（做空腿價格 - 做多腿價格）/ 平均價
        price_spread = (p_short - p_long) / avg_price
        # 絕對價差過大（預設 >5%）視為異常，不納入候選；
        # 但若資金費率差 > 1%，則不套用此價差上限過濾
        if max_abs_price_spread > 0 and abs(price_spread) > max_abs_price_spread and funding_spread <= 0.01:
            continue
        # 總收益 = 資金費率差益 + 價格收斂
        total_yield = funding_spread + price_spread
        # 特例：只接受正向價格收斂 > 2%
        force_price_trigger = price_spread > 0.02
        force_funding_trigger = funding_spread > 0.01
        # 一般條件：總收益與資金差益都必須達標
        normal_pass = total_yield >= target_spread and funding_spread >= target_spread
        if not (normal_pass or force_price_trigger or force_funding_trigger):
            continue
        if best_logic1 is None or total_yield > best_logic1["total_yield"]:
            best_logic1 = {
                "short": best_short,
                "long": best_long,
                "f_spread": funding_spread,
                "p_spread": price_spread,
                "total_yield": total_yield,
                "force_price_trigger": force_price_trigger,
                "force_funding_trigger": force_funding_trigger,
            }

    # 有同結算機會時優先發送，並跳過跨時狙擊
    if best_logic1:
        s_leg, l_leg = best_logic1["short"], best_logic1["long"]
        # 任一腿在 max_alert_hours 內才通知；兩腿都遠則忽略
        if l_leg["hours_left"] > max_alert_hours and s_leg["hours_left"] > max_alert_hours:
            return
        # 價格特例時在訊息內加註記，方便回看判斷原因
        override_tags = []
        if best_logic1.get("force_price_trigger"):
            override_tags.append("價格利差特例觸發 (>2%)")
        if best_logic1.get("force_funding_trigger"):
            override_tags.append("資金費率特例觸發 (>1%)")
        override_line = f" ⚠️ {' / '.join(override_tags)}\n" if override_tags else ""
        # 僅在跨所元資料與底層幣比對通過後才發送（可用 --skip-product-verify 略過）
        product_block = ""
        if product_verify:
            async with aiohttp.ClientSession() as v_sess:
                v_ok, v_payload = await verify_cross_exchange_product(v_sess, symbol, l_leg["exchange"], s_leg["exchange"])
            if not v_ok:
                logger.info(f"[略過通知] {_display_symbol(symbol)}：{v_payload}")
                return
            product_block = v_payload + "\n"
        converge_suffix = await _price_converge_suffix_for_alert(
            symbol, require_price_converge_30m, s_leg["exchange"], l_leg["exchange"]
        )
        msg = (
            f"\n<b>{_display_symbol(symbol)}</b>\n"
            f"{product_block}"
            f" 🎯 <b>總組合收益: {best_logic1['total_yield'] * 100:.4f}%</b>\n"
            f" ├ 費率差益: {best_logic1['f_spread'] * 100:.4f}%\n"
            f" └ 價格收斂: {best_logic1['p_spread'] * 100:.4f}%{converge_suffix}\n"
            f"{override_line}"
            "━━━━━━━━━━━━━━━━\n"
            f"  - 🔴 做多: <b>{_display_ex(l_leg['exchange'])}</b> (費率 {l_leg['rate'] * 100:.4f}%\n"
            f"結算：{_format_time(l_leg.get('funding_timestamp'))}，{_format_intv(l_leg.get('funding_interval'))}\n\n"
            f"  - 🟢 做空: <b>{_display_ex(s_leg['exchange'])}</b> (費率 {s_leg['rate'] * 100:.4f}%\n"
            f"結算：{_format_time(s_leg.get('funding_timestamp'))}，{_format_intv(s_leg.get('funding_interval'))}\n\n"
            f"⏰ {datetime.now().strftime('%m-%d %H:%M')}\n"
            "━━━━━━━━━━━━━━━━\n"
        )
        print(msg)
        await send_telegram_msg(msg)
        return

    # 若無同結算機會，改跑跨時狙擊（最近結算對上較晚結算）
    time_sorted = sorted(valid_data, key=lambda x: x["hours_left"])
    target_ex = time_sorted[0]
    # 主攻所本身 funding 強度不足就不做
    if abs(target_ex["rate"]) < target_spread:
        return
    hedge_candidates = [r for r in valid_data if r["hours_left"] > target_ex["hours_left"]]
    if not hedge_candidates:
        return

    # 正向/負向 funding 下的對沖腿選擇策略
    if target_ex["rate"] > 0:
        hedge_ex = min(hedge_candidates, key=lambda x: x["rate"])
        long_leg, short_leg = hedge_ex, target_ex
    else:
        hedge_ex = max(hedge_candidates, key=lambda x: x["rate"])
        long_leg, short_leg = target_ex, hedge_ex

    # 跨時狙擊同樣套用雙條件 + 價格特例
    funding_spread = short_leg["rate"] - long_leg["rate"]
    p_short, p_long = short_leg["last_price"], long_leg["last_price"]
    price_spread = (p_short - p_long) / ((p_short + p_long) / 2)
    # 跨時狙擊同樣適用：若資金費率差 > 1%，不受價差上限過濾
    if max_abs_price_spread > 0 and abs(price_spread) > max_abs_price_spread and funding_spread <= 0.01:
        return
    total_yield = funding_spread + price_spread
    force_price_trigger = price_spread > 0.02
    force_funding_trigger = funding_spread > 0.01
    normal_pass = total_yield >= target_spread and funding_spread >= target_spread
    if not (normal_pass or force_price_trigger or force_funding_trigger):
        return
    if target_ex["hours_left"] > max_alert_hours and hedge_ex["hours_left"] > max_alert_hours:
        return
    override_tags = []
    if force_price_trigger:
        override_tags.append("價格利差特例觸發 (>2%)")
    if force_funding_trigger:
        override_tags.append("資金費率特例觸發 (>1%)")
    override_line = f" ⚠️ {' / '.join(override_tags)}\n" if override_tags else ""
    product_block = ""
    if product_verify:
        async with aiohttp.ClientSession() as v_sess:
            v_ok, v_payload = await verify_cross_exchange_product(v_sess, symbol, long_leg["exchange"], short_leg["exchange"])
        if not v_ok:
            logger.info(f"[略過通知] {_display_symbol(symbol)}：{v_payload}")
            return
        product_block = v_payload + "\n"
    converge_suffix = await _price_converge_suffix_for_alert(
        symbol, require_price_converge_30m, short_leg["exchange"], long_leg["exchange"]
    )
    msg = (
        f"\n<b>{_display_symbol(symbol)}</b>\n"
        f"{product_block}"
        f" 🎯 <b>總組合收益: {total_yield * 100:.4f}%</b>\n"
        f" ├ 費率差益: {funding_spread * 100:.4f}%\n"
        f" └ 價格收斂: {price_spread * 100:.4f}%{converge_suffix}\n"
        f"{override_line}"
        "━━━━━━━━━━━━━━━━\n"
        f"  - 🔴 做多: <b>{_display_ex(long_leg['exchange'])}</b> (費率 {long_leg['rate'] * 100:.4f}%\n"
        f"結算：{_format_time(long_leg.get('funding_timestamp'))}，{_format_intv(long_leg.get('funding_interval'))}\n\n"
        f"  - 🟢 做空: <b>{_display_ex(short_leg['exchange'])}</b> (費率 {short_leg['rate'] * 100:.4f}%\n"
        f"結算：{_format_time(short_leg.get('funding_timestamp'))}，{_format_intv(short_leg.get('funding_interval'))}\n\n"
        f"⏰ {datetime.now().strftime('%m-%d %H:%M')}\n"
        "━━━━━━━━━━━━━━━━\n"
    )
    print(msg)
    await send_telegram_msg(msg)

async def sniper_radar(
    sym: str,
    ts: float,
    bf: dict,
    bt: dict,
    mbs: dict,
    ml: float,
    mh: float,
    product_verify: bool = True,
    max_abs_price_spread: float = 0.05,
    require_price_converge_30m: bool = True,
) -> None:
    # 針對單一 symbol 組裝各交易所可用資料
    rows = []
    for ex in BULK_FUNDING_EXCHANGES:
        fr, tk = bf.get(ex, {}).get(sym), bt.get(ex, {}).get(sym)
        if fr and tk:
            r = _funding_row(ex, sym, fr, tk, ml)
            if r:
                rows.append(r)
    if mbs.get(sym):
        rows.append(mbs[sym])

    # 執行核心策略（含通知）
    vd = [r for r in rows if r.get("rate") is not None and r.get("hours_left") is not None]
    await _run_sniper_logic(
        sym,
        vd,
        ts,
        mh,
        product_verify,
        max_abs_price_spread,
        require_price_converge_30m=require_price_converge_30m,
    )

async def start_engine():
    # 參數：利差門檻、流動性門檻、提醒時窗、是否循環
    parser = argparse.ArgumentParser()
    parser.add_argument("--target-spread", type=float, default=0.005)
    parser.add_argument("--min-volume-usd", type=float, default=3_000_000)
    parser.add_argument("--min-local-volume", type=float, default=3_000_000)
    parser.add_argument("--max-alert-hours", type=float, default=1.0)
    parser.add_argument("--loop", action="store_true")
    # 略過觸發後的跨所商品驗證（除錯或 API 異常時使用）
    parser.add_argument("--skip-product-verify", action="store_true")
    # 兩腿絕對價差上限（小數）；超過即略過；0 代表停用此過濾
    parser.add_argument("--max-abs-price-spread", type=float, default=0.05)
    # 略過觸發前 1m K 三點價差比收斂檢查與對應 Telegram（除錯用）
    parser.add_argument("--no-require-price-converge-30m", action="store_true")
    # 啟用 Telegram /check；若同時加 --loop 則為「僅常駐接指令」，不跑全市場掃描（掃描請用 cron、勿加本旗標）
    parser.add_argument("--enable-tg-check", action="store_true")
    args = parser.parse_args()
    logger.info(
        "參數設定｜單所最低成交額：%s 美元｜最大允許絕對價差：%.2f%%｜目標利差門檻：%.2f%%｜最晚提醒時窗：%.1f 小時",
        f"{args.min_local_volume:,.0f}",
        args.max_abs_price_spread * 100,
        args.target_spread * 100,
        args.max_alert_hours,
    )

    # 常駐 bot：只輪詢 /check，與定時掃描分離
    if args.enable_tg_check and args.loop:
        await _run_tg_check_daemon(args)
        return

    # 單次測試 /check（不掃描全市場）
    if args.enable_tg_check and not args.loop:
        tg_once = await _init_tg_offset_from_latest()
        await _handle_tg_check_once(
            tg_once,
            target_spread=args.target_spread,
            min_local_volume=args.min_local_volume,
            max_alert_hours=args.max_alert_hours,
            max_abs_price_spread=args.max_abs_price_spread,
        )
        return

    # 全市場掃描（cron 用）：此路徑不處理 Telegram 指令
    # 常駐掃描主迴圈
    while True:
        symbols = await get_symbols_by_volume(args.min_volume_usd)
        if not symbols:
            if not args.loop:
                break
            wake_dt = datetime.now().astimezone()
            wake_time = (wake_dt.timestamp() + 300)
            wake_str = datetime.fromtimestamp(wake_time, tz=wake_dt.tzinfo).strftime("%H:%M:%S")
            logger.info(f"💤 無標的，休眠 5 分鐘...（預計喚醒時間: {wake_str}）")
            await asyncio.sleep(300)
            logger.info("⏰ 休眠結束，開始下一輪掃描")
            continue

        logger.info(f"啟動掃描 {len(symbols)} 個幣種... ")
        # 批次所與逐檔所併發預取
        b_tasks = [_prefetch_bulk(ex) for ex in BULK_FUNDING_EXCHANGES]
        m_task = _prefetch_mexc(symbols, args.min_local_volume, asyncio.Semaphore(12))

        b_res = await asyncio.gather(*b_tasks, return_exceptions=True)
        m_res = await m_task

        bf, bt = {}, {}
        for r in b_res:
            if isinstance(r, Exception):
                continue
            ex_id, fmap, tmap = r
            bf[ex_id], bt[ex_id] = fmap, tmap

        # 全 symbol 併發跑策略
        await asyncio.gather(
            *(
                sniper_radar(
                    sym,
                    args.target_spread,
                    bf,
                    bt,
                    m_res,
                    args.min_local_volume,
                    args.max_alert_hours,
                    product_verify=not args.skip_product_verify,
                    max_abs_price_spread=args.max_abs_price_spread,
                    require_price_converge_30m=not args.no_require_price_converge_30m,
                )
                for sym in symbols
            )
        )

        if not args.loop:
            break
        wake_dt = datetime.now().astimezone()
        wake_time = (wake_dt.timestamp() + 300)
        wake_str = datetime.fromtimestamp(wake_time, tz=wake_dt.tzinfo).strftime("%H:%M:%S")
        logger.info(f"💤 掃描完畢，休眠 5 分鐘...（預計喚醒時間: {wake_str}）")
        await asyncio.sleep(300)
        logger.info("⏰ 休眠結束，開始下一輪掃描")

if __name__ == "__main__":
    try:
        asyncio.run(start_engine())
    except KeyboardInterrupt:
        logger.info("⛔️ 終止掃描")
