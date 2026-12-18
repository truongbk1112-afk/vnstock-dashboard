import json
import time
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path
from typing import Optional

import httpx
import pandas as pd
from fastapi import FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

app = FastAPI(title="VN Stock MA & Volume Dashboard")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

VN_TZ = timezone(timedelta(hours=7))
UNIVERSE_FILE = Path("universe.json")
_cache = {}

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
    "Accept": "application/json",
    "Origin": "https://entrade.com.vn",
    "Referer": "https://entrade.com.vn/",
}

# Mốc cập nhật: sau phiên sáng (11:35) và sau phiên chiều (15:05)
def current_checkpoint_bucket(now: datetime) -> str:
    if now.weekday() >= 5:
        return now.strftime("%Y-%m-%d-closed")
    t = now.time()
    if t < dtime(11, 35):
        return now.strftime("%Y-%m-%d-pre-morning")
    if t < dtime(15, 5):
        return now.strftime("%Y-%m-%d-post-morning")
    return now.strftime("%Y-%m-%d-post-afternoon")

def fetch_entrade_chart(symbol: str, resolution: str, days_back: int):
    now = int(time.time())
    start = now - days_back * 86400
    url = f"https://services.entrade.com.vn/chart-api/v2/ohlc/stocks/{symbol}/history"
    params = {"resolution": resolution, "from": start, "to": now}
    with httpx.Client(timeout=20, headers=HEADERS) as client:
        r = client.get(url, params=params)
        r.raise_for_status()
        data = r.json()

    t = data.get("t", [])
    o = data.get("o", [])
    h = data.get("h", [])
    l = data.get("l", [])
    c = data.get("c", [])
    v = data.get("v", [])
    rows = []
    for i in range(len(t)):
        rows.append({
            "ts": int(t[i]),
            "open": float(o[i]),
            "high": float(h[i]),
            "low": float(l[i]),
            "close": float(c[i]),
            "volume": float(v[i]),
        })
    return rows

def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df["ma10"] = df["close"].rolling(10).mean()
    df["ma20"] = df["close"].rolling(20).mean()
    df["ma50"] = df["close"].rolling(50).mean()
    df["vol_ma20"] = df["volume"].rolling(20).mean()
    return df

def aggregate_weekly(daily_rows: list) -> list:
    if not daily_rows:
        return []
    df = pd.DataFrame(daily_rows)
    df["dt"] = pd.to_datetime(df["ts"], unit="s", utc=True).dt.tz_convert(VN_TZ)
    df["date_str"] = df["dt"].dt.strftime("%Y-%m-%d")
    iso = df["dt"].dt.isocalendar()
    df["iso_year"] = iso["year"]
    df["iso_week"] = iso["week"]

    agg = df.groupby(["iso_year", "iso_week"], sort=True).agg(
        date=("date_str", "last"),
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
        volume=("volume", "sum"),
    ).reset_index(drop=True)
    return agg

@app.get("/api/universe")
def get_universe():
    if not UNIVERSE_FILE.exists():
        return {"total": 0, "sectors": {}, "symbol_to_sector": {}, "updated_at": None}
    return json.loads(UNIVERSE_FILE.read_text())

@app.get("/api/ohlcv/{symbol}")
def get_ohlcv(symbol: str, timeframe: str = "1D", limit: int = 200, response: Response = None):
    response.headers["Cache-Control"] = "no-store"
    sym = symbol.upper()
    tf = timeframe.lower()
    if tf not in ("1d", "1w", "5m"):
        raise HTTPException(status_code=400, detail="timeframe phải là 1D, 1W hoặc 5m")

    now = datetime.now(VN_TZ)
    bucket = current_checkpoint_bucket(now)
    cache_key = (sym, tf, limit, bucket)
    if cache_key in _cache:
        return _cache[cache_key]

    try:
        if tf == "1d":
            raw = fetch_entrade_chart(sym, "1D", days_back=int(limit * 2.2) + 30)
            df = pd.DataFrame(raw)
            if df.empty:
                raise HTTPException(status_code=404, detail="Không có dữ liệu ngày")
            df["date"] = pd.to_datetime(df["ts"], unit="s", utc=True).dt.tz_convert(VN_TZ).dt.strftime("%Y-%m-%d")
            df = df.drop_duplicates(subset=["date"], keep="last").sort_values("date")
            df = df.tail(limit).reset_index(drop=True)
            df = add_indicators(df)

        elif tf == "1w":
            # Lấy đủ nến ngày (~5 năm) để gộp tuần và có đủ MA50 tuần
            raw = fetch_entrade_chart(sym, "1D", days_back=max(1800, limit * 7 + 400))
            weekly = aggregate_weekly(raw)
            if weekly.empty:
                raise HTTPException(status_code=404, detail="Không có dữ liệu tuần")
            df = weekly.tail(limit).reset_index(drop=True)
            df = add_indicators(df)

        else:  # 5m
            raw = fetch_entrade_chart(sym, "5", days_back=14)
            df = pd.DataFrame(raw)
            if df.empty:
                raise HTTPException(status_code=404, detail="Không có dữ liệu 5 phút")
            df["dt_vn"] = pd.to_datetime(df["ts"], unit="s", utc=True).dt.tz_convert(VN_TZ)
            df["date"] = df["dt_vn"].dt.strftime("%Y-%m-%d %H:%M")
            df = df.drop_duplicates(subset=["ts"], keep="last").sort_values("ts")
            df = df.tail(limit).reset_index(drop=True)
            df = add_indicators(df)

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    records = json.loads(df.where(pd.notnull(df), None).to_json(orient="records"))
    universe = json.loads(UNIVERSE_FILE.read_text()) if UNIVERSE_FILE.exists() else {}
    sector = universe.get("symbol_to_sector", {}).get(sym, "")

    result = {
        "symbol": sym,
        "sector": sector,
        "timeframe": timeframe,
        "updated_at": int(time.time() * 1000),
        "data": records,
    }
    _cache[cache_key] = result
    return result

@app.get("/")
def serve_index():
    return FileResponse("index.html")
