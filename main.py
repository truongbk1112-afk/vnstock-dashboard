import json
import time
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path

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

ENTRADE_CHART_URL = "https://services.entrade.com.vn/chart-api/v2/ohlcs/stock"
VNDIRECT_CHART_URL = "https://dchart-api.vndirect.com.vn/dchart/history"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Origin": "https://entrade.com.vn",
    "Referer": "https://entrade.com.vn/",
}

_cache = {}

def current_checkpoint_bucket(now: datetime) -> str:
    if now.weekday() >= 5:
        return now.strftime("%Y-%m-%d-weekend")
    t = now.time()
    if t < dtime(11, 35):
        return now.strftime("%Y-%m-%d-pre-morning")
    if t < dtime(15, 5):
        return now.strftime("%Y-%m-%d-post-morning")
    return now.strftime("%Y-%m-%d-post-afternoon")

def parse_chart_json(data: dict) -> list:
    t = data.get("t") or []
    o = data.get("o") or []
    h = data.get("h") or []
    l = data.get("l") or []
    c = data.get("c") or []
    v = data.get("v") or []
    n = min(len(t), len(o), len(h), len(l), len(c), len(v))
    rows = []
    for i in range(n):
        if t[i] is None:
            continue
        rows.append({
            "ts": int(t[i]),
            "open": float(o[i] or 0),
            "high": float(h[i] or 0),
            "low": float(l[i] or 0),
            "close": float(c[i] or 0),
            "volume": float(v[i] or 0),
        })
    rows.sort(key=lambda x: x["ts"])
    return rows

def fetch_entrade(symbol: str, resolution: str, days_back: int) -> list:
    now = int(time.time())
    params = {
        "from": now - days_back * 86400,
        "to": now,
        "symbol": symbol,
        "resolution": resolution,
    }
    with httpx.Client(timeout=15, headers=HEADERS) as client:
        r = client.get(ENTRADE_CHART_URL, params=params)
        r.raise_for_status()
        return parse_chart_json(r.json())

def fetch_vndirect(symbol: str, resolution: str, days_back: int) -> list:
    now = int(time.time())
    params = {
        "resolution": resolution,
        "symbol": symbol,
        "from": now - days_back * 86400,
        "to": now,
    }
    headers = {
        "User-Agent": HEADERS["User-Agent"],
        "Accept": "application/json, text/plain, */*",
    }
    with httpx.Client(timeout=15, headers=headers) as client:
        r = client.get(VNDIRECT_CHART_URL, params=params)
        r.raise_for_status()
        return parse_chart_json(r.json())

def fetch_chart(symbol: str, resolution: str, days_back: int) -> list:
    errors = []
    for name, fn in [("Entrade", fetch_entrade), ("VNDirect", fetch_vndirect)]:
        for attempt in range(2):
            try:
                rows = fn(symbol, resolution, days_back)
                if rows:
                    return rows
            except Exception as e:
                errors.append(f"{name}: {e}")
                time.sleep(0.3)
    raise RuntimeError("; ".join(errors) if errors else "Không có dữ liệu từ các nguồn")

def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df["ma10"] = df["close"].rolling(10).mean()
    df["ma20"] = df["close"].rolling(20).mean()
    df["ma50"] = df["close"].rolling(50).mean()
    df["vol_ma20"] = df["volume"].rolling(20).mean()
    return df

def aggregate_weekly(daily_rows: list) -> pd.DataFrame:
    if not daily_rows:
        return pd.DataFrame()
    df = pd.DataFrame(daily_rows)
    dt_idx = pd.DatetimeIndex(pd.to_datetime(df["ts"], unit="s", utc=True)).tz_convert(VN_TZ)
    df["date"] = dt_idx.strftime("%Y-%m-%d")
    iso = dt_idx.isocalendar()
    df["iso_year"] = iso["year"].values
    df["iso_week"] = iso["week"].values

    agg = df.groupby(["iso_year", "iso_week"], sort=True).agg(
        date=("date", "last"),
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
        volume=("volume", "sum"),
    ).reset_index(drop=True)
    return agg

@app.get("/api/universe")
def get_universe():
    if UNIVERSE_FILE.exists():
        return json.loads(UNIVERSE_FILE.read_text())
    return {
        "total": 1,
        "sectors": {"Khác": ["VCB"]},
        "symbol_to_sector": {"VCB": "Khác"},
        "updated_at": None,
    }

@app.get("/api/ohlcv/{symbol}")
def get_ohlcv(symbol: str, timeframe: str = "1D", limit: int = 200, response: Response = None):
    if response:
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
            raw = fetch_chart(sym, "1D", days_back=int(limit * 2.2) + 40)
            df = pd.DataFrame(raw)
            if df.empty:
                raise HTTPException(status_code=404, detail="Không có dữ liệu ngày")
            df["date"] = (
                pd.DatetimeIndex(pd.to_datetime(df["ts"], unit="s", utc=True))
                .tz_convert(VN_TZ).strftime("%Y-%m-%d")
            )
            df = df.drop_duplicates(subset=["date"], keep="last").sort_values("date")
            df = df.tail(limit).reset_index(drop=True)
            df = add_indicators(df)

        elif tf == "1w":
            raw = fetch_chart(sym, "1D", days_back=max(2000, limit * 7 + 500))
            df = aggregate_weekly(raw)
            if df.empty:
                raise HTTPException(status_code=404, detail="Không có dữ liệu tuần")
            df = df.tail(limit).reset_index(drop=True)
            df = add_indicators(df)

        else:  # 5m
            raw = fetch_chart(sym, "5", days_back=15)
            df = pd.DataFrame(raw)
            if df.empty:
                raise HTTPException(status_code=404, detail="Không có dữ liệu 5 phút")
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
