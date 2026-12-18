import json
import time
from datetime import datetime, time as dtime, timedelta, timezone
from fastapi import FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from lotusmarket import fetchers
import pandas as pd

app = FastAPI(title="VN Stock MA & Volume Dashboard")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

VN_TZ = timezone(timedelta(hours=7))  # Việt Nam UTC+7, không có DST

def is_market_open_vn() -> bool:
    now = datetime.now(VN_TZ)
    if now.weekday() >= 5:  # T7, CN
        return False
    t = now.time()
    # Sáng 09:00 - 11:30, Chiều 13:00 - 14:45 (bao gồm ATC)
    return (dtime(9, 0) <= t < dtime(11, 30)) or (dtime(13, 0) <= t < dtime(14, 45))

CACHE_TTL_OPEN = 1      # giây, trong phiên
CACHE_TTL_CLOSED = 60   # giây, ngoài phiên
_cache = {}

@app.get("/api/ohlcv/{symbol}")
def get_ohlcv(symbol: str, limit: int = 200, response: Response = None):
    response.headers["Cache-Control"] = "no-store"

    market_open = is_market_open_vn()
    ttl = CACHE_TTL_OPEN if market_open else CACHE_TTL_CLOSED
    key = (symbol.upper(), limit)
    now = time.time()

    if key in _cache:
        cached_at, cached_result = _cache[key]
        if now - cached_at < ttl:
            return cached_result

    try:
        history = fetchers.entrade_history(key[0], limit)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    if not history:
        raise HTTPException(status_code=404, detail="Không tìm thấy dữ liệu mã này")

    rows = [
        {
            "date": str(c.date),
            "open": float(c.open),
            "high": float(c.high),
            "low": float(c.low),
            "close": float(c.close),
            "volume": float(c.volume),
        }
        for c in history
    ]
    df = pd.DataFrame(rows)
    df["date"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")

    df["ma10"] = df["close"].rolling(10).mean()
    df["ma20"] = df["close"].rolling(20).mean()
    df["ma50"] = df["close"].rolling(50).mean()
    df["vol_ma20"] = df["volume"].rolling(20).mean()

    records = json.loads(df.to_json(orient="records"))
    result = {
        "symbol": key[0],
        "market_open": market_open,
        "updated_at": int(now * 1000),
        "data": records,
    }
    _cache[key] = (now, result)
    return result

@app.get("/")
def serve_index():
    return FileResponse("index.html")
