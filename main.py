import json
import time
from fastapi import FastAPI, HTTPException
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

_cache = {}
CACHE_TTL = 10  # giây

@app.get("/api/ohlcv/{symbol}")
def get_ohlcv(symbol: str, limit: int = 200):
    key = (symbol.upper(), limit)
    now = time.time()
    if key in _cache and now - _cache[key][0] < CACHE_TTL:
        return _cache[key][1]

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
    result = {"symbol": key[0], "data": records, "updated_at": int(now * 1000)}
    _cache[key] = (now, result)
    return result

@app.get("/")
def serve_index():
    return FileResponse("index.html")
