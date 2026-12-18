import json
import time
from datetime import datetime, time as dtime, timedelta, timezone
from fastapi import FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from lotusmarket import fetchers
import pandas as pd
import holidays

app = FastAPI(title="VN Stock MA & Volume Dashboard")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

VN_TZ = timezone(timedelta(hours=7))

# Thư viện holidays có sẵn các ngày lễ VN (Tết Dương lịch, 30/4, 1/5, 2/9, Giỗ Tổ, 30 Tết, Mùng 1 Tết)
_VN_HOLIDAYS_LIB = holidays.Vietnam(years=range(2025, 2031))

# Bổ sung các ngày Tết kéo dài (mùng 2 - mùng 5) và ngày nghỉ bù/nối tiếp
# ⚠️ CẬP NHẬT HÀNG NĂM theo thông báo nghỉ chính thức của HOSE/Chính phủ
_EXTRA_HOLIDAYS = {
    # Tết Bính Ngọ 2026 (mùng 1: 17/2/2026)
    "2026-02-16", "2026-02-17", "2026-02-18", "2026-02-19", "2026-02-20",
    # Tết Đinh Mùi 2027 (mùng 1: 6/2/2027, T7)
    "2027-02-05", "2027-02-08", "2027-02-09", "2027-02-10", "2027-02-11", "2027-02-12",
    # Tết Mậu Thân 2028 (mùng 1: 26/1/2028, T4)
    "2028-01-24", "2028-01-25", "2028-01-26", "2028-01-27", "2028-01-28",
    # Ví dụ ngày nghỉ bù (bổ sung khi có thông báo):
    # "2027-05-03",  # nghỉ bù 1/5 rơi vào T7
}

def is_vn_holiday(d) -> bool:
    if d in _VN_HOLIDAYS_LIB:
        return True
    if d.strftime("%Y-%m-%d") in _EXTRA_HOLIDAYS:
        return True
    return False

def is_active_window_vn() -> bool:
    now = datetime.now(VN_TZ)
    if now.weekday() >= 5:
        return False
    if is_vn_holiday(now.date()):
        return False
    t = now.time()
    return (dtime(8, 55) <= t < dtime(11, 35)) or (dtime(12, 55) <= t < dtime(15, 5))

CACHE_TTL_ACTIVE = 1
CACHE_TTL_IDLE = 3600
_cache = {}

@app.get("/api/ohlcv/{symbol}")
def get_ohlcv(symbol: str, limit: int = 200, response: Response = None):
    response.headers["Cache-Control"] = "no-store"

    active = is_active_window_vn()
    ttl = CACHE_TTL_ACTIVE if active else CACHE_TTL_IDLE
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
        "market_open": active,
        "updated_at": int(now * 1000),
        "data": records,
    }
    _cache[key] = (now, result)
    return result

@app.get("/")
def serve_index():
    return FileResponse("index.html")
