import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pandas as pd

VN_TZ = timezone(timedelta(hours=7))
MIN_VOLUME = 300_000
LOOKBACK_SESSIONS = 5
OUT_FILE = Path("universe.json")

# Bản đồ phân ngành tiếng Việt cho các mã thanh khoản phổ biến
# (Nếu API trả về ngành khác thì ưu tiên bảng này để tên ngành chuẩn Việt Nam)
VN_SECTOR_MAP = {
    # Ngân hàng
    "VCB": "Ngân hàng", "BID": "Ngân hàng", "CTG": "Ngân hàng", "TCB": "Ngân hàng",
    "MBB": "Ngân hàng", "ACB": "Ngân hàng", "VPB": "Ngân hàng", "STB": "Ngân hàng",
    "HDB": "Ngân hàng", "SHB": "Ngân hàng", "SSB": "Ngân hàng", "LPB": "Ngân hàng",
    "TPB": "Ngân hàng", "MSB": "Ngân hàng", "OCB": "Ngân hàng", "EIB": "Ngân hàng",
    "NAB": "Ngân hàng", "BAB": "Ngân hàng", "VIB": "Ngân hàng",
    # Chứng khoán
    "SSI": "Chứng khoán", "VND": "Chứng khoán", "HCM": "Chứng khoán", "VCI": "Chứng khoán",
    "VIX": "Chứng khoán", "SHS": "Chứng khoán", "MBS": "Chứng khoán", "FTS": "Chứng khoán",
    "BSI": "Chứng khoán", "VDS": "Chứng khoán", "CTS": "Chứng khoán", "AGR": "Chứng khoán",
    "ORS": "Chứng khoán", "EVS": "Chứng khoán", "VFS": "Chứng khoán", "TVB": "Chứng khoán",
    # Bất động sản & KCN
    "VIC": "Bất động sản & KCN", "VHM": "Bất động sản & KCN", "VRE": "Bất động sản & KCN",
    "DIG": "Bất động sản & KCN", "DXG": "Bất động sản & KCN", "CEO": "Bất động sản & KCN",
    "KDH": "Bất động sản & KCN", "NLG": "Bất động sản & KCN", "KBC": "Bất động sản & KCN",
    "BCM": "Bất động sản & KCN", "IDC": "Bất động sản & KCN", "SZC": "Bất động sản & KCN",
    "VGC": "Bất động sản & KCN", "PDR": "Bất động sản & KCN", "NVL": "Bất động sản & KCN",
    "HDG": "Bất động sản & KCN", "TCH": "Bất động sản & KCN", "HDC": "Bất động sản & KCN",
    "ITA": "Bất động sản & KCN", "SCR": "Bất động sản & KCN", "CIG": "Bất động sản & KCN",
    "QCG": "Bất động sản & KCN", "LDG": "Bất động sản & KCN", "HPX": "Bất động sản & KCN",
    # Thép & Vật liệu
    "HPG": "Thép & Vật liệu", "HSG": "Thép & Vật liệu", "NKG": "Thép & Vật liệu",
    "TLH": "Thép & Vật liệu", "VGS": "Thép & Vật liệu", "SMC": "Thép & Vật liệu",
    "HT1": "Thép & Vật liệu", "BCC": "Thép & Vật liệu", "CTI": "Thép & Vật liệu",
    # Bán lẻ & Tiêu dùng
    "MWG": "Bán lẻ & Tiêu dùng", "FRT": "Bán lẻ & Tiêu dùng", "PNJ": "Bán lẻ & Tiêu dùng",
    "DGW": "Bán lẻ & Tiêu dùng", "PET": "Bán lẻ & Tiêu dùng", "MSH": "Dệt may",
    "TCM": "Dệt may", "TNG": "Dệt may", "GIL": "Dệt may", "VGT": "Dệt may",
    # Thực phẩm & Đồ uống & Thủy sản
    "VNM": "Thực phẩm & Đồ uống", "SAB": "Thực phẩm & Đồ uống", "MSN": "Thực phẩm & Đồ uống",
    "MCH": "Thực phẩm & Đồ uống", "KDC": "Thực phẩm & Đồ uống", "SBT": "Thực phẩm & Đồ uống",
    "LSS": "Thực phẩm & Đồ uống", "QNS": "Thực phẩm & Đồ uống", "VHC": "Thủy sản",
    "ANV": "Thủy sản", "IDI": "Thủy sản", "FMC": "Thủy sản", "PAN": "Nông nghiệp",
    "HAG": "Nông nghiệp", "HNG": "Nông nghiệp", "DBC": "Nông nghiệp", "BAF": "Nông nghiệp",
    "VLC": "Nông nghiệp",
    # Công nghệ & Viễn thông
    "FPT": "Công nghệ & Viễn thông", "CMG": "Công nghệ & Viễn thông",
    "ELC": "Công nghệ & Viễn thông", "SAM": "Công nghệ & Viễn thông",
    "CTR": "Công nghệ & Viễn thông", "VGI": "Công nghệ & Viễn thông",
    "YEG": "Công nghệ & Viễn thông", "FOX": "Công nghệ & Viễn thông",
    # Dầu khí & Năng lượng
    "GAS": "Dầu khí & Năng lượng", "PVS": "Dầu khí & Năng lượng", "PVD": "Dầu khí & Năng lượng",
    "PVC": "Dầu khí & Năng lượng", "PVT": "Dầu khí & Năng lượng", "BSR": "Dầu khí & Năng lượng",
    "PLX": "Dầu khí & Năng lượng", "OIL": "Dầu khí & Năng lượng", "POW": "Điện & Tiện ích",
    "GEG": "Điện & Tiện ích", "NT2": "Điện & Tiện ích", "QTP": "Điện & Tiện ích",
    "REE": "Điện & Tiện ích", "PC1": "Xây dựng & Hạ tầng", "GEX": "Điện & Tiện ích",
    "SJD": "Điện & Tiện ích", "TMP": "Điện & Tiện ích", "VSH": "Điện & Tiện ích",
    "CHP": "Điện & Tiện ích", "PPC": "Điện & Tiện ích",
    # Hóa chất & Phân bón
    "DGC": "Hóa chất & Phân bón", "DCM": "Hóa chất & Phân bón", "DPM": "Hóa chất & Phân bón",
    "BFC": "Hóa chất & Phân bón", "CSV": "Hóa chất & Phân bón", "LAS": "Hóa chất & Phân bón",
    "DDV": "Hóa chất & Phân bón", "HVT": "Hóa chất & Phân bón",
    # Xây dựng & Hạ tầng
    "CTD": "Xây dựng & Hạ tầng", "CII": "Xây dựng & Hạ tầng", "HHV": "Xây dựng & Hạ tầng",
    "VCG": "Xây dựng & Hạ tầng", "HUT": "Xây dựng & Hạ tầng", "DP3": "Xây dựng & Hạ tầng",
    "LCG": "Xây dựng & Hạ tầng", "FCN": "Xây dựng & Hạ tầng", "VC3": "Xây dựng & Hạ tầng",
    # Vận tải & Logistics
    "VJC": "Vận tải & Logistics", "HVN": "Vận tải & Logistics", "VSC": "Vận tải & Logistics",
    "HAH": "Vận tải & Logistics", "GMD": "Vận tải & Logistics", "VOS": "Vận tải & Logistics",
    "TMS": "Vận tải & Logistics", "SCS": "Vận tải & Logistics", "VTP": "Vận tải & Logistics",
    # Bảo hiểm
    "BVH": "Bảo hiểm", "BMI": "Bảo hiểm", "PGI": "Bảo hiểm", "MIG": "Bảo hiểm",
    "BIC": "Bảo hiểm", "VNR": "Bảo hiểm",
    # Dược phẩm & Y tế
    "DHG": "Dược phẩm & Y tế", "IMP": "Dược phẩm & Y tế", "TRA": "Dược phẩm & Y tế",
    "DBD": "Dược phẩm & Y tế", "OPC": "Dược phẩm & Y tế", "TNH": "Dược phẩm & Y tế",
    "PME": "Dược phẩm & Y tế",
}

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
    "Accept": "application/json",
    "Origin": "https://entrade.com.vn",
    "Referer": "https://entrade.com.vn/",
}

def fetch_all_stocks():
    """Lấy danh sách tất cả mã cổ phiếu + metadata ngành nếu có từ Entrade"""
    url = "https://api.entrade.com.vn/v2/stocks"
    with httpx.Client(timeout=30, headers=HEADERS) as client:
        r = client.get(url)
        r.raise_for_status()
        payload = r.json()
    items = payload.get("data", payload if isinstance(payload, list) else [])
    result = {}
    for it in items:
        sym = (it.get("symbol") or "").strip().upper()
        # Chỉ lấy cổ phiếu 3 ký tự chữ (loại chứng quyền C... / đơn vị khác)
        if len(sym) == 3 and sym.isalpha():
            sector_raw = (
                it.get("sector") or it.get("industry") or it.get("icbL3")
                or it.get("icbL2") or it.get("sectorName") or ""
            )
            result[sym] = str(sector_raw).strip()
    return result

def fetch_daily_ohlc(symbol: str, days: int = 30):
    """Lấy nến ngày gần nhất qua Entrade Chart API (TradingView UDF format)"""
    now = int(time.time())
    start = now - days * 86400
    url = f"https://services.entrade.com.vn/chart-api/v2/ohlc/stocks/{symbol}/history"
    params = {"resolution": "1D", "from": start, "to": now}
    with httpx.Client(timeout=15, headers=HEADERS) as client:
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
            "ts": t[i],
            "open": float(o[i]),
            "high": float(h[i]),
            "low": float(l[i]),
            "close": float(c[i]),
            "volume": float(v[i]),
        })
    return rows

def check_symbol(sym: str, sector_hint: str):
    try:
        rows = fetch_daily_ohlc(sym, days=25)
    except Exception:
        return None
    if len(rows) < LOOKBACK_SESSIONS:
        return None
    last5 = rows[-LOOKBACK_SESSIONS:]
    vols = [r["volume"] for r in last5]
    # Chỉ cần 1 phiên trong 5 phiên gần nhất < 300.000 là loại
    if any(vv < MIN_VOLUME for vv in vols):
        return None
    sector = VN_SECTOR_MAP.get(sym) or sector_hint or "Khác"
    return {
        "symbol": sym,
        "sector": sector,
        "min_vol5": min(vols),
        "last_vol": vols[-1],
    }

def main():
    print("Đang lấy danh sách mã từ Entrade...")
    all_stocks = fetch_all_stocks()
    print(f"Tìm thấy {len(all_stocks)} mã cổ phiếu.")

    passed = []
    with ThreadPoolExecutor(max_workers=10) as ex:
        futs = {ex.submit(check_symbol, sym, sec): sym for sym, sec in all_stocks.items()}
        done = 0
        total = len(futs)
        for fut in as_completed(futs):
            done += 1
            if done % 100 == 0 or done == total:
                print(f"Đã kiểm tra {done}/{total} mã...")
            res = fut.result()
            if res:
                passed.append(res)

    passed.sort(key=lambda x: (x["sector"], x["symbol"]))

    sectors = {}
    symbol_to_sector = {}
    for item in passed:
        sec = item["sector"]
        sectors.setdefault(sec, []).append(item["symbol"])
        symbol_to_sector[item["symbol"]] = sec

    output = {
        "updated_at": datetime.now(VN_TZ).isoformat(),
        "min_volume": MIN_VOLUME,
        "sessions_checked": LOOKBACK_SESSIONS,
        "total": len(passed),
        "sectors": dict(sorted(sectors.items(), key=lambda kv: (-len(kv[1]), kv[0]))),
        "symbol_to_sector": symbol_to_sector,
    }
    OUT_FILE.write_text(json.dumps(output, ensure_ascii=False, indent=2))
    print(f"\nHoàn tất! Giữ lại {len(passed)} mã đạt thanh khoản >= {MIN_VOLUME:,} cp cả 5 phiên.")
    print("Danh sách ngành:")
    for sec, syms in output["sectors"].items():
        print(f" - {sec}: {len(syms)} mã")

if __name__ == "__main__":
    main()
