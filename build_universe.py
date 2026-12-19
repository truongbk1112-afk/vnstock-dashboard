import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import httpx

VN_TZ = timezone(timedelta(hours=7))
OUT_FILE = Path("universe.json")

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
}

ENTRADE_CHART_URL = "https://services.entrade.com.vn/chart-api/v2/ohlcs/stock"
VNDIRECT_CHART_URL = "https://dchart-api.vndirect.com.vn/dchart/history"

VN_SECTOR_MAP = {
    "VCB": "Ngân hàng", "BID": "Ngân hàng", "CTG": "Ngân hàng", "TCB": "Ngân hàng",
    "MBB": "Ngân hàng", "ACB": "Ngân hàng", "VPB": "Ngân hàng", "STB": "Ngân hàng",
    "HDB": "Ngân hàng", "SHB": "Ngân hàng", "SSB": "Ngân hàng", "LPB": "Ngân hàng",
    "TPB": "Ngân hàng", "MSB": "Ngân hàng", "OCB": "Ngân hàng", "EIB": "Ngân hàng",
    "NAB": "Ngân hàng", "BAB": "Ngân hàng", "VIB": "Ngân hàng", "KLB": "Ngân hàng",
    "SSI": "Chứng khoán & Dịch vụ tài chính", "VND": "Chứng khoán & Dịch vụ tài chính",
    "HCM": "Chứng khoán & Dịch vụ tài chính", "VCI": "Chứng khoán & Dịch vụ tài chính",
    "VIX": "Chứng khoán & Dịch vụ tài chính", "SHS": "Chứng khoán & Dịch vụ tài chính",
    "MBS": "Chứng khoán & Dịch vụ tài chính", "FTS": "Chứng khoán & Dịch vụ tài chính",
    "BSI": "Chứng khoán & Dịch vụ tài chính", "VDS": "Chứng khoán & Dịch vụ tài chính",
    "CTS": "Chứng khoán & Dịch vụ tài chính", "AGR": "Chứng khoán & Dịch vụ tài chính",
    "ORS": "Chứng khoán & Dịch vụ tài chính", "EVS": "Chứng khoán & Dịch vụ tài chính",
    "VFS": "Chứng khoán & Dịch vụ tài chính", "TVB": "Chứng khoán & Dịch vụ tài chính",
    "VIC": "Bất động sản & KCN", "VHM": "Bất động sản & KCN", "VRE": "Bất động sản & KCN",
    "DIG": "Bất động sản & KCN", "DXG": "Bất động sản & KCN", "CEO": "Bất động sản & KCN",
    "KDH": "Bất động sản & KCN", "NLG": "Bất động sản & KCN", "KBC": "Bất động sản & KCN",
    "BCM": "Bất động sản & KCN", "IDC": "Bất động sản & KCN", "SZC": "Bất động sản & KCN",
    "VGC": "Bất động sản & KCN", "PDR": "Bất động sản & KCN", "NVL": "Bất động sản & KCN",
    "HDG": "Bất động sản & KCN", "TCH": "Bất động sản & KCN", "HDC": "Bất động sản & KCN",
    "ITA": "Bất động sản & KCN", "SCR": "Bất động sản & KCN", "HPX": "Bất động sản & KCN",
    "HPG": "Thép & Vật liệu", "HSG": "Thép & Vật liệu", "NKG": "Thép & Vật liệu",
    "TLH": "Thép & Vật liệu", "VGS": "Thép & Vật liệu", "SMC": "Thép & Vật liệu",
    "HT1": "Thép & Vật liệu", "BCC": "Thép & Vật liệu", "BMP": "Thép & Vật liệu",
    "MWG": "Bán lẻ & Tiêu dùng", "FRT": "Bán lẻ & Tiêu dùng", "PNJ": "Bán lẻ & Tiêu dùng",
    "DGW": "Bán lẻ & Tiêu dùng", "PET": "Bán lẻ & Tiêu dùng",
    "MSH": "Dệt may & Giày dép", "TCM": "Dệt may & Giày dép", "TNG": "Dệt may & Giày dép",
    "GIL": "Dệt may & Giày dép", "VGT": "Dệt may & Giày dép",
    "VNM": "Thực phẩm & Đồ uống", "SAB": "Thực phẩm & Đồ uống", "MSN": "Thực phẩm & Đồ uống",
    "MCH": "Thực phẩm & Đồ uống", "KDC": "Thực phẩm & Đồ uống", "SBT": "Thực phẩm & Đồ uống",
    "LSS": "Thực phẩm & Đồ uống", "QNS": "Thực phẩm & Đồ uống",
    "VHC": "Thủy sản & Nông nghiệp", "ANV": "Thủy sản & Nông nghiệp",
    "IDI": "Thủy sản & Nông nghiệp", "FMC": "Thủy sản & Nông nghiệp",
    "PAN": "Thủy sản & Nông nghiệp", "HAG": "Thủy sản & Nông nghiệp",
    "HNG": "Thủy sản & Nông nghiệp", "DBC": "Thủy sản & Nông nghiệp",
    "BAF": "Thủy sản & Nông nghiệp",
    "FPT": "Công nghệ & Viễn thông", "CMG": "Công nghệ & Viễn thông",
    "ELC": "Công nghệ & Viễn thông", "SAM": "Công nghệ & Viễn thông",
    "CTR": "Công nghệ & Viễn thông", "VGI": "Công nghệ & Viễn thông",
    "YEG": "Công nghệ & Viễn thông", "FOX": "Công nghệ & Viễn thông",
    "GAS": "Dầu khí & Năng lượng", "PVS": "Dầu khí & Năng lượng",
    "PVD": "Dầu khí & Năng lượng", "PVC": "Dầu khí & Năng lượng",
    "PVT": "Dầu khí & Năng lượng", "BSR": "Dầu khí & Năng lượng",
    "PLX": "Dầu khí & Năng lượng", "OIL": "Dầu khí & Năng lượng",
    "POW": "Điện & Tiện ích", "GEG": "Điện & Tiện ích", "NT2": "Điện & Tiện ích",
    "QTP": "Điện & Tiện ích", "REE": "Điện & Tiện ích", "GEX": "Điện & Tiện ích",
    "SJD": "Điện & Tiện ích", "TMP": "Điện & Tiện ích", "VSH": "Điện & Tiện ích",
    "CHP": "Điện & Tiện ích", "PPC": "Điện & Tiện ích",
    "DGC": "Hóa chất & Phân bón", "DCM": "Hóa chất & Phân bón", "DPM": "Hóa chất & Phân bón",
    "BFC": "Hóa chất & Phân bón", "CSV": "Hóa chất & Phân bón", "LAS": "Hóa chất & Phân bón",
    "DDV": "Hóa chất & Phân bón",
    "CTD": "Xây dựng & Hạ tầng", "CII": "Xây dựng & Hạ tầng", "HHV": "Xây dựng & Hạ tầng",
    "VCG": "Xây dựng & Hạ tầng", "HUT": "Xây dựng & Hạ tầng", "PC1": "Xây dựng & Hạ tầng",
    "LCG": "Xây dựng & Hạ tầng", "FCN": "Xây dựng & Hạ tầng", "VC3": "Xây dựng & Hạ tầng",
    "VJC": "Vận tải & Logistics", "HVN": "Vận tải & Logistics", "VSC": "Vận tải & Logistics",
    "HAH": "Vận tải & Logistics", "GMD": "Vận tải & Logistics", "VOS": "Vận tải & Logistics",
    "TMS": "Vận tải & Logistics", "SCS": "Vận tải & Logistics", "VTP": "Vận tải & Logistics",
    "BVH": "Bảo hiểm", "BMI": "Bảo hiểm", "PGI": "Bảo hiểm", "MIG": "Bảo hiểm",
    "BIC": "Bảo hiểm", "VNR": "Bảo hiểm",
    "DHG": "Dược phẩm & Y tế", "IMP": "Dược phẩm & Y tế", "TRA": "Dược phẩm & Y tế",
    "DBD": "Dược phẩm & Y tế", "OPC": "Dược phẩm & Y tế", "TNH": "Dược phẩm & Y tế",
}

def normalize_vn_raw(raw: str, code: str = "") -> str:
    low = (raw or "").lower().strip()
    c = (code or "").strip()

    if c:
        if c.startswith(("83",)): return "Ngân hàng"
        if c.startswith(("85",)): return "Bảo hiểm"
        if c.startswith(("86", "87")): return "Bất động sản & KCN"
        if c.startswith(("05", "06", "07")): return "Dầu khí & Năng lượng"
        if c.startswith(("13",)): return "Hóa chất & Phân bón"
        if c.startswith(("17",)): return "Thép & Vật liệu"
        if c.startswith(("23",)): return "Xây dựng & Hạ tầng"
        if c.startswith(("27",)): return "Công nghiệp & Sản xuất khác"
        if c.startswith(("35",)): return "Thực phẩm & Đồ uống"
        if c.startswith(("37",)): return "Dệt may & Giày dép"
        if c.startswith(("45",)): return "Dược phẩm & Y tế"
        if c.startswith(("53",)): return "Bán lẻ & Tiêu dùng"
        if c.startswith(("57",)): return "Du lịch & Giải trí"
        if c.startswith(("59",)): return "Truyền thông & Xuất bản"
        if c.startswith(("65", "95", "97")): return "Công nghệ & Viễn thông"
        if c.startswith(("75",)): return "Điện & Tiện ích"

    if not low:
        return ""

    rules = [
        ("investment banking", "Chứng khoán & Dịch vụ tài chính"),
        ("brokerage", "Chứng khoán & Dịch vụ tài chính"),
        ("asset management", "Chứng khoán & Dịch vụ tài chính"),
        ("consumer finance", "Chứng khoán & Dịch vụ tài chính"),
        ("diversified financial", "Chứng khoán & Dịch vụ tài chính"),
        ("financial services", "Chứng khoán & Dịch vụ tài chính"),
        ("securities", "Chứng khoán & Dịch vụ tài chính"),
        ("chứng khoán", "Chứng khoán & Dịch vụ tài chính"),
        ("dịch vụ tài chính", "Chứng khoán & Dịch vụ tài chính"),
        ("quản lý quỹ", "Chứng khoán & Dịch vụ tài chính"),
        ("đầu tư tài chính", "Chứng khoán & Dịch vụ tài chính"),
        ("tài chính", "Chứng khoán & Dịch vụ tài chính"),
        ("bank", "Ngân hàng"),
        ("ngân hàng", "Ngân hàng"),
        ("insurance", "Bảo hiểm"),
        ("bảo hiểm", "Bảo hiểm"),
        ("real estate", "Bất động sản & KCN"),
        ("property", "Bất động sản & KCN"),
        ("bất động sản", "Bất động sản & KCN"),
        ("khu công nghiệp", "Bất động sản & KCN"),
        ("industrial park", "Bất động sản & KCN"),
        ("kcn", "Bất động sản & KCN"),
        ("đô thị", "Bất động sản & KCN"),
        ("construction & materials", "Thép & Vật liệu"),
        ("iron & steel", "Thép & Vật liệu"),
        ("steel", "Thép & Vật liệu"),
        ("industrial metals", "Thép & Vật liệu"),
        ("basic resources", "Thép & Vật liệu"),
        ("building materials", "Thép & Vật liệu"),
        ("cement", "Thép & Vật liệu"),
        ("thép", "Thép & Vật liệu"),
        ("vật liệu", "Thép & Vật liệu"),
        ("xi măng", "Thép & Vật liệu"),
        ("gạch", "Thép & Vật liệu"),
        ("đá xây dựng", "Thép & Vật liệu"),
        ("kính", "Thép & Vật liệu"),
        ("heavy construction", "Xây dựng & Hạ tầng"),
        ("home construction", "Xây dựng & Hạ tầng"),
        ("construction", "Xây dựng & Hạ tầng"),
        ("infrastructure", "Xây dựng & Hạ tầng"),
        ("xây dựng", "Xây dựng & Hạ tầng"),
        ("xây lắp", "Xây dựng & Hạ tầng"),
        ("thi công", "Xây dựng & Hạ tầng"),
        ("hạ tầng", "Xây dựng & Hạ tầng"),
        ("cầu đường", "Xây dựng & Hạ tầng"),
        ("thủy lợi", "Xây dựng & Hạ tầng"),
        ("chemical", "Hóa chất & Phân bón"),
        ("fertilizer", "Hóa chất & Phân bón"),
        ("hóa chất", "Hóa chất & Phân bón"),
        ("phân bón", "Hóa chất & Phân bón"),
        ("sơn", "Hóa chất & Phân bón"),
        ("oil & gas", "Dầu khí & Năng lượng"),
        ("oil equipment", "Dầu khí & Năng lượng"),
        ("oil producer", "Dầu khí & Năng lượng"),
        ("petroleum", "Dầu khí & Năng lượng"),
        ("dầu khí", "Dầu khí & Năng lượng"),
        ("xăng dầu", "Dầu khí & Năng lượng"),
        ("khí đốt", "Dầu khí & Năng lượng"),
        ("electricity", "Điện & Tiện ích"),
        ("utilities", "Điện & Tiện ích"),
        ("multiutilities", "Điện & Tiện ích"),
        ("gas distribution", "Điện & Tiện ích"),
        ("water", "Điện & Tiện ích"),
        ("điện", "Điện & Tiện ích"),
        ("tiện ích", "Điện & Tiện ích"),
        ("cấp nước", "Điện & Tiện ích"),
        ("nước sạch", "Điện & Tiện ích"),
        ("môi trường", "Điện & Tiện ích"),
        ("xử lý rác", "Điện & Tiện ích"),
        ("telecom", "Công nghệ & Viễn thông"),
        ("software", "Công nghệ & Viễn thông"),
        ("computer services", "Công nghệ & Viễn thông"),
        ("technology", "Công nghệ & Viễn thông"),
        ("semiconductor", "Công nghệ & Viễn thông"),
        ("electronic", "Công nghệ & Viễn thông"),
        ("electrical equipment", "Công nghệ & Viễn thông"),
        ("công nghệ", "Công nghệ & Viễn thông"),
        ("viễn thông", "Công nghệ & Viễn thông"),
        ("phần mềm", "Công nghệ & Viễn thông"),
        ("tin học", "Công nghệ & Viễn thông"),
        ("điện tử", "Công nghệ & Viễn thông"),
        ("food & drug retailer", "Bán lẻ & Tiêu dùng"),
        ("general retailer", "Bán lẻ & Tiêu dùng"),
        ("specialty retailer", "Bán lẻ & Tiêu dùng"),
        ("apparel retailer", "Bán lẻ & Tiêu dùng"),
        ("retail", "Bán lẻ & Tiêu dùng"),
        ("personal goods", "Bán lẻ & Tiêu dùng"),
        ("household goods", "Bán lẻ & Tiêu dùng"),
        ("bán lẻ", "Bán lẻ & Tiêu dùng"),
        ("hàng tiêu dùng", "Bán lẻ & Tiêu dùng"),
        ("thương mại", "Bán lẻ & Tiêu dùng"),
        ("bán buôn", "Bán lẻ & Tiêu dùng"),
        ("xuất nhập khẩu", "Bán lẻ & Tiêu dùng"),
        ("food producer", "Thực phẩm & Đồ uống"),
        ("packaged food", "Thực phẩm & Đồ uống"),
        ("food & beverage", "Thực phẩm & Đồ uống"),
        ("beverage", "Thực phẩm & Đồ uống"),
        ("brewer", "Thực phẩm & Đồ uống"),
        ("distiller", "Thực phẩm & Đồ uống"),
        ("soft drink", "Thực phẩm & Đồ uống"),
        ("tobacco", "Thực phẩm & Đồ uống"),
        ("sugar", "Thực phẩm & Đồ uống"),
        ("thực phẩm", "Thực phẩm & Đồ uống"),
        ("đồ uống", "Thực phẩm & Đồ uống"),
        ("chế biến", "Thực phẩm & Đồ uống"),
        ("seafood", "Thủy sản & Nông nghiệp"),
        ("aquaculture", "Thủy sản & Nông nghiệp"),
        ("fishing", "Thủy sản & Nông nghiệp"),
        ("farming", "Thủy sản & Nông nghiệp"),
        ("agriculture", "Thủy sản & Nông nghiệp"),
        ("thủy sản", "Thủy sản & Nông nghiệp"),
        ("nông nghiệp", "Thủy sản & Nông nghiệp"),
        ("cao su", "Thủy sản & Nông nghiệp"),
        ("chăn nuôi", "Thủy sản & Nông nghiệp"),
        ("thức ăn chăn nuôi", "Thủy sản & Nông nghiệp"),
        ("textile", "Dệt may & Giày dép"),
        ("apparel", "Dệt may & Giày dép"),
        ("clothing", "Dệt may & Giày dép"),
        ("footwear", "Dệt may & Giày dép"),
        ("garment", "Dệt may & Giày dép"),
        ("dệt may", "Dệt may & Giày dép"),
        ("may mặc", "Dệt may & Giày dép"),
        ("giày dép", "Dệt may & Giày dép"),
        ("da giày", "Dệt may & Giày dép"),
        ("transportation", "Vận tải & Logistics"),
        ("transport", "Vận tải & Logistics"),
        ("marine", "Vận tải & Logistics"),
        ("airline", "Vận tải & Logistics"),
        ("trucking", "Vận tải & Logistics"),
        ("logistics", "Vận tải & Logistics"),
        ("shipping", "Vận tải & Logistics"),
        ("vận tải", "Vận tải & Logistics"),
        ("kho bãi", "Vận tải & Logistics"),
        ("cảng", "Vận tải & Logistics"),
        ("hàng hải", "Vận tải & Logistics"),
        ("automobile", "Ô tô & Phụ tùng"),
        ("commercial vehicles", "Ô tô & Phụ tùng"),
        ("auto parts", "Ô tô & Phụ tùng"),
        ("ô tô", "Ô tô & Phụ tùng"),
        ("xe máy", "Ô tô & Phụ tùng"),
        ("phụ tùng", "Ô tô & Phụ tùng"),
        ("pharma", "Dược phẩm & Y tế"),
        ("biotechnology", "Dược phẩm & Y tế"),
        ("health care", "Dược phẩm & Y tế"),
        ("medical", "Dược phẩm & Y tế"),
        ("dược", "Dược phẩm & Y tế"),
        ("y tế", "Dược phẩm & Y tế"),
        ("bệnh viện", "Dược phẩm & Y tế"),
        ("media", "Truyền thông & Xuất bản"),
        ("publishing", "Truyền thông & Xuất bản"),
        ("broadcasting", "Truyền thông & Xuất bản"),
        ("advertising", "Truyền thông & Xuất bản"),
        ("truyền thông", "Truyền thông & Xuất bản"),
        ("xuất bản", "Truyền thông & Xuất bản"),
        ("in ấn", "Truyền thông & Xuất bản"),
        ("travel", "Du lịch & Giải trí"),
        ("leisure", "Du lịch & Giải trí"),
        ("hotel", "Du lịch & Giải trí"),
        ("restaurant", "Du lịch & Giải trí"),
        ("tourism", "Du lịch & Giải trí"),
        ("du lịch", "Du lịch & Giải trí"),
        ("khách sạn", "Du lịch & Giải trí"),
        ("nhà hàng", "Du lịch & Giải trí"),
        ("giải trí", "Du lịch & Giải trí"),
        ("mining", "Khai khoáng & Lâm nghiệp"),
        ("coal", "Khai khoáng & Lâm nghiệp"),
        ("gold", "Khai khoáng & Lâm nghiệp"),
        ("forestry", "Khai khoáng & Lâm nghiệp"),
        ("paper", "Khai khoáng & Lâm nghiệp"),
        ("khoáng sản", "Khai khoáng & Lâm nghiệp"),
        ("than", "Khai khoáng & Lâm nghiệp"),
        ("lâm nghiệp", "Khai khoáng & Lâm nghiệp"),
        ("gỗ", "Khai khoáng & Lâm nghiệp"),
        ("nội thất", "Khai khoáng & Lâm nghiệp"),
        ("giấy", "Khai khoáng & Lâm nghiệp"),
        ("industrial engineering", "Công nghiệp & Sản xuất khác"),
        ("industrial goods", "Công nghiệp & Sản xuất khác"),
        ("support services", "Công nghiệp & Sản xuất khác"),
        ("packaging", "Công nghiệp & Sản xuất khác"),
        ("machinery", "Công nghiệp & Sản xuất khác"),
        ("equipment", "Công nghiệp & Sản xuất khác"),
        ("manufacturing", "Công nghiệp & Sản xuất khác"),
        ("cơ khí", "Công nghiệp & Sản xuất khác"),
        ("bao bì", "Công nghiệp & Sản xuất khác"),
        ("nhựa", "Công nghiệp & Sản xuất khác"),
        ("đóng tàu", "Công nghiệp & Sản xuất khác"),
        ("chế tạo", "Công nghiệp & Sản xuất khác"),
        ("sản xuất", "Công nghiệp & Sản xuất khác"),
        ("giáo dục", "Giáo dục & Đào tạo"),
        ("đào tạo", "Giáo dục & Đào tạo"),
        ("finance", "Chứng khoán & Dịch vụ tài chính"),
        ("energy", "Dầu khí & Năng lượng"),
        ("technology", "Công nghệ & Viễn thông"),
    ]
    for kw, vn in rules:
        if kw in low:
            return vn

    cleaned = raw.strip()
    if cleaned and len(cleaned) <= 60:
        return cleaned
    return ""

def map_tv_to_vn(sector: str, industry: str) -> str:
    res = normalize_vn_raw(industry) or normalize_vn_raw(sector)
    return res or "Chưa phân loại"

def fetch_tradingview_vn() -> Dict[str, dict]:
    url = "https://scanner.tradingview.com/vietnam/scan"
    payload = {
        "options": {"lang": "en"},
        "markets": ["vietnam"],
        "symbols": {"query": {"types": []}, "tickers": []},
        "columns": ["name", "sector", "industry", "volume", "average_volume_10d_calc", "exchange"],
    }
    with httpx.Client(timeout=30, headers=HEADERS) as client:
        r = client.post(url, json=payload)
        if r.status_code != 200:
            payload["columns"] = ["name", "sector", "industry", "volume", "exchange"]
            r = client.post(url, json=payload)
        r.raise_for_status()
        data = r.json().get("data") or []

    result: Dict[str, dict] = {}
    for row in data:
        d = row.get("d") or []
        if len(d) >= 4:
            sym = str(d[0] or "").strip().upper()
            if len(sym) == 3 and sym.isalpha():
                vol = d[3] or 0
                avg_vol = d[4] if len(d) >= 5 and d[4] is not None else vol
                result[sym] = {
                    "sector": str(d[1] or ""),
                    "industry": str(d[2] or ""),
                    "avg_vol": float(avg_vol or 0),
                }
    return result

def fetch_ssi_symbols() -> list:
    url = "https://iboard-query.ssi.com.vn/stock"
    with httpx.Client(timeout=20, headers=HEADERS) as client:
        r = client.get(url)
        r.raise_for_status()
        payload = r.json()
    data = payload.get("data") or []
    syms = set()
    for it in data:
        sym = (it.get("stockSymbol") or it.get("symbol") or it.get("code") or "").strip().upper()
        if len(sym) == 3 and sym.isalpha():
            syms.add(sym)
    return sorted(syms)

def fetch_avg_volume_one(sym: str) -> Tuple[str, float]:
    """Lấy KL trung bình 5 phiên gần nhất từ Entrade hoặc VNDirect dchart"""
    now = int(time.time())
    from_ts = now - 25 * 86400

    # 1) Entrade
    try:
        params = {"from": from_ts, "to": now, "symbol": sym, "resolution": "1D"}
        with httpx.Client(timeout=10, headers=HEADERS) as client:
            r = client.get(ENTRADE_CHART_URL, params=params)
            if r.status_code == 200:
                v = r.json().get("v") or []
                vols = [float(x) for x in v if x is not None and float(x) > 0]
                if vols:
                    tail = vols[-5:]
                    return sym, sum(tail) / len(tail)
    except Exception:
        pass

    # 2) VNDirect dchart
    try:
        params = {"resolution": "1D", "symbol": sym, "from": from_ts, "to": now}
        with httpx.Client(timeout=10, headers=HEADERS) as client:
            r = client.get(VNDIRECT_CHART_URL, params=params)
            if r.status_code == 200:
                v = r.json().get("v") or []
                vols = [float(x) for x in v if x is not None and float(x) > 0]
                if vols:
                    tail = vols[-5:]
                    return sym, sum(tail) / len(tail)
    except Exception:
        pass

    return sym, 0.0

def fetch_vndirect_profiles() -> Dict[str, str]:
    urls = [
        "https://api-finfo.vndirect.com.vn/v4/company_profiles",
        "https://finfo-api.vndirect.com.vn/v4/company_profiles",
    ]
    result: Dict[str, str] = {}
    for base in urls:
        try:
            with httpx.Client(timeout=20, headers=HEADERS) as client:
                page = 1
                while page <= 20:
                    r = client.get(base, params={"size": 200, "page": page})
                    if r.status_code != 200:
                        break
                    items = r.json().get("data") or []
                    if not items:
                        break
                    for it in items:
                        sym = (it.get("code") or "").strip().upper()
                        if not sym:
                            continue
                        raw = str(
                            it.get("industryName")
                            or it.get("icbName")
                            or it.get("sector")
                            or it.get("industry")
                            or ""
                        )
                        code = str(it.get("icbCode") or "")
                        mapped = normalize_vn_raw(raw, code)
                        if mapped:
                            result[sym] = mapped
                    if len(items) < 200:
                        break
                    page += 1
            if len(result) > 200:
                return result
        except Exception:
            pass
    return result

def fetch_fireant_one(sym: str) -> Tuple[str, str]:
    url = f"https://restv2.fireant.vn/symbols/{sym}"
    try:
        with httpx.Client(timeout=8, headers=HEADERS) as client:
            r = client.get(url)
            if r.status_code != 200:
                return sym, ""
            it = r.json()
            if not isinstance(it, dict):
                return sym, ""
            raw = str(it.get("industry") or it.get("icbName") or it.get("sector") or "")
            code = str(it.get("icbCode") or "")
            mapped = normalize_vn_raw(raw, code) or raw.strip()
            return sym, mapped
    except Exception:
        return sym, ""

def fmt_vol(v: float) -> str:
    if v >= 1e6:
        return f"{v/1e6:.2f}M"
    if v >= 1e3:
        return f"{v/1e3:.1f}K"
    return str(int(v))

def main():
    print("1) Lấy danh sách mã và thanh khoản từ TradingView Vietnam...")
    tv_map = {}
    try:
        tv_map = fetch_tradingview_vn()
        print(f"   TradingView: {len(tv_map)} mã.")
    except Exception as e:
        print(f"   TradingView lỗi: {e}")

    print("2) Lấy danh sách mã từ SSI iBoard...")
    ssi_syms = fetch_ssi_symbols()
    print(f"   SSI: {len(ssi_syms)} mã.")

    all_syms = sorted(set(ssi_syms) | set(tv_map.keys()))
    print(f"   Tổng hợp: {len(all_syms)} mã.")

    sectors: Dict[str, List[str]] = {}
    symbol_to_sector: Dict[str, str] = {}
    liquidity: Dict[str, float] = {}
    missing_sector: List[str] = []

    for sym in all_syms:
        if sym in VN_SECTOR_MAP:
            sec = VN_SECTOR_MAP[sym]
        elif sym in tv_map:
            sec = map_tv_to_vn(tv_map[sym]["sector"], tv_map[sym]["industry"])
        else:
            sec = ""
        if sec and sec != "Chưa phân loại":
            sectors.setdefault(sec, []).append(sym)
            symbol_to_sector[sym] = sec
        else:
            missing_sector.append(sym)

        if sym in tv_map:
            liquidity[sym] = tv_map[sym]["avg_vol"]

    print(f"3) Bổ sung ngành cho {len(missing_sector)} mã còn thiếu...")
    if missing_sector:
        vnd_profiles = fetch_vndirect_profiles()
        still_missing = []
        for sym in missing_sector:
            if sym in vnd_profiles:
                sec = vnd_profiles[sym]
                sectors.setdefault(sec, []).append(sym)
                symbol_to_sector[sym] = sec
            else:
                still_missing.append(sym)
        missing_sector = still_missing

        if missing_sector:
            remaining = []
            with ThreadPoolExecutor(max_workers=8) as ex:
                futs = {ex.submit(fetch_fireant_one, s): s for s in missing_sector}
                for fut in as_completed(futs):
                    sym, sec = fut.result()
                    if sec and sec != "Chưa phân loại":
                        sectors.setdefault(sec, []).append(sym)
                        symbol_to_sector[sym] = sec
                    else:
                        remaining.append(sym)
            missing_sector = remaining

    for sym in missing_sector:
        sectors.setdefault("Doanh nghiệp khác", []).append(sym)
        symbol_to_sector[sym] = "Doanh nghiệp khác"

    print("4) Lấy thanh khoản bổ sung cho các mã không có trên TradingView...")
    need_liq = [s for s in all_syms if s not in liquidity]
    if need_liq:
        print(f"   Cần lấy KL cho {len(need_liq)} mã...")
        with ThreadPoolExecutor(max_workers=8) as ex:
            futs = {ex.submit(fetch_avg_volume_one, s): s for s in need_liq}
            done = 0
            for fut in as_completed(futs):
                sym, avg_vol = fut.result()
                liquidity[sym] = avg_vol
                done += 1
                if done % 100 == 0 or done == len(need_liq):
                    print(f"   Đã lấy KL {done}/{len(need_liq)} mã...")

    # Sắp xếp toàn bộ và từng ngành theo thanh khoản giảm dần
    sorted_symbols = sorted(all_syms, key=lambda s: (-liquidity.get(s, 0), s))
    for sec in sectors:
        sectors[sec].sort(key=lambda s: (-liquidity.get(s, 0), s))

    sectors_sorted = dict(sorted(sectors.items(), key=lambda kv: (-len(kv[1]), kv[0])))

    liq_payload = {
        s: {"avg_vol": round(liquidity.get(s, 0), 1)}
        for s in all_syms
    }

    output = {
        "updated_at": datetime.now(VN_TZ).isoformat(),
        "total": len(all_syms),
        "liquidity": liq_payload,
        "sorted_symbols": sorted_symbols,
        "sectors": sectors_sorted,
        "symbol_to_sector": symbol_to_sector,
    }
    OUT_FILE.write_text(json.dumps(output, ensure_ascii=False, indent=2))
    print(f"\nHoàn tất! Đã ghi {OUT_FILE.resolve()} với {output['total']} mã, {len(sectors_sorted)} nhóm ngành.")
    print("\nTop 20 mã thanh khoản cao nhất (KL TB/phiên):")
    for i, sym in enumerate(sorted_symbols[:20], 1):
        print(f"  {i:2d}. {sym:4s} | {symbol_to_sector.get(sym, ''):28s} | {fmt_vol(liquidity.get(sym, 0))}")

if __name__ == "__main__":
    main()
