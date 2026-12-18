from vnstock import Market

mkt = Market()  # không cần truyền nguồn vào đây
df = mkt.equity("VCB").ohlcv(
    source="vci",   # đổi sang "kbs" nếu vci lỗi
    start="2025-11-01",
    end="2025-12-31",
    interval="1D",
)
print(df.tail(10))
print("\nSố dòng:", len(df))
