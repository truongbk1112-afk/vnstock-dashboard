from lotusmarket import fetchers

# Lấy 200 phiên OHLCV gần nhất của VCB
history = fetchers.entrade_history("VCB", 200)

print("Lấy dữ liệu thành công! 10 phiên cuối:")
for candle in history[-10:]:
    print(f"{candle.date} | O:{candle.open} H:{candle.high} L:{candle.low} C:{candle.close} V:{candle.volume}")
