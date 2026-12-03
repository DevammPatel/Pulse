"""
The instruments the producer simulates.

Each one has a Yahoo Finance ticker (used to seed a starting price when
USE_LIVE_FEED=true) and a sector, which is carried through to the gold tables.
`.NS` tickers are NSE listings and `.BO` tickers are BSE listings.
"""

INSTRUMENTS = [
    # symbol,       yahoo,           exchange, sector
    ("RELIANCE",   "RELIANCE.NS",   "NSE", "Energy"),
    ("TCS",        "TCS.NS",        "NSE", "IT"),
    ("HDFCBANK",   "HDFCBANK.NS",   "NSE", "Banking"),
    ("INFY",       "INFY.NS",       "NSE", "IT"),
    ("ICICIBANK",  "ICICIBANK.NS",  "NSE", "Banking"),
    ("HINDUNILVR", "HINDUNILVR.NS", "NSE", "FMCG"),
    ("SBIN",       "SBIN.NS",       "NSE", "Banking"),
    ("BHARTIARTL", "BHARTIARTL.NS", "NSE", "Telecom"),
    ("ITC",        "ITC.NS",        "NSE", "FMCG"),
    ("KOTAKBANK",  "KOTAKBANK.NS",  "NSE", "Banking"),
    ("LT",         "LT.NS",         "NSE", "Infrastructure"),
    ("AXISBANK",   "AXISBANK.NS",   "NSE", "Banking"),
    ("ASIANPAINT", "ASIANPAINT.NS", "NSE", "Materials"),
    ("MARUTI",     "MARUTI.NS",     "NSE", "Auto"),
    ("SUNPHARMA",  "SUNPHARMA.NS",  "NSE", "Pharma"),
    # Tata Motors split in two in 2025; this is the passenger-vehicle company.
    ("TMPV",       "TMPV.NS",       "NSE", "Auto"),
    ("WIPRO",      "WIPRO.NS",      "NSE", "IT"),
    ("NESTLEIND",  "NESTLEIND.NS",  "NSE", "FMCG"),
    ("ULTRACEMCO", "ULTRACEMCO.NS", "NSE", "Materials"),
    ("TITAN",      "TITAN.NS",      "NSE", "Consumer"),
    # BSE listings
    ("BAJFINANCE", "BAJFINANCE.BO", "BSE", "Financials"),
    ("HCLTECH",    "HCLTECH.BO",    "BSE", "IT"),
]

SYMBOLS = [symbol for symbol, _yahoo, _exchange, _sector in INSTRUMENTS]

# Seed prices in rupees, used when Yahoo is switched off or cannot be reached.
# Closing prices from mid-November 2026, rounded.
FALLBACK_PRICES = {
    "RELIANCE": 1340.0, "TCS": 2410.0, "HDFCBANK": 805.0, "INFY": 1140.0,
    "ICICIBANK": 1585.0, "HINDUNILVR": 1995.0, "SBIN": 1080.0, "BHARTIARTL": 2105.0,
    "ITC": 285.0, "KOTAKBANK": 490.0, "LT": 4145.0, "AXISBANK": 1330.0,
    "ASIANPAINT": 2550.0, "MARUTI": 12855.0, "SUNPHARMA": 1880.0,
    "TMPV": 287.0, "WIPRO": 195.0, "NESTLEIND": 1265.0,
    "ULTRACEMCO": 12100.0, "TITAN": 4845.0, "BAJFINANCE": 1115.0, "HCLTECH": 1375.0,
}
