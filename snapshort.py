import csv
import json
import os
import time
import urllib.request

SYMBOL = "BTCUSDT"
DEPTH = 1000
BUCKET = 10.0
FILE = "orderbook_log.csv"
URL = "https://data-api.binance.vision/api/v3/depth?symbol=" + SYMBOL + "&limit=" + str(DEPTH)


def bucket(price):
    return round(price // BUCKET * BUCKET, 2)


with urllib.request.urlopen(URL, timeout=20) as r:
    data = json.loads(r.read().decode())

now = int(time.time())
rows = {}
for side, key in (("bid", "bids"), ("ask", "asks")):
    for price, qty in data[key]:
        b = bucket(float(price))
        rows[(side, b)] = rows.get((side, b), 0.0) + float(qty)

new_file = not os.path.exists(FILE)
with open(FILE, "a", newline="") as f:
    w = csv.writer(f)
    if new_file:
        w.writerow(["time", "side", "price", "qty"])
    for (side, b), q in rows.items():
        w.writerow([now, side, b, round(q, 4)])

print("saved", len(rows), "rows")
