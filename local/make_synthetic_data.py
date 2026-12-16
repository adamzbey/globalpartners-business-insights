"""Makes FAKE order data with the same shape and the same quirks as the real files.

The real files hold customer ids and loyalty card numbers, so they never go in this public
repo. CI and quick local tries use this instead:

    python local/make_synthetic_data.py            # writes local/sample_data/*.csv
"""
import csv
import os
import random
from datetime import date, datetime, timedelta

random.seed(42)
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sample_data")
MENU = {
    "Breakfast": [("Bacon Egg & Cheese\\*", 5.99), ("Breakfast Burrito\\*", 7.99), ("Bagel", 2.49)],
    "Sandwiches": [("Chipotle Turkey", 9.99), ("Grilled Chicken B.L.A.T.", 8.89), ("Carnitas Torta", 8.99)],
    "Salads": [("Greek Salad", 11.99), ("Southwest Chop Salad", 9.89)],
    "Bowls": [("Wagyu Barbacoa Bowl", 11.99)],
    "Smoothies": [("Green Machine", 8.00)],
    "Drip Coffee": [("ALLTOWN FRESH HOT COFFEE", 2.49)],
    "Soda, Juices & Kombucha": [("Green Juice", 4.89), ("MANDARIN CARDAMOM\nJUICE", 4.89)],
    "BBQ Plates": [("1/4 Smoked Chicken Plate, White Meat", 11.99)],
}
MESSY = {"Bowls": "Bowls0", "Drip Coffee": "Drip C", "BBQ Plates": "BBQ Plateshttps://order.example.com/admin/x"}
hexid = lambda: "".join(random.choice("0123456789abcdef") for _ in range(24))
stores = [hexid() for _ in range(8)]
users = [hexid() for _ in range(400)]
loyal = set(random.sample(users, 150))
cards = {u: str(random.randint(10**11, 10**12 - 1)) for u in loyal}

items, opts = [], []
start = datetime(2021, 1, 1)
for _ in range(2500):
    u = random.choice(users) if random.random() > 0.19 else ""
    app = "Alltown Fresh - DEVELOPMENT" if random.random() < 0.01 else random.choice(["Alltown Fresh"] * 9 + ["Alltown Neighborhood Perks"])
    ts = start + timedelta(minutes=random.randint(0, 60 * 24 * 1145))
    oid = hexid()
    for _ in range(random.choice([1, 1, 2, 3])):
        cat = random.choice(list(MENU))
        name, price = random.choice(MENU[cat])
        qty = random.choice([1] * 12 + [2, 3])
        lid = hexid()
        cat_out = MESSY[cat] if cat in MESSY and random.random() < 0.05 else cat
        items.append([app, random.choice(stores), ts.strftime("%Y-%m-%dT%H:%M:%S.") + f"{random.randint(0, 999):03d}Z", oid, u,
                      cards.get(u, ""), "TRUE" if u in loyal else "FALSE", "USD", lid, cat_out, name, f"{price * qty:.2f}", qty])
        for _ in range(random.choice([0, 0, 1, 2])):
            p = random.choice([0, 0, 0.5, 1.0, -2.0 if random.random() < 0.15 else 0.75])
            opts.append([oid, lid, "Options", "Promo $2 Off" if p < 0 else "Add Cheese", p, 1])
opts += opts[:20]  # identical duplicate rows, like the real file

os.makedirs(OUT, exist_ok=True)
with open(os.path.join(OUT, "order_items.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["APP_NAME", "RESTAURANT_ID", "CREATION_TIME_UTC", "ORDER_ID", "USER_ID", "PRINTED_CARD_NUMBER", "IS_LOYALTY",
                "CURRENCY", "LINEITEM_ID", "ITEM_CATEGORY", "ITEM_NAME", "ITEM_PRICE", "ITEM_QUANTITY"])
    w.writerows(items)
with open(os.path.join(OUT, "order_item_options.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["ORDER_ID", "LINEITEM_ID", "OPTION_GROUP_NAME", "OPTION_NAME", "OPTION_PRICE", "OPTION_QUANTITY"])
    w.writerows(opts)
with open(os.path.join(OUT, "date_dim.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["date_key", "year", "month", "week", "day_of_week", "is_weekend", "is_holiday", "holiday_name"])
    for i in range(365):
        d = date(2023, 1, 1) + timedelta(days=i)
        w.writerow([d.strftime("%d-%m-%Y"), d.year, d.month, d.isocalendar()[1], d.strftime("%A"),
                    "TRUE" if d.weekday() >= 5 else "FALSE", "FALSE", ""])
print(f"wrote {len(items)} fake item rows and {len(opts)} option rows to {OUT}")
