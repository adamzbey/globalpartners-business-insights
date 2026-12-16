# Data quality report

Source folder: `/home/claude/globalpartners-insights/local/sample_data`

| Table | Check | Result |
|---|---|---|
| order_items | rows | 5490 |
| order_items | distinct orders / customers / restaurants | 3,707 / 1,975 / 25 |
| order_items | order date range (UTC) | 2020-05-20 12:42:47.152000+00:00 -> 2024-02-20 18:56:00.193000+00:00 |
| order_items | rows with blank USER_ID (guest checkout) | 1,025 (18.7%) |
| order_items | rows from a DEVELOPMENT/test app | 78 |
| order_items | app names | {'Alltown Fresh': 5259, 'Alltown Neighborhood Perks': 153, 'Alltown Fresh - DEVELOPMENT': 78} |
| order_items | unparseable timestamps | 0 |
| order_items | duplicate LINEITEM_ID | 0 |
| order_items | blank ORDER_ID or LINEITEM_ID | 0 |
| order_items | zero / negative / non-numeric price | 4 / 0 / 0 |
| order_items | ITEM_PRICE / typical unit price when qty>1 (2.0 at qty 2 = price is a LINE TOTAL) | {2: 2.0, 3: 3.0, 4: 4.0, 5: 4.9, 6: 6.0, 7: 7.0} |
| order_items | categories containing a URL | 5 |
| order_items | item names containing a line break | 1 |
| order_items | distinct categories | ['BBQ Plates', 'BBQ Sides & Extras', 'Bottled Beverages', 'Bowls', 'Bowls0', 'Breakfast', 'Candy & Chocolate', 'Catering', 'Chips', 'Cold Brew', 'Drinks', 'Drip C', 'Drip Coffee', 'Energy Boosts', 'Espresso', 'Gluten Free Options', 'Hot Espresso', 'Iced Espresso', "Kid's", 'Kids', 'Meal Prep Kits', 'Milk', 'Most Popular', 'Salads', 'Sandwiches', 'Smoothies', 'Soda, Juices & Kombucha', 'Specialty Coffee Beverages', 'Subs', 'Vegetarian Options'] |
| order_items | loyalty flag vs card number mismatch | 0 |
| order_items | currencies | {'USD': 5490} |
| order_item_options | rows | 10807 |
| order_item_options | fully identical duplicate rows | 113 |
| order_item_options | negative OPTION_PRICE rows (discounts) | 0 |
| order_item_options | zero-price option rows | 7221 |
| order_item_options | OPTION_QUANTITY values | {'1': 10807} |
| order_item_options | rows whose LINEITEM_ID is not in order_items | 10392 |
| date_dim | rows / years covered | 365 / ['2023'] |
| date_dim | date_key format | DD-MM-YYYY text (e.g. 01-01-2023) |
| date_dim | order days NOT covered by date_dim | 44.6% of rows |
| date_dim | holidays listed | 12 |
