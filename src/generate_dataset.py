import pandas as pd
import random
from datetime import date

random.seed(42)

# =========================================================
# MASTER PRODUCT
# =========================================================

products = {
    # SEPATU
    "Running Shoes Pro": ("Sepatu", 899000),
    "Training Shoes Elite": ("Sepatu", 1099000),
    "Basketball Shoes Max": ("Sepatu", 1299000),
    "Futsal Shoes Speed": ("Sepatu", 749000),
    "Tennis Shoes Court": ("Sepatu", 999000),

    # PAKAIAN
    "Jersey Performance": ("Pakaian", 299000),
    "Training Shorts": ("Pakaian", 199000),
    "Sports Jacket": ("Pakaian", 499000),
    "Compression Pants": ("Pakaian", 349000),
    "Dry Fit T-Shirt": ("Pakaian", 249000),

    # AKSESORI
    "Gym Bag": ("Aksesori", 249000),
    "Water Bottle": ("Aksesori", 99000),
    "Sports Cap": ("Aksesori", 149000),
    "Fitness Gloves": ("Aksesori", 179000),
    "Skipping Rope": ("Aksesori", 89000)
}

shoe_products = [
    "Running Shoes Pro",
    "Training Shoes Elite",
    "Basketball Shoes Max",
    "Futsal Shoes Speed",
    "Tennis Shoes Court"
]

clothing_products = [
    "Jersey Performance",
    "Training Shorts",
    "Sports Jacket",
    "Compression Pants",
    "Dry Fit T-Shirt"
]

accessory_products = [
    "Gym Bag",
    "Water Bottle",
    "Sports Cap",
    "Fitness Gloves",
    "Skipping Rope"
]

# =========================================================
# DISTRIBUSI 200 TRANSAKSI
# =========================================================

transactions_per_day = {
    1:4,2:4,3:5,4:4,5:5,6:4,7:5,8:4,
    9:14,10:17,11:24,12:18,13:14,
    14:4,15:4,16:5,17:4,18:4,19:5,
    20:4,21:5,22:4,23:5,
    24:8,25:8,26:8,27:9,28:9,29:8,30:7
}

# =========================================================
# MASTER DIMENSION
# =========================================================

payment_methods = [
    "E-Wallet",
    "Debit Card",
    "Credit Card",
    "Cash",
    "Bank Transfer"
]

sales_channels = [
    "Offline Store",
    "Website",
    "Shopee",
    "Tokopedia"
]

customer_types = [
    "Member",
    "Non-Member"
]

# =========================================================
# GENERATE
# =========================================================

rows = []

transaction_id = 1001

for day, total_tx in transactions_per_day.items():

    transaction_date = date(2026, 11, day)

    for _ in range(total_tx):

        is_promo = 9 <= day <= 13

        if is_promo:

            category_choice = random.choices(
                ["Sepatu", "Pakaian", "Aksesori"],
                weights=[70, 20, 10],
                k=1
            )[0]

            quantity = random.randint(2, 5)

            promo_event = "DOUBLE_DATE"

        else:

            category_choice = random.choices(
                ["Sepatu", "Pakaian", "Aksesori"],
                weights=[40, 35, 25],
                k=1
            )[0]

            quantity = random.randint(1, 3)

            promo_event = "REGULAR_DAY"

        if category_choice == "Sepatu":
            product = random.choice(shoe_products)

        elif category_choice == "Pakaian":
            product = random.choice(clothing_products)

        else:
            product = random.choice(accessory_products)

        category, original_price = products[product]

        # =======================
        # DISCOUNT
        # =======================

        if is_promo:

            if category == "Sepatu":
                discount_pct = 20

            elif category == "Pakaian":
                discount_pct = 15

            else:
                discount_pct = 10

        else:
            discount_pct = 0

        discount_amount = int(
            original_price * discount_pct / 100
        )

        price = original_price - discount_amount

        # =======================
        # DIMENSIONS
        # =======================

        payment_method = random.choices(
            payment_methods,
            weights=[45, 20, 15, 10, 10],
            k=1
        )[0]

        sales_channel = random.choices(
            sales_channels,
            weights=[25, 15, 35, 25],
            k=1
        )[0]

        customer_type = random.choices(
            customer_types,
            weights=[70, 30],
            k=1
        )[0]

        total_sales = quantity * price

        rows.append([
            transaction_id,
            transaction_date.strftime("%Y-%m-%d"),
            product,
            category,
            quantity,
            original_price,
            discount_pct,
            discount_amount,
            price,
            payment_method,
            sales_channel,
            customer_type,
            promo_event,
            total_sales
        ])

        transaction_id += 1

# =========================================================
# DATAFRAME
# =========================================================

df = pd.DataFrame(rows, columns=[
    "transaction_id",
    "transaction_date",
    "product",
    "category",
    "quantity",

    "original_price",
    "discount_pct",
    "discount_amount",
    "price",

    "payment_method",
    "sales_channel",
    "customer_type",
    "promo_event",

    "total_sales"
])

df.to_csv(
    "data/sales_transactions.csv",
    index=False
)

print("Dataset berhasil dibuat.")
print(f"Total transaksi: {len(df)}")
print(df.head())