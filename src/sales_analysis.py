from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum,
    count,
    desc,
    round
)

# =========================================================
# CREATE SPARK SESSION
# =========================================================

base_dir = Path(__file__).resolve().parent.parent

spark = SparkSession.builder \
    .appName("SportZone Indonesia Sales Analysis") \
    .master("local[*]") \
    .getOrCreate()

print("=" * 60)
print("SPORTZONE INDONESIA SALES ANALYSIS")
print("NOVEMBER 2026")
print("=" * 60)

# =========================================================
# DATA INGESTION
# =========================================================

df = spark.read.csv(
    str(base_dir / "data" / "sales_transactions.csv"),
    header=True,
    inferSchema=True
)

print("\nDataset Preview")
df.show(10, truncate=False)

print("\nSchema")
df.printSchema()

# =========================================================
# DATA CLEANING
# =========================================================

df = df.dropDuplicates()

df = df.na.drop()

print("\nJumlah Data Setelah Cleaning:")
print(df.count())

# =========================================================
# ANALISIS 1
# TOTAL TRANSAKSI
# =========================================================

total_transactions = df.count()

print("\nTOTAL TRANSAKSI")
print(total_transactions)

# =========================================================
# ANALISIS 2
# TOTAL PENJUALAN
# =========================================================

total_revenue = df.agg(
    sum("total_sales").alias("revenue")
).collect()[0]["revenue"]

print("\nTOTAL PENJUALAN")
print(f"Rp {total_revenue:,.0f}")

# =========================================================
# ANALISIS 3
# TOTAL DISKON DIBERIKAN
# =========================================================

total_discount = df.withColumn(
    "discount_total",
    col("discount_amount") * col("quantity")
).agg(
    sum("discount_total").alias("total_discount")
).collect()[0]["total_discount"]

print("\nTOTAL DISKON DIBERIKAN")
print(f"Rp {total_discount:,.0f}")

# =========================================================
# ANALISIS 4
# PENJUALAN PER KATEGORI
# =========================================================

category_sales = df.groupBy(
    "category"
).agg(
    sum("total_sales").alias("total_sales")
).orderBy(
    desc("total_sales")
)

print("\nPENJUALAN PER KATEGORI")
category_sales.show()

# =========================================================
# ANALISIS 5
# TOP 5 PRODUK
# =========================================================

top_products = df.groupBy(
    "product"
).agg(
    sum("total_sales").alias("total_sales")
).orderBy(
    desc("total_sales")
).limit(5)

print("\nTOP 5 PRODUK")
top_products.show(truncate=False)

# =========================================================
# ANALISIS 6
# PENJUALAN HARIAN
# =========================================================

daily_sales = df.groupBy(
    "transaction_date"
).agg(
    sum("total_sales").alias("total_sales")
).orderBy(
    "transaction_date"
)

print("\nPENJUALAN HARIAN")
daily_sales.show(35)

# =========================================================
# ANALISIS 7
# SALES CHANNEL
# =========================================================

channel_sales = df.groupBy(
    "sales_channel"
).agg(
    sum("total_sales").alias("total_sales")
).orderBy(
    desc("total_sales")
)

print("\nPENJUALAN PER CHANNEL")
channel_sales.show()

# =========================================================
# ANALISIS 8
# PAYMENT METHOD
# =========================================================

payment_sales = df.groupBy(
    "payment_method"
).agg(
    sum("total_sales").alias("total_sales"),
    count("*").alias("transactions")
).orderBy(
    desc("total_sales")
)

print("\nPENJUALAN BERDASARKAN PAYMENT METHOD")
payment_sales.show()

# =========================================================
# ANALISIS 9
# MEMBER vs NON MEMBER
# =========================================================

customer_sales = df.groupBy(
    "customer_type"
).agg(
    sum("total_sales").alias("total_sales")
).orderBy(
    desc("total_sales")
)

print("\nMEMBER VS NON-MEMBER")
customer_sales.show()

# =========================================================
# ANALISIS 10
# PROMO VS NON PROMO
# =========================================================

promo_analysis = df.groupBy(
    "promo_event"
).agg(
    count("*").alias("transactions"),
    sum("total_sales").alias("revenue")
).orderBy(
    desc("revenue")
)

print("\nPROMO VS REGULAR DAY")
promo_analysis.show()

# =========================================================
# ANALISIS 11
# PENJUALAN SELAMA DOUBLE 11
# =========================================================

promo_sales = df.filter(
    col("promo_event") == "DOUBLE_DATE"
)

promo_revenue = promo_sales.agg(
    sum("total_sales").alias("promo_revenue")
).collect()[0]["promo_revenue"] or 0

print("\nTOTAL PENJUALAN DOUBLE 11")
print(f"Rp {promo_revenue:,.0f}")

# =========================================================
# ANALISIS 12
# KATEGORI TERLARIS SAAT PROMO
# =========================================================

promo_category_sales = promo_sales.groupBy(
    "category"
).agg(
    sum("total_sales").alias("promo_sales")
).orderBy(
    desc("promo_sales")
)

print("\nKATEGORI TERLARIS SAAT PROMO")
promo_category_sales.show()

# =========================================================
# ANALISIS 13
# PRODUK TERLARIS SAAT PROMO
# =========================================================

promo_top_products = promo_sales.groupBy(
    "product"
).agg(
    sum("total_sales").alias("promo_sales")
).orderBy(
    desc("promo_sales")
).limit(5)

print("\nTOP PRODUK SAAT DOUBLE 11")
promo_top_products.show(truncate=False)

# =========================================================
# SAVE OUTPUT
# =========================================================

output_dir = base_dir / "output"
output_dir.mkdir(exist_ok=True)

category_sales.toPandas().to_csv(
    output_dir / "category_sales.csv",
    index=False
)

top_products.toPandas().to_csv(
    output_dir / "top_products.csv",
    index=False
)

daily_sales.toPandas().to_csv(
    output_dir / "daily_sales.csv",
    index=False
)

channel_sales.toPandas().to_csv(
    output_dir / "channel_sales.csv",
    index=False
)

payment_sales.toPandas().to_csv(
    output_dir / "payment_sales.csv",
    index=False
)

customer_sales.toPandas().to_csv(
    output_dir / "customer_sales.csv",
    index=False
)

promo_analysis.toPandas().to_csv(
    output_dir / "promo_analysis.csv",
    index=False
)

promo_category_sales.toPandas().to_csv(
    output_dir / "promo_category_sales.csv",
    index=False
)

promo_top_products.toPandas().to_csv(
    output_dir / "promo_top_products.csv",
    index=False
)

# =========================================================
# SUMMARY
# =========================================================

print("\n" + "=" * 60)
print("ANALISIS SELESAI")
print("=" * 60)

print(f"Total Transaksi   : {total_transactions}")
print(f"Total Revenue     : Rp {total_revenue:,.0f}")
print(f"Total Diskon      : Rp {total_discount:,.0f}")
print(f"Revenue Promo     : Rp {promo_revenue:,.0f}")

print("\nSemua hasil telah disimpan ke folder output/")

spark.stop()