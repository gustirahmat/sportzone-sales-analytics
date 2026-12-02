# Sales Data Analysis Using Apache Spark (PySpark)

## Nama Project

Sales Data Analysis pada SportZone Indonesia Menggunakan Apache Spark (PySpark)

---

## Deskripsi Project

SportZone Indonesia merupakan toko olahraga yang menjual berbagai produk olahraga yang terdiri dari kategori sepatu, pakaian olahraga, dan aksesori olahraga.

Pada bulan November 2026, SportZone Indonesia mengadakan promo Double Date 11.11 yang berlangsung selama 5 hari, yaitu dari tanggal 9 hingga 13 November 2026. Selama periode promosi tersebut diharapkan terjadi peningkatan jumlah transaksi dan nilai penjualan.

Project ini bertujuan untuk menganalisis data transaksi penjualan menggunakan Apache Spark (PySpark) guna memperoleh insight bisnis berupa:

- Total jumlah transaksi
- Total nilai penjualan
- Penjualan berdasarkan kategori
- Produk dengan penjualan tertinggi
- Tren penjualan harian
- Dampak promo 11.11 terhadap performa penjualan

Proses analisis dilakukan menggunakan tahapan ETL (Extract, Transform, Load) dan Spark DataFrame.

### ETL Pipeline

CSV
→ Ingestion
→ Cleaning
→ Transformation
→ Analysis
→ Output CSV

---

## Tujuan Analisis

Analisis dilakukan untuk menjawab beberapa pertanyaan bisnis berikut:

1. Berapa total transaksi selama November 2026?
2. Berapa total nilai penjualan yang diperoleh toko?
3. Kategori produk apa yang menghasilkan penjualan terbesar?
4. Produk apa yang paling banyak memberikan kontribusi pendapatan?
5. Bagaimana tren penjualan harian selama November 2026?
6. Seberapa besar kontribusi promo 11.11 terhadap peningkatan penjualan?

---

## Dataset

Dataset transaksi dibuat secara simulasi berdasarkan aktivitas penjualan toko olahraga selama bulan November 2026.

Jumlah data:

- 223 transaksi

Periode:

- 1 November 2026 – 30 November 2026

Format:

- CSV

Nama file:

`sales_transactions.csv
`

---

## Struktur Dataset

Kolom yang digunakan:

| Kolom | Deskripsi |
|---------|---------|
| transaction_id | ID transaksi |
| transaction_date | Tanggal transaksi |
| product | Nama produk |
| category | Kategori produk |
| quantity | Jumlah barang |
| original_price | Harga normal produk |
| discount_pct | Persentase diskon |
| discount_amount | Nilai diskon per unit |
| price | Harga per unit setelah diskon |
| payment_method | Metode pembayaran |
| sales_channel | Kanal penjualan |
| customer_type | Member atau Non-Member |
| promo_event | Jenis promosi (`DOUBLE_DATE` untuk periode promo 9–13 November, `REGULAR_DAY` untuk hari normal) |
| total_sales | Total nilai transaksi (quantity × price) |

Kolom `total_sales` sudah dihitung oleh generator dataset dan diverifikasi ulang pada tahap transformation di script analisis.

---

## Keterangan

### Kategori Produk

#### Sepatu

- Running Shoes Pro
- Training Shoes Elite
- Basketball Shoes Max
- Futsal Shoes Speed
- Tennis Shoes Court

#### Pakaian

- Jersey Performance
- Training Shorts
- Sports Jacket
- Compression Pants
- Dry Fit T-Shirt

#### Aksesori

- Gym Bag
- Water Bottle
- Sports Cap
- Fitness Gloves
- Skipping Rope

### Metode Pembayaran

- E-Wallet
- Debit Card
- Credit Card
- Cash
- Bank Transfer

### Kanal Penjualan

- Offline Store
- Website
- Shopee
- Tokopedia

### Tipe Pelanggan

- Member
- Non-Member

---

## Skenario Promo 11.11

SportZone Indonesia mengadakan promo Double Date 11.11 yang berlangsung selama 5 hari:

9 November 2026 hingga 13 November 2026

Strategi promo meliputi:

- Diskon Sepatu 20%
- Diskon Pakaian 15%
- Diskon Aksesori 10%

Dampak yang disimulasikan dalam dataset:

- Jumlah transaksi meningkat selama periode promo
- Kategori Sepatu menjadi kategori paling dominan
- Jumlah barang per transaksi meningkat dibandingkan hari normal
- Terjadi lonjakan penjualan pada tanggal 11 November 2026

---

## Penerapan Konsep Big Data (5V)

### Volume

Data transaksi akan terus bertambah setiap hari dan berpotensi berkembang menjadi jutaan data transaksi.

### Velocity

Data transaksi masuk secara terus-menerus selama operasional toko berlangsung.

### Variety

Dataset terdiri dari berbagai tipe data:

- Integer
- String
- Date
- Numeric

### Veracity

Data dibersihkan dari:

- Null value
- Duplikasi data
- Kesalahan format data

### Value

Data digunakan untuk menghasilkan insight yang membantu pengambilan keputusan bisnis seperti pengelolaan stok, strategi promosi, dan identifikasi produk unggulan.

---

## Distributed Storage dan HDFS

Pada project ini, dataset transaksi SportZone Indonesia disimpan dalam file CSV pada local storage dan diproses menggunakan Apache Spark dalam mode local. Lingkungan Hadoop dan HDFS tidak tersedia, sehingga implementasi HDFS dilakukan secara konseptual sesuai kebutuhan project.

### Apa itu HDFS?

Hadoop Distributed File System (HDFS) adalah sistem penyimpanan terdistribusi yang dirancang untuk menyimpan data berukuran sangat besar pada banyak komputer (node) dalam sebuah cluster.

HDFS membagi file menjadi beberapa blok (blocks) dan mendistribusikannya ke beberapa DataNode. Selain itu, setiap blok direplikasi ke beberapa node untuk meningkatkan ketersediaan (availability) dan toleransi terhadap kegagalan (fault tolerance).

---

### Hadoop Ecosystem

Komponen yang digunakan:

- HDFS
- YARN
- MapReduce
- Spark

MapReduce digunakan untuk melakukan agregasi data secara terdistribusi.

---

### Peran HDFS dalam Studi Kasus SportZone Indonesia

Saat ini dataset hanya berisi 223 transaksi sehingga masih dapat diproses menggunakan penyimpanan lokal.

Namun pada implementasi nyata, SportZone Indonesia dapat menghasilkan jutaan transaksi setiap bulan yang berasal dari:

- Offline Store
- Website
- Shopee
- Tokopedia

Dalam kondisi tersebut, penyimpanan lokal menjadi kurang optimal sehingga data transaksi perlu disimpan dalam HDFS agar dapat diproses secara terdistribusi.

### Alur Konseptual HDFS

```text
Sales Transactions
        │
        ▼
      HDFS
        │
        ▼
 Apache Spark
        │
        ▼
 Data Cleaning & ETL
        │
        ▼
 Transformation
        │
        ▼
 Sales Analysis
        │
        ▼
   Output CSV

```

---

### Cara Kerja HDFS pada Project Ini

1. Data transaksi SportZone Indonesia dihasilkan dari aktivitas penjualan harian.
2. File transaksi diunggah ke HDFS.
3. HDFS membagi file menjadi beberapa block.
4. Block direplikasi ke beberapa DataNode.
5. Apache Spark membaca dataset langsung dari HDFS.
6. Apache Spark melakukan proses ETL dan analisis secara paralel.
7. Hasil analisis disimpan kembali ke storage untuk kebutuhan reporting dan pengambilan keputusan bisnis.

---

### Contoh Implementasi HDFS

Apabila lingkungan Hadoop tersedia, dataset dapat disimpan ke HDFS menggunakan perintah berikut:

`hdfs dfs -mkdir /sportzone
`

`hdfs dfs -put sales_transactions.csv /sales
`

`hdfs dfs -ls /sportzone
`

Contoh pembacaan data langsung dari HDFS menggunakan Spark:

`df = spark.read.csv(
    "hdfs:///sportzone/sales_transactions.csv",
    header=True,
    inferSchema=True
)`

---

## Cara Menjalankan Project

### Tools dan Teknologi

- Python 3.12
- Apache Spark (PySpark)
- Pandas
- OpenJDK 17
- PyCharm

---

### Step-by-step

1. Install dependency:

`pip install -r requirements.txt
`

2. Generate dataset (jalankan dari root project):

`python src/generate_dataset.py
`

Script menulis output ke `data/sales_transactions.csv`.

3. Jalankan analisis (jalankan dari root project):

`python src/sales_analysis.py
`

Script menghasilkan 9 file dan menyimpannya di folder `output/`:

1. category_sales
2. top_products
3. daily_sales
4. channel_sales
5. payment_sales
6. customer_sales
7. promo_analysis
8. promo_category_sales
9. promo_top_products

---

## Kesimpulan

Analisis digunakan untuk mendukung keputusan bisnis SportZone Indonesia.

Apache Spark mempermudah pemrosesan data dalam jumlah besar melalui pemrosesan terdistribusi dan paralel sehingga performa analisis tetap optimal.

Project ini menunjukkan implementasi proses ETL sederhana serta analisis penjualan menggunakan Spark DataFrame.


CSV
→ Spark Driver
→ Partition
→ Executor
→ Result