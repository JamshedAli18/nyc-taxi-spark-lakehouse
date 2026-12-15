# NYC Taxi Lakehouse with Apache Spark: Pipeline, Performance Experiments and Demand Forecasting

An end-to-end big-data project on **41.2 million NYC yellow taxi trips (2024)** using **Apache Spark 4.0.5 (PySpark)**:

1. A **medallion lakehouse** (raw → bronze → silver → gold) on Parquet, with exact row reconciliation between every layer.
2. **Performance experiments** on file formats, partitioning, small files, cores, shuffle partitions and AQE, explained with Spark query plans.
3. **Next-hour demand forecasting** per taxi zone with Spark MLlib, compared against simple baselines, with confidence intervals and error analysis.

Everything runs on the free Google Colab CPU runtime (1 physical core, 2 threads, 12.7 GB RAM). Every step saves its output to Google Drive, so work resumes after a disconnect instead of starting over.

![Pipeline](figures/01_pipeline_architecture.png)

---

## Key results

| Area | Result |
|---|---|
| Data quality | Raw 41,169,720 = silver 41,165,879 + 3,837 rejected + 4 exact duplicates (exact reconciliation) |
| File format | Parquet is **6.6× smaller** than CSV and **9–14× faster** to query |
| Small files | 1,000 tiny files instead of 2 compacted files: **3.3–6.4× slower** queries, 2.5× slower writes |
| Partition pruning | Works (plan shows `PartitionFilters`), but gives no speed-up at 1 GB on local disk: fixed overhead dominates |
| Shuffle tuning | AQE off with 200 shuffle partitions: **2.1× slower**. 2 vs 1 core: 1.58× (light job), only 1.07× (heavy dedup) |
| Forecasting | Gradient-Boosted Trees: **MAE 8.32** trips per zone-hour in December, **27.6% lower** than the best simple rule (95% CI 22.8–31.8%) |

---

## Data

- **Source:** [NYC Taxi & Limousine Commission trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), yellow taxi, January–December 2024 (12 monthly Parquet files, 660.9 MB) plus the taxi zone lookup (265 zones).
- **Schema check:** all 12 files of 2024 have the same 19 columns and types. The 2025 files add a 20th column (`cbd_congestion_fee`), so the pipeline is limited to 2024.
- The data is downloaded by the notebook and is **not stored in this repository**.

---

## 1. Lakehouse pipeline

| Layer | What happens | Output |
|---|---|---|
| **Raw** | Download 12 monthly files; inventory of rows and schema per file | 41,169,720 trips, 660.9 MB |
| **Bronze** | Add lineage columns (`source_file`, `source_month`, `ingest_ts`); partition by source month | 41,169,720 trips, 823 MB, 338 s |
| **Silver** | Remove exact duplicates; reject invalid rows; snake_case names; money as `decimal(10,2)`; derived columns (duration, date, hour, flags); partition by year/month | 41,165,879 trips, 1,092 MB, 19 min |
| **Gold** | `hourly_zone_demand` (zone × hour), `daily_borough` (day × borough), `monthly_kpis` | 1,061,779 / 2,915 / 12 rows, 12 MB, 148 s |

**Silver reject rules** (first match wins):

| Reason | Rows |
|---|---|
| Trip distance over 100 miles | 1,612 |
| Drop-off before pickup | 1,575 |
| Pickup date outside the file's month | 420 |
| Duration over 24 hours | 230 |

**Data profile findings:**
- 4,089,724 trips (9.93%) have no passenger count. These are exactly the Flex Fare trips (payment type 0).
- 4,556,470 trips (11.07%) have an unknown rate code (set to 99).
- 733,756 trips (1.78%) are fare adjustments (negative amounts), and 776,220 (1.89%) have zero distance. They are flagged, not deleted.
- The busiest zone-hour of the year is East Village on 3 Nov 2024 at 01:00 (1,115 trips). This is the daylight-saving change, when 01:00 happens twice. Timestamps are local time without a time zone, so both hours fall into one row.

![Monthly KPIs](figures/02_monthly_kpis.png)

---

## 2. Performance experiments

All timings are the median of 3 runs after one warm-up run.

### Experiment 1: CSV vs Parquet

January 2024 (2,964,475 trips), same data and schema.

| | Parquet | CSV | CSV / Parquet |
|---|---|---|---|
| Size | 77.7 MB | 514.2 MB | 6.6× |
| Count rows | 0.385 s | 3.549 s | 9.2× |
| Average fare by payment type | 0.914 s | 11.136 s | 12.2× |
| Count trips over 20 miles | 0.593 s | 8.411 s | 14.2× |

**Why:**
- Parquet stores the row count in each file footer.
- It reads only the columns a query needs (2 of 31).
- It skips row groups using min/max statistics.
- CSV has to read and parse every byte.

![CSV vs Parquet](figures/03_csv_vs_parquet.png)

### Experiment 2: File layout

**2a. Partition pruning.** A December-only query on all 41M trips, run on two copies of silver: one partitioned by year/month folders, one flat (months mixed). Both have 12 files.

- The physical plan confirms pruning. The partitioned table uses `PartitionFilters: month = 12` and reads 1 folder. The flat table uses `PushedFilters` and has to open all 12 files.
- Time is about the same: 1.43 s partitioned vs 1.30 s flat.
  - Around 1 s is fixed Spark overhead.
  - Parquet column pruning keeps the flat scan cheap at this size (1 GB on local disk).
- Pruning reduces data read by about 12×. That matters for larger data or slower storage.

**2b. Small files.** January written as 1,000 small files vs 2 compacted files:

| | 1,000 files | 2 files |
|---|---|---|
| Size | 101.5 MB | 81.7 MB |
| Write time | 87.9 s | 34.7 s |
| Read tasks | 32 (Spark packs small files together) | 2 |
| Count rows | 2.818 s | 0.440 s (6.4× faster) |
| Average by payment | 3.172 s | 0.973 s (3.3× faster) |

![File layout](figures/04_partitioning_small_files.png)

### Experiment 3: Cores, shuffle partitions and AQE

Two workloads on January: a light scan + aggregate, and a heavy full-row deduplication (the operation that made the silver build slow).

| Setting | Scan + aggregate | Dedup |
|---|---|---|
| 1 core, 200 partitions, AQE on | 1.198 s | 23.438 s |
| 2 cores, 200, AQE on (Spark default) | 0.758 s | 22.000 s |
| 2 cores, 200, AQE off | 1.566 s | 23.118 s |
| 2 cores, 4, AQE off (tuned) | 0.622 s | 19.885 s |

**What the numbers show:**
- **Cores:** Colab's "2 cores" are 1 physical core with 2 hyperthreads (checked with `lscpu`). The light job is 1.58× faster with 2 threads; the CPU-heavy dedup only 1.07×.
- **AQE:** Adaptive Query Execution merges the 200 tiny shuffle partitions at run time. Without it, the light job is 2.1× slower.
- **The dedup plan:** `HashAggregate → Exchange hashpartitioning (all columns) → HashAggregate`. Almost every row is unique, so the first aggregate removes nothing, and all rows cross the shuffle. The full plan is in `results/exp3_dedup_plan.txt`.

![Parallelism](figures/05_parallelism_shuffle.png)

---

## 3. Demand forecasting with Spark MLlib

**Task.** Predict the number of pickups in each taxi zone in the **next hour**.

**Data:**
- **Zones:** 107 zones averaging at least 1 trip per hour in January–October. These zones were chosen on training data only, and they cover 97.5% of trips.
- **Zero-filled grid:** zone × hour for all 8,784 hours of 2024. Hours with no trips get 0.
- **Clock-change hours:** the two daylight-saving hours (10 Mar 02:00, 3 Nov 01:00) are excluded from training and scoring.
- **Split by time:** train January–October (765,264 rows), validate November (77,040), test December (79,608).

**Features:**
- Trips 1 hour, 24 hours and 168 hours (1 week) earlier.
- Average of the last 24 hours.
- Hour, weekday, weekend flag, US federal holiday flag.
- The zone's average, and its average for that hour (weekday/weekend), from training months.

**Models:**
- **Baselines:** same hour last week, last hour, zone-hour average.
- **MLlib:** Linear Regression, and Gradient-Boosted Trees (depth 5 and 8, 50 trees).
- The GBT depth was chosen on November. December was used only once, for the final score.
- Predictions below 0 are set to 0.

### Results (MAE in trips per zone-hour; lower is better)

| Model | November MAE | December MAE (95% CI) | December RMSE | December WAPE |
|---|---|---|---|---|
| Same hour last week | 12.04 | 15.58 (13.20–18.18) | 38.18 | 34.2% |
| Last hour | 11.90 | 11.52 (10.61–12.38) | 25.45 | 25.3% |
| Zone-hour average | 11.79 | 14.36 | 33.53 | 31.5% |
| Linear Regression | 9.01 | 9.69 (9.04–10.40) | 21.39 | 21.2% |
| GBT, depth 5 | 8.27 | 9.07 | 20.57 | 19.9% |
| **GBT, depth 8** | **7.69** | **8.32 (7.88–8.79)** | **19.42** | **18.3%** |

- The confidence intervals come from a **bootstrap by day**: December's 31 days were resampled 2,000 times, so correlated hours within a day stay together.
- **GBT vs the best simple rule (last hour):** 27.6% lower MAE, 95% CI 22.8–31.8%.
- Training time on 1 physical core: Linear Regression 26.5 s, GBT depth 8 239.8 s.

![Model comparison](figures/06_model_comparison.png)

### Error analysis (December)

- **Time of day.** The biggest gain is at night. From 00:00 to 04:00 the MAE is 5.22 vs 11.42 for "last hour", because demand falls quickly after midnight and the model knows the hourly pattern. Between 12:00 and 16:00 the gain is small (9.37 vs 10.01).
- **Holidays.** On Christmas Day and Thanksgiving the GBT is only as good as "last hour" (6.28 vs 6.13 and 7.85 vs 7.81). "Same hour last week" fails badly on those days (MAE about 35). With only 10 holidays in the data, the holiday flag gets 0.3% of feature importance.
- **Boroughs.**
  - Manhattan has 89.5% of trips (MAE 12.38 vs 17.31 for "last hour").
  - Brooklyn and the Bronx show a high percentage error (WAPE) because their trip counts are very small.
- **Largest misses** are sudden spikes that no feature can see, probably caused by events and flights. Examples: Penn Station / Madison Square Garden on 1 Dec at 20:00 (637 trips, predicted 224), and LaGuardia Airport on 6 Dec at 00:00 (365, predicted 39).

![Error analysis](figures/07_error_analysis.png)

![Feature importance](figures/08_feature_importance.png)

---

## Resumable design

Colab sessions disconnect, so the notebook is built to continue instead of restarting:

- Spark writes each layer to fast local disk (`/content/lake`), then copies it to Google Drive with `rsync`.
- In a new session, Cell 1 restarts Spark and shows which steps are already done.
- Every later cell checks Drive first and **skips the work if its output exists**.
- Each ML model is saved as soon as it finishes training.
- Every step writes its key numbers to `results/*.json`. These files are in this repository, so each number in this README can be checked without re-running Spark.

---

## How to run

1. Open `deai_spark_lakehouse.ipynb` in Google Colab (CPU runtime is enough).
2. You need about 3 GB free on Google Drive. The notebook creates `MyDrive/DEAI_Lakehouse/`.
3. Run the cells in order (1 → 14). A full first run takes about 1 hour. The slowest step is the silver build, at about 19 minutes.
4. After a disconnect, run Cell 1, then continue from the next cell. Finished steps are skipped automatically.

Main settings used in Cell 1:

~~~python
spark = (SparkSession.builder.master("local[*]")
         .config("spark.driver.memory", "8g")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
~~~

---

## Repository structure

~~~
nyc-taxi-spark-lakehouse/
├── README.md
├── deai_spark_lakehouse.ipynb   # notebook: cells 1–14 with outputs
├── figures/                     # 8 result figures
└── results/                     # JSON/CSV results behind every number
~~~

---

## Limitations and future work

- **One machine only.** The experiments ran in Spark local mode on 1 physical core, so they show effects at the level of single files and queries, not cluster scaling. Repeating them on a multi-node cluster and on cloud object storage would test partition pruning where I/O dominates.
- **Holidays and events.** Adding more years of data, event calendars and flight-delay data could help with holidays and sudden spikes.
- **Time zones.** Timestamps are local time without a zone. Converting them to UTC would remove the daylight-saving anomaly without having to exclude hours.
- **Faster deduplication.** Deduplicating on a key subset, or before widening the schema, would reduce the shuffle cost.

---

## Tech stack

Apache Spark 4.0.5 (PySpark, Spark SQL, MLlib) · Parquet · Python 3.13 · pandas · NumPy · Google Colab · Google Drive

## Author

Jamshed Ali · [GitHub: JamshedAli18](https://github.com/JamshedAli18)
