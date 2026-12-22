# Phase 1 — Problem Definition, Dataset Acquisition & HDFS Storage

## 1. Dataset Sources (City of Chicago Open Data Portal)

Download the three linked tables into `Phase 1/raw_data/`:

| Table | URL | Raw Rows | Columns | Approx. CSV Size |
|---|---|---:|---:|---:|
| **Traffic Crashes – Crashes** | https://data.cityofchicago.org/Transportation/Traffic-Crashes-Crashes/85ca-t3if | 1,120,586 | 49 | 672 MB |
| **Traffic Crashes – Vehicles** | https://data.cityofchicago.org/Transportation/Traffic-Crashes-Vehicles/68nd-jvt3 | 2,284,552 | 71 | 777 MB |
| **Traffic Crashes – People** | https://data.cityofchicago.org/Transportation/Traffic-Crashes-People/u6pd-qa9d | 2,083,388 | 29 | 679 MB |

> Raw CSV files are ignored by `.gitignore` due to GitHub's 100 MB per-file limit.

---

## 2. The Five Vs of Big Data

| V | Application to Chicago Traffic Crashes |
|---|---|
| **Volume** | Over 5.48 million total records across 3 linked tables (~2.13 GB raw CSVs). |
| **Velocity** | Continuously updated public safety portal; motivates streaming/incremental ingestion. |
| **Variety** | Numeric, categorical, free-text, timestamp, and geospatial (`LATITUDE`, `LONGITUDE`, `LOCATION`) fields across 3 relational tables. |
| **Veracity** | High missingness in sparse flags, zero/out-of-bounds coordinates, invalid speed limits, and unstandardized category strings requiring PySpark validation. |
| **Value** | Actionable insights for traffic enforcement, pedestrian/cyclist infrastructure, and injury-risk prediction. |

---

## 3. HDFS Storage Structure

```text
/user/bigdata/chicago_crashes/
├── raw/
│   ├── crashes/
│   ├── vehicles/
│   └── people/
├── cleaned/        # Parquet output from Phase 2 cleaning
├── features/       # Processed & MLlib-ready Parquet tables
├── mapreduce_out/  # Hadoop Streaming output (Phase 3)
└── results/        # EDA & benchmark outputs
```

Run `hdfs_setup.sh` after starting HDFS (`start-dfs.sh`) to initialize directories and upload raw files.
