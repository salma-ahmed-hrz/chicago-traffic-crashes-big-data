# Chicago Traffic Crashes — Big Data Analytics Final Project

An end-to-end Big Data Analytics pipeline analyzing **City of Chicago Traffic Crashes** data using **HDFS**, **Hadoop MapReduce (Python Streaming)**, **Apache Spark (PySpark DataFrames, Spark SQL, RDDs, and MLlib)**, and **Pandas**.

---

## 1. Problem Definition & Analytical Questions

Road traffic crashes are a major cause of injury and economic cost in large cities. This project builds a reproducible distributed analytics pipeline to uncover temporal, environmental, and behavioral risk patterns and predict whether a crash results in injury (`has_injury`).

### Analytical Questions
1. **Temporal Patterns:** When do crashes happen most frequently (hour, day of week, month, year), and when is the injury rate highest?
2. **Environmental Conditions:** How do weather, lighting, and road surface conditions affect injury likelihood?
3. **Crash Causes:** What are the most frequent primary contributory causes, and which causes lead to the highest injury rates?
4. **Speed & Crash Type:** How do posted speed limits and first crash type relate to crash severity?
5. **Demographics, Safety Equipment & Vehicles:** How do injury rates differ across age groups, safety equipment usage, and vehicle types?

---

## 2. Dataset

**Source:** City of Chicago Open Data Portal (`data.cityofchicago.org`) — provided by the Chicago Police Department and Department of Transportation.  
**Join Key:** `CRASH_RECORD_ID` (one-to-many from Crashes to Vehicles and People).

| Table | Source URL | Raw Rows | Cleaned Rows | Columns (Raw → Cleaned) |
|---|---|---:|---:|---:|
| **Crashes** | [Traffic Crashes - Crashes](https://data.cityofchicago.org/Transportation/Traffic-Crashes-Crashes/85ca-t3if) | 1,120,586 | 1,120,574 | 49 → 51 (53 after FE) |
| **Vehicles** | [Traffic Crashes - Vehicles](https://data.cityofchicago.org/Transportation/Traffic-Crashes-Vehicles/68nd-jvt3) | 2,284,552 | 2,284,526 | 71 → 14 |
| **People** | [Traffic Crashes - People](https://data.cityofchicago.org/Transportation/Traffic-Crashes-People/u6pd-qa9d) | 2,083,388 | 2,083,368 | 29 → 19 |

> **Note on Large Data Files:** Raw CSVs (`Phase 1/raw_data/*.csv`, ~2.1 GB total) and large Parquet outputs (`Phase 2/cleaned_data/`, `Phase 2/processed_data/`) are excluded via `.gitignore` because individual files exceed GitHub's 100 MB limit. Download the three CSVs from the links above into `Phase 1/raw_data/` and run Phase 2 scripts to regenerate the Parquet tables.

---

## 3. Repository Structure

```text
├── README.md
├── requirements.txt
├── .gitignore
├── Report_pink.pdf                         # Final project report (14 pages)
│
├── Phase 1/                                # Problem definition, dataset acquisition & HDFS
│   ├── README.md
│   ├── hdfs_setup.sh                       # HDFS directory setup & upload commands
│   └── raw_data/                           # Place downloaded Chicago CSVs here (gitignored)
│
├── Phase 2/                                # Cleaning, Feature Engineering, EDA & Visualization
│   ├── cleaning/
│   │   ├── cleaning.py                     # PySpark data profiling & cleaning script
│   │   ├── before_after_summary.csv        # Before/after cleaning statistics
│   │   └── run_log.txt                     # Terminal execution log
│   ├── feature_engineering.ipynb           # PySpark feature engineering & ML base table
│   ├── eda_spark_sql.ipynb                 # Exploratory analysis with DataFrames & Spark SQL
│   ├── final_visualization.ipynb           # Matplotlib charts & insights
│   ├── eda_results/                        # 15 aggregated CSV tables from EDA
│   └── figures/                            # 16 exported PNG visualizations (fig01–fig16)
│
├── Phase 3/                                # Distributed Processing & Performance Evaluation
│   ├── Map_Reduce/                         # Hadoop Streaming Python Mapper/Reducer/Combiner
│   │   ├── mapper.py
│   │   ├── reducer.py
│   │   ├── job_counters_summary.txt
│   │   ├── README.txt
│   │   ├── results/                        # Output counts for 25%, 50%, 100% samples
│   │   └── samples/                        # Shared CSV samples (25%, 50%, 100%)
│   ├── PySpark_Benchmark/                  # PySpark DataFrame vs RDD benchmark
│   │   ├── pyspark_benchmark.ipynb
│   │   └── benchmark_results/
│   └── Pandas_Benchmark/                   # Pandas benchmark & cross-engine comparison
│       ├── pandas_benchmark.ipynb
│       ├── README.md
│       ├── REPORT.md
│       ├── SOURCE.md
│       ├── requirements.txt
│       ├── requirements_spark.txt
│       ├── member6_reference/
│       ├── member7_reference/
│       ├── samples/                        # 10%, 25%, 50%, 100% samples + manifest
│       └── results/                        # Comparison CSVs & charts
│
└── Phase 4/                                # Advanced Analytics — Apache Spark MLlib
    ├── member9_mllib.ipynb                 # Injury prediction (Logistic Regression vs Random Forest)
    └── reports/member9_mllib/              # Saved Spark ML models, metrics CSVs & plots
```

---

## 4. Setup & Execution

### Prerequisites
- **Python:** 3.11 – 3.13
- **Java:** JDK 17 (or JDK 21 for Spark 4.3.0)
- **Hadoop:** 3.4.3 (for HDFS and Hadoop Streaming in Phase 1 & Phase 3)

### Install Python Dependencies
```bash
pip install -r requirements.txt
```

### Pipeline Execution Order
1. **Phase 1 (HDFS Ingestion):** Download the 3 raw CSVs into `Phase 1/raw_data/` and run `Phase 1/hdfs_setup.sh` on your Hadoop cluster.
2. **Phase 2 (Cleaning → Feature Engineering → EDA → Visualization):**
   - Update `DATA` / `OUT` paths if needed in `Phase 2/cleaning/cleaning.py` and run `python Phase 2/cleaning/cleaning.py` (produces `cleaned_data/`).
   - Run `Phase 2/feature_engineering.ipynb` (produces `processed_data/` and `processed_data/crashes_ml_base`).
   - Run `Phase 2/eda_spark_sql.ipynb` (writes `eda_results/*.csv`).
   - Run `Phase 2/final_visualization.ipynb` (writes `figures/fig01–fig16.png`).
3. **Phase 3 (Performance Benchmark — Cause Counts on `PRIM_CONTRIBUTORY_CAUSE`):**
   - **Hadoop MapReduce:** Follow `Phase 3/Map_Reduce/README.txt` to run `mapper.py` + `reducer.py` (as Combiner and Reducer) via Hadoop Streaming.
   - **PySpark:** Run `Phase 3/PySpark_Benchmark/pyspark_benchmark.ipynb`.
   - **Pandas & Full Comparison:** Open `Phase 3/Pandas_Benchmark/` and run `pandas_benchmark.ipynb` (see `Phase 3/Pandas_Benchmark/README.md`).
4. **Phase 4 (MLlib Classification):**
   - Run `Phase 4/member9_mllib.ipynb` on the cleaned Crashes Parquet table to train, evaluate, and save the Logistic Regression and Random Forest pipelines.

---

## 5. Key Results Summary

### Phase 3 Benchmark (100% Dataset: 1,120,574 Crashes, 40 Unique Causes)
All engines produced identical per-cause crash counts (`UNABLE TO DETERMINE`: 443,476 crashes).

| Engine | Scope | 100% Time (s) | Notes |
|---|---|---:|---|
| **Pandas** | In-memory / End-to-end | 0.0582 / 0.4765 | Windows 10, single-machine RAM |
| **PySpark DataFrame** | Cached / End-to-end (saved ref) | 0.5648 / 0.8448 | Spark `local[2]` |
| **PySpark RDD** | Cached / End-to-end (saved ref) | 12.5392 / 14.2471 | Spark `local[2]` |
| **Hadoop MapReduce** | CPU-time counter | 8.1700 | Hadoop 3.4.3 Streaming (2 maps, 1 reduce) |

### Phase 4 MLlib Classification (Target: `has_injury`, 894,513 Train / 223,655 Test)
| Model | ROC-AUC | PR-AUC | Accuracy | Precision | Recall | F1-Score | Train Time |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Logistic Regression** | **0.8059** | **0.5072** | **72.38%** | **30.84%** | 71.32% | **0.4306** | **14.46 s** |
| **Random Forest** | 0.7954 | 0.4963 | 68.08% | 27.84% | **74.17%** | 0.4049 | 36.70 s |
