# Member 8 — Pandas benchmark package

## What this package contains

- `pandas_benchmark.ipynb` — the English, step-by-step notebook. Run it on Windows to calculate Pandas counts and timings and compare its counts with Member 6 and Member 7's saved outputs.
- `samples/` — Member 7's original 25%, 50%, and 100% CSVs, plus the derived 10% sample and a manifest.
- `member6_reference/` — Member 6's submitted MapReduce outputs, counters, and source files. These are included for comparison; Member 8 does not need to run Hadoop.
- `member7_reference/` — Member 7's submitted PySpark count/timing outputs and notebook. These are included for comparison; Member 8 does not need to rerun PySpark.
- `results/` — platform-independent Pandas counts and count-comparison outputs. The notebook creates fresh runtime tables and charts when you run it.
- `REPORT.md` and `SOURCE.md` — the comparison scope and data provenance.

## Sample sizes and available comparisons

Member 7 supplied the 25%, 50%, and 100% CSVs. Member 6 supplied copies of those same files; the copies are byte-identical. The package derives the 10% sample from Member 7's 25% CSV because Member 7 did not supply a 10% file. The original three CSVs are unchanged.

The notebook compares Pandas per-cause counts with Member 6's saved Hadoop outputs at 25%, 50%, and 100%. It compares Pandas with Member 7's exported DataFrame and RDD count tables at 100%. Member 7's submitted package does not export per-cause count tables for its 25% and 50% runs, although its notebook checks that its DataFrame and RDD results agree with each other at those sizes. Neither Member 6 nor Member 7 has results for the added 10% sample.

## Run Pandas on Windows

The notebook uses paths relative to the extracted project folder. You do not need to edit file paths, install Hadoop, or install Java for the default Pandas run.

1. Extract `member8_pandas_deliverables.zip`.
2. Open VS Code and choose **File → Open Folder**. Select the extracted `Member8_Pandas_Benchmark` folder, not just the notebook file.
3. In VS Code, install Microsoft's **Python** and **Jupyter** extensions if they are not already installed.
4. Choose **Terminal → New Terminal**. In the terminal, install the required packages:

```powershell
py -m pip install -r requirements.txt
```

5. Open `pandas_benchmark.ipynb` from the Explorer panel. If VS Code asks for a kernel, choose the Python environment where you installed the requirements.
6. Select **Run All** at the top of the notebook. If prompted, trust the notebook.

If `py` is not recognized in the terminal, install Python for Windows and reopen VS Code. The notebook calculates Pandas runtimes on the computer where you run it. It reads Member 6 and Member 7's saved results to check counts. It does not launch their code or change their files.

The notebook calculates Pandas runtimes on the computer where you run it. It reads Member 6 and Member 7's saved results to check counts. It does not launch their code or change their files.

## Optional: run PySpark on the same Windows computer

This is not required to validate the Pandas results against the saved outputs. If you want new DataFrame and RDD timings on the same computer as Pandas, install Java 21 and the optional dependencies:

```powershell
py -m pip install -r requirements_spark.txt
```

Set `RUN_MATCHED_PYSPARK = True` in the optional Spark cell, then select **Run All**. This runs PySpark on the packaged samples on your computer and checks its counts against Pandas. It does not rerun Member 6's Hadoop work.

## How to read the timing comparison

Member 7's saved DataFrame/RDD times are historical values from its submitted benchmark. The exported timing files do not record complete computer or platform details. Member 6's reported Hadoop values are CPU-time counters, not wall-clock runtimes. Keep those as separate references rather than treating all three as a controlled same-computer speed test.

Member 6 recorded its CPU-time counters in milliseconds. The Member 8 comparison table and chart display the converted seconds (divide by 1,000); Member 6's archived files are left unchanged. Converting the unit does not turn CPU time into wall-clock time.

After **Run All**, the main outputs are `results/counts_comparison_summary.csv`, `results/per_cause_count_comparison.csv`, and `results/timing_reference_comparison.csv`. The notebook also creates charts under `results/charts/`.

## Files to submit

Submit this ZIP package and the notebook inside it. The notebook is the main code deliverable. The archived Member 6 and Member 7 folders support validation and provenance; they are not instructions to rerun those members' work.
