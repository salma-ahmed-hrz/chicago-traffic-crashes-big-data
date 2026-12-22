# Member 8 — Pandas and performance evaluation

## Task and data

The benchmark counts crashes by `primary_contributory_cause`. Member 8's notebook uses the shared CSVs supplied by Member 7. The 25%, 50%, and 100% files contain 280,688, 560,725, and 1,120,574 rows. Member 6's corresponding files are byte-identical to Member 7's.

The shared archive did not include a 10% CSV. This package derives a 112,057-row subset from Member 7's 25% sample using a fixed SHA-256 ranking. The three original sample files remain unchanged.

Pandas trims cause strings and maps null or blank values to `UNKNOWN / NOT SPECIFIED`. It applies no other row filters. All four samples contain 40 distinct causes after normalization.

## Count comparison with Member 6 and Member 7

Pandas per-cause counts match Member 6's saved Hadoop output for the shared 25%, 50%, and 100% samples. The 100% Pandas counts also match Member 7's saved DataFrame and RDD per-cause result files. Those files each contain 40 causes and sum to 1,120,574 records.

Member 7's exported package does not include per-cause tables for its 25% and 50% runs. Its notebook checks that DataFrame and RDD counts agree with each other for those two sample sizes, but its exported run does not let Member 8 compare every cause against those results. Member 6 and Member 7 did not supply any 10% result. The notebook marks these missing references rather than inventing outputs.

## Runtime comparison references

The notebook measures Pandas on the computer where it is run. Run it on the team's Windows computer to obtain Windows Pandas timings.

Member 7's saved cached aggregation medians are included as historical references. Member 6's original files record CPU-time counters in milliseconds. The Member 8 report and comparison table convert those numbers to seconds by dividing by 1,000; Member 6's archived files remain unchanged.

| Sample | Rows | Member 7 DataFrame median (s) | Member 7 RDD median (s) | Member 6 Hadoop CPU-time counter (s) |
|---:|---:|---:|---:|---:|
| 10% | 112,057 | Not measured | Not measured | Not measured |
| 25% | 280,688 | 0.4413 | 12.7414 | 5.660 |
| 50% | 560,725 | 0.4389 | 12.4953 | 6.330 |
| 100% | 1,120,574 | 0.5648 | 12.5392 | 8.170 |

Member 7's medians use cached Spark data. Its exported timing files do not record complete computer or platform details. Member 6's values remain Hadoop CPU-time counters, not wall-clock times. Using seconds for all columns standardizes the unit only; it does not make these different timing scopes directly comparable. The notebook records fresh Pandas timings from the computer running it.

## Reproducibility and Windows run

Run `pandas_benchmark.ipynb` from the extracted project folder in VS Code. Install `requirements.txt`, select the matching Python kernel, and choose **Run All**. The default run requires Pandas and Matplotlib only. It reads the saved Member 6 and Member 7 outputs to validate counts and does not rerun either member's code.

An optional PySpark section can measure DataFrame and RDD aggregation on the same Windows computer. That requires Java 21 and `requirements_spark.txt`, and setting `RUN_MATCHED_PYSPARK = True`. This optional section is not needed to validate Pandas against the saved outputs.

The notebook writes `results/counts_comparison_summary.csv`, `results/per_cause_count_comparison.csv`, and `results/timing_reference_comparison.csv`, plus charts under `results/charts/`.