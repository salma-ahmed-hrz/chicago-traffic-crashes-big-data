import os, sys
try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

# ---------- 1) إعدادات (غيّري المسارات لو مختلفة عندك) ----------
os.environ["JAVA_HOME"] = r"D:\downloads\OpenJDK17U\jdk-17.0.21.1+2"
os.environ["PATH"] = os.environ["JAVA_HOME"] + r"\bin;" + os.environ["PATH"]
os.makedirs("D:/spark_tmp", exist_ok=True)

DATA = "D:/Downloads/bigdata/bigdata"      # فولدر الملفات
OUT = "D:/cleaned_data"                    # فولدر النتيجة

import pandas as pd
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("cleaning")
         .config("spark.local.dir", "D:/spark_tmp")
         .config("spark.driver.memory", "3g")
         .config("spark.sql.shuffle.partitions", "32")
         .config("spark.sql.ansi.enabled", "false")
         .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def read(name):
    return (spark.read.option("header", True).option("multiLine", True)
            .option("escape", '"').csv(f"{DATA}/Traffic_Crashes_-_{name}_20261210*"))


def count_missing(df):
    """بيطبع الأعمدة اللي فيها missing وبيرجّع إجمالي الخلايا الفاضية"""
    exprs = [F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)).alias(c)
             for c in df.columns]
    row = df.select(exprs).collect()[0].asDict()
    total_rows = df.count()
    for c, v in sorted(row.items(), key=lambda x: -x[1]):
        if v > 0:
            print(f"   {c}: {v} ({v / total_rows * 100:.1f}%)")
    return sum(row.values())


def clean_text(df, cols):
    """توحيد النصوص: مسافات + حروف كبيرة + القيم الفاضية = UNKNOWN"""
    for c in cols:
        if c in df.columns:
            v = F.upper(F.trim(F.col(c)))
            df = df.withColumn(c, F.when(v.isNull() | v.isin("", "N/A", "NA", "NONE"), "UNKNOWN").otherwise(v))
    return df


print("=== SCRIPT VERSION 3 (local[2], low-memory) ===")
stats = []   # جدول Before / After

# =====================================================================
# CRASHES
# =====================================================================
print("\n########## CRASHES ##########")
c = read("Crashes")
rows_before = c.count()
cols_before = len(c.columns)
print("Rows:", rows_before, "| Columns:", cols_before)

print("\n--- Missing values (before) ---")
missing_before = count_missing(c)

dups_before = rows_before - c.dropDuplicates(["CRASH_RECORD_ID"]).count()
print("\n--- Duplicates (before):", dups_before)

# تحويل الأنواع
for col in ["POSTED_SPEED_LIMIT", "LANE_CNT", "NUM_UNITS", "INJURIES_TOTAL"]:
    c = c.withColumn(col, F.col(col).cast("int"))
for col in ["LATITUDE", "LONGITUDE"]:
    c = c.withColumn(col, F.col(col).cast("double"))
c = c.withColumn("CRASH_DATE", F.to_timestamp("CRASH_DATE", "MM/dd/yyyy hh:mm:ss a"))

# حذف الـ duplicates والصفوف من غير ID أو تاريخ
c = c.dropna(subset=["CRASH_RECORD_ID", "CRASH_DATE"]).dropDuplicates(["CRASH_RECORD_ID"])

# Invalid records
bad_coord = (F.col("LATITUDE").isNull() | F.col("LONGITUDE").isNull() |
             (F.col("LATITUDE") == 0) | (F.col("LONGITUDE") == 0) |
             ~F.col("LATITUDE").between(41.6, 42.1) | ~F.col("LONGITUDE").between(-87.95, -87.5))
bad_speed = ~F.col("POSTED_SPEED_LIMIT").between(5, 80)
bad_date = (F.col("CRASH_DATE") > F.current_timestamp()) | (F.col("INJURIES_TOTAL") < 0)

n_coord = c.filter(F.coalesce(bad_coord, F.lit(True))).count()
n_speed = c.filter(F.coalesce(bad_speed, F.lit(True))).count()
n_date = c.filter(F.coalesce(bad_date, F.lit(False))).count()
print(f"\n--- Invalid: coordinates={n_coord}, speed_limit={n_speed}, bad_date_or_injuries={n_date}")

c = c.filter(~F.coalesce(bad_date, F.lit(False)))                      # صفوف مستحيلة: تتحذف
c = c.withColumn("LATITUDE", F.when(bad_coord, None).otherwise(F.col("LATITUDE")))        # إحداثيات غلط: NULL
c = c.withColumn("LONGITUDE", F.when(bad_coord, None).otherwise(F.col("LONGITUDE")))
c = c.withColumn("POSTED_SPEED_LIMIT", F.when(bad_speed, None).otherwise(F.col("POSTED_SPEED_LIMIT")))

# Inconsistencies
c = clean_text(c, ["WEATHER_CONDITION", "LIGHTING_CONDITION", "ROADWAY_SURFACE_COND",
                   "TRAFFIC_CONTROL_DEVICE", "FIRST_CRASH_TYPE", "PRIM_CONTRIBUTORY_CAUSE",
                   "SEC_CONTRIBUTORY_CAUSE", "MOST_SEVERE_INJURY", "CRASH_TYPE", "DAMAGE"])
print("\n--- Top contributory causes after standardization ---")
c.groupBy("PRIM_CONTRIBUTORY_CAUSE").count().orderBy(F.desc("count")).show(5, truncate=False)

# Outliers (IQR) - للتوثيق
print("--- Outliers (IQR) ---")
for col in ["POSTED_SPEED_LIMIT", "NUM_UNITS", "INJURIES_TOTAL"]:
    q1, q3 = c.approxQuantile(col, [0.25, 0.75], 0.01)
    lo, hi = q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1)
    n = c.filter((F.col(col) < lo) | (F.col(col) > hi)).count()
    print(f"   {col}: bounds=({lo:.1f}, {hi:.1f}) outliers={n}")
# القرار: الإصابات وعدد العربيات حقيقية فبنسيبها. LANE_CNT الغلط بنحوله NULL
c = c.withColumn("LANE_CNT", F.when(F.col("LANE_CNT") > 12, None).otherwise(F.col("LANE_CNT")))

# Features جديدة
c = (c.withColumn("crash_year", F.year("CRASH_DATE"))
     .withColumn("crash_month", F.month("CRASH_DATE"))
     .withColumn("crash_hour", F.hour("CRASH_DATE"))
     .withColumn("has_injury", (F.col("INJURIES_TOTAL") > 0).cast("int")))

c.write.mode("overwrite").parquet(f"{OUT}/crashes")
c = spark.read.parquet(f"{OUT}/crashes")
print("\n--- Missing values (after) ---")
missing_after = count_missing(c)
stats.append(["Crashes", rows_before, c.count(), cols_before, len(c.columns),
              missing_before, missing_after, dups_before, 0, n_coord + n_speed + n_date])
crash_ids = c.select("CRASH_RECORD_ID")

# =====================================================================
# VEHICLES
# =====================================================================
print("\n########## VEHICLES ##########")
v = read("Vehicles")
rows_before = v.count()
cols_before = len(v.columns)
print("Rows:", rows_before, "| Columns:", cols_before)
print("\n--- Missing values (before) ---")
missing_before = count_missing(v)
dups_before = rows_before - v.select("CRASH_UNIT_ID").distinct().count()
print("\n--- Duplicates (before):", dups_before)

keep_v = ["CRASH_UNIT_ID", "CRASH_RECORD_ID", "UNIT_NO", "UNIT_TYPE", "VEHICLE_ID", "MAKE", "MODEL",
          "VEHICLE_YEAR", "VEHICLE_TYPE", "VEHICLE_USE", "TRAVEL_DIRECTION", "MANEUVER", "OCCUPANT_CNT",
          "FIRST_CONTACT_POINT"]
v = v.select([x for x in keep_v if x in v.columns])   # باقي الأعمدة مش مفيدة للتحليل
v = v.dropna(subset=["CRASH_RECORD_ID"])
if dups_before > 0:
    v = v.dropDuplicates(["CRASH_UNIT_ID"])
v = v.withColumn("VEHICLE_YEAR", F.col("VEHICLE_YEAR").cast("int"))
v = v.withColumn("OCCUPANT_CNT", F.col("OCCUPANT_CNT").cast("int"))

bad_year = (F.col("VEHICLE_YEAR") < 1900) | (F.col("VEHICLE_YEAR") > 2027)
bad_occ = (F.col("OCCUPANT_CNT") < 0) | (F.col("OCCUPANT_CNT") > 100)
n_invalid = v.filter(F.coalesce(bad_year | bad_occ, F.lit(False))).count()
print("--- Invalid (year / occupants):", n_invalid)
v = v.withColumn("VEHICLE_YEAR", F.when(bad_year, None).otherwise(F.col("VEHICLE_YEAR")))
v = v.withColumn("OCCUPANT_CNT", F.when(bad_occ, None).otherwise(F.col("OCCUPANT_CNT")))

v = clean_text(v, ["VEHICLE_TYPE", "VEHICLE_USE", "MAKE", "MODEL", "MANEUVER", "UNIT_TYPE"])
v = v.join(F.broadcast(crash_ids), "CRASH_RECORD_ID", "left_semi")      # نشيل أي عربية من غير حادثة

v.write.mode("overwrite").parquet(f"{OUT}/vehicles")
v = spark.read.parquet(f"{OUT}/vehicles")
print("\n--- Missing values (after) ---")
missing_after = count_missing(v)
stats.append(["Vehicles", rows_before, v.count(), cols_before, len(v.columns),
              missing_before, missing_after, dups_before, 0, n_invalid])

# =====================================================================
# PEOPLE
# =====================================================================
print("\n########## PEOPLE ##########")
p = read("People")
rows_before = p.count()
cols_before = len(p.columns)
print("Rows:", rows_before, "| Columns:", cols_before)
print("\n--- Missing values (before) ---")
missing_before = count_missing(p)
dups_before = rows_before - p.select("PERSON_ID").distinct().count()
print("\n--- Duplicates (before):", dups_before)

keep_p = ["PERSON_ID", "PERSON_TYPE", "CRASH_RECORD_ID", "VEHICLE_ID", "CRASH_DATE", "SEAT_NO", "SEX", "AGE",
          "SAFETY_EQUIPMENT", "AIRBAG_DEPLOYED", "EJECTION", "INJURY_CLASSIFICATION", "DRIVER_ACTION",
          "DRIVER_VISION", "PHYSICAL_CONDITION", "BAC_RESULT", "CITY", "STATE"]
p = p.select([x for x in keep_p if x in p.columns])
p = p.dropna(subset=["CRASH_RECORD_ID", "PERSON_ID"])
if dups_before > 0:
    p = p.dropDuplicates(["PERSON_ID"])
p = p.withColumn("AGE", F.col("AGE").cast("int"))

bad_age = (F.col("AGE") < 0) | (F.col("AGE") > 110)
n_invalid = p.filter(F.coalesce(bad_age, F.lit(False))).count()
print("--- Invalid ages:", n_invalid)
p = p.withColumn("AGE", F.when(bad_age, None).otherwise(F.col("AGE")))

p = clean_text(p, ["PERSON_TYPE", "INJURY_CLASSIFICATION", "SAFETY_EQUIPMENT", "AIRBAG_DEPLOYED", "EJECTION"])
p = p.withColumn("SEX", F.when(F.upper(F.trim("SEX")).isin("M", "F", "X"), F.upper(F.trim("SEX"))).otherwise("UNKNOWN"))
p = p.withColumn("age_group", F.when(F.col("AGE").isNull(), "UNKNOWN")
                 .when(F.col("AGE") < 18, "<18").when(F.col("AGE") < 25, "18-24")
                 .when(F.col("AGE") < 35, "25-34").when(F.col("AGE") < 50, "35-49")
                 .when(F.col("AGE") < 65, "50-64").otherwise("65+"))
p = p.join(F.broadcast(crash_ids), "CRASH_RECORD_ID", "left_semi")

p.write.mode("overwrite").parquet(f"{OUT}/people")
p = spark.read.parquet(f"{OUT}/people")
print("\n--- Missing values (after) ---")
missing_after = count_missing(p)
stats.append(["People", rows_before, p.count(), cols_before, len(p.columns),
              missing_before, missing_after, dups_before, 0, n_invalid])

# =====================================================================
# جدول Before / After
# =====================================================================
table = pd.DataFrame(stats, columns=["Table", "Rows before", "Rows after", "Cols before", "Cols after",
                                      "Missing before", "Missing after", "Duplicates before",
                                      "Duplicates after", "Invalid handled"])
print("\n########## BEFORE / AFTER ##########")
print(table.T.to_string())
table.to_csv("before_after_summary.csv", index=False)

spark.stop()
print("\nDone. Output saved in:", OUT)
