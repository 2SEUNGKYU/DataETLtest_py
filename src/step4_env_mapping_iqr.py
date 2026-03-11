from pyspark.sql import functions as F

from dbx_spark import get_spark
from config import (
    TGT_CATALOG,
    TGT_SCHEMA,
    TEST_SHIP,
)

# ============================================================
# 7단계: env_yearly_mapping_cleaned2 → cleaned_2 (IQR 정제)
# ============================================================

SRC_TBL = f"{TGT_CATALOG}.{TGT_SCHEMA}.env_yearly_mapping_cleaned2"
OUT_TBL = f"{TGT_CATALOG}.{TGT_SCHEMA}.env_yearly_mapping_cleaned_2"

IQR_K = 1.5
ROW_THRESH = 0.5


def main():
    spark = get_spark("step7-env-mapping-iqr")

    print("SRC_TBL:", SRC_TBL)
    print("OUT_TBL:", OUT_TBL)
    print("TEST_SHIP:", TEST_SHIP)

    df = spark.table(SRC_TBL)

    if "ShipName" in df.columns:
        df = df.filter(F.col("ShipName") == F.lit(TEST_SHIP))

    # UTC 보정
    if "UTC" in df.columns:
        df = df.withColumn("UTC", F.to_timestamp("UTC"))

    # =========================
    # 1) 기본 캐스팅
    # =========================
    cast_cols = [
        "ME_RPM", "ME_FO_FLOW", "ME_LOAD", "ME_SHAFT_TORQUE", "ME_SHAFT_POWER",
        "DEADWEIGHT", "DISPLACEMENT",
        "u10", "v10", "sst", "swh", "mwp", "mwd",
        "FORE_DRAFT_NOON", "AFT_DRAFT_NOON", "TRIM_NOON",
        "Latitude_deg", "Longitude_deg"
    ]

    for c in cast_cols:
        if c in df.columns:
            df = df.withColumn(c, F.col(c).cast("double"))

    # =========================
    # 2) 0 / 음수 처리
    # =========================
    if "ME_RPM" in df.columns:
        df = df.withColumn(
            "ME_RPM",
            F.when(F.col("ME_RPM") <= 0, None).otherwise(F.col("ME_RPM"))
        )

    zero_to_null_cols = [
        "FORE_DRAFT_NOON","AFT_DRAFT_NOON",
        "ME_FO_FLOW","ME_LOAD","ME_SHAFT_TORQUE","ME_SHAFT_POWER"
    ]

    for c in zero_to_null_cols:
        if c in df.columns:
            df = df.withColumn(
                c,
                F.when(F.col(c) == 0, None).otherwise(F.col(c))
            )

    # =========================
    # 3) ME_FO_FLOW 상한
    # =========================
    if "ME_FO_FLOW" in df.columns:
        df = df.withColumn(
            "ME_FO_FLOW",
            F.when(F.col("ME_FO_FLOW") > 8000, 8000.0)
             .otherwise(F.col("ME_FO_FLOW"))
        )

    # =========================
    # 4) sst Kelvin → Celsius
    # =========================
    if "sst" in df.columns:
        med = df.select(F.percentile_approx("sst", 0.5).alias("m")).collect()[0]["m"]
        if med is not None and med > 100:
            df = df.withColumn("sst", F.col("sst") - 273.15)

    # =========================
    # 5) u10/v10 → WindSpeed/Direction
    # =========================
    if "u10" in df.columns and "v10" in df.columns:
        df = df.withColumn(
            "WindSpeed",
            F.sqrt(F.col("u10")**2 + F.col("v10")**2)
        )
        df = df.withColumn(
            "WindDirection",
            F.pmod(
                F.atan2(-F.col("u10"), -F.col("v10")) * 180.0/3.141592653589793,
                360.0
            )
        )
        df = df.drop("u10", "v10")

    # env 컬럼 rename
    rename_map = {
        "sst": "SeaSurfaceTemperature_C",
        "swh": "WaveHeight_m",
        "mwp": "WavePeriod_s",
        "mwd": "WaveDirection_deg"
    }
    for a, b in rename_map.items():
        if a in df.columns:
            df = df.withColumnRenamed(a, b)

    # =========================
    # 6) IQR 이상치 제거 (위경도 제외)
    # =========================
    exclude_cols = {"Latitude_deg", "Longitude_deg"}
    numeric_cols = [
        c for c, t in df.dtypes
        if t in ("int","bigint","double","float","decimal")
        and c not in exclude_cols
    ]

    for c in numeric_cols:
        q = df.approxQuantile(c, [0.25, 0.75], 0.01)
        if not q or len(q) < 2:
            continue
        q1, q3 = q
        if q1 is None or q3 is None:
            continue
        iqr = q3 - q1
        if iqr == 0:
            continue
        lower = q1 - IQR_K * iqr
        upper = q3 + IQR_K * iqr

        df = df.withColumn(
            c,
            F.when((F.col(c) < lower) | (F.col(c) > upper), None)
             .otherwise(F.col(c))
        )

    # =========================
    # 7) row quality 필터
    # =========================
    min_non_null = int(len(numeric_cols) * ROW_THRESH)
    if min_non_null > 0:
        nonnull_cnt = sum(
            F.when(F.col(c).isNotNull(), 1).otherwise(0)
            for c in numeric_cols
        )
        df = (
            df.withColumn("_nonnull_cnt", nonnull_cnt)
              .filter(F.col("_nonnull_cnt") >= min_non_null)
              .drop("_nonnull_cnt")
        )

    # =========================
    # 8) 저장
    # =========================
    spark.sql(f"DROP TABLE IF EXISTS {OUT_TBL}")

    partition_cols = []
    if "ShipName" in df.columns:
        partition_cols.append("ShipName")
    if "valid_date" in df.columns:
        partition_cols.append("valid_date")

    writer = df.write.mode("overwrite").format("delta")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    writer.saveAsTable(OUT_TBL)

    print("✅ saved cleaned table:", OUT_TBL,
          "rows=", spark.table(OUT_TBL).count())


if __name__ == "__main__":
    main()
