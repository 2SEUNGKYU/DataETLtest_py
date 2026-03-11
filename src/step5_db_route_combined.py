from pyspark.sql import functions as F

from dbx_spark import get_spark
from config import (
    TGT_CATALOG,
    TGT_SCHEMA,
    TEST_SHIP,
)

# ============================================================
# 8단계 - env_yearly_mapping_cleaned_2 → db_route_combined
#   - power 후보: ME_SHAFT_POWER, M_E_SHAFT_POWER 모두 대응
# ============================================================

T_ENV_CLEAN2 = f"{TGT_CATALOG}.{TGT_SCHEMA}.env_yearly_mapping_cleaned_2"
T_DB_ROUTE   = f"{TGT_CATALOG}.{TGT_SCHEMA}.db_route_combined"

def main():
    spark = get_spark("step8-db-route-combined")

    print("INPUT:", T_ENV_CLEAN2)
    print("OUTPUT:", T_DB_ROUTE)
    print("TEST_SHIP:", TEST_SHIP)

    # ----------------------------
    # 1) 로드 + TEST_SHIP만
    # ----------------------------
    sdf = spark.table(T_ENV_CLEAN2)

    if "ShipName" in sdf.columns:
        sdf = sdf.filter(F.col("ShipName") == F.lit(TEST_SHIP))
    else:
        sdf = sdf.withColumn("ShipName", F.lit(TEST_SHIP))

    cols = sdf.columns
    print("input cols:", cols)

    # ----------------------------
    # 2) 필수 컬럼 확인
    # ----------------------------
    required_base = ["UTC", "Latitude_deg", "Longitude_deg"]
    missing = [c for c in required_base if c not in cols]
    if missing:
        raise ValueError(f"필수 컬럼 없음: {missing}")

    # 표준 rename
    sdf = (
        sdf
        .withColumnRenamed("UTC", "datetime_utc")
        .withColumnRenamed("Latitude_deg", "lat_deg")
        .withColumnRenamed("Longitude_deg", "lon_deg")
    )

    # ----------------------------
    # 3) Power 컬럼
    # ----------------------------
    power_candidates = [
        "power_shaft_kw",
        "ME_SHAFT_POWER",
        "M_E_SHAFT_POWER",
        "M/E_SHAFT_POWER",
        "M_E_SHAFT_POWER_KW",
    ]

    power_src = None
    for c in power_candidates:
        if c in sdf.columns:
            power_src = c
            break

    if power_src is None:
        hint = [c for c in sdf.columns if "POWER" in c.upper()]
        raise ValueError(f"power_shaft_kw 후보 없음. POWER 관련 컬럼: {hint}")

    if power_src != "power_shaft_kw":
        sdf = sdf.withColumnRenamed(power_src, "power_shaft_kw")

    # ----------------------------
    # 4) Speed (기본 STW, 없으면 SOG)
    # ----------------------------
    if "SPEED_STW" in sdf.columns:
        sdf = sdf.withColumnRenamed("SPEED_STW", "stw_kn")
    elif "SPEED_SOG" in sdf.columns:
        sdf = sdf.withColumnRenamed("SPEED_SOG", "stw_kn")
    else:
        raise ValueError("속도 컬럼(SPEED_STW 또는 SPEED_SOG) 없음")

    # ----------------------------
    # 5) 타입 캐스팅 + dropna
    # ----------------------------
    sdf = (
        sdf
        .withColumn("datetime_utc", F.to_timestamp("datetime_utc"))
        .withColumn("lat_deg", F.col("lat_deg").cast("double"))
        .withColumn("lon_deg", F.col("lon_deg").cast("double"))
        .withColumn("stw_kn", F.col("stw_kn").cast("double"))
        .withColumn("power_shaft_kw", F.col("power_shaft_kw").cast("double"))
    )

    sdf = sdf.dropna(subset=["datetime_utc", "lat_deg", "lon_deg", "stw_kn"])

    # ----------------------------
    # 6) 파생 컬럼
    # ----------------------------
    sdf = sdf.withColumn("speed_through_water_ms", F.col("stw_kn") * F.lit(0.514444))

    # draught 평균 (Noon 기준)
    if "FORE_DRAFT_NOON" in sdf.columns and "AFT_DRAFT_NOON" in sdf.columns:
        sdf = sdf.withColumn("draught_m", (F.col("FORE_DRAFT_NOON") + F.col("AFT_DRAFT_NOON")) / 2)
    else:
        sdf = sdf.withColumn("draught_m", F.lit(None).cast("double"))

    # 기본값
    sdf = sdf.withColumn("data_condition", F.lit("Valid"))
    sdf = sdf.withColumn("port_staying", F.lit(""))

    # ----------------------------
    # 7) 저장
    # ----------------------------
    spark.sql(f"DROP TABLE IF EXISTS {T_DB_ROUTE}")

    sdf_out = sdf.withColumn("yyyymm", F.date_format(F.col("datetime_utc"), "yyyyMM"))

    (
        sdf_out.write
        .mode("overwrite")
        .format("delta")
        .partitionBy("ShipName", "yyyymm")
        .saveAsTable(T_DB_ROUTE)
    )

    print("✅ 8단계 완료:", T_DB_ROUTE)
    print("rows:", spark.table(T_DB_ROUTE).count())

if __name__ == "__main__":
    main()
