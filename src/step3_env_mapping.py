from pyspark.sql import functions as F, Window as W
from pyspark import StorageLevel
import time

from dbx_spark import get_spark
from config import TGT_CATALOG, TGT_SCHEMA, TEST_SHIP

ROUTE_TBL = f"{TGT_CATALOG}.{TGT_SCHEMA}.noon_mapping"
ENV_OPER  = "silver.comm_sea.cds_oper"
ENV_WAVE  = "silver.comm_sea.cds_wave"
OUT_TBL   = f"{TGT_CATALOG}.{TGT_SCHEMA}.env_mapping"

TIME_TOL_SEC = 1800
BUCKET_SEC   = TIME_TOL_SEC
PAD_OPER     = 0.18
PAD_WAVE     = 0.32

RUN_DIAG = False


def lon_circ_diff(a, b):
    d = F.abs(a - b)
    return F.least(d, F.lit(360.0) - d)


def require_table(spark, name: str):
    if not spark.catalog.tableExists(name):
        raise ValueError(f"필수 테이블이 없습니다: {name}")


def lon_minus180_180(col):
    return (F.pmod(col + F.lit(180.0), F.lit(360.0)) - F.lit(180.0))


def add_time_bucket(df, ts_col: str, bucket_col: str = "tb"):
    return df.withColumn(bucket_col, (F.col(ts_col).cast("long") / F.lit(BUCKET_SEC)).cast("long"))


def explode_neighbor_buckets(df, bucket_col: str = "tb", out_col: str = "_tb_exp"):
    return df.withColumn(out_col, F.explode(F.array(F.col(bucket_col) - 1, F.col(bucket_col), F.col(bucket_col) + 1)))


def nearest_env_bucket(route_df, env_df, value_cols, lat_col, lon_col, prefix, PAD_DEG):
    """
    OOM 완화 포인트:
      - cand에서 필요한 컬럼만 즉시 select해서 폭을 줄임
      - Window 전에 불필요한 컬럼/큰 row 폭 제거
    """

    r = (
        add_time_bucket(route_df, "UTC", "tb")
        .transform(lambda d: explode_neighbor_buckets(d, "tb", "_tb_exp"))
        # route 쪽도 필요한 컬럼만 남겨서 join row 폭 줄이기
        .select(
            "_rid", "valid_date", "UTC",
            F.col(lat_col).alias("_r_lat"),
            F.col(lon_col).alias("_r_lon"),
            "_tb_exp"
        )
    )

    e = (
        add_time_bucket(env_df, "valid_time", "tb")
        # env 쪽도 필요한 컬럼만 남김
        .select(
            "valid_date", "valid_time", "tb",
            "env_lat", "env_lon",
            *value_cols
        )
    )

    cand = (
        r.alias("r")
        .join(
            e.alias("e"),
            on=[
                F.col("r.valid_date") == F.col("e.valid_date"),
                F.col("r._tb_exp") == F.col("e.tb"),
            ],
            how="inner",
        )
        .withColumn("t_diff", F.abs(F.col("e.valid_time").cast("long") - F.col("r.UTC").cast("long")))
        .filter(F.col("t_diff") <= F.lit(TIME_TOL_SEC))
        .withColumn("lat_diff", F.abs(F.col("e.env_lat") - F.col("r._r_lat")))
        .withColumn("lon_diff", lon_circ_diff(F.col("e.env_lon"), F.col("r._r_lon")))
        .filter((F.col("lat_diff") <= F.lit(PAD_DEG)) & (F.col("lon_diff") <= F.lit(PAD_DEG)))
        .withColumn(
            "dist2",
            F.pow(F.col("e.env_lat") - F.col("r._r_lat"), 2) +
            F.pow(lon_circ_diff(F.col("e.env_lon"), F.col("r._r_lon")), 2)
        )
        #  Window 들어가기 전에 컬럼 폭을 최소로 고정
        .select(
            F.col("r._rid").alias("_rid"),
            F.col("e.valid_time").alias("_e_valid_time"),
            F.col("e.env_lat").alias("_e_lat"),
            F.col("e.env_lon").alias("_e_lon"),
            *[F.col(f"e.{c}").alias(c) for c in value_cols],
            "t_diff", "dist2"
        )
    )

    w = W.partitionBy("_rid").orderBy(F.col("t_diff").asc(), F.col("dist2").asc())

    best = (
        cand.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "_rid",
            F.col("_e_valid_time").alias(f"{prefix}_valid_time"),
            F.col("_e_lat").alias(f"{prefix}_lat_matched"),
            F.col("_e_lon").alias(f"{prefix}_lon_matched"),
            *value_cols
        )
    )
    return best


def main():
    spark = get_spark("step6-env-mapping-oom-safe")

    #  (설정만으로 OOM 완화) 셔플 파티션 증가 + AQE/스큐 대응
    # 클러스터 규모에 맞춰 숫자는 조정 가능(너무 작으면 파티션이 커져서 OOM 유발)
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "2000")

    t_total0 = time.perf_counter()

    print("ROUTE_TBL:", ROUTE_TBL)
    print("ENV_OPER :", ENV_OPER)
    print("ENV_WAVE :", ENV_WAVE)
    print("OUT_TBL  :", OUT_TBL)
    print("TEST_SHIP:", TEST_SHIP)
    print("TIME_TOL_SEC:", TIME_TOL_SEC, "BUCKET_SEC:", BUCKET_SEC, "PAD_OPER:", PAD_OPER, "PAD_WAVE:", PAD_WAVE)

    require_table(spark, ROUTE_TBL)
    require_table(spark, ENV_OPER)
    require_table(spark, ENV_WAVE)

    route0 = spark.table(ROUTE_TBL)
    if "ShipName" in route0.columns:
        route0 = route0.filter(F.col("ShipName") == F.lit(TEST_SHIP))

    LAT_COL = "Latitude_deg"
    LON_COL = "Longitude_deg"

    missing = [c for c in ["UTC", LAT_COL, LON_COL] if c not in route0.columns]
    if missing:
        raise ValueError(f"{ROUTE_TBL}에 필수 컬럼이 없습니다: {missing}")

    route = (
        route0
        .withColumn("UTC", F.to_timestamp("UTC"))
        .withColumn(LAT_COL, F.col(LAT_COL).cast("double"))
        .withColumn(LON_COL, F.col(LON_COL).cast("double"))
        .filter(F.col("UTC").isNotNull())
        .filter(F.col(LAT_COL).isNotNull() & F.col(LON_COL).isNotNull())
        .withColumn("valid_date", F.to_date("UTC"))
        .filter(F.col(LON_COL).between(-180, 180))
        .filter(F.col(LAT_COL).between(-90, 90))
    )

    oper0 = spark.table(ENV_OPER)
    wave0 = spark.table(ENV_WAVE)

    oper_rng = (
        oper0.select(F.to_date(F.to_timestamp("valid_time")).alias("d"))
        .agg(F.min("d").alias("s"), F.max("d").alias("e"))
        .collect()[0]
    )
    wave_rng = (
        wave0.select(F.to_date(F.to_timestamp("valid_time")).alias("d"))
        .agg(F.min("d").alias("s"), F.max("d").alias("e"))
        .collect()[0]
    )

    oper_s, oper_e = oper_rng["s"], oper_rng["e"]
    wave_s, wave_e = wave_rng["s"], wave_rng["e"]
    print("env_oper range:", oper_s, "~", oper_e)
    print("env_wave range:", wave_s, "~", wave_e)

    env_s = max(oper_s, wave_s)
    env_e = min(oper_e, wave_e)
    print("env intersection:", env_s, "~", env_e)

    if env_s is None or env_e is None or env_s > env_e:
        raise ValueError(f"ENV 기간 교집합이 없습니다. oper={oper_s}~{oper_e}, wave={wave_s}~{wave_e}")

    route = route.filter(F.col("valid_date").between(F.lit(env_s), F.lit(env_e)))

    #  조인 키 기준 repartition 후 _rid 생성
    route = route.repartition("valid_date").withColumn("_rid", F.monotonically_increasing_id())

    rng = route.agg(F.min("valid_date").alias("s"), F.max("valid_date").alias("e")).collect()[0]
    print("route date range(after clip):", rng["s"], "~", rng["e"])

    rcnt = route.count()
    print("route rows:", f"{rcnt:,}")
    if rcnt == 0:
        raise ValueError("ENV 기간 교집합으로 자른 후 route가 0건입니다.")

    date_s, date_e = env_s, env_e

    print("loading oper (wind/sst)")
    oper = (
        oper0
        .withColumn("valid_time", F.to_timestamp("valid_time"))
        .filter(F.col("valid_time") >= F.to_timestamp(F.lit(f"{date_s} 00:00:00")))
        .filter(F.col("valid_time") <  F.to_timestamp(F.lit(f"{date_e} 00:00:00")) + F.expr("INTERVAL 1 DAY"))
        .withColumn("valid_date", F.to_date("valid_time"))
        .select(
            "valid_time", "valid_date",
            F.col("latitude").cast("double").alias("env_lat"),
            lon_minus180_180(F.col("longitude").cast("double")).alias("env_lon"),
            F.col("u10").cast("double").alias("u10"),
            F.col("v10").cast("double").alias("v10"),
            F.col("sst").cast("double").alias("sst"),
        )
        .repartition("valid_date")
    )

    print("loading wave")
    wave = (
        wave0
        .withColumn("valid_time", F.to_timestamp("valid_time"))
        .filter(F.col("valid_time") >= F.to_timestamp(F.lit(f"{date_s} 00:00:00")))
        .filter(F.col("valid_time") <  F.to_timestamp(F.lit(f"{date_e} 00:00:00")) + F.expr("INTERVAL 1 DAY"))
        .withColumn("valid_date", F.to_date("valid_time"))
        .select(
            "valid_time", "valid_date",
            F.col("latitude").cast("double").alias("env_lat"),
            lon_minus180_180(F.col("longitude").cast("double")).alias("env_lon"),
            F.col("mwd").cast("double").alias("mwd"),
            F.col("mwp").cast("double").alias("mwp"),
            F.col("swh").cast("double").alias("swh"),
        )
        .repartition("valid_date")
    )

    #  OOM 완화: env까지 메모리 캐시하지 말고 route만 캐시(또는 env는 DISK_ONLY)
    print("persisting route only (oom-safe) ...")
    route = route.persist(StorageLevel.MEMORY_AND_DISK)

    t_mat0 = time.perf_counter()
    _ = route.count()
    print(f"⏱ materialize(route): {time.perf_counter()-t_mat0:.2f}s")

    print("mapping wind&sst (bucket-join)")
    best_oper = nearest_env_bucket(route, oper, ["u10", "v10", "sst"], LAT_COL, LON_COL, prefix="oper", PAD_DEG=PAD_OPER)

    print("mapping wave (bucket-join)")
    best_wave = nearest_env_bucket(route, wave, ["mwd", "mwp", "swh"], LAT_COL, LON_COL, prefix="wave", PAD_DEG=PAD_WAVE)

    print("joining results")
    out = (
        route
        .join(best_oper, on="_rid", how="left")
        .join(best_wave, on="_rid", how="left")
        .drop("_rid")
    )

    print("saving to table:", OUT_TBL)
    t_save0 = time.perf_counter()

    spark.sql(f"DROP TABLE IF EXISTS {OUT_TBL}")

    partition_cols = []
    if "ShipName" in out.columns:
        partition_cols.append("ShipName")
    partition_cols.append("valid_date")

    (
        out.write
        .mode("overwrite")
        .format("delta")
        .partitionBy(*partition_cols)
        .saveAsTable(OUT_TBL)
    )

    print(f"⏱ saveAsTable(매핑+저장 포함): {time.perf_counter() - t_save0:.2f} sec")
    print(f"⏱ TOTAL: {time.perf_counter() - t_total0:.2f} sec")


if __name__ == "__main__":
    main()