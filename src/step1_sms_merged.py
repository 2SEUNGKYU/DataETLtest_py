from pyspark.sql import functions as F
from pyspark.sql import DataFrame

from dbx_spark import get_spark
from config import (
    SRC_SMS_TBL, SRC_SMS_TBL_FZ,
    T_SMS_MERGED,
    TEST_SHIP,
    SHIP_MASTER_TBL,
)

# -----------------------------
# util: normalize column names
# -----------------------------
def normalize_colname(c: str) -> str:
    c = str(c)
    c = c.replace("®", "R")
    for ch in [" ", ",", ";", "{", "}", "(", ")", "\n", "\t", "="]:
        c = c.replace(ch, "_")
    c = c.replace("/", "_").replace("-", "_").replace(".", "_").replace(":", "_")
    while "__" in c:
        c = c.replace("__", "_")
    return c.strip("_")

def normalize_df_columns(df: DataFrame) -> DataFrame:
    for c in df.columns:
        nc = normalize_colname(c)
        if c != nc and nc not in df.columns:
            df = df.withColumnRenamed(c, nc)
    return df

# -----------------------------
# util: safe string -> double
# (comma 제거 + 숫자/지수/부호/소수점 외 제거)
# -----------------------------
def to_double_safe(colname: str):
    s = F.col(colname).cast("string")
    s = F.trim(s)
    s = F.regexp_replace(s, ",", "")
    s = F.regexp_replace(s, r"[^0-9eE\+\-\.]", "")
    return F.when((s == "") | s.isNull(), None).otherwise(s.cast("double"))

# -----------------------------
# util: cast numeric columns to double (preferred + auto-detect)
# -----------------------------
def cast_numeric_columns(
    df: DataFrame,
    preferred_cols=None,
    exclude_cols=None,
    sample_rows: int = 5000,
    numeric_ratio_th: float = 0.7,
):
    """
    bronze는 string이라도 silver 저장 직전에 숫자 컬럼을 double로 고정하기 위함.
    - preferred_cols: 확실히 숫자인 컬럼(있으면 무조건 double)
    - auto-detect: 샘플에서 numeric 변환 성공 비율이 threshold 이상인 컬럼을 추가로 double
    """
    preferred_cols = preferred_cols or []
    exclude_cols = set(exclude_cols or [])

    # 1) preferred 우선 캐스팅
    for c in preferred_cols:
        if c in df.columns and c not in exclude_cols:
            df = df.withColumn(c, to_double_safe(c))

    # 2) auto-detect (샘플 기준 숫자 비율)
    candidates = [c for c in df.columns if c not in exclude_cols and c not in preferred_cols]
    if not candidates:
        return df, []

    sample = df.limit(sample_rows)

    ratio_exprs = [
        (F.avg(F.when(to_double_safe(c).isNotNull(), F.lit(1.0)).otherwise(F.lit(0.0)))).alias(c)
        for c in candidates
    ]
    ratios = sample.agg(*ratio_exprs).collect()[0].asDict()

    auto_targets = [c for c, r in ratios.items() if r is not None and r >= numeric_ratio_th]

    for c in auto_targets:
        if c in df.columns and c not in exclude_cols:
            df = df.withColumn(c, to_double_safe(c))

    return df, auto_targets

# -----------------------------
# util: attach IMO from ship_master
# -----------------------------
def attach_imo(spark, df: DataFrame, ship_col: str = "ShipName") -> DataFrame:
    try:
        if not spark.catalog.tableExists(SHIP_MASTER_TBL):
            print(f"⚠️ ship_master 테이블 없음 -> IMO join 스킵: {SHIP_MASTER_TBL}")
            return df

        master = spark.table(SHIP_MASTER_TBL)
        need = {"ShipKey", "IMO"}
        if not need.issubset(set(master.columns)):
            print(f"⚠️ ship_master 컬럼 부족(ShipKey/IMO 필요) -> IMO join 스킵: cols={master.columns}")
            return df

        df2 = df.withColumn(
            "ShipKey",
            F.regexp_replace(F.upper(F.trim(F.col(ship_col))), r"\s+", " ")
        )
        df2 = df2.join(
            F.broadcast(master.select("ShipKey", "IMO")),
            on="ShipKey",
            how="left"
        ).drop("ShipKey")
        return df2

    except Exception as e:
        print(f"⚠️ ship_master 접근/조인 실패 -> IMO join 스킵: {e}")
        return df


def main():
    spark = get_spark("step1-sms-merged")

    print("SRC_SMS_TBL     :", SRC_SMS_TBL)
    print("SRC_SMS_TBL_FZ  :", SRC_SMS_TBL_FZ)
    print("T_SMS_MERGED    :", T_SMS_MERGED)
    print("TEST_SHIP       :", TEST_SHIP)

    sms_oslo = spark.table(SRC_SMS_TBL)
    sms_fz   = spark.table(SRC_SMS_TBL_FZ)

    # 0) 컬럼명 정규화 (bronze의 SPEED(SOG) -> SPEED_SOG로 여기서 바뀜)
    sms_oslo = normalize_df_columns(sms_oslo)
    sms_fz   = normalize_df_columns(sms_fz)

    # FILEZILLA deg 컬럼명 보정
    fz_cols = set(sms_fz.columns)
    lat_cands = ["Latitude_deg", "Latitude__deg_", "Latitude__deg", "Latitude_(deg)", "Latitude_deg_"]
    lon_cands = ["Longitude_deg", "Longitude__deg_", "Longitude__deg", "Longitude_(deg)", "Longitude_deg_"]

    lat_src = next((c for c in lat_cands if c in fz_cols), None)
    lon_src = next((c for c in lon_cands if c in fz_cols), None)

    if lat_src and lat_src != "Latitude_deg":
        sms_fz = sms_fz.withColumnRenamed(lat_src, "Latitude_deg")
    if lon_src and lon_src != "Longitude_deg":
        sms_fz = sms_fz.withColumnRenamed(lon_src, "Longitude_deg")

    print("oslo cols(sample):", sms_oslo.columns[:12], "... total =", len(sms_oslo.columns))
    print("fz   cols(sample):", sms_fz.columns[:12], "... total =", len(sms_fz.columns))

    # 1) ShipName + Source
    sms_oslo = sms_oslo.withColumn("ShipName", F.lit(TEST_SHIP)).withColumn("Source", F.lit("oslo_xlsx"))
    sms_fz   = sms_fz.withColumn("ShipName", F.lit(TEST_SHIP)).withColumn("Source", F.lit("filezilla_csv"))

    # 2) union
    sms = sms_oslo.unionByName(sms_fz, allowMissingColumns=True)
    print("union done. cols=", len(sms.columns), "rows=", sms.count())

    # 3) UTC 파싱
    if "UTC" not in sms.columns:
        raise ValueError(f"합친 데이터에 UTC 컬럼이 없습니다. cols={sms.columns}")

    sms = sms.withColumn("UTC_RAW", F.col("UTC").cast("string"))

    utc_norm = F.trim(F.col("UTC_RAW"))
    utc_norm = F.regexp_replace(utc_norm, "오전", "AM")
    utc_norm = F.regexp_replace(utc_norm, "오후", "PM")

    utc_ts = F.to_timestamp(utc_norm, "yyyy-MM-dd a hh:mm:ss")
    utc_ts = F.coalesce(
        utc_ts,
        F.to_timestamp(utc_norm),
        F.to_timestamp(utc_norm, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(utc_norm, "yyyy/MM/dd a hh:mm:ss"),
        F.to_timestamp(utc_norm, "yyyy/MM/dd a h:mm:ss"), # 12시간제에서 시가 한자리인 경우도 있어서 추가
        F.to_timestamp(utc_norm, "yyyy-MM-dd a h:mm:ss"), # 12시간제에서 시가 한자리인 경우도 있어서 추가
        F.to_timestamp(utc_norm, "yyyy/MM/dd HH:mm:ss"),
    )

    sms = sms.withColumn("UTC", utc_ts)

    chk = sms.select(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("UTC").isNull(), 1).otherwise(0)).alias("utc_null"),
        F.sum(F.when(F.col("UTC").isNotNull(), 1).otherwise(0)).alias("utc_ok"),
    ).collect()[0]
    print(f"UTC parse: total={chk['n']:,} ok={chk['utc_ok']:,} null={chk['utc_null']:,}")

    sms.filter(F.col("UTC").isNull()).select("UTC_RAW", "Source").show(10, truncate=False)

    sms = sms.filter(F.col("UTC").isNotNull())

    # 4) 위경도 deg 만들기/보정
    cols = set(sms.columns)
    has_dm = {"LATITUDE", "NS", "LONGITUDE", "EW"}.issubset(cols)

    if has_dm:
        lat_dm = F.col("LATITUDE").cast("double")
        lon_dm = F.col("LONGITUDE").cast("double")

        lat_deg_int = F.floor(lat_dm / 100.0)
        lon_deg_int = F.floor(lon_dm / 100.0)

        lat_min = lat_dm - lat_deg_int * 100.0
        lon_min = lon_dm - lon_deg_int * 100.0

        lat = lat_deg_int + (lat_min / 60.0)
        lon = lon_deg_int + (lon_min / 60.0)

        lat = F.when(F.upper(F.trim(F.col("NS"))) == "S", -lat).otherwise(lat)
        lon = F.when(F.upper(F.trim(F.col("EW"))) == "W", -lon).otherwise(lon)

        sms = sms.withColumn("Latitude_deg_dm",  F.round(lat, 6)) \
                 .withColumn("Longitude_deg_dm", F.round(lon, 6))
    else:
        sms = sms.withColumn("Latitude_deg_dm", F.lit(None).cast("double")) \
                 .withColumn("Longitude_deg_dm", F.lit(None).cast("double"))

    sms = sms.withColumn(
        "Latitude_deg",
        F.coalesce(F.col("Latitude_deg").cast("double"), F.col("Latitude_deg_dm"))
    ).withColumn(
        "Longitude_deg",
        F.coalesce(F.col("Longitude_deg").cast("double"), F.col("Longitude_deg_dm"))
    ).drop("Latitude_deg_dm", "Longitude_deg_dm")

    # 4.5) ✅ SPEED_SOG double 고정 (기존)
    if "SPEED_SOG" in sms.columns:
        sms = sms.withColumn("SPEED_SOG", to_double_safe("SPEED_SOG"))
    else:
        print("⚠️ SPEED_SOG 컬럼이 없습니다. (정규화 결과 확인 필요)")

    print("DEBUG SPEED_SOG dtype:", dict(sms.dtypes).get("SPEED_SOG"))

    # ---------------------------------------------------------
    # ✅ 4.6) (추가) silver 저장 전에 숫자형 컬럼들 double로 강제
    # ---------------------------------------------------------
    SMS_NUMERIC_PREFERRED = [
        # 위치/속도
        "Latitude_deg", "Longitude_deg", "SPEED_SOG", "SPEED_STW",
        # draft류
        "AFT_DRAFT", "FWD_DRAFT", "MID_P_DRAFT", "MID_S_DRAFT", "TRIM",
        # 중량
        "DEADWEIGHT", "DISPLACEMENT",
        # 엔진/운항
        "M_E_RPM", "M_E_RPM_INT", "M_E_SHAFT_POWER", "M_E_LOAD",
        "M_E_SHAFT_TORQUE", "M_E_SHAFT_THRUST",
        "M_E_FO_FLOW", "AE_FO_FLOW", "AB_FO_FLOW",
        # 기타
        "SEA_WATER_TEMP", "E_R_TEMP", "HEADING", "RUDDER_ANGLE", "WATER_DEPTH_M",
    ]

    SMS_EXCLUDE = {"UTC", "UTC_RAW", "ShipName", "Source", "IMO", "NS", "EW"}

    sms, auto_casted = cast_numeric_columns(
        sms,
        preferred_cols=SMS_NUMERIC_PREFERRED,
        exclude_cols=SMS_EXCLUDE,
        sample_rows=5000,
        numeric_ratio_th=0.7
    )
    print("✅ auto-casted numeric cols:", auto_casted)

    # 5) IMO attach
    sms = attach_imo(spark, sms, ship_col="ShipName")
    
    
    # 3) 위경도 필터
    LAT_COL = "Latitude_deg"
    LON_COL = "Longitude_deg"

    if (LAT_COL in sms.columns) and (LON_COL in sms.columns):
        sms = (sms
            .withColumn(LAT_COL, to_double_safe(LAT_COL))
            .withColumn(LON_COL, to_double_safe(LON_COL))
            .filter(F.col(LON_COL).between(-180, 180))
            .filter(F.col(LAT_COL).between(-90, 90))
        )

    # 4) 숫자형 컬럼 cast
    NUMERIC_TARGETS = [
        "AFT_DRAFT", "FWD_DRAFT", "MID_P_DRAFT", "MID_S_DRAFT", "TRIM",
        "DEADWEIGHT", "DISPLACEMENT",
        "M_E_RPM", "M_E_RPM_INT", "M_E_SHAFT_POWER", "M_E_LOAD",
        "M_E_SHAFT_TORQUE", "M_E_SHAFT_THRUST",
        "M_E_FO_FLOW", "AE_FO_FLOW", "AB_FO_FLOW",
        "SPEED_SOG", "SPEED_STW", "SEA_WATER_TEMP", "E_R_TEMP",
        "HEADING", "RUDDER_ANGLE", "WATER_DEPTH_M",
    ]

    for c in NUMERIC_TARGETS:
        if c in sms.columns:
            sms = sms.withColumn(c, to_double_safe(c))
    
        
    # 5) 도메인 룰
    # FLOW 계열: 65535 -> null
    for c in sms.columns:
        if "FLOW" in c.upper():
            sms = sms.withColumn(c, F.when(F.col(c) == 65535, F.lit(None)).otherwise(F.col(c)))

    # E/R TEMP (5~100)
    if "E_R_TEMP" in sms.columns:
        sms = sms.withColumn(
            "E_R_TEMP",
            F.when((F.col("E_R_TEMP") < 5) | (F.col("E_R_TEMP") > 100), None).otherwise(F.col("E_R_TEMP"))
        )

    # DRAFT (2~30)
    for c in ["AFT_DRAFT", "FWD_DRAFT", "MID_P_DRAFT", "MID_S_DRAFT"]:
        if c in sms.columns:
            sms = sms.withColumn(c, F.when((F.col(c) < 2) | (F.col(c) > 30), None).otherwise(F.col(c)))

    # DEADWEIGHT / DISPLACEMENT (>=1000)
    for c in ["DEADWEIGHT", "DISPLACEMENT"]:
        if c in sms.columns:
            sms = sms.withColumn(c, F.when(F.col(c) < 1000, None).otherwise(F.col(c)))

    # RPM (<=100)
    for c in ["M_E_RPM", "M_E_RPM_INT"]:
        if c in sms.columns:
            sms = sms.withColumn(c, F.when(F.col(c) > 100, None).otherwise(F.col(c)))

    # SHAFT POWER (<=100000)
    if "M_E_SHAFT_POWER" in sms.columns:
        sms = sms.withColumn(
            "M_E_SHAFT_POWER",
            F.when(F.col("M_E_SHAFT_POWER") > 100000, None).otherwise(F.col("M_E_SHAFT_POWER"))
        )

    # LOAD (<=100)
    if "M_E_LOAD" in sms.columns:
        sms = sms.withColumn("M_E_LOAD", F.when(F.col("M_E_LOAD") > 100, None).otherwise(F.col("M_E_LOAD")))

    # SPEED (<=30)
    for c in ["SPEED_SOG", "SPEED_STW"]:
        if c in sms.columns:
            sms = sms.withColumn(c, F.when(F.col(c) > 30, None).otherwise(F.col(c)))

    # SEA WATER TEMP (<=50)
    if "SEA_WATER_TEMP" in sms.columns:
        sms = sms.withColumn(
            "SEA_WATER_TEMP",
            F.when(F.col("SEA_WATER_TEMP") > 50, None).otherwise(F.col("SEA_WATER_TEMP"))
        )

    # IMO 없으면 붙이기
    if "IMO" not in sms.columns:
        sms = attach_imo(spark, sms, ship_col="ShipName")
    

    # 6) 저장
    spark.sql(f"DROP TABLE IF EXISTS {T_SMS_MERGED}")
    (
        sms.write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .saveAsTable(T_SMS_MERGED)
    )

    print("✅ 1단계 종료:", T_SMS_MERGED, "rows=", spark.table(T_SMS_MERGED).count())

    # 저장된 테이블에서 SPEED_SOG 스키마 확인 (확실)
    spark.sql(f"DESCRIBE TABLE {T_SMS_MERGED}") \
         .filter("col_name = 'SPEED_SOG'") \
         .show(truncate=False)

    spark.table(T_SMS_MERGED).select(
        "UTC", "UTC_RAW", "ShipName", "Source", "Latitude_deg", "Longitude_deg", "SPEED_SOG"
    ).show(10, truncate=False)


if __name__ == "__main__":
    main()