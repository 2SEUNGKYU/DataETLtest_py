from pyspark.sql import functions as F
from pyspark.sql import DataFrame

from dbx_spark import get_spark
from config import (
    T_SMS_MERGED,
    #T_SMS_CLEANED,
    SRC_NOON_TBL,
    T_NOON_MAP,
    TEST_SHIP,
    SHIP_MASTER_TBL,
)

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

def pick_existing(df: DataFrame, candidates):
    for c in candidates:
        if c in df.columns:
            return c
    return None

# -----------------------------
# util: safe string -> double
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
    sample_rows: int = 2000,
    numeric_ratio_th: float = 0.7,
):
    preferred_cols = preferred_cols or []
    exclude_cols = set(exclude_cols or [])

    # 1) preferred 우선 캐스팅
    for c in preferred_cols:
        if c in df.columns and c not in exclude_cols:
            df = df.withColumn(c, to_double_safe(c))

    # 2) auto-detect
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


def main():
    spark = get_spark("step3-noon-mapping")

    print("입력 cleaned:", T_SMS_MERGED)
    print("입력 noon   :", SRC_NOON_TBL)
    print("출력 table  :", T_NOON_MAP)
    print("TEST_SHIP   :", TEST_SHIP)

    # 1) sms_cleaned 로드 + 선박 필터
    voyage = spark.table(T_SMS_MERGED)

    if "UTC" not in voyage.columns:
        raise ValueError("sms_cleaned에 UTC 없음")
    if "ShipName" not in voyage.columns:
        raise ValueError("sms_cleaned에 ShipName 없음")

    voyage = (voyage
        .filter(F.col("ShipName") == F.lit(TEST_SHIP))
        .withColumn("UTC", F.to_timestamp("UTC"))
        .filter(F.col("UTC").isNotNull())
        .withColumn("date", F.to_date("UTC"))
    )

    voy_cnt = voyage.count()
    print("voyage rows =", f"{voy_cnt:,}")
    if voy_cnt == 0:
        raise ValueError(f"{TEST_SHIP} 데이터 없음")

    # (선택) voyage 쪽도 저장 결과에서 numeric 유지하고 싶으면 자동 캐스팅 한번
    # - sms_cleaned에서 이미 숫자 double이면 사실상 영향 없음
    VOY_EXCLUDE = {"UTC", "ShipName", "Source", "IMO", "date", "UTC_RAW"}
    voyage, voy_auto = cast_numeric_columns(
        voyage,
        preferred_cols=[],      # 여기선 auto만 (원하면 preferred도 넣기)
        exclude_cols=VOY_EXCLUDE,
        sample_rows=3000,
        numeric_ratio_th=0.8
    )
    if voy_auto:
        print("✅ voyage auto-casted numeric cols:", voy_auto)

    # 2) noon_oslo 로드 + 컬럼명 정규화
    noon_raw0 = spark.table(SRC_NOON_TBL).withColumn("ShipName", F.lit(TEST_SHIP))
    noon_raw0 = normalize_df_columns(noon_raw0)

    print("noon cols(sample) =", noon_raw0.columns[:25], " ... total =", len(noon_raw0.columns))

    # 2.5) 헤더/설명 행 제거
    if "Vessel" in noon_raw0.columns:
        noon_raw0 = noon_raw0.filter(F.col("Vessel").isNotNull())
    else:
        print("⚠️ noon_raw에 Vessel 컬럼이 없음. 헤더행 제거 스킵")

    # 3) Date 컬럼 찾고 파싱
    date_col = None
    for cand in ["Date", "DATE", "date"]:
        if cand in noon_raw0.columns:
            date_col = cand
            break

    if not date_col:
        print("⚠️ NoonData에 Date 컬럼을 못 찾음 → join 없이 voyage만 저장")
        merged = voyage.drop("date")
    else:
        noon_raw0.select(date_col).show(10, truncate=False)

        d = F.trim(F.col(date_col).cast("string"))
        d = F.regexp_replace(d, "오전", "AM")
        d = F.regexp_replace(d, "오후", "PM")

        ts = F.coalesce(
            F.to_timestamp(d, "yyyy-MM-dd a hh:mm:ss"),
            F.to_timestamp(d, "yyyy-MM-dd HH:mm:ss"),
            F.to_timestamp(d, "yyyy-MM-dd"),
            F.to_timestamp(d, "MM/dd/yyyy HH:mm:ss"),
            F.to_timestamp(d, "MM/dd/yyyy"),
            F.to_timestamp(d)
        )

        noon = (noon_raw0
            .withColumn("UTC_noon", ts)
            .withColumn("date", F.to_date("UTC_noon"))
        )

        noon.select(
            F.count("*").alias("n"),
            F.sum(F.when(F.col("UTC_noon").isNull(), 1).otherwise(0)).alias("null_utc_noon")
        ).show()

        noon = noon.filter(F.col("date").isNotNull())

        # 4) 필요한 컬럼 매핑
        fore_src = pick_existing(noon, ["Draft", "DRAFT"])
        aft_src  = pick_existing(noon, ["Unnamed_19", "UNNAMED_19", "Unnamed__19"])
        trim_src = pick_existing(noon, ["Trim_a_f", "TRIM_A_F", "Trim_a_f_", "Trim_a_f__"])

        if fore_src and "FORE_DRAFT_NOON" not in noon.columns:
            noon = noon.withColumnRenamed(fore_src, "FORE_DRAFT_NOON")
        else:
            noon = noon.withColumn("FORE_DRAFT_NOON", F.lit(None).cast("string"))

        if aft_src and "AFT_DRAFT_NOON" not in noon.columns:
            noon = noon.withColumnRenamed(aft_src, "AFT_DRAFT_NOON")
        else:
            noon = noon.withColumn("AFT_DRAFT_NOON", F.lit(None).cast("string"))

        if trim_src and "TRIM_NOON" not in noon.columns:
            noon = noon.withColumnRenamed(trim_src, "TRIM_NOON")
        else:
            noon = noon.withColumn("TRIM_NOON", F.lit(None).cast("string"))

        # ✅ noon 숫자 컬럼 string -> double 강제 (핵심)
        NOON_NUMERIC_PREFERRED = ["FORE_DRAFT_NOON", "AFT_DRAFT_NOON", "TRIM_NOON"]
        NOON_EXCLUDE = {"ShipName", "date", "UTC_noon", "Vessel"}

        noon, noon_auto = cast_numeric_columns(
            noon,
            preferred_cols=NOON_NUMERIC_PREFERRED,
            exclude_cols=NOON_EXCLUDE,
            sample_rows=2000,
            numeric_ratio_th=0.7
        )
        if noon_auto:
            print("✅ noon auto-casted numeric cols:", noon_auto)

        noon = (noon
            .select("ShipName", "date", "FORE_DRAFT_NOON", "AFT_DRAFT_NOON", "TRIM_NOON")
            .dropDuplicates(["ShipName", "date"])
        )

        # 5) 날짜 조인
        merged = (voyage.alias("v")
            .join(noon.alias("n"),
                  on=[F.col("v.ShipName") == F.col("n.ShipName"),
                      F.col("v.date") == F.col("n.date")],
                  how="left")
            .drop(F.col("n.ShipName"))
            .drop(F.col("n.date"))
            .drop("date")
        )

    # 6) IMO 보강
    if "IMO" not in merged.columns:
        merged = attach_imo(spark, merged, ship_col="ShipName")

    # ✅ (선택) merged에서도 숫자 자동 캐스팅 한번 더
    # - join하면서 string으로 굳는 케이스 방지용(특히 noon 쪽이 string일 때)
    MERGED_EXCLUDE = {"UTC", "ShipName", "Source", "IMO", "UTC_RAW"}
    merged, merged_auto = cast_numeric_columns(
        merged,
        preferred_cols=["FORE_DRAFT_NOON", "AFT_DRAFT_NOON", "TRIM_NOON"],
        exclude_cols=MERGED_EXCLUDE,
        sample_rows=5000,
        numeric_ratio_th=0.8
    )
    if merged_auto:
        print("✅ merged auto-casted numeric cols:", merged_auto)

    # 7) 저장
    spark.sql(f"DROP TABLE IF EXISTS {T_NOON_MAP}")
    (merged.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(T_NOON_MAP))

    print("✅ 3단계 완료:", T_NOON_MAP, "rows=", spark.table(T_NOON_MAP).count())

    out_df = spark.table(T_NOON_MAP)
    show_cols = [c for c in ["UTC", "ShipName", "FORE_DRAFT_NOON", "AFT_DRAFT_NOON", "TRIM_NOON"] if c in out_df.columns]
    out_df.select(*show_cols).show(10, truncate=False)

    # (디버그) 스키마 체크
    spark.sql(f"DESCRIBE TABLE {T_NOON_MAP}") \
        .filter("col_name in ('FORE_DRAFT_NOON','AFT_DRAFT_NOON','TRIM_NOON')") \
        .show(truncate=False)


if __name__ == "__main__":
    main()