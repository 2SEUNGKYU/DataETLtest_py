from dbx_spark import get_spark

spark = get_spark("quick-test")

spark.sql("SELECT current_user(), current_catalog(), current_schema()").show(truncate=False)
spark.table("bronze.eco_friendly.sms_oslo").limit(5).show(truncate=False)
