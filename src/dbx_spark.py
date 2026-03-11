from pyspark.sql import SparkSession

def get_spark(app_name: str = "databricks-etl"):
    spark = SparkSession.getActiveSession()
    
    if spark is None:
        spark = SparkSession.builder.appName(app_name).getOrCreate()

    return spark