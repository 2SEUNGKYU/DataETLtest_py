from databricks.connect import DatabricksSession

def get_spark(app_name: str = "local-dbx-connect"):
    # Databricks Connect 16.x: builder에 appName()이 없을 수 있어 그냥 getOrCreate() 사용
    return DatabricksSession.builder.getOrCreate()
