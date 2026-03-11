from dbx_spark import get_spark
from fs_compat import rm_local
from config import TGT_CATALOG, TGT_SCHEMA

from databricks.sdk import WorkspaceClient


def rm_dbfs_path(path: str) -> None:
    """
    Remove a DBFS path from a local machine using Databricks SDK.
    Supports dbfs:/FileStore/... and (in many workspaces) dbfs:/Volumes/...
    Requires DATABRICKS_HOST and DATABRICKS_TOKEN (env vars) to be set.

    Notes:
    - Databricks SDK dbfs.delete expects paths like '/FileStore/...' (no 'dbfs:' prefix)
    - If you lack permission (esp. for Volumes), you'll see PERMISSION_DENIED.
    """
    w = WorkspaceClient()
    try:
        clean_path = path.replace("dbfs:", "")  # "dbfs:/FileStore/EDA" -> "/FileStore/EDA"
        w.dbfs.delete(path=clean_path, recursive=True)
        print("🧹 removed remote:", path)
    except Exception as e:
        print("skip remote rm:", path, "|", str(e)[:200])


def main():
    spark = get_spark("step0-cleanup")

    # 1) 로컬 산출물 폴더 정리
    paths_to_rm_local = [
        "./out/EDA",
        "./out/viz/noon_mapping",
    ]
    for p in paths_to_rm_local:
        try:
            rm_local(p)
            print("🧹 removed local:", p)
        except Exception as e:
            print("skip local rm:", p, "|", str(e)[:120])

    # 2) Databricks(DBFS/Volumes) 산출물 폴더 정리
    paths_to_rm_remote = [
        "dbfs:/FileStore/EDA",
        "dbfs:/FileStore/viz/noon_mapping",
        "dbfs:/Volumes/silver/eco_friendly/sample_data_analysis_code/EDA",
    ]
    for p in paths_to_rm_remote:
        rm_dbfs_path(p)

    # 3) Databricks UC 테이블 DROP
    # tables_to_drop = [
    #     f"{TGT_CATALOG}.{TGT_SCHEMA}.sms_merged",
    #     f"{TGT_CATALOG}.{TGT_SCHEMA}.sms_cleaned",
    #     f"{TGT_CATALOG}.{TGT_SCHEMA}.noon_mapping",
    #     f"{TGT_CATALOG}.{TGT_SCHEMA}.noon_mapping_6months",
    #     f"{TGT_CATALOG}.{TGT_SCHEMA}.env_yearly_mapping_cleaned2",
    #     f"{TGT_CATALOG}.{TGT_SCHEMA}.env_yearly_mapping_cleaned_2",
    #     f"{TGT_CATALOG}.{TGT_SCHEMA}.db_route_combined",
    # ]

        tables_to_drop = [
        f"{TGT_CATALOG}.{TGT_SCHEMA}.sms_merged",
        f"{TGT_CATALOG}.{TGT_SCHEMA}.noon_mapping",
        f"{TGT_CATALOG}.{TGT_SCHEMA}.env_mapping",
        f"{TGT_CATALOG}.{TGT_SCHEMA}.env_yearly_mapping_cleaned_2",
        f"{TGT_CATALOG}.{TGT_SCHEMA}.db_route_combined",
    ]

    for t in tables_to_drop:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {t}")
            print("🧹 dropped:", t)
        except Exception as e:
            print("skip drop:", t, "|", str(e)[:200])

    print("✅ CLEANUP DONE")


if __name__ == "__main__":
    main()