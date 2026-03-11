# Source tables (bronze)
SRC_SMS_TBL    = "bronze.eco_friendly.sms_oslo"
SRC_SMS_TBL_FZ = "bronze.eco_friendly.sms_oslo_filezilla"
SRC_NOON_TBL   = "bronze.eco_friendly.noon_oslo"

# 대상 선박
TEST_SHIP = "HMM Oslo"

# Target tables (silver)
TGT_CATALOG = "silver"
TGT_SCHEMA  = "eco_friendly"

T_SMS_MERGED  = f"{TGT_CATALOG}.{TGT_SCHEMA}.sms_merged"
T_SMS_CLEANED = f"{TGT_CATALOG}.{TGT_SCHEMA}.sms_cleaned"
T_NOON_MAP    = f"{TGT_CATALOG}.{TGT_SCHEMA}.noon_mapping"

SHIP_MASTER_TBL = "silver.eco_friendly.ship_master"
