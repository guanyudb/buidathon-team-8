# Databricks notebook source
# MAGIC %pip install databricks-sdk --upgrade

# COMMAND ----------

# MAGIC %pip install PyYAML

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# open config.yaml and init local variables
import yaml

with open('config.yaml', 'r') as f:
    config = yaml.safe_load(f)
# display(config)
CONTROL_CATALOG = config.get('control', {}).get('catalog')
CONTROL_SCHEMA = config.get('control', {}).get('schema')
(CONTROL_CATALOG, CONTROL_SCHEMA)

# COMMAND ----------

spark.sql(f"USE {CONTROL_CATALOG}.{CONTROL_SCHEMA}")

# COMMAND ----------

account_id    = ""
client_id     = ""
client_secret = ""
host          = "https://accounts.cloud.databricks.com"

# COMMAND ----------

from databricks.sdk import WorkspaceClient, AccountClient

w = WorkspaceClient()
a = AccountClient(host = host,
                  account_id=account_id,
                  client_id=client_id,
                  client_secret=client_secret,
                  debug_headers=True,
                  debug_truncate_bytes=500)

# COMMAND ----------

import pandas as pd
import pprint

# Flatten TagPolicy objects and write to CONTROL_CATALOG.CONTROL_SCHEMA.tag_polices
tag_policies = [tag_policy.__dict__ for tag_policy in w.tag_policies.list_tag_policies()]
pprint.pprint(tag_policies)
df_tag_policies = spark.createDataFrame(pd.json_normalize(tag_policies).astype(str))
df_tag_policies.writeTo(f"{CONTROL_CATALOG}.{CONTROL_SCHEMA}.tag_polices").createOrReplace()


# COMMAND ----------

f"{CONTROL_CATALOG}.{CONTROL_SCHEMA}.tag_polices"

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from hls_pharmacorpa.control_tower.tag_polices;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM cmmca_us_east_1_dev.information_schema.table_tags;

# COMMAND ----------

# MAGIC %sql SHOW POLICIES ON CATALOG cmmca_us_east_1_dev

# COMMAND ----------

# MAGIC %sql SHOW POLICIES ON SCHEMA cmmca_us_east_1_dev.raw

# COMMAND ----------

CATALOG = "cmmca_us_east_1_dev"
SCHEMA = "raw"

# COMMAND ----------

# Query Unity Catalog policies and flatten TagPolicy objects
uc_policies = [policy.__dict__ for policy in w.policies.list_policies(
    on_securable_type="SCHEMA",
    on_securable_fullname=f"{CATALOG}.{SCHEMA}"
)]

# Add policies for CATALOG
catalog_policies = [policy.__dict__ for policy in w.policies.list_policies(
    on_securable_type="CATALOG",
    on_securable_fullname=CATALOG
)]

all_policies = uc_policies + catalog_policies

df_uc_policies = spark.createDataFrame(pd.json_normalize(all_policies).astype(str))
df_uc_policies.writeTo(f"{CONTROL_CATALOG}.{CONTROL_SCHEMA}.uc_policies").createOrReplace()
display(df_uc_policies)

# COMMAND ----------


