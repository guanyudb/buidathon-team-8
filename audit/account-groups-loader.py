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

[_.display_name for _ in a.groups.list()]

# COMMAND ----------

import pandas as pd

users = []
for user in a.users.list():
    user_dict = {
        "id": user.id,
        "display_name": user.display_name,
        "email": user.emails[0].value if hasattr(user, "emails") else None
    }
    users.append(user_dict)

df_users = spark.createDataFrame(pd.DataFrame(users))
df_users.writeTo("hls_pharmacorpa.control_tower.users").createOrReplace()

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE hls_pharmacorpa.control_tower.users
# MAGIC ALTER COLUMN id SET NOT NULL;
# MAGIC
# MAGIC ALTER TABLE hls_pharmacorpa.control_tower.users
# MAGIC ALTER COLUMN email SET NOT NULL;
# MAGIC
# MAGIC ALTER TABLE hls_pharmacorpa.control_tower.users
# MAGIC ADD CONSTRAINT users_pk PRIMARY KEY (id);

# COMMAND ----------

# MAGIC %sql select *  from hls_pharmacorpa.control_tower.users;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Groups

# COMMAND ----------

# DBTITLE 1,Groups
import pandas as pd

group_names = [_.display_name for _ in a.groups.list()]
df = spark.createDataFrame(pd.DataFrame({'display_name': group_names}))
df.writeTo("hls_pharmacorpa.control_tower.groups").createOrReplace()

group_members = []
for group in a.groups.list():
    group_display_name = group.display_name
    members = a.groups.get(group.id).members
    for m in members:
        m_type = m.ref.split('/')[0].strip()
        m_id   = m.ref.split('/')[1].strip()
        print(f"Group Name: {group_display_name}, Member Type: {m_type}, Member ID:  {m_id}")
        group_members.append(dict(group_display_name = group_display_name, member_type = m_type, member_id = m_id))

df_members = spark.createDataFrame(pd.DataFrame(group_members))
df_users = spark.table("hls_pharmacorpa.control_tower.users").drop('display_name')
df_members = df_members.join(df_users, df_members.member_id == df_users.id, "inner")
df_members = df_members.drop('id')
df_members.writeTo("hls_pharmacorpa.control_tower.group_members").createOrReplace()

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE hls_pharmacorpa.control_tower.group_members
# MAGIC ALTER COLUMN member_id SET NOT NULL;
# MAGIC
# MAGIC -- add fk to member_id to users.id
# MAGIC ALTER TABLE hls_pharmacorpa.control_tower.group_members
# MAGIC ADD CONSTRAINT group_members_fk FOREIGN KEY (member_id) REFERENCES hls_pharmacorpa.control_tower.users(id);

# COMMAND ----------

# MAGIC %sql select *  from hls_pharmacorpa.control_tower.group_members;

# COMMAND ----------

df_members.display()

# COMMAND ----------


