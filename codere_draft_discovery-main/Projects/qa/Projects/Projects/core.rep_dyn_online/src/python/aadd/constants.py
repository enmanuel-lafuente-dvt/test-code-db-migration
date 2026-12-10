# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

import os
from datetime import date, datetime, timedelta
import pytz

# COMMAND ----------

### ENV
ENV = os.environ['ENV']
CATALOG_PREFIX = f"{ENV}_" if ENV in ["dv", "qa", "pr"] else ""

# COMMAND ----------

# MAGIC %md
# MAGIC PATH LOGS

# COMMAND ----------

TODAY_LOG = datetime.now()
today = date.today()
TIME_PATH_LOG= "process_date={}-{:02d}-{:02d}".format(today.year,today.month,today.day)
ROOT_PATH_LOGS=f'/Volumes/{CATALOG_PREFIX}resources/default/logs'

# COMMAND ----------

# MAGIC %md
# MAGIC EMAIL CONFIG

# COMMAND ----------

# SMTP Configuration
SMTP_KEYVAULT_SCOPE = "dbx-core-sc"
TENANT_ID = dbutils.secrets.get(scope = SMTP_KEYVAULT_SCOPE, key='tenantid')
CLIENT_ID = dbutils.secrets.get(scope = SMTP_KEYVAULT_SCOPE, key='smtpoauthappclientid')
CLIENT_SECRET = dbutils.secrets.get(scope = SMTP_KEYVAULT_SCOPE, key='clientsecret')
SENDER_EMAIL = dbutils.secrets.get(scope = SMTP_KEYVAULT_SCOPE, key='smtp-sender')
RECIPIENTS = ["gonzalo.perales@codere.com", "gian.paniagua@ext.codere.com", "Vincenzo.buono@ext.codere.com"]
