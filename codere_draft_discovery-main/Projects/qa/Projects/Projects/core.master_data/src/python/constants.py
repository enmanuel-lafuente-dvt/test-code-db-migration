# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

import os
from datetime import date, datetime, timedelta
import pytz

# COMMAND ----------

### ENV, cambiar en caso nesesario de pro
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
