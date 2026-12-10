# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constant

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Destino de los datos 
DST_CATALOG= f"{CATALOG_PREFIX}silver_staging"  # Catálogo de destino
DST_SCHEMA="playtech" # Esquema de destino
DST_TABLE = "playtech_sports_mapping_mx"  # Nombre de tabla destino
DST_FULL_TABLE_NAME= f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"
LST_KEY = ['id_dim_sport', "sport_playtech_code", "sport_playtech_genbet_code"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH= f"{ROOT_PATH_LOGS}/silver_staging/static/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True,  save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query

# COMMAND ----------

query = f"""

SELECT 
    dim_sport_id,
    dim_sport_name,
    sport_playtech_code,
    sport_playtech_genbet_code
FROM VALUES
    (-1, 'No es deporte', '-1', CAST(NULL AS BIGINT)),
    (0, 'Desconocido', '0', CAST(NULL AS BIGINT)),
    (1, 'Baloncesto', 'BASK', 2819833466),
    (2, 'Futbol', 'FOOT', 2817453298),
    (3, 'Beisbol', 'BASE', 2819833156),
    (4, 'Balonmano', 'HAND', 2819843470),
    (5, 'Voleibol', 'VOLL', 2819853525),
    (6, 'Tenis', 'TENN', 2819846742),
    (7, 'Hockey Hielo', 'ICEH', 2819844477),
    (8, 'Galgos', 'GREY', 2332587053),
    (9, 'Caballos', 'HORS', 2332822764),
    (10, 'Pelota', 'PELO', 3029551222),
    (11, 'Futbol Sala', 'FUTS', 2819839149),
    (12, 'Voley Playa', 'BCHV', 2886166039),
    (13, 'Futbol Americano', 'AMFO', 2819729850),
    (14, 'Ciclismo', 'CYCL', 2819835976),
    (15, 'Motor', 'MOTO', 2886167181),
    (16, 'Futbol  Australiano', 'AUFL', 2886176645),
    (17, 'Traineras', '17', CAST(NULL AS BIGINT)),
    (18, 'Boxeo', 'BOXI', 2819834727),
    (19, 'Golf', 'GOLF', 2819839150),
    (20, 'Rugby', 'RUGU', 2819845283),
    (22, 'Artes Marciales', 'MMAF', 2819844672),
    (23, 'Dardos', 'DART', 2819836513),
    (24, 'Baloncesto NBA', '24', 2819833466),
    (25, 'Badminton', 'BADM', 2819832394),
    (26, 'Loterías', '26', CAST(NULL AS BIGINT)),
    (27, 'E-Sports', 'ESPS', 2886177137),
    (28, 'Politica', 'POLI', 3066752588),
    (29, 'Premios Oscars', 'TVEN', 6587332242),
    (30, 'Musica', 'MUSI', 3167818937),
    (31, 'Billar', 'SNOO', 2819845644),
    (32, 'Cricket', '32', CAST(NULL AS BIGINT)),
    (33, 'JJ.OO.', '33', CAST(NULL AS BIGINT)),
    (34, 'Tenis de mesa', 'TABL', 2819846300),
    (35, 'Caballos Virtuales', '35', 2332822764),
    (36, 'Fútbol Virtual', '36', 2817453298),
    (37, 'Galgos Virtuales', '37', 2332587053),
    (38, 'Tir de Fona', '38', CAST(NULL AS BIGINT)),
    (39, 'Apuestas Especiales', 'SPEC', 1844138800),
    (40, 'Cuotas Especiales', '40', 2817453298),
    (41, 'Bolos', 'BOWL', 2819834383),
    (20, 'Rugby', 'RUGL', 2819845283),
    (33, 'Olimpiadas', 'OLYM', 3066759412),
    (43, 'Hockey Hierba', 'HOCK', 2819844476),
    (44, 'Water Polo', 'WTPL', 2819853962),
    (45, 'Futbol Playa', 'BCHS', 2819834083),
    (46, 'Squash', 'SQUA', 2819846080),
    (49, 'Atletismo', 'ATHL', 3066752408),
    (48, 'Vela', 'SAIL', 3167819591),
    (47, 'Padel', '47', 3933957981),
    (42, 'Ajedrez', '42', 3167808091),
    (9, 'Caballos', 'TROT', 2332822764),
    (15, 'Motor', 'MTCY', 2886167181),
    (50, 'Curling', 'CURL', 2819835481),
    (47, 'Padel', 'PADE', 9165958470),
    (51, 'Natacion', 'SWIM', 3167819880),
    (1, 'Baloncesto 3x3', 'BSK3', 2819833466)
AS t(dim_sport_id, dim_sport_name, sport_playtech_code, sport_playtech_genbet_code)

"""

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Table Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FOR {DST_FULL_TABLE_NAME}")
    df_source = spark.sql(query)

    log.info(f"FINISH READ DATA FOR {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"READ DATA FOR {DST_FULL_TABLE_NAME} -->{ex}")    
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create destination table

# COMMAND ----------

try:
    log.info(f"START CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source)
    log.info(f"FINISH CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}")
    log.info(f"TABLE: {DST_FULL_TABLE_NAME} HAS BEEN OR ALREDY EXIST") 
except Exception as ex:
    log.error(f"CREATE TABLE IF NOT EXIST {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write destination table

# COMMAND ----------

try:
    log.info(f"START WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")

    df_source.write \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(DST_FULL_TABLE_NAME)

    log.info(f"FINISH WRITE VALUES IN TABLE {DST_FULL_TABLE_NAME}")
except Exception as ex:
    log.error(f"WRITE DATA IN TABLE {DST_FULL_TABLE_NAME}  --> {ex}")
    raise ex            

# COMMAND ----------

log.close()
