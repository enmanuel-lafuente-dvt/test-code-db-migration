# Databricks notebook source
# MAGIC %md
# MAGIC ### Vista de Resumen de Tickets por País
# MAGIC
# MAGIC Este notebook crea la vista que simplifica el acceso a la tabla fact_sports_bet_unit_activity
# MAGIC
# MAGIC Llamado desde: fact_bet_unit_activity
# MAGIC
# MAGIC Tablas origen: gold_products.{sportbook}.fact_sports_bet_unit_activity_{country}
# MAGIC
# MAGIC Vista destino: gold_products.{sportbook}.v_ticket_summary_{country}
# MAGIC
# MAGIC Parámetros:
# MAGIC - COUNTRY: Código de país (ESP, MEX, COL, etc.)
# MAGIC - SCHEMA: sportbook

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime
from utils.logs import Log
from utils import functions_util

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

dbutils.widgets.text("COUNTRY", "ESP")
dbutils.widgets.dropdown("SCHEMA", "online", ["online", "sportbook"])

COUNTRY = dbutils.widgets.get("COUNTRY")
SCHEMA = dbutils.widgets.get("SCHEMA")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Configuración

# COMMAND ----------

DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = SCHEMA
TABLE_NAME = f"fact_sports_bet_unit_activity_{COUNTRY.lower()}"
VIEW_NAME = f"v_ticket_summary_{COUNTRY.lower()}"

FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{TABLE_NAME}"
FULL_VIEW_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{VIEW_NAME}"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{SCHEMA}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/views/{SCHEMA}/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | SCHEMA={SCHEMA}")
log.info(f"TABLA ORIGEN: {FULL_TABLE_NAME}")
log.info(f"VISTA DESTINO: {FULL_VIEW_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verificar tabla origen

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("VERIFICANDO TABLA ORIGEN")
    log.info("=" * 80)
    
    if not spark.catalog.tableExists(FULL_TABLE_NAME):
        raise Exception(f"La tabla origen no existe: {FULL_TABLE_NAME}")
    
    cnt_tabla = spark.sql(f"SELECT COUNT(*) AS cnt FROM {FULL_TABLE_NAME}").first().cnt
    log.info(f"Tabla origen encontrada: {cnt_tabla:,} registros")
    
except Exception as e:
    log.error(f"ERROR verificando tabla origen: {e}")
    dbutils.notebook.exit(f"FAILED: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Creación de la Vista

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO VISTA DE RESUMEN")
    log.info("=" * 80)
    
    log.info(f"Construyendo vista: {VIEW_NAME}")
    
    spark.sql(f"""
        CREATE OR REPLACE VIEW {FULL_VIEW_NAME} AS
        SELECT 
            -- =====================================================
            -- IDENTIFICADORES
            -- =====================================================
            src_system_id,
            bet_ticket_id,
            bgt_nodes_id,
            id_node,
            id_node_reassigned,
            bgt_node_channel_id,
            
            -- =====================================================
            -- FECHAS Y CLAVES TEMPORALES
            -- =====================================================
            period_end_date,
            period_start_date,
            period_end_date_key,
            period_start_date_key,
            bet_ticket_creation_date,
            bet_ticket_creation_date_key,
            bet_ticket_settled_creation_date,
            bet_ticket_settled_date_key,
            
            -- =====================================================
            -- DATOS DEL TICKET
            -- =====================================================
            bet_ticket_pin,
            bet_ticket_pin_id,
            bet_ticket_x,
            bet_ticket_y,
            bet_ticket_status,
            bet_ticket_number_of_ways,
            bet_ticket_stake,
            initial_odd,
            settlement_odd,
            bet_ticket_bank_leg,
            complexity_leg_type,
            
            -- =====================================================
            -- TIPO DE TICKET
            -- =====================================================
            bet_ticket_type_id,

            -- =====================================================
            -- FLAGS DE ESTADO DEL TICKET (calculados)
            -- 3001 = Ganado, 3002 = Perdido, 3003 = Cancelado
            -- =====================================================
            CASE WHEN bet_ticket_status = 3001 THEN 1 ELSE 0 END AS won_tickets,
            CASE WHEN bet_ticket_status = 3002 THEN 1 ELSE 0 END AS lost_tickets,
            CASE WHEN bet_ticket_status = 3003 THEN 1 ELSE 0 END AS cancel_tickets,
            
            -- =====================================================
            -- CONTADORES DE APUESTAS UNITARIAS
            -- Nota: Estos son contadores de unidades, no flags de ticket
            -- =====================================================
            bet_count_open,
            bet_count_won,
            bet_count_lost,
            bet_count_cancel,
            
            -- =====================================================
            -- DEPORTES Y PRODUCTOS
            -- =====================================================
            bet_ticket_number_sports,
            id_sport,
            bgt_sport_code,
            sport_code,
            bet_product_type,
            bet_product_subtype,
            id_product,
            
            -- =====================================================
            -- CARACTERÍSTICAS DEL TICKET
            -- =====================================================
            is_payback,
            is_freebet,
            bet_ticket_number_lines,
            has_improve_bet_prize,
            id_bet_clasification,
            bet_type_leg,
            
            -- =====================================================
            -- PROMOCIONES
            -- =====================================================
            id_promotion,
            id_promotion_generated,
            
            -- =====================================================
            -- AUDITORÍA
            -- =====================================================
            insert_date,
            update_date
            
        FROM {FULL_TABLE_NAME}
    """)
    
    log.info(f"Vista {VIEW_NAME} creada exitosamente")
    
except Exception as e:
    log.error(f"ERROR creando vista: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validación

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("VALIDANDO VISTA CREADA")
    log.info("=" * 80)
    
    cnt_vista = spark.sql(f"SELECT COUNT(*) AS cnt FROM {FULL_VIEW_NAME}").first().cnt
    log.info(f"Registros en vista: {cnt_vista:,}")
    
    cnt_tabla = spark.sql(f"SELECT COUNT(*) AS cnt FROM {FULL_TABLE_NAME}").first().cnt
    log.info(f"Registros en tabla: {cnt_tabla:,}")
    
    if cnt_vista == cnt_tabla:
        log.info("Validación OK: Vista y tabla tienen el mismo número de registros")
    else:
        log.warning(f"WARNING: Diferencia de registros entre vista ({cnt_vista:,}) y tabla ({cnt_tabla:,})")
    
except Exception as e:
    log.error(f"ERROR en validación: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen

# COMMAND ----------

log.info("=" * 80)
log.info("RESUMEN DE EJECUCIÓN")
log.info("=" * 80)
log.info(f"País: {COUNTRY}")
log.info(f"Esquema: {SCHEMA}")
log.info(f"Vista: {FULL_VIEW_NAME}")
log.info(f"Registros: {cnt_vista:,}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# Retornar resultado al notebook llamador
dbutils.notebook.exit(f"SUCCESS: {FULL_VIEW_NAME} creada con {cnt_vista} registros")

# COMMAND ----------


