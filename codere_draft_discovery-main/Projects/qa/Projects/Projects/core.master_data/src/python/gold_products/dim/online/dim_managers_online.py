# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Table Parameters

# COMMAND ----------

# PARÁMETROS DE TABLAS FUENTE - CDRID
TABLE_CDRID_VIPMANAGER = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"
TABLE_CDRID_STRINGMAP = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.stringmapbase"

# PARÁMETROS DE TABLAS FUENTE - CABA
TABLE_CABA_VIPMANAGER = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_vipmanagerbase"
TABLE_CABA_STRINGMAP = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.stringmapbase"

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"

# Tabla destino final unificada
DST_TABLE_FINAL = "dim_managers_online"
DST_FULL_TABLE_NAME_FINAL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_FINAL}"
LST_KEY_FINAL = ["source_code", "external_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 1: Procesar CDRID

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista Gestores Online CDRID

# COMMAND ----------

try:
    log.info("START - Creating Vista Gestores Online CDRID")
    
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW gestores_online_cdrid AS
    SELECT 
        vmg.cdr_vipmanagerId as src_id_manager_online,
        vmg.cdr_name as manager_online_name,
        vmg.cdr_email as email,
        CAST(vmg.cdr_nif AS STRING) as document_number,
        CAST(vmg.cdr_phonenumber AS STRING) as phone_number,
        vmg.cdr_surname as lastname,
        vmg.cdr_surname2 as second_lastname,
        vmg.statuscode as status_cd,
        CAST(smb_sts.Value AS STRING) as status_name,
        
        -- Fechas UTC Alta
        vmg.CreatedOn as creation_date,
        
        -- Fechas Local Alta (Madrid timezone)
        from_utc_timestamp(vmg.CreatedOn, 'Europe/Madrid') as creation_local_date,
        
        -- FechaAltaKey: YYYYMMDDHH
        CAST(
            CONCAT(
                date_format(from_utc_timestamp(vmg.CreatedOn, 'Europe/Madrid'), 'yyyyMMdd'),
                lpad(hour(from_utc_timestamp(vmg.CreatedOn, 'Europe/Madrid')), 2, '0')
            ) AS INT
        ) as creation_local_date_key,
        
        -- Fechas UTC Baja (solo si no está activo)
        CASE WHEN vmg.statuscode <> 1 THEN vmg.ModifiedOn ELSE NULL END as leave_date,
        
        -- Fechas Local Baja (Madrid timezone)
        CASE WHEN vmg.statuscode <> 1 
            THEN from_utc_timestamp(vmg.ModifiedOn, 'Europe/Madrid') 
            ELSE NULL 
        END as leave_local_date,
        
        -- FechaBajaKey: YYYYMMDDHH
        CASE WHEN vmg.statuscode <> 1 
            THEN CAST(
                CONCAT(
                    date_format(from_utc_timestamp(vmg.ModifiedOn, 'Europe/Madrid'), 'yyyyMMdd'),
                    lpad(hour(from_utc_timestamp(vmg.ModifiedOn, 'Europe/Madrid')), 2, '0')
                ) AS INT
            )
            ELSE NULL 
        END as leave_local_date_key,
        
        2 as source_code,
        -- cdr_vipmanagerIdPK (entero) no existe en Silver Dynamics: solo llega replicado a la
        -- STG on-prem que alimentaba el SSIS original. El único identificador estable disponible
        -- aquí es el GUID cdr_vipmanagerId, así que es la clave de negocio real del proceso.
        CAST(vmg.cdr_vipmanagerId AS STRING) as external_id
        
    FROM {TABLE_CDRID_VIPMANAGER} as vmg
    LEFT OUTER JOIN {TABLE_CDRID_STRINGMAP} AS smb_sts  
        ON vmg.statuscode = smb_sts.AttributeValue 
        AND smb_sts.ObjectTypeCode = 10016 
        AND smb_sts.AttributeName = 'statuscode'
    WHERE vmg.cdr_vipmanagerId IS NOT NULL
    """)
    
    log.info("Vista Gestores Online CDRID creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista Gestores Online CDRID: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 2: Procesar CABA

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vista Gestores Online CABA

# COMMAND ----------

try:
    log.info("START - Creating Vista Gestores Online CABA")
    
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW gestores_online_caba AS
    SELECT 
        vmg.cdr_vipmanagerId as src_id_manager_online,
        vmg.cdr_name as manager_online_name,
        vmg.cdr_email as email,
        CAST(vmg.cdr_nif AS STRING) as document_number,
        CAST(vmg.cdr_phonenumber AS STRING) as phone_number,
        vmg.cdr_surname as lastname,
        vmg.cdr_surname2 as second_lastname,
        vmg.statuscode as status_cd,
        CAST(smb_sts.Value AS STRING) as status_name,
        
        -- Fechas UTC Alta
        vmg.CreatedOn as creation_date,
        
        -- Fechas Local Alta (Madrid timezone)
        from_utc_timestamp(vmg.CreatedOn, 'Europe/Madrid') as creation_local_date,
        
        -- FechaAltaKey: YYYYMMDDHH
        CAST(
            CONCAT(
                date_format(from_utc_timestamp(vmg.CreatedOn, 'Europe/Madrid'), 'yyyyMMdd'),
                lpad(hour(from_utc_timestamp(vmg.CreatedOn, 'Europe/Madrid')), 2, '0')
            ) AS INT
        ) as creation_local_date_key,
        
        -- Fechas UTC Baja (solo si no está activo)
        CASE WHEN vmg.statuscode <> 1 THEN vmg.ModifiedOn ELSE NULL END as leave_date,
        
        -- Fechas Local Baja (Madrid timezone)
        CASE WHEN vmg.statuscode <> 1 
            THEN from_utc_timestamp(vmg.ModifiedOn, 'Europe/Madrid') 
            ELSE NULL 
        END as leave_local_date,
        
        -- FechaBajaKey: YYYYMMDDHH
        CASE WHEN vmg.statuscode <> 1 
            THEN CAST(
                CONCAT(
                    date_format(from_utc_timestamp(vmg.ModifiedOn, 'Europe/Madrid'), 'yyyyMMdd'),
                    lpad(hour(from_utc_timestamp(vmg.ModifiedOn, 'Europe/Madrid')), 2, '0')
                ) AS INT
            )
            ELSE NULL 
        END as leave_local_date_key,
        
        5 as source_code,
        -- Mismo criterio que en CDRID: cdr_vipmanagerIdPK no existe en Silver Dynamics,
        -- se usa el GUID cdr_vipmanagerId como clave de negocio real.
        CAST(vmg.cdr_vipmanagerId AS STRING) as external_id
        
    FROM {TABLE_CABA_VIPMANAGER} as vmg
    LEFT OUTER JOIN {TABLE_CABA_STRINGMAP} AS smb_sts  
        ON vmg.statuscode = smb_sts.AttributeValue 
        AND smb_sts.ObjectTypeCode = 10063 
        AND smb_sts.AttributeName = 'statuscode'
    WHERE vmg.cdr_vipmanagerId IS NOT NULL
    """)
    
    log.info("Vista Gestores Online CABA creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating Vista Gestores Online CABA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 3: Crear Dimensión Final Unificada

# COMMAND ----------

# MAGIC %md
# MAGIC ### Unir las dos fuentes en tabla final

# COMMAND ----------

try:
    log.info("START - Creating unified Dimension Gestores")
    
    # Crear vista unificada
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW dimension_gestores_unified AS
    SELECT 
        src_id_manager_online,
        manager_online_name,
        email,
        document_number,
        phone_number,
        lastname,
        second_lastname,
        status_cd,
        status_name,
        creation_date,
        creation_local_date,
        creation_local_date_key,
        leave_date,
        leave_local_date,
        leave_local_date_key,
        source_code,
        external_id
    FROM gestores_online_cdrid
    
    UNION ALL
    
    SELECT 
        src_id_manager_online,
        manager_online_name,
        email,
        document_number,
        phone_number,
        lastname,
        second_lastname,
        status_cd,
        status_name,
        creation_date,
        creation_local_date,
        creation_local_date_key,
        leave_date,
        leave_local_date,
        leave_local_date_key,
        source_code,
        external_id
    FROM gestores_online_caba
    """)
    
    log.info("Vista unificada creada exitosamente")
    
except Exception as e:
    log.error(f"Error creating unified view: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read Dimension Gestores View Data

# COMMAND ----------

try:
    log.info(f"START READ DATA FROM dimension_gestores_unified")
    
    df_gestores_unified = spark.sql("SELECT * FROM dimension_gestores_unified")
    
    has_records = bool(spark.sql("SELECT 1 FROM dimension_gestores_unified LIMIT 1").take(1))
    log.info(f"Data to process: {'SI' if has_records else 'NO'}")
    
except Exception as e:
    log.error(f"ERROR READING DATA: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add Audit Columns

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")
    
    # Aplicamos función para crear las columnas de auditoría
    df_final = functions_delta.add_audit_columns(spark, df_gestores_unified)
    
    log.info(f"FINISH - Audit columns added successfully")
    
except Exception as e:
    log.error(f"ERROR adding audit columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Guardar tabla final unificada

# COMMAND ----------

try:
    log.info(f"START CREATING FINAL UNIFIED TABLE")

    # Crear tabla final con columna identidad si no existe
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME_FINAL} (
            id_manager_online BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
            src_id_manager_online STRING,
            manager_online_name STRING,
            email STRING,
            document_number STRING,
            phone_number STRING,
            lastname STRING,
            second_lastname STRING,
            status_cd INT,
            status_name STRING,
            creation_date TIMESTAMP,
            creation_local_date TIMESTAMP,
            creation_local_date_key INT,
            leave_date TIMESTAMP,
            leave_local_date TIMESTAMP,
            leave_local_date_key INT,
            source_code INT,
            external_id STRING,
            hashcode STRING,
            insert_date TIMESTAMP,
            update_date TIMESTAMP
        )
        USING DELTA
        CLUSTER BY AUTO
        TBLPROPERTIES (
            delta.enableChangeDataFeed = false,
            delta.autoOptimize.optimizeWrite = true,
            delta.autoOptimize.autoCompact = true
        )
    """)

    # MERGE usando clave natural (SourceCode, ExternalId)
    if has_records:
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(spark, DST_FULL_TABLE_NAME_FINAL, df_final, LST_KEY_FINAL)
        log.info("Successfully upserted unified table")
    
except Exception as e:
    log.error(f"ERROR CREATING UNIFIED TABLE: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Insertar registro DESCONOCIDO

# COMMAND ----------

try:
    log.info("START - Inserting DESCONOCIDO record")
    
    # Verificar si el registro DESCONOCIDO ya existe
    exists = bool(spark.sql(f"""
        SELECT 1 
        FROM {DST_FULL_TABLE_NAME_FINAL} 
        WHERE id_manager_online = 0
        LIMIT 1
    """).take(1))
    
    if not exists:
        # Insertar registro DESCONOCIDO
        spark.sql(f"""
            INSERT INTO {DST_FULL_TABLE_NAME_FINAL} 
            (id_manager_online, src_id_manager_online, manager_online_name, status_cd, status_name, 
             source_code, external_id, creation_date, insert_date)
            VALUES (
                0, 
                '00000000-0000-0000-0000-000000000000', 
                'DESCONOCIDO', 
                0, 
                'DESCONOCIDO',
                0,
                '0',
                current_timestamp(), 
                current_timestamp()
            )
        """)
        log.info("DESCONOCIDO record inserted successfully")
    else:
        log.info("DESCONOCIDO record already exists")
        
except Exception as e:
    log.error(f"Error inserting DESCONOCIDO record: {e}")
    # Continue execution even if this fails

# COMMAND ----------

# MAGIC %md
# MAGIC ### Clean Up & Close

# COMMAND ----------

# Limpiar vistas temporales
try:
    log.info("Cleaning up temporary views")
    spark.sql("DROP VIEW IF EXISTS gestores_online_cdrid")
    spark.sql("DROP VIEW IF EXISTS gestores_online_caba")
    spark.sql("DROP VIEW IF EXISTS dimension_gestores_unified")
    log.info("Temporary views cleaned successfully")
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
