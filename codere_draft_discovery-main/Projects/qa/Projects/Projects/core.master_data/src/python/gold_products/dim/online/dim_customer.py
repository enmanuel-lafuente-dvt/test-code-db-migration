# Databricks notebook source
# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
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

# PARÁMETROS DE TABLAS FUENTE - CLIENTS
TABLE_CODERE_ID_CLIENTS = f"{CATALOG_PREFIX}silver_staging.online.customer_codere_id"
TABLE_CABA_CLIENTS = f"{CATALOG_PREFIX}silver_staging.online.customer_caba"
TABLE_PLAYTECH_CLIENTS = f"{CATALOG_PREFIX}silver_staging.online.customer_playtech"

# TABLAS DIMS
TABLE_GESTOR = f"{CATALOG_PREFIX}gold_products.online.dim_managers_online"
TABLE_LICENSE = f"{CATALOG_PREFIX}gold_products.sportbook.dim_license"
TABLE_HALLS = f"{CATALOG_PREFIX}gold_products.corporate.dim_hall" 

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"

# Tabla destino final
DST_TABLE_FINAL = "dim_customer"
DST_FULL_TABLE_NAME_FINAL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_FINAL}"

# Claves de negocio para el merge
LST_KEY_FINAL = ['source_code', 'contact_id']

# (Sin checkpoints en este notebook de consolidación)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"Processing tables:")
log.info(f"  - CODERE_ID: {TABLE_CODERE_ID_CLIENTS}")
log.info(f"  - CABA: {TABLE_CABA_CLIENTS}")
log.info(f"  - PLAYTECH: {TABLE_PLAYTECH_CLIENTS}")
log.info(f"  - GESTOR: {TABLE_GESTOR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 1: Leer y preparar datos de CODERE_ID

# COMMAND ----------

try:
    log.info("Reading CODERE_ID clients data")
    
    # Read CODERE_ID table (already has source_code = 2)
    df_codere_id = spark.table(TABLE_CODERE_ID_CLIENTS)
    
    record_count_codere = df_codere_id.count()
    log.info(f"CODERE_ID records read: {record_count_codere}")
    
except Exception as e:
    log.error(f"Error reading CODERE_ID data: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 2: Leer y preparar datos de CABA

# COMMAND ----------

try:
    log.info("Reading CABA clients data")
    
    # Read CABA table (already has source_code = 5)
    df_caba = spark.table(TABLE_CABA_CLIENTS)
    
    record_count_caba = df_caba.count()
    log.info(f"CABA records read: {record_count_caba}")
    
except Exception as e:
    log.error(f"Error reading CABA data: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 3: Leer y preparar datos de PLAYTECH

# COMMAND ----------

try:
    log.info("Reading PLAYTECH clients data")
    
    # Read PLAYTECH table (already has source_code = 6)
    df_playtech = spark.table(TABLE_PLAYTECH_CLIENTS)
    
    record_count_playtech = df_playtech.count()
    log.info(f"PLAYTECH records read: {record_count_playtech}")
    
except Exception as e:
    log.error(f"Error reading PLAYTECH data: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 4: Unificar las tres fuentes usando unionByName

# COMMAND ----------

try:
    log.info("Unifying client data from all sources")
    
    # Union with automatic handling of missing columns
    # Types are aligned at source level (CABA, Codere ID, Playtech)
    df_unified = df_codere_id.unionByName(df_caba, allowMissingColumns=True)\
                             .unionByName(df_playtech, allowMissingColumns=True)
    
    df_unified.createOrReplaceTempView("dim_clients_unified_temp")
    
    record_count_unified = df_unified.count()
    log.info(f"Total unified records: {record_count_unified}")
    log.info(f"  - From CODERE_ID: {record_count_codere}")
    log.info(f"  - From CABA: {record_count_caba}")
    log.info(f"  - From PLAYTECH: {record_count_playtech}")
    
except Exception as e:
    log.error(f"Error unifying client data: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 5: Realizar LEFT JOIN con tablas DIM

# COMMAND ----------

try:
    log.info("Joining with GESTOR table")
    
    # Crear vista con JOIN a gestores
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW dim_clients_with_dims AS
    SELECT 
        c.*,
        g.id_manager_online,
        d.id_license,
        d.src_license_id,
        e.id_hall,
        f.id_hall as id_license_hall,
        h.id_hall as id_space_hall,
        h.id_thirdparty_integration
    FROM dim_clients_unified_temp c
    LEFT JOIN {TABLE_GESTOR} g 
        ON c.manager_dyn_id = g.src_manager_online_id
    LEFT JOIN {TABLE_LICENSE} d
        ON c.id_system = d.id_system
        AND c.license_node_id = d.license_node_id 
    LEFT JOIN {TABLE_HALLS} e
        ON c.hall_dyn_css_id = e.src_hall_id
        AND e.delete_date IS NULL
        AND e.src_hall_id != '00000000-0000-0000-0000-000000000000'
    LEFT JOIN {TABLE_HALLS} f
        ON c.hall_dyn_css_id = f.src_hall_id
        AND f.src_hall_id = '00000000-0000-0000-0000-000000000000'
        AND f.hall_type IN ('Sala-Licencia', 'Online', 'Presencial')
        AND f.id_hall > 0
    LEFT JOIN {TABLE_HALLS} h
        ON c.hall_dyn_css_id = h.src_hall_id
        AND h.hall_node_id IS NOT NULL
        AND h.delete_date IS NULL
        AND h.src_hall_id != '00000000-0000-0000-0000-000000000000'
        AND h.id_thirdparty_integration IS NOT NULL
    """)
    
except Exception as e:
    log.error(f"Error joining with GESTOR table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 6: Preparar datos finales y agregar columnas de auditoría

# COMMAND ----------

try:
    log.info("Preparing final data with audit columns")
    
    # Read data from view with manager
    df_final = spark.sql("SELECT * FROM dim_clients_with_dims")
    
    # Add audit columns
    df_final = functions_delta.add_audit_columns(spark, df_final)
    
    # Add soft delete column if needed
    if "deletion_date" not in df_final.columns:
        df_final = df_final.withColumn("deletion_date", lit(None).cast("timestamp"))
    
    # Normalize before merge
    df_final = df_final.filter(col("contact_id").isNotNull())
    df_final = df_final.dropDuplicates(["source_code", "contact_id"])
    
    log.info("Final data prepared with audit columns")
    
except Exception as e:
    log.error(f"Error preparing final data: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 7: Crear tabla destino con columna identidad

# COMMAND ----------

try:
    log.info("Creating destination table with identity column")
    
    # Create table with identity column if not exists
    # DDL defined with proper types based on all 3 source notebooks
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME_FINAL} (
            id_customer BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
            -- System identifiers
            source_code INT,
            id_system INT,
            system STRING,
            contact_id STRING,
            customer_node_id INT,
            contact_siebel_id STRING,
            -- Personal data
            user STRING,
            first_name STRING,
            lastname STRING,
            lastname2 STRING,
            full_name STRING,
            gender STRING,
            nif_nie STRING,
            birthdate TIMESTAMP,
            email STRING,
            phone_mobile STRING,
            phone_mobile_sms STRING,
            occupation STRING,
            cuit STRING,
            civil_status INT,
            pep STRING,
            pep_reason STRING,
            repet STRING,
            sworn_statement BOOLEAN,
            -- Partner / Node
            provider_id STRING,
            contact_name STRING,
            node_type STRING,
            cod_type INT,
            contact_type STRING,
            genbet_id BIGINT,
            license_system_id STRING,
            license_node_id STRING,
            -- Status
            status_code INT,
            status STRING,
            client_status STRING,
            reporting_status STRING,
            regulator_player_status STRING,
            account_status STRING,
            account_status_reason STRING,
            status_change_reason STRING,
            status_reason STRING,
            -- Hall
            hall_dyn_css_id STRING,
            hall_name STRING,
            hall_node_id INT,
            hall_system_id INT,
            -- Financial
            real_balance DECIMAL(19,4),
            daily_deposit_limit DECIMAL(23,10),
            weekly_deposit_limit DECIMAL(23,10),
            monthly_deposit_limit DECIMAL(23,10),
            spending_limit DECIMAL(18,2),
            lost_limit DECIMAL(18,2),
            bonus_code STRING,
            bonus_amount DECIMAL(23,10),
            bonus STRING,
            risk_level INT,
            risk_value DECIMAL(23,10),
            scoring_cpr INT,
            scoring_cpr_name STRING,
            -- Dates
            registration_date TIMESTAMP,
            creation_date TIMESTAMP,
            modification_utc_date TIMESTAMP,
            balance_update_utc_date TIMESTAMP,
            verification_utc_date TIMESTAMP,
            document_expedition_date TIMESTAMP,
            status_change_utc_date TIMESTAMP,
            auto_exclusion_utc_date TIMESTAMP,
            unsubscribe_date TIMESTAMP,
            license_change_date TIMESTAMP,
            manager_assignment_date TIMESTAMP,
            manager_unsubscribe_date TIMESTAMP,
            insert_utc_date TIMESTAMP,
            update_utc_date TIMESTAMP,
            login_utc_date TIMESTAMP,
            last_login_utc_date TIMESTAMP,
            -- Address
            country STRING,
            residence_country STRING,
            residence_country_iso STRING,
            residence_country_iso2 STRING,
            residence_country_ison STRING,
            nationality STRING,
            nationality_iso STRING,
            nationality_iso2 STRING,
            nationality_ison STRING,
            province STRING,
            city STRING,
            postcode STRING,
            address_1 STRING,
            municipality STRING,
            department STRING,
            neighborhood STRING,
            area STRING,
            tax_region_code STRING,
            -- Communication preferences
            accept_alerts STRING,
            accept_email_marketing STRING,
            accept_promotional_email STRING,
            accept_phone_call STRING,
            accept_promotional_sms STRING,
            accept_communication_audit BOOLEAN,
            -- Registration
            registered_from STRING,
            registered_from_value INT,
            registration_device STRING,
            session_time_limit INT,
            -- Verification / Document
            documentary_verification STRING,
            document_type STRING,
            not_verified_30 BOOLEAN,
            -- Cards
            card_number STRING,
            card_node_id INT,
            space_customer_number STRING,
            -- Flags
            test_account STRING,
            unsubscribe_flag INT,
            forbidden_actions_flag INT,
            trader_alert_flag INT,
            trader_alert STRING,
            reaffiliated STRING,
            fraud_tracking STRING,
            local_charge STRING,
            -- VIP
            vip_status STRING,
            vip_status_2 STRING,
            vip_level STRING,
            vip_manager STRING,
            -- Mexos
            mexos_advertiser STRING,
            mexos_acquisition_source STRING,
            mexos_btag STRING,
            mexos_profile_id STRING,
            mexos_player_code STRING,
            mexos_id1 STRING,
            mexos_id2 STRING,
            mexos_id3 STRING,
            mexos_id4 STRING,
            mexos_id5 STRING,
            mexos_id6 STRING,
            mexos_id7 STRING,
            mexos_id8 STRING,
            mexos_id9 STRING,
            -- Manager
            manager_dyn_id STRING,
            contact_dyn_id STRING,
            -- License change
            node_id_before_license_change INT,
            -- Promotions
            promo INT,
            promo_vip INT,
            -- Trader segments
            traders_segment_cust_segment_name STRING,
            traders_segment_inplay_delay STRING,
            traders_segment_allow_overask STRING,
            traders_segment_last_update TIMESTAMP,
            traders_segment_last_update_default TIMESTAMP,
            traders_segment_update_date TIMESTAMP,
            traders_segment_update_user STRING,
            -- Other
            segment STRING,
            own_network STRING,
            hashcode STRING,
            income_range STRING,
            terms_and_conditions_version STRING,
            limit_change_date TIMESTAMP,
            eligible_promo STRING,
            eligible_promo_vip STRING,
            -- Dimension table joins
            id_manager_online BIGINT,
            id_license BIGINT,
            src_license_id STRING,
            id_hall BIGINT,
            id_license_hall BIGINT,
            id_space_hall BIGINT,
            id_thirdparty_integration BIGINT,
            -- Audit
            deletion_date TIMESTAMP,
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
    
    log.info(f"Table {DST_FULL_TABLE_NAME_FINAL} ready")
    
except Exception as e:
    log.error(f"Error creating destination table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 8: Ejecutar MERGE en tabla destino

# COMMAND ----------

# Inicializar contador de eliminados
deleted_count = 0

try:
    log.info("Executing MERGE operation")
    
    # Check if there is data to process
    final_count = df_final.count()
    if final_count > 0:
        # Execute merge with schema evolution
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, 
            DST_FULL_TABLE_NAME_FINAL, 
            df_final, 
            LST_KEY_FINAL
        )
        
        log.info(f"Successfully merged {final_count} records into {DST_FULL_TABLE_NAME_FINAL}")
        
        # Calculate post-merge stats for audit
        stats = spark.sql(f"""
            SELECT 
                COUNT(*) as total_records,
                COUNT(CASE WHEN deletion_date IS NULL THEN 1 END) as active_records,
                COUNT(CASE WHEN deletion_date IS NOT NULL THEN 1 END) as deleted_records,
                COUNT(CASE WHEN DATE(insert_date) = CURRENT_DATE() AND deletion_date IS NULL THEN 1 END) as new_records_today,
                COUNT(CASE WHEN DATE(update_date) = CURRENT_DATE() AND DATE(insert_date) != CURRENT_DATE() AND deletion_date IS NULL THEN 1 END) as updated_records_today
            FROM {DST_FULL_TABLE_NAME_FINAL}
        """).collect()[0]
        
        total_records = stats['total_records']
        active_records = stats['active_records']
        deleted_records_total = stats['deleted_records']
        new_records = stats['new_records_today']
        updated_records = stats['updated_records_today']
        
        log.info(f"Total records in destination: {total_records}")
        log.info(f"Active records: {active_records}")
        log.info(f"Total soft deleted records: {deleted_records_total}")
        log.info(f"New records today: {new_records}")
        log.info(f"Updated records today: {updated_records}")
        
    else:
        log.warning("No records to merge")
        
except Exception as e:
    log.error(f"Error during MERGE operation: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 9: Gestión de clientes eliminados (SOFT DELETE)
# MAGIC

# COMMAND ----------

try:
    log.info("Detecting deleted clients")
    
    # Only proceed if all sources have data
    proceed_soft_delete = (record_count_codere > 0 and record_count_caba > 0 and record_count_playtech > 0)
    if not proceed_soft_delete:
        log.warning("Skipping soft delete: one or more sources are empty")
    else:
        df_final.createOrReplaceTempView("current_clients")
        
        # Compute clients to delete ONCE and store in temp view
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW clients_to_delete AS
            SELECT dim.id_customer
            FROM {DST_FULL_TABLE_NAME_FINAL} dim
            LEFT JOIN current_clients curr
                ON CAST(dim.source_code AS STRING) = CAST(curr.source_code AS STRING)
                AND dim.contact_id = curr.contact_id
            WHERE curr.source_code IS NULL
                AND dim.deletion_date IS NULL
                AND dim.id_customer > 0
        """)
        
        deleted_count = spark.sql("SELECT COUNT(*) as cnt FROM clients_to_delete").first().cnt
        
        if deleted_count > 0:
            log.info(f"Found {deleted_count} clients to mark as deleted")
            
            spark.sql(f"""
                UPDATE {DST_FULL_TABLE_NAME_FINAL}
                SET 
                    deletion_date = CURRENT_TIMESTAMP(),
                    client_status = 'Eliminado',
                    update_date = CURRENT_TIMESTAMP()
                WHERE id_customer IN (SELECT id_customer FROM clients_to_delete)
            """)
            
            log.info(f"Successfully marked {deleted_count} clients as deleted")
        else:
            log.info("No clients to mark as deleted")
        
        spark.sql("DROP VIEW IF EXISTS clients_to_delete")
        spark.sql("DROP VIEW IF EXISTS current_clients")
    
except Exception as e:
    log.error(f"Error during soft delete detection: {e}")
    log.warning("Continuing with remaining steps")

# COMMAND ----------

# MAGIC %md
# MAGIC ## PASO 10: Insertar registro DESCONOCIDO

# COMMAND ----------

try:
    log.info("Inserting DESCONOCIDO record")
    
    # Check if DESCONOCIDO record already exists
    exists = spark.sql(f"""
        SELECT COUNT(*) as cnt 
        FROM {DST_FULL_TABLE_NAME_FINAL} 
        WHERE id_customer = 0
    """).collect()[0]['cnt']
    
    if exists == 0:
        # Insert DESCONOCIDO record
        spark.sql(f"""
            INSERT INTO {DST_FULL_TABLE_NAME_FINAL} 
            (
                id_customer,
                id_system,
                system,
                provider_id,
                contact_id,
                partner_node_id,
                hall_node_id,
                customer_node_id,
                contact_name,
                node_type,
                cod_type,
                contact_type,
                contact_siebel_id,
                user,
                first_name,
                lastname,
                lastname2,
                gender,
                nif_nie,
                phone_mobile,
                nationality,
                birthdate,
                document_type,
                residence_country,
                province,
                city,
                postcode,
                address_1,
                status,
                registration_date,
                last_login_utc_date,
                registration_device,
                documentary_verification,
                source_code,
                hashcode,
                insert_date,
                update_date
            )
            VALUES (
                0,
                0,
                'DESCONOCIDO',
                'DESCONOCIDO',
                '00000000-0000-0000-0000-000000000000',
                0,
                0,
                0,
                'DESCONOCIDO',
                'DESCONOCIDO',
                0,
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                NULL,
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                'DESCONOCIDO',
                NULL,
                NULL,
                'DESCONOCIDO',
                'DESCONOCIDO',
                0,
                'DESCONOCIDO',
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
# MAGIC ## PASO 11: Limpieza y cierre

# COMMAND ----------

try:
    log.info("Cleaning up temporary views")
    
    # Drop temp views
    spark.sql("DROP VIEW IF EXISTS dim_clients_unified_temp")
    spark.sql("DROP VIEW IF EXISTS dim_clients_with_dims")
    
    log.info("Temporary views cleaned successfully")
    
except Exception as e:
    log.warning(f"Error cleaning temporary views: {e}")

# Resumen final
log.info("=" * 50)
log.info("PROCESS SUMMARY")
log.info("=" * 50)
log.info(f"Destination table: {DST_FULL_TABLE_NAME_FINAL}")
log.info(f"Process completed successfully")

# Cerrar log
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
