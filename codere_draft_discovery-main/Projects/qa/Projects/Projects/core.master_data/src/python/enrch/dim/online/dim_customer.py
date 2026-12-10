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
TABLE_CODERE_ID_CLIENTS = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.customer_codere_id"
TABLE_CABA_CLIENTS = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.customer_caba"
TABLE_PLAYTECH_CLIENTS = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.customer_playtech"

# TABLAS DIMS
TABLE_GESTOR = f"{CATALOG_PREFIX}enrch_products.online.dim_managers_online"
TABLE_LICENSE = f"{CATALOG_PREFIX}enrch_products.sportbook.dim_license"
TABLE_HALLS = f"{CATALOG_PREFIX}enrch_products.corporate.dim_hall" 

# PARÁMETROS DE DESTINO
DST_CATALOG = f"{CATALOG_PREFIX}enrch_products"
DST_SCHEMA = "online"

# Tabla destino final
DST_TABLE_FINAL = "dim_customer"
DST_FULL_TABLE_NAME_FINAL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE_FINAL}"

# Claves de negocio para el merge (ajustar según tu modelo de datos)
LST_KEY_FINAL = ['source_code', 'contact_id']

# (Sin checkpoints en este notebook de consolidación)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/enrch/aadd/{notebook_name}"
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

# try:
#     log.info("Unifying client data from all sources")
    
#     # Union with automatic handling of missing columns
#     # unionByName with allowMissingColumns=True adds NULLs where columns are missing
#     df_unified = df_codere_id.unionByName(df_caba, allowMissingColumns=True)\
#                              .unionByName(df_playtech, allowMissingColumns=True)
    
#     # Create temp view
#     df_unified.createOrReplaceTempView("dim_clients_unified_temp")
    
#     record_count_unified = df_unified.count()
#     log.info(f"Total unified records: {record_count_unified}")
#     log.info(f"  - From CODERE_ID: {record_count_codere}")
#     log.info(f"  - From CABA: {record_count_caba}")
#     log.info(f"  - From PLAYTECH: {record_count_playtech}")
    
#     # Mostrar esquema unificado para verificación
#     log.info("Unified schema columns count: " + str(len(df_unified.columns)))
    
# except Exception as e:
#     log.error(f"Error unifying client data: {e}")
#     raise e

# COMMAND ----------

from pyspark.sql.functions import col
from pyspark.sql.types import StringType

try:
    log.info("Unifying client data from all sources")
    
    # Castear todas las columnas a STRING en cada dataframe
    df_codere_str = df_codere_id.select([col(c).cast(StringType()).alias(c) for c in df_codere_id.columns])
    df_caba_str = df_caba.select([col(c).cast(StringType()).alias(c) for c in df_caba.columns])
    df_playtech_str = df_playtech.select([col(c).cast(StringType()).alias(c) for c in df_playtech.columns])
    
    # Ahora sí hacer union
    df_unified = df_codere_str.unionByName(df_caba_str, allowMissingColumns=True)\
                              .unionByName(df_playtech_str, allowMissingColumns=True)
    
    df_unified.createOrReplaceTempView("dim_clients_unified_temp")
    
    record_count_unified = df_unified.count()
    log.info(f"Total unified records: {record_count_unified}")
    
except Exception as e:
    log.error(f"Error unifying client data: {e}")
    raise e

# COMMAND ----------

df_unified.display()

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
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME_FINAL} (
            id_customer BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
            accept_alerts STRING,
            accept_email_marketing STRING,
            accept_promotional_email STRING,
            accept_phone_call STRING,
            accept_promotional_sms STRING,
            accept_communication_audit STRING,
            trader_alert STRING,
            trader_alert_flag STRING,
            area STRING,
            audit_insert_utc_date STRING,
            real_balance STRING,
            neighborhood STRING,
            bonus STRING,
            city STRING,
            cod_type STRING,
            bonus_code STRING,
            status_code STRING,
            postcode STRING,
            local_charge STRING,
            contact_dyn_id STRING,
            contact_id_pk STRING,
            contact_id STRING,
            contact_node_id STRING,
            contact_name STRING,
            contact_siebel_id STRING,
            test_account STRING,
            cuit STRING,
            sworn_statement STRING,
            department STRING,
            address_1 STRING,
            registration_device STRING,
            email STRING,
            status STRING,
            civil_status STRING,
            client_status STRING,
            status_code_2 STRING,
            account_status STRING,
            regulator_player_status STRING,
            reporting_status STRING,
            manager_assignment_date STRING,
            unsubscribe_date STRING,
            manager_unsubscribe_date STRING,
            license_change_date STRING,
            deletion_date STRING,
            document_expedition_date STRING,
            birthdate STRING,
            balance_update_utc_date STRING,
            auto_exclusion_utc_date STRING,
            status_change_utc_date STRING,
            load_utc_date STRING,
            creation_date STRING,
            login_utc_date STRING,
            modification_utc_date STRING,
            registration_date STRING,
            last_login_utc_date STRING,
            verification_utc_date STRING,
            unsubscribe_flag STRING,
            forbidden_actions_flag STRING,
            genbet_id STRING,
            gender STRING,
            manager_dyn_id STRING,
            id_license STRING,
            id_manager STRING,
            provider_id STRING,
            id_system STRING,
            bonus_amount STRING,
            insert_utc_date STRING,
            license_dynid STRING,
            license_name STRING,
            daily_deposit_limit STRING,
            monthly_deposit_limit STRING,
            weekly_deposit_limit STRING,
            spending_limit STRING,
            lost_limit STRING,
            session_time_limit STRING,
            mexos_advertiser STRING,
            mexos_acquisition_source STRING,
            mexos_btag STRING,
            mexos_id1 STRING,
            mexos_id2 STRING,
            mexos_id3 STRING,
            mexos_id4 STRING,
            mexos_id5 STRING,
            mexos_id6 STRING,
            mexos_id7 STRING,
            mexos_id8 STRING,
            mexos_id9 STRING,
            mexos_player_code STRING,
            mexos_profile_id STRING,
            account_status_reason STRING,
            municipality STRING,
            nationality STRING,
            nationality_iso STRING,
            nationality_iso2 STRING,
            nationality_ison STRING,
            nif_nie STRING,
            risk_level STRING,
            node_id_before_license_change STRING,
            node_type STRING,
            first_name STRING,
            full_name STRING,
            not_verified_30 STRING,
            space_customer_number STRING,
            card_number STRING,
            occupation STRING,
            country STRING,
            residence_country STRING,
            residence_country_iso STRING,
            residence_country_iso2 STRING,
            residence_country_ison STRING,
            partner_id STRING,
            partner_node_id STRING,
            partner_system_id STRING,
            pep STRING,
            pep_reason STRING,
            lastname STRING,
            promo STRING,
            promo_vip STRING,
            province STRING,
            status_change_reason STRING,
            status_reason STRING,
            reaffiliated STRING,
            own_network STRING,
            registered_from STRING,
            registered_from_value STRING,
            repet STRING,
            hall_dyn_css_id STRING,
            hall_node_id STRING,
            hall_name STRING,
            hall_system_id STRING,
            scoring_cpr STRING,
            scoring_cpr_name STRING,
            segment STRING,
            traders_segment_allow_overask STRING,
            traders_segment_cust_segment_name STRING,
            traders_segment_update_date STRING,
            traders_segment_inplay_delay STRING,
            traders_segment_last_update STRING,
            traders_segment_last_update_default STRING,
            traders_segment_update_user STRING,
            lastname2 STRING,
            fraud_tracking STRING,
            system STRING,
            source_code STRING,
            card_node_id STRING,
            tax_region_code STRING,
            phone_mobile STRING,
            phone_mobile_sms STRING,
            contact_type STRING,
            document_type STRING,
            update_utc_date TIMESTAMP,
            user STRING,
            risk_value STRING,
            documentary_verification STRING,
            vip_status STRING,
            vip_level STRING,
            vip_manager STRING,
            vip_status_2 STRING,
            hashcode STRING,
            insert_date STRING,
            update_date STRING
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

# try:
#     log.info("Creating destination table with identity column")
    
#     # Create table with identity column if not exists
#     spark.sql(f"""
#         CREATE TABLE IF NOT EXISTS {DST_FULL_TABLE_NAME_FINAL} (
#             id_customer BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1),
#             accept_alerts STRING,
#             accept_email_marketing STRING,
#             accept_promotional_email STRING,
#             accept_phone_call STRING,
#             accept_promotional_sms STRING,
#             accept_communication_audit BOOLEAN,
#             trader_alert STRING,
#             trader_alert_flag INT,
#             area STRING,
#             audit_insert_utc_date TIMESTAMP,
#             real_balance DECIMAL(19,4),
#             neighborhood STRING,
#             bonus STRING,
#             city STRING,
#             cod_type INT,
#             bonus_code STRING,
#             status_code INT,
#             postcode STRING,
#             local_charge STRING,
#             contact_dyn_id STRING,
#             contact_id_pk INT,
#             contact_id STRING,
#             contact_node_id INT,
#             contact_name STRING,
#             contact_siebel_id STRING,
#             test_account STRING,
#             cuit STRING,
#             sworn_statement BOOLEAN,
#             department STRING,
#             address_1 STRING,
#             registration_device STRING,
#             email STRING,
#             status STRING,
#             civil_status INT,
#             client_status STRING,
#             status_code_2 INT,
#             account_status STRING,
#             regulator_player_status STRING,
#             reporting_status STRING,
#             manager_assignment_date TIMESTAMP,
#             unsubscribe_date TIMESTAMP,
#             manager_unsubscribe_date TIMESTAMP,
#             license_change_date TIMESTAMP,
#             deletion_date TIMESTAMP,
#             document_expedition_date TIMESTAMP,
#             birthdate TIMESTAMP,
#             balance_update_utc_date TIMESTAMP,
#             auto_exclusion_utc_date TIMESTAMP,
#             status_change_utc_date TIMESTAMP,
#             load_utc_date TIMESTAMP,
#             creation_date TIMESTAMP,
#             login_utc_date TIMESTAMP,
#             modification_utc_date TIMESTAMP,
#             registration_date TIMESTAMP,
#             last_login_utc_date TIMESTAMP,
#             verification_utc_date TIMESTAMP,
#             unsubscribe_flag INT,
#             forbidden_actions_flag INT,
#             genbet_id BIGINT,
#             gender STRING,
#             manager_dyn_id STRING,
#             id_license BIGINT,
#             id_manager BIGINT,
#             provider_id STRING,
#             id_system INT,
#             bonus_amount DECIMAL(23,10),
#             insert_utc_date TIMESTAMP,
#             license_dynid STRING,
#             license_name STRING,
#             daily_deposit_limit DECIMAL(23,10),
#             monthly_deposit_limit DECIMAL(23,10),
#             weekly_deposit_limit DECIMAL(23,10),
#             spending_limit DECIMAL(18,2),
#             lost_limit DECIMAL(18,2),
#             session_time_limit INT,
#             mexos_advertiser STRING,
#             mexos_acquisition_source STRING,
#             mexos_btag STRING,
#             mexos_id1 STRING,
#             mexos_id2 STRING,
#             mexos_id3 STRING,
#             mexos_id4 STRING,
#             mexos_id5 STRING,
#             mexos_id6 STRING,
#             mexos_id7 STRING,
#             mexos_id8 STRING,
#             mexos_id9 STRING,
#             mexos_player_code STRING,
#             mexos_profile_id STRING,
#             account_status_reason STRING,
#             municipality STRING,
#             nationality STRING,
#             nationality_iso STRING,
#             nationality_iso2 STRING,
#             nationality_ison STRING,
#             nif_nie STRING,
#             risk_level INT,
#             node_id_before_license_change INT,
#             node_type STRING,
#             first_name STRING,
#             full_name STRING,
#             not_verified_30 BOOLEAN,
#             space_customer_number STRING,
#             card_number STRING,
#             occupation STRING,
#             country STRING,
#             residence_country STRING,
#             residence_country_iso STRING,
#             residence_country_iso2 STRING,
#             residence_country_ison STRING,
#             partner_id STRING,
#             partner_node_id INT,
#             partner_system_id INT,
#             pep STRING,
#             pep_reason STRING,
#             lastname STRING,
#             promo INT,
#             promo_vip INT,
#             province STRING,
#             status_change_reason STRING,
#             status_reason STRING,
#             reaffiliated STRING,
#             own_network STRING,
#             registered_from STRING,
#             registered_from_value INT,
#             repet STRING,
#             hall_dyn_css_id STRING,
#             hall_node_id INT,
#             hall_name STRING,
#             hall_system_id INT,
#             scoring_cpr INT,
#             scoring_cpr_name STRING,
#             segment STRING,
#             traders_segment_allow_overask STRING,
#             traders_segment_cust_segment_name STRING,
#             traders_segment_update_date TIMESTAMP,
#             traders_segment_inplay_delay STRING,
#             traders_segment_last_update TIMESTAMP,
#             traders_segment_last_update_default TIMESTAMP,
#             traders_segment_update_user INT,
#             lastname2 STRING,
#             fraud_tracking STRING,
#             system STRING,
#             source_code INT,
#             card_node_id INT,
#             tax_region_code STRING,
#             phone_mobile STRING,
#             phone_mobile_sms STRING,
#             contact_type STRING,
#             document_type STRING,
#             update_utc_date TIMESTAMP,
#             user STRING,
#             risk_value DECIMAL(23,10),
#             documentary_verification STRING,
#             vip_status STRING,
#             vip_level STRING,
#             vip_manager STRING,
#             vip_status_2 STRING,
#             hashcode STRING,
#             insert_date TIMESTAMP,
#             update_date TIMESTAMP
#         )
#         USING DELTA
#     """)
    
#     log.info(f"Table {DST_FULL_TABLE_NAME_FINAL} ready")
    
# except Exception as e:
#     log.error(f"Error creating destination table: {e}")
#     raise e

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
        
        deleted_clients = spark.sql(f"""
            SELECT 
                dim.id_customer,
                dim.contact_id,
                dim.source_code
            FROM {DST_FULL_TABLE_NAME_FINAL} dim
            LEFT JOIN current_clients curr
                ON dim.source_code = curr.source_code
                AND dim.contact_id = curr.contact_id
            WHERE curr.source_code IS NULL
                AND dim.deletion_date IS NULL
                AND dim.id_customer > 0
        """)
        
        deleted_count = deleted_clients.count()
        
        if deleted_count > 0:
            log.info(f"Found {deleted_count} clients to mark as deleted")
            
            spark.sql(f"""
                UPDATE {DST_FULL_TABLE_NAME_FINAL}
                SET 
                    deletion_date = CURRENT_TIMESTAMP(),
                    client_status = 'Eliminado',
                    update_date = CURRENT_TIMESTAMP()
                WHERE id_customer IN (
                    SELECT dim.id_customer
                    FROM {DST_FULL_TABLE_NAME_FINAL} dim
                    LEFT JOIN current_clients curr
                        ON dim.source_code = curr.source_code
                        AND dim.contact_id = curr.contact_id
                    WHERE curr.source_code IS NULL
                        AND dim.deletion_date IS NULL
                        AND dim.id_customer > 0
                )
            """)
            
            log.info(f"Successfully marked {deleted_count} clients as deleted")
        else:
            log.info("No clients to mark as deleted")
        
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
                contact_node_id,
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
