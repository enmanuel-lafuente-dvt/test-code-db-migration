# Databricks notebook source
# MAGIC %md
# MAGIC ## MIGRATION: `dimensiones.Contacto` → `dim_customer`
# MAGIC
# MAGIC **Origen:** `pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.Contacto`
# MAGIC
# MAGIC **Destino:** `{CATALOG_PREFIX}gold_products.online.dim_customer`
# MAGIC
# MAGIC **Tipo:** ONE-TIME copy-paste directo. Sin joins, sin logica de negocio.
# MAGIC
# MAGIC **Merge keys:** `['src_id']`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import col
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parameters configuration

# COMMAND ----------

# Origen LHF
SRC_CATALOG = "pr_lhf_bitabular_database_windows_net_coderebi"
SRC_SCHEMA = "dimensiones"
SRC_TABLE = "Contacto"
SRC_FULL = f"{SRC_CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"

# Destino Databricks
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = "dim_customer"
DST_FULL = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Merge keys
LST_KEY = ['contact_id']

# Mapeo: {campo_origen_LHF: (campo_destino, tipo_cast)}
# NOTA: Los campos marcados como ELIMINAR en el mapping no se incluyen en COLUMN_MAPPING.
# NOTA: Del duplicado VipEstado/VipStatus, solo se mapea VipEstado -> is_vip_status.
COLUMN_MAPPING = {
    "EstadoCuenta":                              ("account_status",                          "string"),
    "MotivoEstadoCuenta":                        ("account_status_reason",                   "string"),
    "Area":                                      ("area",                                    "string"),
    "FechaActualizacionBalance":               ("balance_update_utc_date",                 "timestamp"),
    "FechaNacimiento":                           ("birthdate",                               "timestamp"),
    "Bonificacion":                              ("bonus",                                   "string"),
    "NumeroTarjeta":                             ("card_number",                             "string"),
    "Ciudad":                                    ("city",                                    "string"),
    "CodigoBono":                                ("bonus_code",                              "string"),
    "NIF-NIE":                                   ("nif_nie",                                 "string"),
    "NacionalidadISO":                           ("nationality_iso",                         "string"),
    "NacionalidadISO2":                          ("nationality_iso2",                        "string"),
    "CodTipo":                                   ("cod_type",                                "int"),
    "PaisResidenciaISO":                         ("residence_country_iso",                   "string"),
    "PaisResidenciaISO2":                        ("residence_country_iso2",                  "string"),
    "ContactoNombre":                            ("contact_name",                            "string"),
    "ContactoNodoId":                            ("customer_node_id",                        "int"),
    "TipoContacto":                              ("contact_type",                            "string"),
    "Pais":                                      ("country",                                 "string"),
    "PaisResidencia":                            ("residence_country",                       "string"),
    "FechaUtcCreacion":                          ("creation_date",                           "timestamp"),
    "CUIT":                                      ("cuit",                                    "string"),
    "TarjetaNodoId":                             ("card_node_id",                            "int"),
    "LimiteDepositoDia":                         ("daily_deposit_limit",                     "decimal(23,10)"),
    "FechaExpedicionDocumento":                  ("document_expedition_date",                "timestamp"),
    "VerificacionDocumental":                    ("documentary_verification",                "string"),
    "Email":                                     ("email",                                   "string"),
    "EstadoCivil":                               ("civil_status",                            "int"),
    "Nombre":                                    ("first_name",                              "string"),
    "NombreCompleto":                            ("full_name",                               "string"),
    "GenBetId":                                  ("genbet_id",                               "bigint"),
    "Genero":                                    ("gender",                                  "string"),
    "SalaNodoId":                                ("hall_node_id",                            "int"),
    "IdSistema":                                 ("id_system",                               "int"),
    "InsertUtcDate":                             ("insert_utc_date",                         "timestamp"),
    "AceptaAlertasAplicacion":                   ("accept_alerts",                           "string"),
    "AceptacionComunicacionesAuditoria":          ("accept_communication_audit",              "boolean"),
    "AceptaEmailMarketing":                      ("accept_email_marketing",                  "string"),
    "AceptaEmailPromocionales":                  ("accept_promotional_email",                "string"),
    "ForbidenActionsFlag":                       ("forbidden_actions_flag",                  "int"),
    "SeguimientoFraude":                         ("fraud_tracking",                          "string"),
    "FlagBaja":                                  ("unsubscribe_flag",                        "int"),
    "AceptaLlamadaTelefonica":                   ("accept_phone_call",                       "string"),
    "CobroEnLocal":                              ("local_charge",                            "string"),
    "AceptaSMSPromocionales":                    ("accept_promotional_sms",                  "string"),
    "DeclaracionJurada":                         ("sworn_statement",                         "boolean"),
    "CuentaTest":                                ("test_account",                            "string"),
    "AlertaTraderFlag":                          ("trader_alert_flag",                       "int"),
    "VipLevel":                                  ("vip_level",                               "string"),
    "VipManager":                                ("vip_manager",                             "string"),
    "VipEstado":                                 ("vip_state",                              "string"),
    "VipStatus":                                     ("vip_status",                                  "string"),
    "Ocupacion":                                 ("occupation",                              "string"),
    "PrimerApellido":                            ("lastname",                                "string"),
    "FechaBaja":                                 ("unsubscribe_date",                        "timestamp"),
    "FechaCambioLicencia":                       ("license_change_date",                     "timestamp"),
    "FechaUtcCarga":                             ("fecha_utc_carga",                         "string"),
    "LimitePerdida":                             ("lost_limit",                              "string"),
    "FechaAsignacionGestor":                     ("manager_assignment_date",                 "timestamp"),
    "FechaBajaGestor":                           ("manager_unsubscribe_date",                "timestamp"),
    "MexosAquisitionSource":                     ("mexos_acquisition_source",                "string"),
    "MexosAdvertiser":                           ("mexos_advertiser",                        "string"),
    "MexosBTAG":                                 ("mexos_btag",                              "string"),
    "MexosID1":                                  ("mexos_id1",                               "string"),
    "MexosID2":                                  ("mexos_id2",                               "string"),
    "MexosID3":                                  ("mexos_id3",                               "string"),
    "MexosID4":                                  ("mexos_id4",                               "string"),
    "MexosID5":                                  ("mexos_id5",                               "string"),
    "MexosID6":                                  ("mexos_id6",                               "string"),
    "MexosID7":                                  ("mexos_id7",                               "string"),
    "MexosID8":                                  ("mexos_id8",                               "string"),
    "MexosID9":                                  ("mexos_id9",                               "string"),
    "MexosPlayerCode":                           ("mexos_player_code",                       "string"),
    "MexosProfileID":                            ("mexos_profile_id",                        "string"),
    "FechaUtcModificacion":                      ("modification_utc_date",                   "timestamp"),
    "LimiteDepositoMes":                         ("monthly_deposit_limit",                   "decimal(23,10)"),
    "Nacionalidad":                              ("nationality",                             "string"),
    "NodoIdAntesCambioLicencia":                 ("node_id_before_license_change",           "int"),
    "NodoTipo":                                  ("node_type",                               "string"),
    "Noverificado30":                            ("not_verified_30",                         "boolean"),
    "NacionalidadISON":                          ("nationality_ison",                        "string"),
    "PaisResidenciaISON":                        ("residence_country_ison",                  "string"),
    "ScoringCpr":                                ("scoring_cpr",                             "int"),
    "RedPropia":                                 ("own_network",                             "string"),
    "IdPartner":                                 ("license_system_id",                       "string"),
    "PartnerNodoId":                             ("license_node_id",                         "int"),
    "PEP":                                       ("pep",                                     "string"),
    "PEP_Motivo":                                ("pep_reason",                              "string"),
    "Direccion":                                 ("address_1",                               "string"),
    "TelefonoMovil":                             ("phone_mobile",                            "string"),
    "TelefonoMovilSMS":                          ("phone_mobile_sms",                        "string"),
    "CodigoPostal":                              ("postcode",                                "string"),
    # "promo":                                     ("promo",                                   "int"),
    # "promoVIP":                                  ("promo_vip",                               "int"),
    "Provincia":                                 ("province",                                "string"),
    "Reafiliado":                                ("reaffiliated",                            "string"),
    "BalanceReal":                               ("real_balance",                            "decimal(19,4)"),
    "FechaUtcRegistro":                          ("registration_date",                       "timestamp"),
    "DispositivoRegistro":                       ("registration_device",                     "string"),
    "EstadoJugadorRegulador":                    ("regulator_player_status",                 "string"),
    "RePET":                                     ("repet",                                   "string"),
    "EstadoReporting":                           ("reporting_status",                        "string"),
    "NivelRiesgo":                               ("risk_level",                              "int"),
    "ValorRiesgo":                               ("risk_value",                              "decimal(23,10)"),
    "ScoringCpr_Name":                           ("scoring_cpr_name",                        "string"),
    "SegundoApellido":                           ("lastname2",                               "string"),
    "Segmento":                                  ("segment",                                 "string"),
    "FechaUtcAutoExclusion":                     ("auto_exclusion_utc_date",                 "timestamp"),
    "LimiteTiempoSesion":                        ("session_time_limit",                      "int"),
    "SourceCode":                                ("source_code",                             "int"),
    "NumeroClienteSpace":                        ("space_customer_number",                   "string"),
    "LimiteGasto":                               ("spending_limit",                          "decimal(18,2)"),
    "ContactoIdPK":                               ("contact_id",                              "string"),
    "ContactoSiebelId":                          ("contact_siebel_id",                       "string"),
    "Municipio":                                 ("municipality",                              "string"),
    "Departamento":                              ("department",                              "string"),
    "Estado":                                    ("status",                                  "string"),
    "FechaUtcCambioEstado":                      ("status_change_utc_date",                  "timestamp"),
    "RazonCambioEstado":                         ("status_change_reason",                    "string"),
    "RazonEstado":                               ("status_reason",                           "string"),
    "Barrio":                                    ("neighborhood",                            "string"),
    "Sistema":                                   ("system",                                  "string"),
    "TaxRegionCode":                             ("tax_region_code",                         "string"),
    "AlertaTrader":                              ("trader_alert",                            "string"),
    "SegmentoTradersAllowOverask":               ("traders_segment_allow_overask",           "string"),
    "SegmentoTradersCustSegmentName":            ("traders_segment_cust_segment_name",       "string"),
    "SegmentoTradersLastUpdate":                 ("traders_segment_last_update",             "timestamp"),
    "SegmentoTradersLastUpdateDefault":          ("traders_segment_last_update_default",     "timestamp"),
    "SegmentoTradersFechaActualizacionSegmento": ("traders_segment_update_date",             "timestamp"),
    "SegmentoTradersUsuarioActualizacionSegmento": ("traders_segment_update_user",           "string"),
    "TipoDocumento":                             ("document_type",                           "string"),
    "Usuario":                                   ("user",                                    "string"),
    # "FechaUtcVerificacion":                      ("verification_utc_date",                   "timestamp"),
    "LimiteDepositoSemana":                      ("weekly_deposit_limit",                    "decimal(23,10)"),
    "CantidadCobros":                            ("cantidad_cobros",                          "string"),
    "CantidadDepositos":                         ("cantidad_depositos",                       "string"),
    "CodigoEstado":                              ("status_code",                             "int"),
    "ContactoId":                                ("contact_dyn_id",                          "string"),
    "Detalle1PerfilTraders":                     ("detalle1_perfil_traders",                  "string"),
    "Detalle2PerfilTraders":                     ("detalle2_perfil_traders",                  "string"),
    "DiasActivos":                               ("dias_activos",                             "string"),
    "DiasDesdeActualizadoTraders":               ("dias_desde_actualizado_traders",           "string"),
    "ElegibleProm":                              ("eligible_promo",                            "string"),
    "ElegiblePromVIP":                           ("eligible_promo_vip",                        "string"),
    "ExternalPlayerID":                          ("external_player_id",                       "string"),
    "FechaAutoExclusion":                        ("fecha_auto_exclusion",                     "string"),
    "FechaCambioLimite":                         ("limit_change_date",                      "string"),
    "FechaPerfilDinamicoTraders":                ("fecha_perfil_dinamico_traders",            "string"),
    "FechaPerfilTraders":                        ("fecha_perfil_traders",                     "string"),
    "FechaPrimerDeposito":                       ("fecha_primer_deposito",                    "string"),
    "FechaPrimerLogin":                          ("login_utc_date",                          "string"),
    "FechaPrimerP13Traders":                     ("fecha_primer_p13_traders",                 "string"),
    "FechaPrimerPerfilTraders":                  ("fecha_primer_perfil_traders",              "string"),
    "FechaRegistro":                             ("fecha_registro",                           "string"),
    "FechaUltimaApuesta":                        ("fecha_ultima_apuesta",                     "string"),
    "FechaUltimoCobroSala":                      ("fecha_ultimo_cobro_sala",                  "string"),
    "FechaUltimoDeposito":                       ("fecha_ultimo_deposito",                    "string"),
    "FechaUltimoDepositoSala":                   ("fecha_ultimo_deposito_sala",               "string"),
    "FechaUltimoLogin":                          ("last_login_utc_date",                       "string"),
    "FechaVerificacion":                         ("fecha_verificacion",                       "string"),
    "HASH_CODE_TYPE1":                           ("hash_code_type1",                          "string"),
    "HistoriaPerfilDinamicoTraders":             ("historia_perfil_dinamico_traders",         "string"),
    "IdContacto":                                ("id_contacto",                              "string"),
    "IdGestor":                                  ("id_gestor",                                "string"),
    "IdPartner":                                 ("id_license",                              "bigint"),
    "IdProveedor":                               ("provider_id",                             "string"),
    "IdSala":                                    ("id_hall",                                  "bigint"),
    "incomerange":                               ("income_range",                              "string"),
    "InformacionPerfilTraders":                  ("informacion_perfil_traders",               "string"),
    "InfoTraders":                               ("info_traders",                             "string"),
    "MicroPTraders":                             ("micro_p_traders",                          "string"),
    "NumeroDepositos":                           ("numero_depositos",                         "string"),
    "Partner":                                   ("partner",                                  "string"),
    "PartnerDynId":                              ("partner_dyn_id",                           "string"),
    "PerfilDinamicoTraders":                     ("perfil_dinamico_traders",                  "string"),
    "PerfilTraders":                             ("perfil_traders",                           "string"),
    "PlayerInternalCode":                        ("player_internal_code",                     "string"),
    "PrimerPerfilTraders":                       ("primer_perfil_traders",                    "string"),
    "PromoTraders":                              ("promo_traders",                            "string"),
    "RegistroDesde":                             ("registered_from",                         "string"),
    "Riesgo":                                    ("riesgo",                                   "string"),
    "SalaDynId":                                 ("hall_dyn_id",                              "string"),
    "Score":                                     ("score",                                    "string"),
    "SegmentosHistoricosTraders":                ("segmentos_historicos_traders",             "string"),
    "SegmentoTradersInplayDelay":                ("traders_segment_inplay_delay",             "string"),
    "SoloUnPerfilTraders":                       ("solo_un_perfil_traders",                   "string"),
    "termsandconditionsversion":                 ("terms_and_conditions_version",                 "string"),
    "TotalApostado":                             ("total_apostado",                           "string"),
    "TotalPremiado":                             ("total_premiado",                           "string"),
    "TotalPremiadoFreebet":                      ("total_premiado_freebet",                   "string"),
    "UpdateUtcDate":                             ("update_utc_date",                          "string"),
    "Yield":                                     ("yield",                                    "string"),
    "Yield30Dias":                               ("yield30_dias",                             "string"),
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logs configuration

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/dim/online/migration"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START MIGRATION - dimensiones.Contacto -> dim_customer ##")

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 1: Leer datos desde LHF

# COMMAND ----------

spark.sql(f""" drop table if exists {DST_FULL}""")

# COMMAND ----------

try:
    log.info(f"Reading from LHF: {SRC_FULL}")

    df_source = spark.table(SRC_FULL)
    count_source = df_source.count()

    log.info(f"Records in source: {count_source}")
    log.info(f"Columns in source: {df_source.columns}")
    display(df_source.limit(5))

except Exception as e:
    log.error(f"ERROR reading from LHF: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 2: Crear tabla destino si no existe
# MAGIC
# MAGIC NOTA: Esta tabla tiene ~150 columnas. La creacion se hace dinamicamente desde COLUMN_MAPPING.

# COMMAND ----------

try:
    log.info(f"START - Creating target table if not exists: {DST_FULL}")

    # Generar DDL dinamicamente desde COLUMN_MAPPING
    ddl_columns = []
    for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
        ddl_columns.append(f"    {dst_col} {dtype.upper()}")
    
    # Campos de auditoría y control
    ddl_columns.append("    insert_date TIMESTAMP")
    ddl_columns.append("    update_date TIMESTAMP")
    ddl_columns.append("    hashcode STRING")           # Campo adicional 1
    ddl_columns.append("    insert_time TIMESTAMP")     # Campo adicional 2
    ddl_columns.append("    update_time TIMESTAMP")     # Campo adicional 3
    
    ddl_columns_str = ",\n".join(ddl_columns)

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DST_FULL} (
{ddl_columns_str}
        )
        USING DELTA
        CLUSTER BY AUTO
        TBLPROPERTIES (
            delta.enableChangeDataFeed = false,
            delta.autoOptimize.optimizeWrite = true,
            delta.autoOptimize.autoCompact = true
        )
    """)

    log.info("Target table structure verified")

except Exception as e:
    log.error(f"Error creating target table: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 3: Mapear columnas y aplicar type cast
# MAGIC
# MAGIC NOTA: Los siguientes campos estan marcados como ELIMINAR en el mapping pero no se incluyen en COLUMN_MAPPING (no se mapean):
# MAGIC - `AuditInsertUtcDate`
# MAGIC - `ContactoId`
# MAGIC - `insert_date`
# MAGIC - `IdProveedor`
# MAGIC - `FechaUtcUltimoLogin`
# MAGIC - `update_date`
# MAGIC - `UpdateUtcDate`
# MAGIC
# MAGIC NOTA: Del duplicado `VipEstado`/`VipStatus`:
# MAGIC   - `VipEstado` se mapea via COLUMN_MAPPING -> `vip_status`
# MAGIC   - `VipStatus` se mapea manualmente con withColumn -> `vip_status_2`
# MAGIC
# MAGIC NOTA: El campo `SegmentoTradersInplayDelay` esta marcado como "Otra tabla" en el mapping y no se incluye.

# COMMAND ----------

try:
    log.info("START - Mapping columns and type casting")

    df_mapped = df_source
    for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
        df_mapped = df_mapped.withColumn(dst_col, col(src_col).cast(dtype))

    # # Duplicate: VipStatus -> vip_status_2 (VipEstado already mapped to vip_status)
    # df_mapped = df_mapped.withColumn("vip_status_2", col("VipStatus").cast("string"))

    dst_columns = [v[0] for v in COLUMN_MAPPING.values()] #+ ["vip_status_2"]
    df_final = df_mapped.select(dst_columns)

    log.info(f"Columns mapped: {len(dst_columns)}")
    display(df_final.limit(5))

except Exception as e:
    log.error(f"ERROR mapping columns: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 4: INSERT directo preservando IDs originales
# MAGIC
# MAGIC Se usa `INSERT ... WHERE NOT EXISTS` en lugar de MERGE porque Delta
# MAGIC no permite UPDATE sobre columnas IDENTITY.
# MAGIC
# MAGIC Esto preserva los `contact_id` originales de LHF y solo inserta
# MAGIC registros nuevos (los que no existen con las mismas merge keys).

# COMMAND ----------

try:
    log.info(f"START - Adding audit columns")

    df_audit = functions_delta.add_audit_columns(spark, df_final)

    # Registrar como temp view para el INSERT
    df_audit.createOrReplaceTempView("src_migration")

    log.info(f"Audit columns added. Inserting new records into {DST_FULL}")

    if count_source > 0:
        where_clause = " AND ".join([f"t.{k} = s.{k}" for k in LST_KEY])
        insert_cols = ", ".join(df_audit.columns)

        spark.sql(f"""
            INSERT INTO {DST_FULL} ({insert_cols})
            SELECT s.*
            FROM src_migration s
            WHERE NOT EXISTS (
                SELECT 1
                FROM {DST_FULL} t
                WHERE {where_clause}
            )
        """)

        inserted = spark.sql(f"""
            SELECT COUNT(*) as cnt FROM {DST_FULL}
        """).collect()[0]['cnt']

        log.info(f"Insert completed. Total records in target: {inserted}")
    else:
        log.warning("No records to insert")

    spark.sql("DROP VIEW IF EXISTS src_migration")

except Exception as e:
    log.error(f"ERROR in insert: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## CELL 6: Validacion post-migracion

# COMMAND ----------

# MAGIC %run ./validation_migration

# COMMAND ----------

run_validation(spark, log, df_source, DST_FULL, LST_KEY, COLUMN_MAPPING)

# COMMAND ----------

log.info("## MIGRATION COMPLETED SUCCESSFULLY ##")
log.close()
