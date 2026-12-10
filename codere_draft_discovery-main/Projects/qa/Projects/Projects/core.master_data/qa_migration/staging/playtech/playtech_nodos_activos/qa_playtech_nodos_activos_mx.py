# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # QA Playtech Nodos Activos MX
# MAGIC Validacion de migracion LHF to Databricks Silver Staging.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 2-PKs duplicadas | 3-Conciliacion IDs | 4-Mismatch is_test | 5-Solo origen | 6-Solo destino | 7-Hash comparativo
# MAGIC
# MAGIC Join key: cust_casino_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

T_ORIG = "pr_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico"
T_DEST = "pr_silver_staging.playtech.playtech_actives_nodes_mx"
PK_ORIG = "CustCasinoId"
PK_DEST = "cust_casino_id"

# Filtro de fecha opcional. Dejar None para snapshot completo (sin filtro).
# Ejemplo: FI_GLOBAL = "2022-01-01" / FF_GLOBAL = "2025-12-31"
FI_GLOBAL = '2022-01-01'
FF_GLOBAL = '2026-06-01'

_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_03_nuevos_codigos_validacion/qa_migration/staging/playtech/playtech_nodos_activos"

# Construir cláusulas WHERE de fecha reutilizables
if FI_GLOBAL and FF_GLOBAL:
    _orig_date = f"o.CasinoCreationUtcDate >= '{FI_GLOBAL}' AND o.CasinoCreationUtcDate < '{FF_GLOBAL}'"
    _dest_date = f"d.casino_creation_utc_date >= '{FI_GLOBAL}' AND d.casino_creation_utc_date < '{FF_GLOBAL}'"
    _orig_where = f"WHERE CasinoCreationUtcDate >= '{FI_GLOBAL}' AND CasinoCreationUtcDate < '{FF_GLOBAL}'"
    _dest_where = f"WHERE casino_creation_utc_date >= '{FI_GLOBAL}' AND casino_creation_utc_date < '{FF_GLOBAL}'"
    _INTERVALO = (FI_GLOBAL, FF_GLOBAL)
elif FI_GLOBAL:
    _orig_date = f"o.CasinoCreationUtcDate >= '{FI_GLOBAL}'"
    _dest_date = f"d.casino_creation_utc_date >= '{FI_GLOBAL}'"
    _orig_where = f"WHERE CasinoCreationUtcDate >= '{FI_GLOBAL}'"
    _dest_where = f"WHERE casino_creation_utc_date >= '{FI_GLOBAL}'"
    _INTERVALO = (FI_GLOBAL, "open")
elif FF_GLOBAL:
    _orig_date = f"o.CasinoCreationUtcDate < '{FF_GLOBAL}'"
    _dest_date = f"d.casino_creation_utc_date < '{FF_GLOBAL}'"
    _orig_where = f"WHERE CasinoCreationUtcDate < '{FF_GLOBAL}'"
    _dest_where = f"WHERE casino_creation_utc_date < '{FF_GLOBAL}'"
    _INTERVALO = ("start", FF_GLOBAL)
else:
    _orig_date = "1=1"
    _dest_date = "1=1"
    _orig_where = ""
    _dest_where = ""
    _INTERVALO = ("snapshot", "snapshot")

# 21 campos con mapeo directo 1:1 LHF -> destino (excluyendo PK, auditoria y hashcode)
CAMPOS_HASH = [
    ("CustBetId",              "cust_bet_id"),
    ("Username",               "username"),
    ("CasinoCode",             "casino_code"),
    ("CasinoName",             "casino_name"),
    ("IsTest",                 "is_test"),
    ("CasinoCreationUtcDate",  "casino_creation_utc_date"),
    ("GenBetCreationUtcDate",  "genbet_creation_utc_date"),
    ("ContactoSiebelId",       "contact_siebel_id"),
    ("CardNumber",             "card_number"),
    ("ContactoCdrId",          "customer_cdrid"),
    ("ContactoNodoId",         "customer_node_id"),
    ("ContactoSistemaId",      "customer_system_id"),
    ("PartnerDynId",           "src_license_id"),
    ("PartnerNodoId",          "license_node_id"),
    ("PartnerSistemaId",       "license_system_id"),
    ("MexosPlayerCode",        "mexos_player_code"),
    ("IdProveedor",            "provider_id"),
    ("BgtCreationDate",        "creation_date"),
    ("SalaNodoId",             "hall_node_id"),
    ("SalaSistemaId",          "hall_system_id"),
    ("NodoNombre",             "node_name"),
]

print(f"QA Playtech Nodos Activos MX | Origen: {T_ORIG} | Destino: {T_DEST}")
print(f"Campos hash: {len(CAMPOS_HASH)} | Filtro: {_INTERVALO[0]} → {_INTERVALO[1]}")

# COMMAND ----------

_CKPT_PATH = f"{_BASE_PATH}/checkpoint_nodos_activos.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(_CKPT_PATH, titulo="QA Playtech Nodos Activos MX", tabla=T_DEST) or
    QaHtmlReport(titulo="QA Playtech Nodos Activos MX", tabla=T_DEST)
)
reporte.set_checkpoint(_CKPT_PATH)

_LIC = "Mexico"

if _INTERVALO in reporte.get_completed_intervals():
    print(f"⏭️ QA ya completado — saltando. Usa reset_checkpoint() para reejecutar.")
else:
    print("QaHtmlReport listo — iniciando snapshot único")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pruebas

# COMMAND ----------

fi, ff = _INTERVALO
reporte.add_intervalo_inicio(fi, ff)

# --- 1. VOLUMETRIA ---
print("1. Volumetría")
df1 = spark.sql(f"""
    SELECT '{_LIC}' licencia,
           (SELECT COUNT(*) FROM {T_ORIG} {_orig_where}) AS total_origen,
           (SELECT COUNT(*) FROM {T_DEST} {_dest_where}) AS total_destino,
           (SELECT COUNT(DISTINCT {PK_ORIG}) FROM {T_ORIG} {_orig_where}) AS ids_distintos_origen,
           (SELECT COUNT(DISTINCT {PK_DEST}) FROM {T_DEST} {_dest_where}) AS ids_distintos_destino,
           (SELECT COUNT(*) FROM {T_ORIG} o LEFT ANTI JOIN {T_DEST} d ON o.{PK_ORIG} = d.{PK_DEST} WHERE {_orig_date}) AS solo_origen,
           (SELECT COUNT(*) FROM {T_DEST} d LEFT ANTI JOIN {T_ORIG} o ON d.{PK_DEST} = o.{PK_ORIG} WHERE {_dest_date}) AS solo_destino
""")
display(df1)
reporte.add_volumetria(_LIC, df1)

# --- 1b. VOLUMETRIA TEST / NO-TEST ---
print("1b. Volumetría test / no-test")
_dt_filter = f"dt >= '{FI_GLOBAL}'" if FI_GLOBAL and not FF_GLOBAL else \
             f"dt < '{FF_GLOBAL}'" if FF_GLOBAL and not FI_GLOBAL else \
             f"dt >= '{FI_GLOBAL}' AND dt < '{FF_GLOBAL}'" if FI_GLOBAL and FF_GLOBAL else "1=1"

df1b = spark.sql(f"""
    SELECT '{_LIC}' licencia,
           SUM(CASE WHEN IsTest = 1 THEN 1 ELSE 0 END) AS test_origen,
           SUM(CASE WHEN IsTest = 0 THEN 1 ELSE 0 END) AS no_test_origen,
           SUM(CASE WHEN is_test = 1 THEN 1 ELSE 0 END) AS test_destino,
           SUM(CASE WHEN is_test = 0 THEN 1 ELSE 0 END) AS no_test_destino
    FROM (
        SELECT IsTest, NULL AS is_test, CasinoCreationUtcDate AS dt FROM {T_ORIG}
        UNION ALL
        SELECT NULL AS IsTest, is_test, casino_creation_utc_date AS dt FROM {T_DEST}
    )
    WHERE {_dt_filter}
""")
display(df1b)

# --- 2. PKs DUPLICADAS ---
print("2. PKs duplicadas")
df2 = spark.sql(f"""
    WITH dup_o AS (
        SELECT {PK_ORIG} AS id, COUNT(*) AS dup_orig
        FROM {T_ORIG} {_orig_where}
        GROUP BY {PK_ORIG}
        HAVING COUNT(*) > 1
    ),
    dup_d AS (
        SELECT {PK_DEST} AS id, COUNT(*) AS dup_dest
        FROM {T_DEST} {_dest_where}
        GROUP BY {PK_DEST}
        HAVING COUNT(*) > 1
    )
    SELECT '{_LIC}' licencia,
           (SELECT COUNT(*) FROM dup_o) AS dup_orig,
           (SELECT COUNT(*) FROM dup_d) AS dup_dest
""")
display(df2)
reporte.add_duplicados(_LIC, df2)

# --- 3. CONCILIACION IDs ---
print("3. Conciliación IDs")
df3 = spark.sql(f"""
    WITH o AS (SELECT DISTINCT {PK_ORIG} AS id FROM {T_ORIG} {_orig_where}),
         d AS (SELECT DISTINCT {PK_DEST} AS id FROM {T_DEST} {_dest_where})
    SELECT '{_LIC}' licencia,
           (SELECT COUNT(*) FROM o) AS ids_origen,
           (SELECT COUNT(*) FROM d) AS ids_destino,
           (SELECT COUNT(*) FROM o INNER JOIN d ON o.id = d.id) AS en_ambos,
           (SELECT COUNT(*) FROM o LEFT ANTI JOIN d ON o.id = d.id) AS solo_origen,
           (SELECT COUNT(*) FROM d LEFT ANTI JOIN o ON d.id = o.id) AS solo_destino
""")
display(df3)

# --- 4. MISMATCH is_test ---
print("4. Mismatch is_test")
df4 = spark.sql(f"""
    SELECT '{_LIC}' licencia,
           d.{PK_DEST} AS id,
           d.is_test AS is_test_destino,
           o.IsTest AS is_test_origen
    FROM {T_DEST} d
    INNER JOIN {T_ORIG} o ON d.{PK_DEST} = o.{PK_ORIG}
    WHERE d.is_test <> o.IsTest AND {_dest_date} AND {_orig_date}
    LIMIT 500
""")
display(df4)

# --- 5. MUESTRA SOLO EN ORIGEN ---
print("5. Muestra solo en origen")
df5 = spark.sql(f"""
    SELECT o.{PK_ORIG}, o.CustBetId, o.Username, o.CasinoName, o.IsTest,
           o.CasinoCreationUtcDate
    FROM {T_ORIG} o
    LEFT ANTI JOIN {T_DEST} d ON o.{PK_ORIG} = d.{PK_DEST}
    WHERE {_orig_date}
    LIMIT 20
""")
display(df5)
reporte.add_muestra_orig(_LIC, df5)

# --- 6. MUESTRA SOLO EN DESTINO ---
print("6. Muestra solo en destino")
df6 = spark.sql(f"""
    SELECT d.{PK_DEST}, d.cust_bet_id, d.username, d.casino_name, d.is_test,
           d.casino_creation_utc_date
    FROM {T_DEST} d
    LEFT ANTI JOIN {T_ORIG} o ON d.{PK_DEST} = o.{PK_ORIG}
    WHERE {_dest_date}
    LIMIT 20
""")
display(df6)
reporte.add_muestra_dest(_LIC, df6)

# --- 7. HASH COMPARATIVO POR FILA (PKs coincidentes) ---
print("7. Hash comparativo")

_hash_origen_expr = ", ".join([
    f"coalesce(cast(o.{lhf_col} as string), '')" for lhf_col, _ in CAMPOS_HASH
])
_hash_dest_expr = ", ".join([
    f"coalesce(cast(d.{dest_col} as string), '')" for _, dest_col in CAMPOS_HASH
])

df7 = spark.sql(f"""
    WITH matched AS (
        SELECT
            sha2(concat_ws('|', {_hash_origen_expr}), 256) AS hash_origen,
            sha2(concat_ws('|', {_hash_dest_expr}), 256) AS hash_destino
        FROM {T_ORIG} o
        INNER JOIN {T_DEST} d ON o.{PK_ORIG} = d.{PK_DEST}
        WHERE {_orig_date} AND {_dest_date}
    )
    SELECT '{_LIC}' licencia,
           COUNT(1) total_pks,
           SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) hash_igual,
           SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) hash_distinto
    FROM matched
""")
display(df7)
reporte.add_hash(_LIC, df7)

# --- 7b. MUESTRA REGISTROS CON HASH DISTINTO (max 50) ---
print("7b. Muestra registros hash distinto")
df7b = spark.sql(f"""
    WITH matched AS (
        SELECT o.{PK_ORIG} AS cust_casino_id,
               o.CustBetId,
               o.Username,
               sha2(concat_ws('|', {_hash_origen_expr}), 256) AS hash_origen,
               sha2(concat_ws('|', {_hash_dest_expr}), 256) AS hash_destino
        FROM {T_ORIG} o
        INNER JOIN {T_DEST} d ON o.{PK_ORIG} = d.{PK_DEST}
        WHERE {_orig_date} AND {_dest_date}
    )
    SELECT cust_casino_id, CustBetId, Username, hash_origen, hash_destino
    FROM matched
    WHERE hash_origen != hash_destino
    ORDER BY cust_casino_id
    LIMIT 50
""")
display(df7b)
reporte.add_hash_muestra(_LIC, df7b)

# COMMAND ----------

reporte.cerrar_intervalo()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Guardar informe

# COMMAND ----------

from datetime import datetime as _dt
_ts = _dt.now().strftime("%Y%m%d_%H%M")
_ruta = f"{_BASE_PATH}/playtech_nodos_activos_mx_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()
