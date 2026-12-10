# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # QA Playtech Sport Bet Tickets MX
# MAGIC Validacion de migracion LHF to Databricks Silver Staging.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 1b-Volumetria temporal | 2-Sumatorios numericos | 3-PKs duplicadas | 4-Solo origen | 5-Solo destino | 6-Hash comparativo
# MAGIC
# MAGIC Join key: IdTicket = bet_ticket_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

T_ORIG      = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico"
T_DEST      = "pr_silver_staging.playtech.playtech_sport_bet_tickets_mx"
T_NODOS_ORIG = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico"
T_NODOS_DEST = "pr_silver_staging.playtech.playtech_actives_nodes_mx"

PK_ORIG = "IdTicket"
PK_DEST = "bet_ticket_id"
LHF_DATE_COL = "FechaEmisionUtc"
DEST_DATE_COL = "bet_ticket_creation_date"

FI_GLOBAL  = "2022-01-01"
FF_GLOBAL  = "2026-06-01"
_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_03_nuevos_codigos_validacion/qa_migration/staging/playtech/playtech_sport_bet_tickets"
_PAUSA_SEG = 60

from datetime import datetime as _dt

intervalos = []
_start = _dt.strptime(FI_GLOBAL, '%Y-%m-%d')
_end   = _dt.strptime(FF_GLOBAL, '%Y-%m-%d')
_cur   = _start.replace(day=1)
while _cur < _end:
    _next = _cur.replace(year=_cur.year + 1, month=1) if _cur.month == 12 else _cur.replace(month=_cur.month + 1)
    _fi = max(_cur, _start).strftime('%Y-%m-%d')
    _ff = min(_next, _end).strftime('%Y-%m-%d')
    intervalos.append((_fi, _ff))
    _cur = _next

_CAMPO_SQL = {
    # "ImporteTotalApostadoTicket": ("ImporteTotalApostadoTicket", "total_bet_ticket_stake"),
    "ImporteApostadoTicket":      ("ImporteApostadoTicket",      "bet_ticket_stake"),
    "ImportePremio":              ("ImportePremio",              "won_amount"),
    "ImporteRealPremio":          ("ImporteRealPremio",          "real_won_amount"),
    "ImporteCancelado":           ("ImporteCancelado",           "cancelled_amount"),
    "MultiplicadorInicial":       ("MultiplicadorInicial",       "initial_multiplier"),
    "MultiplicadorResolucion":    ("MultiplicadorResolucion",    "settlement_multiplier"),
}

# 38 campos con mapeo directo 1:1 LHF -> destino (excluyendo PK, auditoria, hashcode y derivados)
CAMPOS_HASH = [
    ("CustBetId",              "cust_bet_id"),
    ("NodoRootId",             "root_node_id"),
    ("IdSistema",              "id_system"),
    ("ContactoSistemaId",      "customer_system_id"),
    ("ContactoNodoId",         "customer_node_id"),
    ("ContactoCdrId",          "customer_cdrid"),
    ("Username",               "username"),
    ("PartnerDynId",           "src_license_id"),
    ("BetSlipId",              "betslip_id"),
    ("FechaEmisionUtc",        "bet_ticket_creation_date"),
    ("FechaEmision",           "bet_ticket_business_creation_date"),
    ("FechaEmisionLocal",      "bet_ticket_local_creation_date"),
    ("FechaModificacionUtc",   "bet_ticket_modification_date"),
    ("FechaResolucionUtc",     "bet_ticket_settlement_date"),
    ("FechaPagoUtc",           "bet_ticket_payment_date"),
    ("Hora Negocio Emision",   "HoraNegocioEmision"),
    ("Hora Emision",           "HoraEmision"),
    ("MultiplicadorInicial",   "initial_multiplier"),
    ("MultiplicadorResolucion","settlement_multiplier"),
    ("ImporteApostadoTicket",  "bet_ticket_stake"),
    ("ImportePremio",          "won_amount"),
    ("ImporteRealPremio",      "real_won_amount"),
    ("ImporteCancelado",       "cancelled_amount"),
    ("Status",                 "bet_ticket_status"),
    ("X",                      "bet_ticket_x"),
    ("Y",                      "bet_ticket_y"),
    ("Lineas",                 "lines"),
    ("Selecciones",            "selections"),
    ("IsPayback",              "is_payback"),
    ("IsFreeBet",              "is_freebet"),
    ("NumeroApuestasUnitarias","unit_bets_number"),
    ("SportsId",               "sport_id"),
    ("NumberSports",           "sport_number"),
    ("IdClasificacionTicket",  "id_ticket_classification"),
    ("IdDeporte",              "id_sport"),
    ("NumIsLive",              "is_live_number"),
    ("NumIsNotLive",           "is_not_live_number"),
    ("$sq_execution_id",       "sq_execution_id"),
]

_LIC = "Mexico"

print(f"Configuracion OK. Intervalos: {len(intervalos)} ({FI_GLOBAL} -> {FF_GLOBAL})")
print(f"Campos hash: {len(CAMPOS_HASH)} | Sumatorios: {len(_CAMPO_SQL)}")

# COMMAND ----------

_CKPT_PATH = f"{_BASE_PATH}/checkpoint_sport_bet_tickets.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(_CKPT_PATH, titulo="QA Playtech Sport Bet Tickets MX", tabla=T_DEST) or
    QaHtmlReport(titulo="QA Playtech Sport Bet Tickets MX", tabla=T_DEST)
)
reporte.set_checkpoint(_CKPT_PATH)
print(f"QaHtmlReport listo | completados: {len(reporte.get_completed_intervals())}/{len(intervalos)} intervalos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pruebas

# COMMAND ----------

spark.conf.set("spark.databricks.delta.properties.defaults.columnMapping.mode", "name")
spark.conf.set("spark.databricks.delta.properties.defaults.minReaderVersion", "2")
spark.conf.set("spark.databricks.delta.properties.defaults.minWriterVersion", "5")
spark.sql("CREATE SCHEMA IF NOT EXISTS qa_silver_staging.etl")

for fi, ff in intervalos:
    if (fi, ff) in reporte.get_completed_intervals():
        print(f"  ⏭️ Intervalo {fi} → {ff} ya completado — saltando")
        continue
    print(f"\n{'='*70}\nINTERVALO: {fi} → {ff}\n{'='*70}")
    reporte.add_intervalo_inicio(fi, ff)

    _ym = fi[:7].replace("-", "_")
    _T_ORIG_TMP = f"qa_silver_staging.etl.qa_sport_bet_tickets_mx_lhf_{_ym}"
    _T_DEST_TMP = f"qa_silver_staging.etl.qa_sport_bet_tickets_mx_dbx_{_ym}"
    print(f"    Materializando tablas temporales...")
    spark.sql(f"CREATE OR REPLACE TABLE {_T_ORIG_TMP} AS SELECT * FROM {T_ORIG} WHERE {LHF_DATE_COL} >= '{fi}' AND {LHF_DATE_COL} < '{ff}'")
    spark.sql(f"CREATE OR REPLACE TABLE {_T_DEST_TMP} AS SELECT * FROM {T_DEST} WHERE {DEST_DATE_COL} >= '{fi}' AND {DEST_DATE_COL} < '{ff}'")

    _orig_date = f"o.{LHF_DATE_COL} >= '{fi}' AND o.{LHF_DATE_COL} < '{ff}'"
    _dest_date = f"d.{DEST_DATE_COL} >= '{fi}' AND d.{DEST_DATE_COL} < '{ff}'"
    _orig_where = f"WHERE {LHF_DATE_COL} >= '{fi}' AND {LHF_DATE_COL} < '{ff}'"
    _dest_where = f"WHERE {DEST_DATE_COL} >= '{fi}' AND {DEST_DATE_COL} < '{ff}'"
    _join = f"o.{PK_ORIG} = d.{PK_DEST}"

    # --- 1. VOLUMETRIA ---
    print("    1. Volumetria")
    df1 = spark.sql(f"""
        WITH
        o  AS (SELECT COUNT(*) c, COUNT(DISTINCT {PK_ORIG}) d FROM {_T_ORIG_TMP} {_orig_where}),
        de AS (SELECT COUNT(*) c, COUNT(DISTINCT {PK_DEST}) d FROM {_T_DEST_TMP} {_dest_where}),
        so AS (SELECT COUNT(*) c FROM {_T_ORIG_TMP} o LEFT ANTI JOIN {_T_DEST_TMP} d ON {_join} WHERE {_orig_date}),
        sd AS (SELECT COUNT(*) c FROM {_T_DEST_TMP} d LEFT ANTI JOIN {_T_ORIG_TMP} o ON {_join} WHERE {_dest_date})
        SELECT '{_LIC}' licencia,'{fi}' fi,'{ff}' ff,
               o.c orig, de.c dest, o.d ids_orig, de.d ids_dest,
               o.c - so.c match, so.c solo_orig, sd.c solo_dest,
               ROUND((so.c + sd.c) * 100.0 / NULLIF(o.c, 0), 2) pct_discrepancia
        FROM o, de, so, sd""")
    display(df1)
    reporte.add_volumetria(_LIC, df1)

    # --- 1b. VOLUMETRIA TEMPORAL ---
    print("    1b. Volumetria temporal")
    df_vt = spark.sql(f"""
        WITH
        orig_ym AS (
            SELECT YEAR(o.{LHF_DATE_COL}) anno, MONTH(o.{LHF_DATE_COL}) mes, COUNT(*) cnt_orig
            FROM {_T_ORIG_TMP} o WHERE {_orig_date} GROUP BY 1,2
        ),
        dest_ym AS (
            SELECT YEAR(d.{DEST_DATE_COL}) anno, MONTH(d.{DEST_DATE_COL}) mes, COUNT(*) cnt_dest
            FROM {_T_DEST_TMP} d WHERE {_dest_date} GROUP BY 1,2
        )
        SELECT COALESCE(o.anno,de.anno) anno, COALESCE(o.mes,de.mes) mes,
               COALESCE(o.cnt_orig,0) cnt_orig, COALESCE(de.cnt_dest,0) cnt_dest,
               COALESCE(o.cnt_orig,0)-COALESCE(de.cnt_dest,0) diff,
               ROUND((COALESCE(o.cnt_orig,0)-COALESCE(de.cnt_dest,0)) * 100.0 / NULLIF(COALESCE(o.cnt_orig,0), 0), 2) pct_diff
        FROM orig_ym o FULL OUTER JOIN dest_ym de ON o.anno=de.anno AND o.mes=de.mes
        ORDER BY anno,mes""")
    reporte.add_vol_temporal(_LIC, df_vt)

    # --- 1c. MUESTRAS TEMPORALES SOLO EN ORIGEN ---
    print("    1c. Muestras temporales solo en origen")
    df_vts_o = spark.sql(f"""
        WITH ranked AS (
            SELECT o.{PK_ORIG} id_ticket, o.{LHF_DATE_COL},
                   YEAR(o.{LHF_DATE_COL}) anno, MONTH(o.{LHF_DATE_COL}) mes,
                   ROW_NUMBER() OVER (PARTITION BY YEAR(o.{LHF_DATE_COL}), MONTH(o.{LHF_DATE_COL})
                                      ORDER BY o.{PK_ORIG}) rn
            FROM {_T_ORIG_TMP} o WHERE {_orig_date}
              AND NOT EXISTS(SELECT 1 FROM {_T_DEST_TMP} d WHERE {_join} AND {_dest_date})
        )
        SELECT id_ticket, {LHF_DATE_COL}, anno, mes FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
    reporte.add_vt_muestras_orig(_LIC, df_vts_o)

    print("    1c. Muestras temporales solo en destino")
    df_vts_d = spark.sql(f"""
        WITH ranked AS (
            SELECT d.{PK_DEST} id_ticket, d.{DEST_DATE_COL},
                   YEAR(d.{DEST_DATE_COL}) anno, MONTH(d.{DEST_DATE_COL}) mes,
                   ROW_NUMBER() OVER (PARTITION BY YEAR(d.{DEST_DATE_COL}), MONTH(d.{DEST_DATE_COL})
                                      ORDER BY d.{PK_DEST}) rn
            FROM {_T_DEST_TMP} d WHERE {_dest_date}
              AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} o WHERE {_join} AND {_orig_date})
        )
        SELECT id_ticket, {DEST_DATE_COL}, anno, mes FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
    reporte.add_vt_muestras_dest(_LIC, df_vts_d)

    # --- 2. SUMATORIOS NUMERICOS ---
    print("    2. Sumatorios numericos")
    _orig_sums = ",\n                ".join([
        f"SUM(CAST(o.{co} AS DECIMAL(38,6))) o{i}"
        for i, (co, _) in enumerate(_CAMPO_SQL.values(), 1)
    ])
    _dest_sums = ",\n                ".join([
        f"SUM(CAST(d.{cd} AS DECIMAL(38,6))) d{i}"
        for i, (_, cd) in enumerate(_CAMPO_SQL.values(), 1)
    ])
    _unions = []
    for i, (nombre, (co, cd)) in enumerate(_CAMPO_SQL.items(), 1):
        _unions.append(
            f"UNION ALL SELECT '{_LIC}','{fi}','{ff}','{nombre}','{cd}',ROUND(o{i},2),ROUND(d{i},2),ROUND(o{i}-d{i},2),ROUND((o{i}-d{i})*100.0/NULLIF(o{i},0),2) FROM orig,dest"
        )
    df2 = spark.sql(f"""
        WITH orig AS (SELECT {_orig_sums} FROM {_T_ORIG_TMP} o WHERE {_orig_date}),
        dest AS (SELECT {_dest_sums} FROM {_T_DEST_TMP} d WHERE {_dest_date})
        SELECT '{_LIC}' lic,'{fi}' fi,'{ff}' ff,'{list(_CAMPO_SQL.keys())[0]}' campo,'{list(_CAMPO_SQL.values())[0][1]}' campo_dest,ROUND(o1,2),ROUND(d1,2),ROUND(o1-d1,2) diff,ROUND((o1-d1)*100.0/NULLIF(o1,0),2) pct_diff FROM orig,dest
        {'\n                '.join(_unions[1:])}""")
    # display(df2)
    reporte.add_sumarios(_LIC, df2)

    # --- 2b. MUESTRAS POR CAMPO CON DESCUADRE ---
    print("    2b. Muestras por campo con descuadre")
    for _, _row in df2.toPandas().iterrows():
        if _row["diff"] != 0 and _row["campo"] in _CAMPO_SQL:
            _co, _cd = _CAMPO_SQL[_row["campo"]]
            _df_s = spark.sql(f"""
                SELECT o.{PK_ORIG} id_ticket, o.{LHF_DATE_COL},
                       CAST(o.{_co} AS DECIMAL(38,6)) val_origen,
                       CAST(d.{_cd}  AS DECIMAL(38,6)) val_destino,
                       ROUND(CAST(o.{_co} AS DECIMAL(38,6))-CAST(d.{_cd} AS DECIMAL(38,6)),6) diferencia
                FROM {_T_ORIG_TMP} o INNER JOIN {_T_DEST_TMP} d ON {_join}
                WHERE {_orig_date} AND {_dest_date}
                  AND (CAST(o.{_co} AS DECIMAL(38,6)) != CAST(d.{_cd} AS DECIMAL(38,6))
                       OR (o.{_co} IS NOT NULL AND d.{_cd} IS NULL)
                       OR (o.{_co} IS NULL     AND d.{_cd} IS NOT NULL))
                ORDER BY diferencia DESC NULLS LAST LIMIT 5""")
            reporte.add_sumario_muestra(_LIC, _row["campo"], _df_s)

    # --- 3. PKs DUPLICADAS ---
    print("    3. PKs duplicadas")
    df3 = spark.sql(f"""
        WITH do AS (SELECT COUNT(1) c FROM (
                SELECT o.{PK_ORIG} FROM {_T_ORIG_TMP} o WHERE {_orig_date} GROUP BY o.{PK_ORIG} HAVING COUNT(1)>1)),
        dd AS (SELECT COUNT(1) c FROM (
                SELECT d.{PK_DEST} FROM {_T_DEST_TMP} d WHERE {_dest_date} GROUP BY d.{PK_DEST} HAVING COUNT(1)>1)),
        tot_o AS (SELECT COUNT(DISTINCT {PK_ORIG}) c FROM {_T_ORIG_TMP} o WHERE {_orig_date}),
        tot_d AS (SELECT COUNT(DISTINCT {PK_DEST}) c FROM {_T_DEST_TMP} d WHERE {_dest_date})
        SELECT '{_LIC}' lic,'{fi}' fi,'{ff}' ff, do.c dup_orig, dd.c dup_dest,
               ROUND(do.c * 100.0 / NULLIF(tot_o.c, 0), 2) pct_dup_orig,
               ROUND(dd.c * 100.0 / NULLIF(tot_d.c, 0), 2) pct_dup_dest
        FROM do, dd, tot_o, tot_d""")
    # display(df3)
    reporte.add_duplicados(_LIC, df3)

    # --- 4. SOLO EN ORIGEN (enriquecido con nodo) ---
    print("    4. Solo en origen por nodo")
    df4 = spark.sql(f"""
        SELECT no.IsTest is_test_origen,
               COUNT(1) solo_orig_count,
               ROUND(COUNT(1) * 100.0 / NULLIF(SUM(COUNT(1)) OVER (), 0), 2) pct_discrepancia,
               CAST(MIN(o.{LHF_DATE_COL}) AS STRING) min_fecha,
               CAST(MAX(o.{LHF_DATE_COL}) AS STRING) max_fecha
        FROM {_T_ORIG_TMP} o
        LEFT JOIN {T_NODOS_ORIG} no ON o.CustBetId = no.CustBetId
        WHERE {_orig_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_DEST_TMP} d WHERE {_join})
        GROUP BY no.IsTest
        ORDER BY solo_orig_count DESC""")
    # display(df4)
    reporte.add_nodos_solo_orig(_LIC, df4)

    print("    4b. Muestra tickets solo en origen")
    df4b = spark.sql(f"""
        SELECT o.{PK_ORIG} id_ticket, o.CustBetId, o.Username,
               o.{LHF_DATE_COL}, o.ImporteApostadoTicket, o.Status
        FROM {_T_ORIG_TMP} o
        WHERE {_orig_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_DEST_TMP} d WHERE {_join})
        LIMIT 20""")
    reporte.add_muestra_orig(_LIC, df4b)

    # --- 5. SOLO EN DESTINO (enriquecido con nodo) ---
    print("    5. Solo en destino por nodo")
    df5 = spark.sql(f"""
        SELECT nd.is_test is_test_destino,
               COUNT(1) solo_dest_count,
               ROUND(COUNT(1) * 100.0 / NULLIF(SUM(COUNT(1)) OVER (), 0), 2) pct_discrepancia,
               CAST(MIN(d.{DEST_DATE_COL}) AS STRING) min_fecha,
               CAST(MAX(d.{DEST_DATE_COL}) AS STRING) max_fecha
        FROM {_T_DEST_TMP} d
        LEFT JOIN {T_NODOS_DEST} nd ON d.cust_bet_id = nd.cust_bet_id
        WHERE {_dest_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} o WHERE {_join})
        GROUP BY nd.is_test
        ORDER BY solo_dest_count DESC""")
    # display(df5)
    reporte.add_nodos_solo_dest(_LIC, df5)

    print("    5b. Muestra tickets solo en destino")
    df5b = spark.sql(f"""
        SELECT d.{PK_DEST} id_ticket, d.cust_bet_id, d.username,
               d.{DEST_DATE_COL}, d.total_bet_ticket_stake, d.bet_ticket_status
        FROM {_T_DEST_TMP} d
        WHERE {_dest_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} o WHERE {_join})
        LIMIT 20""")
    reporte.add_muestra_dest(_LIC, df5b)

    # --- 6. HASH COMPARATIVO POR FILA (PKs coincidentes) ---
    print("    6. Hash comparativo")
    _hash_origen_expr = ",\n                        ".join([
        f"coalesce(cast(o.`{lhf_col}` as string), '')" for lhf_col, _ in CAMPOS_HASH
    ])
    _hash_dest_expr = ",\n                        ".join([
        f"coalesce(cast(d.`{dest_col}` as string), '')" for _, dest_col in CAMPOS_HASH
    ])

    df6_matched = spark.sql(f"""
        SELECT o.{PK_ORIG} id_ticket,
               o.CustBetId,
               o.Username,
               sha2(concat_ws('|', {_hash_origen_expr}), 256) AS hash_origen,
               sha2(concat_ws('|', {_hash_dest_expr}), 256) AS hash_destino
        FROM {_T_ORIG_TMP} o
        INNER JOIN {_T_DEST_TMP} d ON {_join}
        WHERE {_orig_date} AND {_dest_date}
    """)
    df6_matched.cache()
    df6_matched.createOrReplaceTempView("v_matched")

    df6 = spark.sql(f"""
        SELECT '{_LIC}' licencia, '{fi}' fi, '{ff}' ff,
               COUNT(1) total_pks,
               SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) hash_igual,
               SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) hash_distinto,
               ROUND(SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(1), 0), 2) pct_discrepancia
        FROM v_matched""")
    display(df6)
    reporte.add_hash(_LIC, df6)

    # --- 6b. MUESTRA TICKETS CON HASH DISTINTO (max 50) ---
    print("    6b. Muestra tickets hash distinto")
    df6b = spark.sql("""
        SELECT id_ticket, CustBetId, Username, hash_origen, hash_destino
        FROM v_matched
        WHERE hash_origen != hash_destino
        ORDER BY id_ticket
        LIMIT 50""")
    display(df6b)
    reporte.add_hash_muestra(_LIC, df6b)
    df6_matched.unpersist()

    reporte.cerrar_intervalo()
    print(f"    ⏸️ Pausa de {_PAUSA_SEG}s para descanso del cluster...")
    time.sleep(_PAUSA_SEG)
    spark.sql(f"DROP TABLE IF EXISTS {_T_ORIG_TMP}")
    spark.sql(f"DROP TABLE IF EXISTS {_T_DEST_TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar y guardar informe HTML

# COMMAND ----------

from datetime import datetime as _dt
_ts   = _dt.now().strftime('%Y%m%d_%H%M')
_ruta = f"{_BASE_PATH}/playtech_sport_bet_tickets_mx_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()
