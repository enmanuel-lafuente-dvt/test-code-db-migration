# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # QA Playtech Sport Bet Leg Transactions MX
# MAGIC Validacion de migracion LHF to Databricks Silver Staging.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 1b-Volumetria temporal | 2-Sumatorios numericos | 3-PKs duplicadas | 4-Solo origen | 5-Solo destino | 6-Hash comparativo | 7-Nodos TEST
# MAGIC
# MAGIC Join key (compuesta): IdTicket, IdSistema, BetSlipId, LegNumber, PartNumber = bet_ticket_id, system_id, betslip_id, leg_number, part_number

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

T_ORIG      = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.transaccionespataplaytechmexico"
T_DEST      = "pr_silver_staging.playtech.playtech_sport_bet_leg_transactions_mx"
T_NODOS_ORIG = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico"
T_NODOS_DEST = "pr_silver_staging.playtech.playtech_actives_nodes_mx"

# Clave compuesta (grano horario: ticket-pata + hora de EndDate/end_date,
# igual que el bucket EndDate=@startdate que genera el SP/SSIS original)
PK_ORIG = ["IdTicket", "IdSistema", "BetSlipId", "LegNumber", "PartNumber", "EndDate"]
PK_DEST = ["bet_ticket_id", "system_id", "betslip_id", "leg_number", "part_number", "end_date"]

LHF_DATE_COL = "EndDate"
DEST_DATE_COL = "end_date"

FI_GLOBAL  = "2026-01-01"
FF_GLOBAL  = "2026-07-01"
_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_03_nuevos_codigos_validacion/qa_migration/staging/playtech/playtech_sport_bet_leg_transactions"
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

_JOIN_ON = " AND ".join([f"o.{co} = d.{cd}" for co, cd in zip(PK_ORIG, PK_DEST)])

# 12 campos numericos con mapeo directo 1:1 LHF -> destino
_CAMPO_SQL = {
    "OpenStakes":              ("OpenStakes",              "open_stakes"),
    "WonStakes":               ("WonStakes",               "won_stakes"),
    "LostStakes":              ("LostStakes",              "lost_stakes"),
    "CancelledStakes":         ("CancelledStakes",         "cancelled_stakes"),
    "OpenBonusStakes":         ("OpenBonusStakes",         "open_bonus_stakes"),
    "WonBonusStakes":          ("WonBonusStakes",          "won_bonus_stakes"),
    "LostBonusStakes":         ("LostBonusStakes",         "lost_bonus_stakes"),
    "CancelledBonusStakes":    ("CancelledBonusStakes",    "cancelled_bonus_stakes"),
    "WonAmount":               ("WonAmount",               "won_amount"),
    "CancelledAmount":         ("CancelledAmount",         "cancelled_amount"),
    "MultiplicadorInicial":    ("MultiplicadorInicial",    "initial_multiplier"),
    "MultiplicadorResolucion": ("MultiplicadorResolucion", "settlement_multiplier"),
}

# Campos para hash comparativo (excluye PKs, audit, hashcode, start_date, end_date)
# Incluye dimensiones y los 12 campos numericos
CAMPOS_HASH = [
    ("CustBetId",               "cust_bet_id"),
    ("NodoRootId",              "root_node_id"),
    ("ContactoSistemaId",       "customer_system_id"),
    ("ContactoNodoId",          "customer_node_id"),
    ("ContactoCdrId",           "customer_cdrid"),
    ("Username",                "username"),
    ("PartnerDynId",            "src_license_id"),
    ("MultiplicadorInicial",    "initial_multiplier"),
    ("MultiplicadorResolucion", "settlement_multiplier"),
    ("StatusPronostico",        "cod_forecast_status"),
    ("Lineas",                  "lines"),
    ("Selecciones",             "selections"),
    ("OpenStakes",              "open_stakes"),
    ("WonStakes",               "won_stakes"),
    ("LostStakes",              "lost_stakes"),
    ("CancelledStakes",         "cancelled_stakes"),
    ("OpenBonusStakes",         "open_bonus_stakes"),
    ("WonBonusStakes",          "won_bonus_stakes"),
    ("LostBonusStakes",         "lost_bonus_stakes"),
    ("CancelledBonusStakes",    "cancelled_bonus_stakes"),
    ("WonAmount",               "won_amount"),
    ("CancelledAmount",         "cancelled_amount"),
]

_LIC = "Mexico"

# Columnas a seleccionar del LHF (evita columnas con espacios como 'Zona Horaria')
_cols_orig = sorted(set(
    PK_ORIG
    + [LHF_DATE_COL]
    + [co for co, _ in _CAMPO_SQL.values()]
    + [co for co, _ in CAMPOS_HASH]
))
_cols_orig_str = ", ".join(f"`{c}`" for c in _cols_orig)

print(f"Configuracion OK. Intervalos: {len(intervalos)} ({FI_GLOBAL} -> {FF_GLOBAL})")
print(f"Campos hash: {len(CAMPOS_HASH)} | Sumatorios: {len(_CAMPO_SQL)}")

# COMMAND ----------

_CKPT_PATH = f"{_BASE_PATH}/checkpoint_sport_bet_leg_transactions.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(_CKPT_PATH, titulo="QA Playtech Sport Bet Leg Transactions MX", tabla=T_DEST) or
    QaHtmlReport(titulo="QA Playtech Sport Bet Leg Transactions MX", tabla=T_DEST)
)
reporte.set_checkpoint(_CKPT_PATH)
print(f"QaHtmlReport listo | completados: {len(reporte.get_completed_intervals())}/{len(intervalos)} intervalos")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pruebas

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS qa_silver_staging.etl")

for fi, ff in intervalos:
    if (fi, ff) in reporte.get_completed_intervals():
        print(f"  Intervalo {fi} -> {ff} ya completado - saltando")
        continue
    print(f"\n{'='*70}\nINTERVALO: {fi} -> {ff}\n{'='*70}")
    reporte.add_intervalo_inicio(fi, ff)

    _orig_date = f"o.{LHF_DATE_COL} >= '{fi}' AND o.{LHF_DATE_COL} < '{ff}'"
    _dest_date = f"d.{DEST_DATE_COL} >= '{fi}' AND d.{DEST_DATE_COL} < '{ff}'"
    _orig_where = f"WHERE {LHF_DATE_COL} >= '{fi}' AND {LHF_DATE_COL} < '{ff}'"
    _dest_where = f"WHERE {DEST_DATE_COL} >= '{fi}' AND {DEST_DATE_COL} < '{ff}'"

    _ym = fi[:7].replace("-", "_")
    _T_ORIG_TMP = f"qa_silver_staging.etl.qa_playtech_sport_bet_leg_transactions_lhf_{_ym}"
    _T_DEST_TMP = f"qa_silver_staging.etl.qa_playtech_sport_bet_leg_transactions_dbx_{_ym}"
    print(f"    Materializando tablas temporales...")
    spark.sql(f"CREATE OR REPLACE TABLE {_T_ORIG_TMP} AS SELECT {_cols_orig_str} FROM {T_ORIG} WHERE {LHF_DATE_COL} >= '{fi}' AND {LHF_DATE_COL} < '{ff}'")
    spark.sql(f"CREATE OR REPLACE TABLE {_T_DEST_TMP} AS SELECT * FROM {T_DEST} WHERE {DEST_DATE_COL} >= '{fi}' AND {DEST_DATE_COL} < '{ff}'")

    # --- 1. VOLUMETRIA ---
    print("    1. Volumetria")
    df1 = spark.sql(f"""
        WITH
        o  AS (SELECT COUNT(*) c, COUNT(DISTINCT CONCAT(IdTicket,'|',IdSistema,'|',BetSlipId,'|',LegNumber,'|',PartNumber)) d FROM {_T_ORIG_TMP} {_orig_where}),
        de AS (SELECT COUNT(*) c, COUNT(DISTINCT CONCAT(bet_ticket_id,'|',system_id,'|',betslip_id,'|',leg_number,'|',part_number)) d FROM {_T_DEST_TMP} {_dest_where}),
        so AS (SELECT COUNT(*) c FROM {_T_ORIG_TMP} o LEFT ANTI JOIN {_T_DEST_TMP} d ON {_JOIN_ON} WHERE {_orig_date}),
        sd AS (SELECT COUNT(*) c FROM {_T_DEST_TMP} d LEFT ANTI JOIN {_T_ORIG_TMP} o ON {_JOIN_ON} WHERE {_dest_date})
        SELECT '{_LIC}' licencia,'{fi}' fi,'{ff}' ff,
               o.c orig, de.c dest, o.d ids_orig, de.d ids_dest,
               o.c - so.c match, so.c solo_orig, sd.c solo_dest,
               ROUND(CAST(so.c AS DOUBLE) / NULLIF(o.c, 0) * 100, 2) pct_descuadre_orig,
               ROUND(CAST(sd.c AS DOUBLE) / NULLIF(de.c, 0) * 100, 2) pct_descuadre_dest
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
               COALESCE(o.cnt_orig,0)-COALESCE(de.cnt_dest,0) diff
        FROM orig_ym o FULL OUTER JOIN dest_ym de ON o.anno=de.anno AND o.mes=de.mes
        ORDER BY anno,mes""")
    reporte.add_vol_temporal(_LIC, df_vt)

    # --- 1c. MUESTRAS TEMPORALES SOLO EN ORIGEN ---
    print("    1c. Muestras temporales solo en origen")
    df_vts_o = spark.sql(f"""
        WITH ranked AS (
            SELECT o.IdTicket, o.BetSlipId, o.LegNumber, o.PartNumber, o.{LHF_DATE_COL},
                   YEAR(o.{LHF_DATE_COL}) anno, MONTH(o.{LHF_DATE_COL}) mes,
                   ROW_NUMBER() OVER (PARTITION BY YEAR(o.{LHF_DATE_COL}), MONTH(o.{LHF_DATE_COL})
                                      ORDER BY o.IdTicket) rn
            FROM {_T_ORIG_TMP} o WHERE {_orig_date}
              AND NOT EXISTS(SELECT 1 FROM {_T_DEST_TMP} d WHERE {_JOIN_ON} AND {_dest_date})
        )
        SELECT IdTicket, BetSlipId, LegNumber, PartNumber, {LHF_DATE_COL}, anno, mes FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
    reporte.add_vt_muestras_orig(_LIC, df_vts_o)

    print("    1c. Muestras temporales solo en destino")
    df_vts_d = spark.sql(f"""
        WITH ranked AS (
            SELECT d.bet_ticket_id, d.betslip_id, d.leg_number, d.part_number, d.{DEST_DATE_COL},
                   YEAR(d.{DEST_DATE_COL}) anno, MONTH(d.{DEST_DATE_COL}) mes,
                   ROW_NUMBER() OVER (PARTITION BY YEAR(d.{DEST_DATE_COL}), MONTH(d.{DEST_DATE_COL})
                                      ORDER BY d.bet_ticket_id) rn
            FROM {_T_DEST_TMP} d WHERE {_dest_date}
              AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} o WHERE {_JOIN_ON} AND {_orig_date})
        )
        SELECT bet_ticket_id, betslip_id, leg_number, part_number, {DEST_DATE_COL}, anno, mes FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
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
            f"UNION ALL SELECT '{_LIC}','{fi}','{ff}','{nombre}','{cd}',ROUND(o{i},2),ROUND(d{i},2),ROUND(o{i}-d{i},2),ROUND(CAST(ABS(o{i}-d{i}) AS DOUBLE) / NULLIF(ABS(o{i}),0) * 100, 4) pct_descuadre FROM orig,dest"
        )
    df2 = spark.sql(f"""
        WITH orig AS (SELECT {_orig_sums} FROM {_T_ORIG_TMP} o WHERE {_orig_date}),
        dest AS (SELECT {_dest_sums} FROM {_T_DEST_TMP} d WHERE {_dest_date})
        SELECT '{_LIC}' lic,'{fi}' fi,'{ff}' ff,'{list(_CAMPO_SQL.keys())[0]}' campo,'{list(_CAMPO_SQL.values())[0][1]}' campo_dest,ROUND(o1,2),ROUND(d1,2),ROUND(o1-d1,2) diff,ROUND(CAST(ABS(o1-d1) AS DOUBLE) / NULLIF(ABS(o1),0) * 100, 4) pct_descuadre FROM orig,dest
        {'\n                '.join(_unions[1:])}""")
    display(df2)
    reporte.add_sumarios(_LIC, df2)

    # --- 2b. MUESTRAS POR CAMPO CON DESCUADRE ---
    print("    2b. Muestras por campo con descuadre")
    for _, _row in df2.toPandas().iterrows():
        if _row["diff"] != 0 and _row["campo"] in _CAMPO_SQL:
            _co, _cd = _CAMPO_SQL[_row["campo"]]
            _df_s = spark.sql(f"""
                SELECT o.IdTicket, o.BetSlipId, o.LegNumber, o.PartNumber, o.{LHF_DATE_COL},
                       CAST(o.{_co} AS DECIMAL(38,6)) val_origen,
                       CAST(d.{_cd}  AS DECIMAL(38,6)) val_destino,
                       ROUND(CAST(o.{_co} AS DECIMAL(38,6))-CAST(d.{_cd} AS DECIMAL(38,6)),6) diferencia
                FROM {_T_ORIG_TMP} o INNER JOIN {_T_DEST_TMP} d ON {_JOIN_ON}
                WHERE {_orig_date} AND {_dest_date}
                  AND (CAST(o.{_co} AS DECIMAL(38,6)) != CAST(d.{_cd} AS DECIMAL(38,6))
                       OR (o.{_co} IS NOT NULL AND d.{_cd} IS NULL)
                       OR (o.{_co} IS NULL     AND d.{_cd} IS NOT NULL))
                ORDER BY diferencia DESC NULLS LAST LIMIT 5""")
            reporte.add_sumario_muestra(_LIC, _row["campo"], _df_s)

    # --- 3. PKs DUPLICADAS ---
    print("    3. PKs duplicadas")
    _orig_pk = ", ".join(PK_ORIG)
    _dest_pk = ", ".join(PK_DEST)
    df3 = spark.sql(f"""
        WITH do AS (SELECT COUNT(1) c FROM (
                SELECT {_orig_pk} FROM {_T_ORIG_TMP} o WHERE {_orig_date} GROUP BY {_orig_pk} HAVING COUNT(1)>1)),
        dd AS (SELECT COUNT(1) c FROM (
                SELECT {_dest_pk} FROM {_T_DEST_TMP} d WHERE {_dest_date} GROUP BY {_dest_pk} HAVING COUNT(1)>1))
        SELECT '{_LIC}' lic,'{fi}' fi,'{ff}' ff, do.c dup_orig, dd.c dup_dest FROM do,dd""")
    display(df3)
    reporte.add_duplicados(_LIC, df3)

    # --- 4. SOLO EN ORIGEN (enriquecido con nodo) ---
    print("    4. Solo en origen por nodo")
    df4 = spark.sql(f"""
        SELECT no.IsTest is_test_origen,
               COUNT(1) solo_orig_count,
               CAST(MIN(o.{LHF_DATE_COL}) AS STRING) min_fecha,
               CAST(MAX(o.{LHF_DATE_COL}) AS STRING) max_fecha
        FROM {_T_ORIG_TMP} o
        LEFT JOIN {T_NODOS_ORIG} no ON o.CustBetId = no.CustBetId
        WHERE {_orig_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_DEST_TMP} d WHERE {_JOIN_ON})
        GROUP BY no.IsTest
        ORDER BY solo_orig_count DESC""")
    display(df4)
    reporte.add_nodos_solo_orig(_LIC, df4)

    print("    4b. Muestra patas solo en origen")
    df4b = spark.sql(f"""
        SELECT o.IdTicket, o.BetSlipId, o.LegNumber, o.PartNumber, o.CustBetId, o.Username,
               o.{LHF_DATE_COL}, o.OpenStakes, o.StatusPronostico
        FROM {_T_ORIG_TMP} o
        WHERE {_orig_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_DEST_TMP} d WHERE {_JOIN_ON})
        LIMIT 20""")
    reporte.add_muestra_orig(_LIC, df4b)

    # --- 5. SOLO EN DESTINO (enriquecido con nodo) ---
    print("    5. Solo en destino por nodo")
    df5 = spark.sql(f"""
        SELECT nd.is_test is_test_destino,
               COUNT(1) solo_dest_count,
               CAST(MIN(d.{DEST_DATE_COL}) AS STRING) min_fecha,
               CAST(MAX(d.{DEST_DATE_COL}) AS STRING) max_fecha
        FROM {_T_DEST_TMP} d
        LEFT JOIN {T_NODOS_DEST} nd ON d.cust_bet_id = nd.cust_bet_id
        WHERE {_dest_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} o WHERE {_JOIN_ON})
        GROUP BY nd.is_test
        ORDER BY solo_dest_count DESC""")
    display(df5)
    reporte.add_nodos_solo_dest(_LIC, df5)

    print("    5b. Muestra patas solo en destino")
    df5b = spark.sql(f"""
        SELECT d.bet_ticket_id, d.betslip_id, d.leg_number, d.part_number, d.cust_bet_id, d.username,
               d.{DEST_DATE_COL}, d.open_stakes, d.cod_forecast_status
        FROM {_T_DEST_TMP} d
        WHERE {_dest_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} o WHERE {_JOIN_ON})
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
        SELECT o.IdTicket, o.BetSlipId, o.LegNumber, o.PartNumber,
               sha2(concat_ws('|', {_hash_origen_expr}), 256) AS hash_origen,
               sha2(concat_ws('|', {_hash_dest_expr}), 256) AS hash_destino
        FROM {_T_ORIG_TMP} o
        INNER JOIN {_T_DEST_TMP} d ON {_JOIN_ON}
        WHERE {_orig_date} AND {_dest_date}
    """)
    df6_matched.cache()
    df6_matched.createOrReplaceTempView("v_matched")

    df6 = spark.sql(f"""
        SELECT '{_LIC}' licencia, '{fi}' fi, '{ff}' ff,
               COUNT(1) total_pks,
               SUM(CASE WHEN hash_origen = hash_destino THEN 1 ELSE 0 END) hash_igual,
               SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) hash_distinto,
               ROUND(CAST(SUM(CASE WHEN hash_origen != hash_destino THEN 1 ELSE 0 END) AS DOUBLE) / NULLIF(COUNT(1), 0) * 100, 2) pct_descuadre
        FROM v_matched""")
    display(df6)
    reporte.add_hash(_LIC, df6)

    # --- 6b. MUESTRA PATAS CON HASH DISTINTO (max 50) ---
    print("    6b. Muestra patas hash distinto")
    df6b = spark.sql(f"""
        SELECT IdTicket, BetSlipId, LegNumber, PartNumber, hash_origen, hash_destino
        FROM v_matched
        WHERE hash_origen != hash_destino
        ORDER BY IdTicket
        LIMIT 50""")
    display(df6b)
    reporte.add_hash_muestra(_LIC, df6b)
    df6_matched.unpersist()

    # --- 7. NODOS TEST EN DESTINO ---
    print("    7. Nodos TEST en destino")
    df7 = spark.sql(f"""
        SELECT '{_LIC}' licencia, '{fi}' fi, '{ff}' ff,
               COUNT(1) transacciones_nodos_test
        FROM {_T_DEST_TMP} d
        INNER JOIN {T_NODOS_DEST} nd ON d.cust_bet_id = nd.cust_bet_id
        WHERE nd.is_test = 1 AND {_dest_date}""")
    display(df7)
    reporte.add_nodos_test(df7)

    reporte.cerrar_intervalo()
    print(f"    Pausa de {_PAUSA_SEG}s para descanso del cluster...")
    time.sleep(_PAUSA_SEG)
    spark.sql(f"DROP TABLE IF EXISTS {_T_ORIG_TMP}")
    spark.sql(f"DROP TABLE IF EXISTS {_T_DEST_TMP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar y guardar informe HTML

# COMMAND ----------

from datetime import datetime as _dt
_ts   = _dt.now().strftime('%Y%m%d_%H%M')
_ruta = f"{_BASE_PATH}/playtech_sport_bet_leg_transactions_mx_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()
