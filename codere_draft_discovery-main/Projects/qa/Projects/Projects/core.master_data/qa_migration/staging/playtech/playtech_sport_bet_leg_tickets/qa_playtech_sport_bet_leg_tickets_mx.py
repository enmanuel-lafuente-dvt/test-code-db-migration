# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # QA Playtech Sport Bet Leg Tickets MX
# MAGIC Validacion de migracion LHF to Databricks Silver Staging.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 1b-Volumetria temporal | 2-Sumatorios numericos | 3-PKs duplicadas | 4-Solo origen | 5-Solo destino | 6-Hash comparativo
# MAGIC
# MAGIC Join key (compuesta): IdTicket, BetSlipId, LegNumber, PartNumber, CustBetId = bet_ticket_id, betslip_id, leg_number, part_number, cust_bet_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

T_ORIG       = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecerapataplaytechmexico"
T_DEST       = "pr_silver_staging.playtech.playtech_sport_bet_leg_tickets_mx"
T_NODOS_ORIG = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico"
T_NODOS_DEST = "pr_silver_staging.playtech.playtech_actives_nodes_mx"

# Clave compuesta (la tabla destino no tiene PK simple)
PKs_ORIG = ["IdTicket", "BetSlipId", "LegNumber", "PartNumber", "CustBetId"]
PKs_DEST = ["bet_ticket_id", "betslip_id", "leg_number", "part_number", "cust_bet_id"]

LHF_DATE_COL = "FechaEmisionUtc"
DEST_DATE_COL = "bet_ticket_creation_date"

FI_GLOBAL  = "2026-01-01"
FF_GLOBAL  = "2026-06-01"
_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_03_nuevos_codigos_validacion/qa_migration/staging/playtech/playtech_sport_bet_leg_tickets"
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

_JOIN_ON = " AND ".join([f"o.{co} = d.{cd}" for co, cd in zip(PKs_ORIG, PKs_DEST)])

# Sumatorios numericos: LHF -> destino
_CAMPO_SQL = {
    "ImporteApostadoTicket":   ("ImporteApostadoTicket",   "bet_ticket_amount"),
    "ImportePremio":           ("ImportePremio",           "won_amount"),
    "ImporteCancelado":        ("ImporteCancelado",        "cancelled_amount"),
    "ImporteBonoUsado":        ("ImporteBonoUsado",        "bonus_used_amount"),
    "MultiplicadorInicial":    ("MultiplicadorInicial",    "initial_multiplier"),
    "MultiplicadorResolucion": ("MultiplicadorResolucion", "settlement_multiplier"),
    "Lineas":                  ("Lineas",                  "lines"),
    "Selecciones":             ("Selecciones",             "selections"),
    "NumeroApuestasUnitarias": ("NumeroApuestasUnitarias", "unit_bets_number"),
}

# Campos con mapeo directo 1:1 LHF -> destino (excluyendo PK, auditoria, hashcode y derivados
# como bet_ticket_local_modification_date, settlement_date, payment_date, cod_bet_leg_types,
# ticket_classification_id, license_system_id que se calculan/traducen en el pipeline y no
# existen tal cual en origen)
CAMPOS_HASH = [
    ("NodoRootId",              "root_node_id"),
    ("IdSistema",               "src_system_id"),
    ("ContactoSistemaId",       "customer_system_id"),
    ("ContactoNodoId",          "customer_node_id"),
    ("ContactoCdrId",           "customer_cdrid"),
    ("Username",                "username"),
    ("PartnerDynId",            "src_license_id"),
    ("FechaEmisionUtc",         "bet_ticket_creation_date"),
    ("FechaModificacionUtc",    "bet_ticket_modification_date"),
    ("FechaEmisionLocal",       "bet_ticket_local_creation_date"),
    ("FechaEmisionJornadaNegocio",     "bet_ticket_local_business_creation_date"),
    ("FechaResolucionJornadaNegocio",  "settlement_business_day_date"),
    ("FechaPagoJornadaNegocio",        "payment_business_day_date"),
    ("CodResults",              "cod_results"),
    ("IdResults",               "results_id"),
    ("CodProducto",             "cod_product"),
    ("CodSubproducto",          "cod_subproduct"),
    ("X",                       "bet_ticket_x"),
    ("Y",                       "bet_ticket_y"),
    ("NumeroApuestasUnitarias", "unit_bets_number"),
    ("ImporteApostadoTicket",   "bet_ticket_amount"),
    ("ImportePremio",           "won_amount"),
    ("ImporteCancelado",        "cancelled_amount"),
    ("ImporteBonoUsado",        "bonus_used_amount"),
    ("MultiplicadorInicial",    "initial_multiplier"),
    ("MultiplicadorResolucion", "settlement_multiplier"),
    ("Status",                  "cod_status"),
    ("IsPayback",               "is_payback"),
    ("Lineas",                  "lines"),
    ("Selecciones",             "selections"),
    ("BankLegs",                "bank_legs"),
    ("TipoComplejidadPata",     "complexity_type"),
    ("CodTipoPata",             "cod_market_type"),
    ("CodTipoMercado",          "cod_market_type_alt"),
    ("Combinada",               "cod_combined_leg_type"),
    ("CodCustom",               "cod_custom"),
    ("CodGame",                 "cod_game"),
    ("GameName",                "game"),
    ("GameShortName",           "game_short_name"),
    ("CodEvento",               "cod_event"),
    ("EventName",               "event"),
    ("EventStartDate",          "event_start_date"),
    ("CodCountry",              "cod_country"),
    ("CountryName",             "country"),
    ("SportId",                 "sport_id"),
    ("CodSports",               "cod_sport"),
    ("SportsName",              "sport"),
    ("CodLeague",               "cod_league"),
    ("LeagueName",              "league"),
    ("EnDirecto",               "is_live"),
    ("CodPronostico",           "cod_forecast"),
    ("Pronostico",              "forecast"),
]

_LIC = "Mexico"

print(f"Configuracion OK. Intervalos: {len(intervalos)} ({FI_GLOBAL} -> {FF_GLOBAL})")
print(f"Campos hash: {len(CAMPOS_HASH)} | Sumatorios: {len(_CAMPO_SQL)}")

# COMMAND ----------

_CKPT_PATH = f"{_BASE_PATH}/checkpoint_sport_bet_leg_tickets.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(_CKPT_PATH, titulo="QA Playtech Sport Bet Leg Tickets MX", tabla=T_DEST) or
    QaHtmlReport(titulo="QA Playtech Sport Bet Leg Tickets MX", tabla=T_DEST)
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
        print(f"  ⏭️ Intervalo {fi} → {ff} ya completado — saltando")
        continue
    print(f"\n{'='*70}\nINTERVALO: {fi} → {ff}\n{'='*70}")
    reporte.add_intervalo_inicio(fi, ff)

    _ym = fi[:7].replace("-", "_")
    _T_ORIG_TMP = f"qa_silver_staging.etl.qa_sport_bet_leg_tickets_mx_lhf_{_ym}"
    _T_DEST_TMP = f"qa_silver_staging.etl.qa_sport_bet_leg_tickets_mx_dbx_{_ym}"
    _cols_orig = sorted(set(
        PKs_ORIG
        + [LHF_DATE_COL]
        + [co for co, _ in _CAMPO_SQL.values()]
        + [co for co, _ in CAMPOS_HASH]
    ))
    _cols_orig_str = ", ".join(f"`{c}`" for c in _cols_orig)

    _cols_dest = sorted(set(
        PKs_DEST
        + [DEST_DATE_COL]
        + [cd for _, cd in _CAMPO_SQL.values()]
        + [cd for _, cd in CAMPOS_HASH]
    ))
    _cols_dest_str = ", ".join(f"`{c}`" for c in _cols_dest)

    print(f"    Materializando tablas temporales...")
    spark.sql(f"CREATE OR REPLACE TABLE {_T_ORIG_TMP} AS SELECT {_cols_orig_str} FROM {T_ORIG} WHERE {LHF_DATE_COL} >= '{fi}' AND {LHF_DATE_COL} < '{ff}'")
    spark.sql(f"CREATE OR REPLACE TABLE {_T_DEST_TMP} AS SELECT {_cols_dest_str} FROM {T_DEST} WHERE {DEST_DATE_COL} >= '{fi}' AND {DEST_DATE_COL} < '{ff}'")

    _orig_date = f"o.{LHF_DATE_COL} >= '{fi}' AND o.{LHF_DATE_COL} < '{ff}'"
    _dest_date = f"d.{DEST_DATE_COL} >= '{fi}' AND d.{DEST_DATE_COL} < '{ff}'"
    _orig_where = f"WHERE {LHF_DATE_COL} >= '{fi}' AND {LHF_DATE_COL} < '{ff}'"
    _dest_where = f"WHERE {DEST_DATE_COL} >= '{fi}' AND {DEST_DATE_COL} < '{ff}'"
    _join = _JOIN_ON
    _pk_orig_list = ", ".join(PKs_ORIG)
    _pk_dest_list = ", ".join(PKs_DEST)

    # --- 1. VOLUMETRIA ---
    print("    1. Volumetria")
    df1 = spark.sql(f"""
        WITH
        o  AS (SELECT COUNT(*) c, COUNT(DISTINCT {_pk_orig_list}) d FROM {_T_ORIG_TMP} {_orig_where}),
        de AS (SELECT COUNT(*) c, COUNT(DISTINCT {_pk_dest_list}) d FROM {_T_DEST_TMP} {_dest_where}),
        so AS (SELECT COUNT(*) c FROM {_T_ORIG_TMP} o LEFT ANTI JOIN {_T_DEST_TMP} d ON {_join} WHERE {_orig_date}),
        sd AS (SELECT COUNT(*) c FROM {_T_DEST_TMP} d LEFT ANTI JOIN {_T_ORIG_TMP} o ON {_join} WHERE {_dest_date})
        SELECT '{_LIC}' licencia,'{fi}' fi,'{ff}' ff,
               o.c orig, de.c dest, o.d ids_orig, de.d ids_dest,
               o.c - so.c match, so.c solo_orig, sd.c solo_dest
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
            SELECT o.IdTicket id_ticket, o.BetSlipId betslip_id, o.LegNumber leg_number,
                   o.PartNumber part_number, o.CustBetId cust_bet_id, o.{LHF_DATE_COL},
                   YEAR(o.{LHF_DATE_COL}) anno, MONTH(o.{LHF_DATE_COL}) mes,
                   ROW_NUMBER() OVER (PARTITION BY YEAR(o.{LHF_DATE_COL}), MONTH(o.{LHF_DATE_COL})
                                      ORDER BY o.IdTicket) rn
            FROM {_T_ORIG_TMP} o WHERE {_orig_date}
              AND NOT EXISTS(SELECT 1 FROM {_T_DEST_TMP} d WHERE {_join} AND {_dest_date})
        )
        SELECT id_ticket, betslip_id, leg_number, part_number, cust_bet_id, {LHF_DATE_COL}, anno, mes
        FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
    reporte.add_vt_muestras_orig(_LIC, df_vts_o)

    print("    1c. Muestras temporales solo en destino")
    df_vts_d = spark.sql(f"""
        WITH ranked AS (
            SELECT d.bet_ticket_id id_ticket, d.betslip_id, d.leg_number, d.part_number,
                   d.cust_bet_id, d.{DEST_DATE_COL},
                   YEAR(d.{DEST_DATE_COL}) anno, MONTH(d.{DEST_DATE_COL}) mes,
                   ROW_NUMBER() OVER (PARTITION BY YEAR(d.{DEST_DATE_COL}), MONTH(d.{DEST_DATE_COL})
                                      ORDER BY d.bet_ticket_id) rn
            FROM {_T_DEST_TMP} d WHERE {_dest_date}
              AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} o WHERE {_join} AND {_orig_date})
        )
        SELECT id_ticket, betslip_id, leg_number, part_number, cust_bet_id, {DEST_DATE_COL}, anno, mes
        FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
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
            f"UNION ALL SELECT '{_LIC}','{fi}','{ff}','{nombre}','{cd}',ROUND(o{i},2),ROUND(d{i},2),ROUND(o{i}-d{i},2) FROM orig,dest"
        )
    df2 = spark.sql(f"""
        WITH orig AS (SELECT {_orig_sums} FROM {_T_ORIG_TMP} o WHERE {_orig_date}),
        dest AS (SELECT {_dest_sums} FROM {_T_DEST_TMP} d WHERE {_dest_date})
        SELECT '{_LIC}' lic,'{fi}' fi,'{ff}' ff,'{list(_CAMPO_SQL.keys())[0]}' campo,'{list(_CAMPO_SQL.values())[0][1]}' campo_dest,ROUND(o1,2),ROUND(d1,2),ROUND(o1-d1,2) diff FROM orig,dest
        {'\n                '.join(_unions[1:])}""")
    display(df2)
    reporte.add_sumarios(_LIC, df2)

    # --- 2b. MUESTRAS POR CAMPO CON DESCUADRE ---
    print("    2b. Muestras por campo con descuadre")
    for _, _row in df2.toPandas().iterrows():
        if _row["diff"] != 0 and _row["campo"] in _CAMPO_SQL:
            _co, _cd = _CAMPO_SQL[_row["campo"]]
            _df_s = spark.sql(f"""
                SELECT o.IdTicket id_ticket, o.BetSlipId betslip_id, o.LegNumber leg_number,
                       o.PartNumber part_number, o.CustBetId cust_bet_id, o.{LHF_DATE_COL},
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
                SELECT {_pk_orig_list} FROM {_T_ORIG_TMP} o WHERE {_orig_date}
                GROUP BY {_pk_orig_list} HAVING COUNT(1)>1)),
        dd AS (SELECT COUNT(1) c FROM (
                SELECT {_pk_dest_list} FROM {_T_DEST_TMP} d WHERE {_dest_date}
                GROUP BY {_pk_dest_list} HAVING COUNT(1)>1))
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
          AND NOT EXISTS(SELECT 1 FROM {_T_DEST_TMP} d WHERE {_join})
        GROUP BY no.IsTest
        ORDER BY solo_orig_count DESC""")
    display(df4)
    reporte.add_nodos_solo_orig(_LIC, df4)

    print("    4b. Muestra patas solo en origen")
    df4b = spark.sql(f"""
        SELECT o.IdTicket id_ticket, o.BetSlipId betslip_id, o.LegNumber leg_number,
               o.PartNumber part_number, o.CustBetId, o.Username,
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
               CAST(MIN(d.{DEST_DATE_COL}) AS STRING) min_fecha,
               CAST(MAX(d.{DEST_DATE_COL}) AS STRING) max_fecha
        FROM {_T_DEST_TMP} d
        LEFT JOIN {T_NODOS_DEST} nd ON d.cust_bet_id = nd.cust_bet_id
        WHERE {_dest_date}
          AND NOT EXISTS(SELECT 1 FROM {_T_ORIG_TMP} o WHERE {_join})
        GROUP BY nd.is_test
        ORDER BY solo_dest_count DESC""")
    display(df5)
    reporte.add_nodos_solo_dest(_LIC, df5)

    print("    5b. Muestra patas solo en destino")
    df5b = spark.sql(f"""
        SELECT d.bet_ticket_id id_ticket, d.betslip_id, d.leg_number, d.part_number,
               d.cust_bet_id, d.username,
               d.{DEST_DATE_COL}, d.bet_ticket_amount, d.cod_status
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
        SELECT o.IdTicket id_ticket, o.BetSlipId betslip_id, o.LegNumber leg_number,
               o.PartNumber part_number, o.CustBetId,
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

    # --- 6b. MUESTRA PATAS CON HASH DISTINTO (max 50) ---
    print("    6b. Muestra patas hash distinto")
    df6b = spark.sql("""
        SELECT id_ticket, betslip_id, leg_number, part_number, CustBetId, Username, hash_origen, hash_destino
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
_ruta = f"{_BASE_PATH}/playtech_sport_bet_leg_tickets_mx_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()
