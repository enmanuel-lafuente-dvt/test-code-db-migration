# Databricks notebook source
# MAGIC %run ../../../qa_html_report_utils

# COMMAND ----------

# MAGIC %md
# MAGIC # QA BGT Sport Bet Tickets
# MAGIC Validacion de migracion LHF to Databricks Silver Staging.
# MAGIC
# MAGIC Pruebas: 1-Volumetria | 2-Sumatorios numericos | 3-PKs duplicadas | 4-Solo origen por nodo | 5-Solo destino por nodo | 6-Nodos TEST | 7-Hash comparativo
# MAGIC
# MAGIC Hash comparativa: activa (prueba 7 + muestra 7b)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

mapeo_origen_destino = {
    "IdTicket":"bet_ticket_id","Sistema":"src_system_id","Ticket_PIN":"bet_ticket_pin",
    "FechaEmision":"bet_ticket_local_creation_date","X":"bet_ticket_x","Y":"bet_ticket_y",
    "NumeroApuestasUnitarias":"bet_ticket_number_of_ways","ImporteApostadoTicket":"bet_ticket_stake",
    "ImportePremio":"bet_ticket_won_amount","ImporteCancelado":"bet_ticket_storno_amount",
    "MultiplicadorInicial":"initial_odd","MultiplicadorResolucion":"settlement_odd",
    "BankLegs":"bet_ticket_bank_leg","Status":"bet_ticket_status",
    "TipoComplejidadPata":"bet_type_leg","IdTicketPIN":"bet_ticket_pin_id",
    "CodNodo":"bgt_nodes_id","CodNodoPagoTicket":"bet_ticket_paidout_node_id",
    "IsPayback":"is_payback","IsFreeBet":"is_freebet",
    "NumberSports":"bet_ticket_number_sports","IdDeporte":"id_sport",
    "SportsId":"bgt_sport_code","NumIsLive":"bet_ticket_number_live",
    "NumIsNotLive":"bet_ticket_number_not_live","Selecciones":"bet_ticket_number_selections",
    "Lineas":"bet_ticket_number_lines","FechaPagoTicket":"bet_ticket_paidout_creation_date",
    "$sq_row_hash":"hashcode","BettingServiceVersion":"bet_ticket_service_version",
    "ClientIP":"bet_ticket_client_ip","ClientVersion":"bet_ticket_client_version",
    "IsMejoraTuPremio":"has_improve_bet_prize","IdClasificacionTicket":"id_bet_clasification",
    "AuditInsertUtcDate":"insert_date","AuditUpdateUtcDate":"update_date",
    "FechaResolucion":"bet_ticket_settled_local_business_creation_date",
    "PeriodoExpiracionDias":"bet_ticket_client_validity_period_in_days",
    "BonusId":"bonus_id","VoucherCode":"voucher_code","DispositivoOnline":"bet_ticket_online_device",
    "GeneratedVoucherByTicketId":"generated_voucher_by_ticket_id",
    "GeneratedBonusId":"generated_bonus_id","GeneratedVoucherCode":"generated_voucher_code"
}
PKs = ["bet_ticket_id","src_system_id"]

licencias = [
    {"nombre":"Victoria","sistema":"2","tbl":"pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria"},
    {"nombre":"Valencia","sistema":"1","tbl":"pr_silver_staging.bgt.bgt_sport_bet_ticket_valencia"},
    {"nombre":"Madrid",  "sistema":"3","tbl":"pr_silver_staging.bgt.bgt_sport_bet_ticket_madrid"},
]
FI_GLOBAL  = "2022-01-01"
FF_GLOBAL  = "2026-06-01"
_BASE_PATH = "/Workspace/Users/gonzalo.perales@codere.com/core.master_data_2026_07_03_nuevos_codigos_validacion/qa_migration/staging/bgt/sport_bet_tickets"
intervalos = [
    (f"{y}-01-01", f"{y+1}-01-01")
    for y in range(int(FI_GLOBAL[:4]), int(FF_GLOBAL[:4]) + 1)
]
T_ORIG       = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabecera"
T_NODOS      = "pr_silver_staging.bgt.active_nodes_bgt"
T_NODOS_ORIG = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.nodosactivos"
_CAMPO_SQL = {
    "ImporteApostadoTicket":   ("ImporteApostadoTicket",   "bet_ticket_stake"),
    "ImportePremio":           ("ImportePremio",            "bet_ticket_won_amount"),
    "ImporteCancelado":        ("ImporteCancelado",         "bet_ticket_storno_amount"),
    "X":                       ("X",                        "bet_ticket_x"),
    "Y":                       ("Y",                        "bet_ticket_y"),
    "NumeroApuestasUnitarias": ("NumeroApuestasUnitarias",  "bet_ticket_number_of_ways"),
    "Selecciones":             ("Selecciones",              "bet_ticket_number_selections"),
    "Lineas":                  ("Lineas",                   "bet_ticket_number_lines"),
    "NumberSports":            ("NumberSports",             "bet_ticket_number_sports"),
    "NumIsLive":               ("NumIsLive",                "bet_ticket_number_live"),
    "NumIsNotLive":            ("NumIsNotLive",             "bet_ticket_number_not_live"),
}
print("Configuracion OK. Licencias:",[l['nombre'] for l in licencias],"| Intervalos:",len(intervalos),f"({FI_GLOBAL[:4]}→{FF_GLOBAL[:4]})")

_CKPT_PATH = f"{_BASE_PATH}/checkpoint_bgt.pkl"
reporte = (
    QaHtmlReport.from_checkpoint(
        _CKPT_PATH,
        titulo="QA BGT Sport Bet Tickets",
        tabla="pr_silver_staging.bgt.bgt_sport_bet_ticket_*",
    ) or
    QaHtmlReport(
        titulo="QA BGT Sport Bet Tickets",
        tabla="pr_silver_staging.bgt.bgt_sport_bet_ticket_*",
    )
)
reporte.set_checkpoint(_CKPT_PATH)
print(f"QaHtmlReport listo | completados: {len(reporte.get_completed_intervals())}/{len(intervalos)} años")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pruebas

# COMMAND ----------

for fi, ff in intervalos:
    if (fi, ff) in reporte.get_completed_intervals():
        print(f"  ⏭️ Año {fi[:4]} ya completado — saltando")
        continue
    print(f"\n{'='*70}\nAÑO: {fi[:4]}\n{'='*70}")
    reporte.add_intervalo_inicio(fi, ff)

    for lic in licencias:
        n, s, t = lic["nombre"], lic["sistema"], lic["tbl"]
        print(f"\n  -- {n} (sistema={s}) --")

        vn = (f"vn AS (SELECT DISTINCT bgt_nodes_id FROM {T_NODOS} "
              f"WHERE src_system_id={s} AND is_test=false "
              f"AND EXISTS(SELECT 1 FROM {T_ORIG} x "
              f"WHERE x.CodNodo=bgt_nodes_id AND x.Sistema='{s}' AND x.FechaEmision<'2016-01-01'))")

        # --- 1. VOLUMETRIA ---
        print("    1. Volumetria")
        df1 = spark.sql(f"""
            WITH {vn},
            o AS (SELECT COUNT(*) c FROM {T_ORIG} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
                  WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'),
            d AS (SELECT COUNT(*) c FROM {t} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
                  WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'),
            m AS (SELECT COUNT(*) c FROM {T_ORIG} tc
                  INNER JOIN {t} v ON tc.IdTicket=v.bet_ticket_id AND tc.Sistema=v.src_system_id
                  INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
                  WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                    AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}')
            SELECT '{n}' licencia,'{fi}' fi,'{ff}' ff,
                   o.c orig,d.c dest,m.c match,o.c-m.c solo_orig,d.c-m.c solo_dest FROM o,d,m""")
        display(df1)
        reporte.add_volumetria(n, df1)

        # --- 1b. VOLUMETRIA TEMPORAL (por año/mes) ---
        print("    1b. Volumetria temporal")
        df_vt = spark.sql(f"""
            WITH {vn},
            orig_ym AS (
                SELECT YEAR(tc.FechaEmision) anno,MONTH(tc.FechaEmision) mes,COUNT(*) cnt_orig
                FROM {T_ORIG} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
                WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                GROUP BY YEAR(tc.FechaEmision),MONTH(tc.FechaEmision)
            ),
            dest_ym AS (
                SELECT YEAR(v.bet_ticket_local_creation_date) anno,
                       MONTH(v.bet_ticket_local_creation_date) mes,COUNT(*) cnt_dest
                FROM {t} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
                WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
                GROUP BY YEAR(v.bet_ticket_local_creation_date),MONTH(v.bet_ticket_local_creation_date)
            )
            SELECT COALESCE(o.anno,d.anno) anno,COALESCE(o.mes,d.mes) mes,
                   COALESCE(o.cnt_orig,0) cnt_orig,COALESCE(d.cnt_dest,0) cnt_dest,
                   COALESCE(o.cnt_orig,0)-COALESCE(d.cnt_dest,0) diff
            FROM orig_ym o FULL OUTER JOIN dest_ym d ON o.anno=d.anno AND o.mes=d.mes
            ORDER BY anno,mes""")
        reporte.add_vol_temporal(n, df_vt)

        # --- 1c. MUESTRAS TEMPORALES (TOP 5 por año/mes con descuadre) ---
        print("    1c. Muestras temporales solo en origen")
        df_vts_o = spark.sql(f"""
            WITH {vn},
            ranked AS (
                SELECT tc.IdTicket id_ticket,tc.CodNodo bgt_nodes_id,tc.FechaEmision fecha_emision,
                       YEAR(tc.FechaEmision) anno,MONTH(tc.FechaEmision) mes,
                       ROW_NUMBER() OVER (PARTITION BY YEAR(tc.FechaEmision),MONTH(tc.FechaEmision)
                                          ORDER BY tc.IdTicket) rn
                FROM {T_ORIG} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
                WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                  AND NOT EXISTS(SELECT 1 FROM {t} v
                                 WHERE v.bet_ticket_id=tc.IdTicket AND v.src_system_id=tc.Sistema
                                   AND v.bet_ticket_local_creation_date>='{fi}'
                                   AND v.bet_ticket_local_creation_date<'{ff}')
            )
            SELECT id_ticket,bgt_nodes_id,fecha_emision,anno,mes FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
        reporte.add_vt_muestras_orig(n, df_vts_o)

        print("    1c. Muestras temporales solo en destino")
        df_vts_d = spark.sql(f"""
            WITH {vn},
            ranked AS (
                SELECT v.bet_ticket_id id_ticket,v.bgt_nodes_id,
                       v.bet_ticket_local_creation_date fecha_emision,
                       YEAR(v.bet_ticket_local_creation_date) anno,
                       MONTH(v.bet_ticket_local_creation_date) mes,
                       ROW_NUMBER() OVER (PARTITION BY YEAR(v.bet_ticket_local_creation_date),
                                          MONTH(v.bet_ticket_local_creation_date)
                                          ORDER BY v.bet_ticket_id) rn
                FROM {t} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
                WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
                  AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc
                                 WHERE tc.IdTicket=v.bet_ticket_id AND tc.Sistema=v.src_system_id
                                   AND tc.Sistema='{s}'
                                   AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}')
            )
            SELECT id_ticket,bgt_nodes_id,fecha_emision,anno,mes FROM ranked WHERE rn<=5 ORDER BY anno,mes""")
        reporte.add_vt_muestras_dest(n, df_vts_d)

        # --- 2. SUMATORIOS NUMERICOS (sobre PKs coincidentes) ---
        print("    2. Sumatorios numericos")
        df2 = spark.sql(f"""
            WITH m AS (
                SELECT CAST(tc.ImporteApostadoTicket AS DECIMAL(38,6)) o1,CAST(v.bet_ticket_stake AS DECIMAL(38,6)) d1,
                       CAST(tc.ImportePremio AS DECIMAL(38,6)) o2,CAST(v.bet_ticket_won_amount AS DECIMAL(38,6)) d2,
                       CAST(tc.ImporteCancelado AS DECIMAL(38,6)) o3,CAST(v.bet_ticket_storno_amount AS DECIMAL(38,6)) d3,
                       CAST(tc.X AS DECIMAL(38,6)) o4,CAST(v.bet_ticket_x AS DECIMAL(38,6)) d4,
                       CAST(tc.Y AS DECIMAL(38,6)) o5,CAST(v.bet_ticket_y AS DECIMAL(38,6)) d5,
                       CAST(tc.NumeroApuestasUnitarias AS DECIMAL(38,6)) o6,CAST(v.bet_ticket_number_of_ways AS DECIMAL(38,6)) d6,
                       CAST(tc.Selecciones AS DECIMAL(38,6)) o7,CAST(v.bet_ticket_number_selections AS DECIMAL(38,6)) d7,
                       CAST(tc.Lineas AS DECIMAL(38,6)) o8,CAST(v.bet_ticket_number_lines AS DECIMAL(38,6)) d8,
                       CAST(tc.NumberSports AS DECIMAL(38,6)) o9,CAST(v.bet_ticket_number_sports AS DECIMAL(38,6)) d9,
                       CAST(tc.NumIsLive AS DECIMAL(38,6)) o10,CAST(v.bet_ticket_number_live AS DECIMAL(38,6)) d10,
                       CAST(tc.NumIsNotLive AS DECIMAL(38,6)) o11,CAST(v.bet_ticket_number_not_live AS DECIMAL(38,6)) d11
                FROM {T_ORIG} tc INNER JOIN {t} v ON tc.IdTicket=v.bet_ticket_id AND tc.Sistema=v.src_system_id
                WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                  AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}')
            SELECT '{n}' lic,'{fi}' fi,'{ff}' ff,'ImporteApostadoTicket' campo,'bet_ticket_stake' campo_dest,
                   ROUND(SUM(o1),2) s_orig,ROUND(SUM(d1),2) s_dest,ROUND(SUM(o1)-SUM(d1),2) diff FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','ImportePremio','bet_ticket_won_amount',ROUND(SUM(o2),2),ROUND(SUM(d2),2),ROUND(SUM(o2)-SUM(d2),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','ImporteCancelado','bet_ticket_storno_amount',ROUND(SUM(o3),2),ROUND(SUM(d3),2),ROUND(SUM(o3)-SUM(d3),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','X','bet_ticket_x',ROUND(SUM(o4),2),ROUND(SUM(d4),2),ROUND(SUM(o4)-SUM(d4),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','Y','bet_ticket_y',ROUND(SUM(o5),2),ROUND(SUM(d5),2),ROUND(SUM(o5)-SUM(d5),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','NumeroApuestasUnitarias','bet_ticket_number_of_ways',ROUND(SUM(o6),2),ROUND(SUM(d6),2),ROUND(SUM(o6)-SUM(d6),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','Selecciones','bet_ticket_number_selections',ROUND(SUM(o7),2),ROUND(SUM(d7),2),ROUND(SUM(o7)-SUM(d7),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','Lineas','bet_ticket_number_lines',ROUND(SUM(o8),2),ROUND(SUM(d8),2),ROUND(SUM(o8)-SUM(d8),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','NumberSports','bet_ticket_number_sports',ROUND(SUM(o9),2),ROUND(SUM(d9),2),ROUND(SUM(o9)-SUM(d9),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','NumIsLive','bet_ticket_number_live',ROUND(SUM(o10),2),ROUND(SUM(d10),2),ROUND(SUM(o10)-SUM(d10),2) FROM m
            UNION ALL SELECT '{n}','{fi}','{ff}','NumIsNotLive','bet_ticket_number_not_live',ROUND(SUM(o11),2),ROUND(SUM(d11),2),ROUND(SUM(o11)-SUM(d11),2) FROM m""")
        display(df2)
        reporte.add_sumarios(n, df2)

        # --- 2b. MUESTRAS POR CAMPO CON DESCUADRE NUMERICO ---
        print("    2b. Muestras por campo con descuadre")
        for _, _row in df2.toPandas().iterrows():
            if _row["diff"] != 0 and _row["campo"] in _CAMPO_SQL:
                _co, _cd = _CAMPO_SQL[_row["campo"]]
                _df_s = spark.sql(f"""
                    SELECT tc.IdTicket id_ticket,tc.CodNodo bgt_nodes_id,
                           tc.FechaEmision fecha_emision,
                           CAST(tc.{_co} AS DECIMAL(38,6)) val_origen,
                           CAST(v.{_cd} AS DECIMAL(38,6)) val_destino,
                           ROUND(CAST(tc.{_co} AS DECIMAL(38,6))
                                 -CAST(v.{_cd} AS DECIMAL(38,6)),6) diferencia
                    FROM {T_ORIG} tc
                    INNER JOIN {t} v ON tc.IdTicket=v.bet_ticket_id AND tc.Sistema=v.src_system_id
                    WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                      AND v.bet_ticket_local_creation_date>='{fi}'
                      AND v.bet_ticket_local_creation_date<'{ff}'
                      AND (
                          CAST(tc.{_co} AS DECIMAL(38,6)) != CAST(v.{_cd} AS DECIMAL(38,6))
                          OR (tc.{_co} IS NOT NULL AND v.{_cd} IS NULL)
                          OR (tc.{_co} IS NULL  AND v.{_cd} IS NOT NULL)
                      )
                    ORDER BY diferencia DESC NULLS LAST
                    LIMIT 5""")
                reporte.add_sumario_muestra(n, _row["campo"], _df_s)

        # --- 3. PKs DUPLICADAS ---
        print("    3. PKs duplicadas")
        df3 = spark.sql(f"""
            WITH do AS (SELECT COUNT(1) c FROM (
                    SELECT IdTicket,Sistema FROM {T_ORIG}
                    WHERE Sistema='{s}' AND FechaEmision>='{fi}' AND FechaEmision<'{ff}'
                    GROUP BY IdTicket,Sistema HAVING COUNT(1)>1)),
            dd AS (SELECT COUNT(1) c FROM (
                    SELECT bet_ticket_id,src_system_id FROM {t}
                    WHERE bet_ticket_local_creation_date>='{fi}' AND bet_ticket_local_creation_date<'{ff}'
                    GROUP BY bet_ticket_id,src_system_id HAVING COUNT(1)>1))
            SELECT '{n}' lic,'{fi}' fi,'{ff}' ff,do.c dup_orig,dd.c dup_dest FROM do,dd""")
        display(df3)
        reporte.add_duplicados(n, df3)

        # --- 4. SOLO EN ORIGEN POR NODO ---
        print("    4. Solo en origen por nodo")
        df4 = spark.sql(f"""
            WITH {vn}
            SELECT tc.CodNodo bgt_nodes_id,
                   no.n_Name nombre_nodo_origen,
                   CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
                   nd.bgt_node_name nombre_nodo_destino,
                   CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
                   COUNT(1) solo_orig_count,
                   MIN(tc.FechaEmision) min_fecha,MAX(tc.FechaEmision) max_fecha
            FROM {T_ORIG} tc
            INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
            LEFT  JOIN {T_NODOS_ORIG} no ON tc.CodNodo=no.n_NodesId AND no.IdSistema=CAST('{s}' AS INT)
            LEFT  JOIN {T_NODOS} nd ON tc.CodNodo=nd.bgt_nodes_id AND nd.src_system_id={s}
            WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
              AND NOT EXISTS(SELECT 1 FROM {t} v
                             WHERE v.bet_ticket_id=tc.IdTicket AND v.src_system_id=tc.Sistema
                               AND v.bet_ticket_local_creation_date>='{fi}'
                               AND v.bet_ticket_local_creation_date<'{ff}')
            GROUP BY tc.CodNodo,no.n_Name,no.IsTest,nd.bgt_node_name,nd.is_test
            ORDER BY solo_orig_count DESC""")
        display(df4)
        reporte.add_nodos_solo_orig(n, df4)

        # --- 4b. MUESTRA TICKETS SOLO EN ORIGEN ---
        print("    4b. Muestra tickets solo en origen")
        df4b = spark.sql(f"""
            WITH {vn}
            SELECT tc.IdTicket id_ticket,tc.Sistema src_system_id,tc.CodNodo bgt_nodes_id,
                   tc.FechaEmision fecha_emision,ROUND(tc.ImporteApostadoTicket,2) importe_apostado,
                   tc.Status status
            FROM {T_ORIG} tc INNER JOIN vn ON tc.CodNodo=vn.bgt_nodes_id
            WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
              AND NOT EXISTS(SELECT 1 FROM {t} v
                             WHERE v.bet_ticket_id=tc.IdTicket AND v.src_system_id=tc.Sistema
                               AND v.bet_ticket_local_creation_date>='{fi}'
                               AND v.bet_ticket_local_creation_date<'{ff}')
            LIMIT 20""")
        reporte.add_muestra_orig(n, df4b)

        # --- 5. SOLO EN DESTINO POR NODO ---
        print("    5. Solo en destino por nodo")
        df5 = spark.sql(f"""
            WITH {vn}
            SELECT v.bgt_nodes_id,
                   nd.bgt_node_name nombre_nodo_destino,
                   CASE WHEN nd.is_test=true THEN 'SI' ELSE 'NO' END is_test_destino,
                   no.n_Name nombre_nodo_origen,
                   CASE WHEN no.IsTest=1 THEN 'SI' ELSE 'NO' END is_test_origen,
                   COUNT(1) solo_dest_count,
                   MIN(v.bet_ticket_local_creation_date) min_fecha,
                   MAX(v.bet_ticket_local_creation_date) max_fecha
            FROM {t} v
            INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
            LEFT  JOIN {T_NODOS} nd ON v.bgt_nodes_id=nd.bgt_nodes_id AND nd.src_system_id={s}
            LEFT  JOIN {T_NODOS_ORIG} no ON v.bgt_nodes_id=no.n_NodesId AND no.IdSistema=CAST('{s}' AS INT)
            WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
              AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc
                             WHERE tc.IdTicket=v.bet_ticket_id AND tc.Sistema=v.src_system_id
                               AND tc.Sistema='{s}'
                               AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}')
            GROUP BY v.bgt_nodes_id,nd.bgt_node_name,nd.is_test,no.n_Name,no.IsTest
            ORDER BY solo_dest_count DESC""")
        display(df5)
        reporte.add_nodos_solo_dest(n, df5)

        # --- 5b. MUESTRA TICKETS SOLO EN DESTINO ---
        print("    5b. Muestra tickets solo en destino")
        df5b = spark.sql(f"""
            WITH {vn}
            SELECT v.bet_ticket_id,v.src_system_id,v.bgt_nodes_id,
                   v.bet_ticket_local_creation_date fecha_emision,
                   ROUND(v.bet_ticket_stake,2) importe_apostado,v.bet_ticket_status status
            FROM {t} v INNER JOIN vn ON v.bgt_nodes_id=vn.bgt_nodes_id
            WHERE v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
              AND NOT EXISTS(SELECT 1 FROM {T_ORIG} tc
                             WHERE tc.IdTicket=v.bet_ticket_id AND tc.Sistema=v.src_system_id
                               AND tc.Sistema='{s}'
                               AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}')
            LIMIT 20""")
        reporte.add_muestra_dest(n, df5b)

        # --- 7. HASH COMPARATIVO POR FILA (PKs coincidentes) ---
        print("    7. Hash comparativo")
        df7 = spark.sql(f"""
            WITH matched AS (
                SELECT
                    sha2(concat_ws('|',
                        coalesce(trim(cast(tc.Ticket_PIN as string)),''),
                        coalesce(date_format(tc.FechaEmision,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(cast(tc.X as string),''),
                        coalesce(cast(tc.Y as string),''),
                        coalesce(cast(tc.NumeroApuestasUnitarias as string),''),
                        coalesce(cast(cast(tc.ImporteApostadoTicket as decimal(38,6)) as string),''),
                        coalesce(cast(cast(tc.ImportePremio as decimal(38,6)) as string),''),
                        coalesce(cast(cast(tc.ImporteCancelado as decimal(38,6)) as string),''),
                        coalesce(cast(cast(tc.MultiplicadorInicial as decimal(38,6)) as string),''),
                        coalesce(cast(cast(tc.MultiplicadorResolucion as decimal(38,6)) as string),''),
                        coalesce(cast(tc.BankLegs as string),''),
                        coalesce(cast(tc.Status as string),''),
                        coalesce(cast(tc.TipoComplejidadPata as string),''),
                        coalesce(trim(cast(tc.IdTicketPIN as string)),''),
                        coalesce(cast(tc.CodNodo as string),''),
                        coalesce(cast(tc.CodNodoPagoTicket as string),''),
                        coalesce(cast(cast(tc.IsPayback as int) as string),''),
                        coalesce(cast(cast(tc.IsFreeBet as int) as string),''),
                        coalesce(cast(tc.NumberSports as string),''),
                        coalesce(cast(tc.IdDeporte as string),''),
                        coalesce(cast(tc.SportsId as string),''),
                        coalesce(cast(tc.NumIsLive as string),''),
                        coalesce(cast(tc.NumIsNotLive as string),''),
                        coalesce(cast(tc.Selecciones as string),''),
                        coalesce(cast(tc.Lineas as string),''),
                        coalesce(date_format(tc.FechaPagoTicket,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(trim(cast(tc.BettingServiceVersion as string)),''),
                        coalesce(trim(cast(tc.ClientIP as string)),''),
                        coalesce(trim(cast(tc.ClientVersion as string)),''),
                        coalesce(cast(cast(tc.IsMejoraTuPremio as int) as string),''),
                        coalesce(cast(tc.IdClasificacionTicket as string),''),
                        coalesce(date_format(tc.FechaResolucion,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(cast(tc.PeriodoExpiracionDias as string),''),
                        coalesce(cast(tc.BonusId as string),''),
                        coalesce(trim(cast(tc.VoucherCode as string)),''),
                        coalesce(trim(cast(tc.DispositivoOnline as string)),''),
                        coalesce(cast(tc.GeneratedVoucherByTicketId as string),''),
                        coalesce(cast(tc.GeneratedBonusId as string),''),
                        coalesce(trim(cast(tc.GeneratedVoucherCode as string)),'')
                    ), 256) AS hash_origen,
                    sha2(concat_ws('|',
                        coalesce(trim(cast(v.bet_ticket_pin as string)),''),
                        coalesce(date_format(v.bet_ticket_local_creation_date,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(cast(v.bet_ticket_x as string),''),
                        coalesce(cast(v.bet_ticket_y as string),''),
                        coalesce(cast(v.bet_ticket_number_of_ways as string),''),
                        coalesce(cast(cast(v.bet_ticket_stake as decimal(38,6)) as string),''),
                        coalesce(cast(cast(v.bet_ticket_won_amount as decimal(38,6)) as string),''),
                        coalesce(cast(cast(v.bet_ticket_storno_amount as decimal(38,6)) as string),''),
                        coalesce(cast(cast(v.initial_odd as decimal(38,6)) as string),''),
                        coalesce(cast(cast(v.settlement_odd as decimal(38,6)) as string),''),
                        coalesce(cast(v.bet_ticket_bank_leg as string),''),
                        coalesce(cast(v.bet_ticket_status as string),''),
                        coalesce(cast(v.bet_type_leg as string),''),
                        coalesce(trim(cast(v.bet_ticket_pin_id as string)),''),
                        coalesce(cast(v.bgt_nodes_id as string),''),
                        coalesce(cast(v.bet_ticket_paidout_node_id as string),''),
                        coalesce(cast(cast(v.is_payback as int) as string),''),
                        coalesce(cast(cast(v.is_freebet as int) as string),''),
                        coalesce(cast(v.bet_ticket_number_sports as string),''),
                        coalesce(cast(v.id_sport as string),''),
                        coalesce(cast(v.bgt_sport_code as string),''),
                        coalesce(cast(v.bet_ticket_number_live as string),''),
                        coalesce(cast(v.bet_ticket_number_not_live as string),''),
                        coalesce(cast(v.bet_ticket_number_selections as string),''),
                        coalesce(cast(v.bet_ticket_number_lines as string),''),
                        coalesce(date_format(v.bet_ticket_paidout_creation_date,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(trim(cast(v.bet_ticket_service_version as string)),''),
                        coalesce(trim(cast(v.bet_ticket_client_ip as string)),''),
                        coalesce(trim(cast(v.bet_ticket_client_version as string)),''),
                        coalesce(cast(cast(v.has_improve_bet_prize as int) as string),''),
                        coalesce(cast(v.id_bet_clasification as string),''),
                        coalesce(date_format(v.bet_ticket_settled_local_business_creation_date,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(cast(v.bet_ticket_client_validity_period_in_days as string),''),
                        coalesce(cast(v.bonus_id as string),''),
                        coalesce(trim(cast(v.voucher_code as string)),''),
                        coalesce(trim(cast(v.bet_ticket_online_device as string)),''),
                        coalesce(cast(v.generated_voucher_by_ticket_id as string),''),
                        coalesce(cast(v.generated_bonus_id as string),''),
                        coalesce(trim(cast(v.generated_voucher_code as string)),'')
                    ), 256) AS hash_destino
                FROM {T_ORIG} tc
                INNER JOIN {t} v ON tc.IdTicket=v.bet_ticket_id AND tc.Sistema=v.src_system_id
                WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                  AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
            )
            SELECT '{n}' licencia,'{fi}' fi,'{ff}' ff,
                   COUNT(1) total_pks,
                   SUM(CASE WHEN hash_origen=hash_destino THEN 1 ELSE 0 END) hash_igual,
                   SUM(CASE WHEN hash_origen!=hash_destino THEN 1 ELSE 0 END) hash_distinto
            FROM matched""")
        display(df7)
        reporte.add_hash(n, df7)

        # --- 7b. MUESTRA TICKETS CON HASH DISTINTO (max 50 por licencia) ---
        print("    7b. Muestra tickets hash distinto")
        df7b = spark.sql(f"""
            WITH matched AS (
                SELECT tc.IdTicket id_ticket, tc.CodNodo bgt_nodes_id,
                       tc.FechaEmision fecha_emision,
                    sha2(concat_ws('|',
                        coalesce(trim(cast(tc.Ticket_PIN as string)),''),
                        coalesce(date_format(tc.FechaEmision,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(cast(tc.X as string),''),
                        coalesce(cast(tc.Y as string),''),
                        coalesce(cast(tc.NumeroApuestasUnitarias as string),''),
                        coalesce(cast(cast(tc.ImporteApostadoTicket as decimal(38,6)) as string),''),
                        coalesce(cast(cast(tc.ImportePremio as decimal(38,6)) as string),''),
                        coalesce(cast(cast(tc.ImporteCancelado as decimal(38,6)) as string),''),
                        coalesce(cast(cast(tc.MultiplicadorInicial as decimal(38,6)) as string),''),
                        coalesce(cast(cast(tc.MultiplicadorResolucion as decimal(38,6)) as string),''),
                        coalesce(cast(tc.BankLegs as string),''),
                        coalesce(cast(tc.Status as string),''),
                        coalesce(cast(tc.TipoComplejidadPata as string),''),
                        coalesce(trim(cast(tc.IdTicketPIN as string)),''),
                        coalesce(cast(tc.CodNodo as string),''),
                        coalesce(cast(tc.CodNodoPagoTicket as string),''),
                        coalesce(cast(cast(tc.IsPayback as int) as string),''),
                        coalesce(cast(cast(tc.IsFreeBet as int) as string),''),
                        coalesce(cast(tc.NumberSports as string),''),
                        coalesce(cast(tc.IdDeporte as string),''),
                        coalesce(cast(tc.SportsId as string),''),
                        coalesce(cast(tc.NumIsLive as string),''),
                        coalesce(cast(tc.NumIsNotLive as string),''),
                        coalesce(cast(tc.Selecciones as string),''),
                        coalesce(cast(tc.Lineas as string),''),
                        coalesce(date_format(tc.FechaPagoTicket,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(trim(cast(tc.BettingServiceVersion as string)),''),
                        coalesce(trim(cast(tc.ClientIP as string)),''),
                        coalesce(trim(cast(tc.ClientVersion as string)),''),
                        coalesce(cast(cast(tc.IsMejoraTuPremio as int) as string),''),
                        coalesce(cast(tc.IdClasificacionTicket as string),''),
                        coalesce(date_format(tc.FechaResolucion,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(cast(tc.PeriodoExpiracionDias as string),''),
                        coalesce(cast(tc.BonusId as string),''),
                        coalesce(trim(cast(tc.VoucherCode as string)),''),
                        coalesce(trim(cast(tc.DispositivoOnline as string)),''),
                        coalesce(cast(tc.GeneratedVoucherByTicketId as string),''),
                        coalesce(cast(tc.GeneratedBonusId as string),''),
                        coalesce(trim(cast(tc.GeneratedVoucherCode as string)),'')
                    ), 256) AS hash_origen,
                    sha2(concat_ws('|',
                        coalesce(trim(cast(v.bet_ticket_pin as string)),''),
                        coalesce(date_format(v.bet_ticket_local_creation_date,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(cast(v.bet_ticket_x as string),''),
                        coalesce(cast(v.bet_ticket_y as string),''),
                        coalesce(cast(v.bet_ticket_number_of_ways as string),''),
                        coalesce(cast(cast(v.bet_ticket_stake as decimal(38,6)) as string),''),
                        coalesce(cast(cast(v.bet_ticket_won_amount as decimal(38,6)) as string),''),
                        coalesce(cast(cast(v.bet_ticket_storno_amount as decimal(38,6)) as string),''),
                        coalesce(cast(cast(v.initial_odd as decimal(38,6)) as string),''),
                        coalesce(cast(cast(v.settlement_odd as decimal(38,6)) as string),''),
                        coalesce(cast(v.bet_ticket_bank_leg as string),''),
                        coalesce(cast(v.bet_ticket_status as string),''),
                        coalesce(cast(v.bet_type_leg as string),''),
                        coalesce(trim(cast(v.bet_ticket_pin_id as string)),''),
                        coalesce(cast(v.bgt_nodes_id as string),''),
                        coalesce(cast(v.bet_ticket_paidout_node_id as string),''),
                        coalesce(cast(cast(v.is_payback as int) as string),''),
                        coalesce(cast(cast(v.is_freebet as int) as string),''),
                        coalesce(cast(v.bet_ticket_number_sports as string),''),
                        coalesce(cast(v.id_sport as string),''),
                        coalesce(cast(v.bgt_sport_code as string),''),
                        coalesce(cast(v.bet_ticket_number_live as string),''),
                        coalesce(cast(v.bet_ticket_number_not_live as string),''),
                        coalesce(cast(v.bet_ticket_number_selections as string),''),
                        coalesce(cast(v.bet_ticket_number_lines as string),''),
                        coalesce(date_format(v.bet_ticket_paidout_creation_date,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(trim(cast(v.bet_ticket_service_version as string)),''),
                        coalesce(trim(cast(v.bet_ticket_client_ip as string)),''),
                        coalesce(trim(cast(v.bet_ticket_client_version as string)),''),
                        coalesce(cast(cast(v.has_improve_bet_prize as int) as string),''),
                        coalesce(cast(v.id_bet_clasification as string),''),
                        coalesce(date_format(v.bet_ticket_settled_local_business_creation_date,'yyyy-MM-dd HH:mm:ss'),''),
                        coalesce(cast(v.bet_ticket_client_validity_period_in_days as string),''),
                        coalesce(cast(v.bonus_id as string),''),
                        coalesce(trim(cast(v.voucher_code as string)),''),
                        coalesce(trim(cast(v.bet_ticket_online_device as string)),''),
                        coalesce(cast(v.generated_voucher_by_ticket_id as string),''),
                        coalesce(cast(v.generated_bonus_id as string),''),
                        coalesce(trim(cast(v.generated_voucher_code as string)),'')
                    ), 256) AS hash_destino
                FROM {T_ORIG} tc
                INNER JOIN {t} v ON tc.IdTicket=v.bet_ticket_id AND tc.Sistema=v.src_system_id
                WHERE tc.Sistema='{s}' AND tc.FechaEmision>='{fi}' AND tc.FechaEmision<'{ff}'
                  AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
            )
            SELECT id_ticket, bgt_nodes_id, fecha_emision, hash_origen, hash_destino
            FROM matched
            WHERE hash_origen != hash_destino
            ORDER BY id_ticket
            LIMIT 50""")
        display(df7b)
        reporte.add_hash_muestra(n, df7b)

    # --- 6. NODOS TEST EN DESTINO (3 licencias juntas) ---
    print("\n  -- 6. Nodos TEST en destino --")
    df6 = spark.sql(f"""
        SELECT 'Victoria' sistema,'{fi}' fi,'{ff}' ff,COUNT(1) tickets_nodos_test
        FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_victoria v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=2
        WHERE an.is_test=true
          AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
        UNION ALL
        SELECT 'Valencia','{fi}','{ff}',COUNT(1)
        FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_valencia v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=1
        WHERE an.is_test=true
          AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
        UNION ALL
        SELECT 'Madrid','{fi}','{ff}',COUNT(1)
        FROM pr_silver_staging.bgt.bgt_sport_bet_ticket_madrid v
        INNER JOIN {T_NODOS} an ON v.bgt_nodes_id=an.bgt_nodes_id AND an.src_system_id=3
        WHERE an.is_test=true
          AND v.bet_ticket_local_creation_date>='{fi}' AND v.bet_ticket_local_creation_date<'{ff}'
        ORDER BY sistema""")
    display(df6)
    reporte.add_nodos_test(df6)
    reporte.cerrar_intervalo()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generar y guardar informe HTML

# COMMAND ----------

from datetime import datetime as _dt
_ts   = _dt.now().strftime('%Y%m%d_%H%M')
_ruta = f"{_BASE_PATH}/sport_bet_tickets_{_ts}.html"
reporte.guardar(_ruta)
reporte.previsualizar()
