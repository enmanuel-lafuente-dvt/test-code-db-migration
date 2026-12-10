# Databricks notebook source
# MAGIC %sql
# MAGIC select * from qa_silver_staging.playtech.playtech_contacts_siebel_mx limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table qa_silver_staging.playtech.playtech_contacts_siebel_mx

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from qa_silver_staging.playtech.playtech_contacts_siebel_mx where playtech_code = 82551854-- where creation_date >= '2026-06-20'

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from qa_silver_staging.playtech.playtech_actives_nodes_mx

# COMMAND ----------

# 1. Configura tu usuario y la ruta en tu workspace personal
# tu_usuario = "tu_correo@empresa.com"  # <-- CAMBIA ESTO
# ruta_destino = f"/Users/{tu_usuario}/export_tabla_3M"
ruta_destino = f"/Volumes/qa_resources/default/logs/stnd/"
# 2. Cargar la tabla
df = spark.table("qa_silver_staging.playtech.playtech_actives_nodes_mx")

# 3. Exportar a CSV
# coalesce(1): Un solo archivo.
# compression="gzip": Lo comprime para que pese mucho menos y no se cuelgue la descarga.
df.coalesce(1).write \
  .mode("overwrite") \
  .option("header", "true") \
  .option("delimiter", ",") \
  .option("quote", "\"") \
  .option("escape", "\"") \
  .csv(ruta_destino, compression="gzip")

print(f"✅ Exportación completada en: {ruta_destino}")

# COMMAND ----------

# # Cambia la ruta por la que usaste en tu código
# ruta_destino = "/Users/tu_correo@empresa.com/export_tabla_3M_sin_comprimir"

# Listamos el contenido de la carpeta
archivos = dbutils.fs.ls(ruta_destino)
display(archivos)

# COMMAND ----------

import base64
from IPython.display import HTML

# Lee el archivo
with open("dbfs:/Workspace/Users/gonzalo.perales@codere.com/core.master_data_06_05_staging_playtech_contacts_siebel/qa_migration/staging/playtech/playtech_contacts_siebel/part-00000-tid-5079328329398014802-8d4126f4-b7f3-49cf-bb00-c6ee3c429758-10-1-c000.csv.gz", "rb") as f:
    data = f.read()

b64 = base64.b64encode(data).decode()
href = f'<a href="data:file/csv;base64,{b64}" download="mi_archivo.csv">📥 Descargar CSV</a>'
display(HTML(href))

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC select a.CustCasinoId, b.cust_casino_id
# MAGIC from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico a
# MAGIC left join qa_silver_staging.playtech.playtech_actives_nodes_mx b
# MAGIC on a.CustCasinoId = b.cust_casino_id
# MAGIC where b.cust_casino_id is null and a.GenBetCreationUtcDate < '2026-06-26'
# MAGIC     

# COMMAND ----------

# MAGIC %sql
# MAGIC select a.CustCasinoId, b.cust_casino_id, b.casino_creation_utc_date
# MAGIC from qa_silver_staging.playtech.playtech_actives_nodes_mx b 
# MAGIC left join qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico a
# MAGIC on a.CustCasinoId = b.cust_casino_id
# MAGIC where b.casino_creation_utc_date < '2026-06-26' and a.CustCasinoId is null

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from qa_silver_staging.playtech.playtech_actives_nodes_mx where cust_casino_id in (82898804, 82899517, 82899719, 82899807, 82900185, 82901066, 82901656, 82902499, 82902730, 82903614, 82903758, 82898865)

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table qa_silver_staging.playtech.playtech_actives_nodes_mx

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from qa_silver_staging.playtech.playtech_actives_nodes_mx where is_test = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from qa_silver_staging.playtech.playtech_actives_nodes_mx where is_test = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico where IsTest = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC describe qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico where IsTest = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC select a.CustBetId, b.cust_bet_id	
# MAGIC from qa_silver_staging.playtech.playtech_actives_nodes_mx b 
# MAGIC left join qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico a on a.CustBetId=b.cust_bet_id
# MAGIC where a.CustBetId is null and a.IsTest = 0 and b.is_test = 0

# COMMAND ----------

# MAGIC %sql
# MAGIC select a.CustBetId, b.cust_bet_id	
# MAGIC from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico a
# MAGIC left join qa_silver_staging.playtech.playtech_actives_nodes_mx b on a.CustBetId=b.cust_bet_id
# MAGIC where a.CustBetId is null and a.IsTest = 0 and b.is_test = 0

# COMMAND ----------

### Todo lo que tenemos en DBX esta en SQL pero no todo lo de SQL esta en DBX

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct PartnerNodoId from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico where CustCasinoId in (80944486,80944488,80944551,80944636,80944711,80944914,80944941,80945059,80945115,80945159)

# COMMAND ----------

# MAGIC %sql
# MAGIC with nodos_faltantes as(
# MAGIC     select a.CustCasinoId, a.CasinoCreationUtcDate, b.cust_casino_id
# MAGIC from qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico a
# MAGIC left join qa_silver_staging.playtech.playtech_actives_nodes_mx b
# MAGIC on a.CustCasinoId = b.cust_casino_id
# MAGIC where b.cust_casino_id is null
# MAGIC )
# MAGIC
# MAGIC select max(CasinoCreationUtcDate) as max_date, min(CasinoCreationUtcDate) as min_date
# MAGIC from nodos_faltantes

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT 
# MAGIC     a.CustCasinoId, 
# MAGIC     a.CasinoCreationUtcDate, 
# MAGIC     b.cust_casino_id, 
# MAGIC     a.IsTest, 
# MAGIC     b.is_test
# MAGIC FROM qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.nodosactivosplaytechmexico a
# MAGIC LEFT JOIN qa_silver_staging.playtech.playtech_actives_nodes_mx b
# MAGIC     ON a.CustCasinoId = b.cust_casino_id 
# MAGIC     -- AND b.is_test = 1  -- Moved to the ON clause
# MAGIC WHERE b.cust_casino_id IS NULL 
# MAGIC --   AND a.IsTest = 1;
# MAGIC AND a.CasinoCreationUtcDate < '2026-05-25'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from 

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico 

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from qa_silver_staging.playtech.playtech_sport_bet_tickets_mx

# COMMAND ----------

# MAGIC %sql
# MAGIC select a.IdTicket, b.bet_ticket_id
# MAGIC from pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico a
# MAGIC left join qa_silver_staging.playtech.playtech_sport_bet_tickets_mx b
# MAGIC on a.IdTicket = b.bet_ticket_id
# MAGIC where b.bet_ticket_id is null and a.FechaEmisionUtc < '2026-06-25' -- and a.FechaEmisionUtc >= '2026-06-01'

# COMMAND ----------

# MAGIC %sql
# MAGIC with tabla_1 as (
# MAGIC     select a.IdTicket, b.bet_ticket_id, a.FechaEmisionUtc
# MAGIC from pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico a
# MAGIC left join qa_silver_staging.playtech.playtech_sport_bet_tickets_mx b
# MAGIC on a.IdTicket = b.bet_ticket_id
# MAGIC where b.bet_ticket_id is null
# MAGIC )
# MAGIC select min(FechaEmisionUtc), max(FechaEmisionUtc), count(*) from tabla_1 where FechaEmisionUtc < '2026-06-25' --and FechaEmisionUtc >= '2026-06-01'

# COMMAND ----------

# MAGIC %sql
# MAGIC select a.IdTicket, b.bet_ticket_id
# MAGIC from qa_silver_staging.playtech.playtech_sport_bet_tickets_mx b 
# MAGIC left join pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico a
# MAGIC on a.IdTicket = b.bet_ticket_id
# MAGIC where a.IdTicket is null and  bet_ticket_local_creation_date >= '2022-02-10' and bet_ticket_local_creation_date < '2026-06-25'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from qa_silver_staging.playtech.playtech_sport_bet_tickets_mx where bet_ticket_id in (84486577,84455745,84434421,84434080,84409536,84409242,84409004,84408796,84408532,84408097)

# COMMAND ----------

# MAGIC %sql
# MAGIC with tabla_1 as(
# MAGIC select a.IdTicket, b.bet_ticket_id, b.bet_ticket_local_creation_date
# MAGIC from qa_silver_staging.playtech.playtech_sport_bet_tickets_mx b 
# MAGIC left join pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico a
# MAGIC on a.IdTicket = b.bet_ticket_id
# MAGIC where a.IdTicket is null
# MAGIC )
# MAGIC select min(bet_ticket_local_creation_date), max(bet_ticket_local_creation_date), count(*) from tabla_1  where bet_ticket_local_creation_date >= '2022-02-10' and bet_ticket_local_creation_date < '2026-06-25'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.ticketscabeceraplaytechmexico where IdTicket in (9757528,10787608,10787609,10787610,10787611,25193753,61788147,64122452,64672100,65545711,68097172,69706487,70628259,70633679,72310583)
# MAGIC
# MAGIC -- (84486577,84455745,84434421,84434080,84409536,84409242,84409004,84408796,84408532,84408097)
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ¿Están en placed_bets?
# MAGIC SELECT bet_id, cust_id, leg_no, part_no, bet_status, stake, bonus_bal_stake, 
# MAGIC        cr_date, modification_bets_date
# MAGIC FROM pr_silver_playtech.genbet.placed_bets
# MAGIC WHERE bet_id IN (82279077, 82279124, 82279132, 82279137, 82281559)
# MAGIC   AND leg_no = 0 AND part_no = 0; -- in (9757528,10787608,10787609,10787610,10787611,25193753,61788147,64122452,64672100,65545711,68097172,69706487,70628259,70633679,72310583)
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ¿Hay registros de estos bet_id en placed_bets SIN el filtro de leg_no/part_no?
# MAGIC SELECT bet_id, leg_no, part_no, bet_status, cr_date
# MAGIC FROM pr_bronze_playtech.genbet.placed_bets
# MAGIC WHERE bet_id IN (82279077, 82279124, 82279132, 82279137, 82281559);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ¿Hay registros de estos bet_id en placed_bets SIN el filtro de leg_no/part_no?
# MAGIC SELECT bet_id, leg_no, part_no, bet_status, cr_date
# MAGIC FROM qa_lhf_playtechcodereonlinemx_stg.genbet_stg.placed_bets
# MAGIC WHERE bet_id -- IN --(82279077, 82279124, 82279132, 82279137, 82281559);
# MAGIC
# MAGIC IN (9757528,10787608,10787609,10787610,10787611,25193753,61788147,64122452,64672100,65545711,68097172,69706487,70628259,70633679,72310583)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ¿Están en settled_bets?
# MAGIC SELECT bet_id, cust_id, leg_no, part_no, OrderId, RefOrderId, settled_at
# MAGIC FROM pr_silver_playtech.genbet.settled_bets
# MAGIC WHERE bet_id IN (82279077, 82279124, 82279132, 82279137, 82281559)
# MAGIC   AND leg_no = 0 AND part_no = 0;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT pb.bet_id
# MAGIC FROM pr_silver_playtech.genbet.placed_bets pb
# MAGIC WHERE pb.bet_id IN (82279077, 82279124, 82279132, 82279137, 82281559)
# MAGIC   AND pb.leg_no = 0
# MAGIC   AND pb.part_no = 0
# MAGIC   AND pb.bet_status NOT IN ('X')
# MAGIC   AND (pb.stake - pb.bonus_bal_stake) <> 0.0;

# COMMAND ----------


