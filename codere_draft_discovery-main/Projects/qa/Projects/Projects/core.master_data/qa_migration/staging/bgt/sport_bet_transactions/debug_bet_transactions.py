# Databricks notebook source
# MAGIC %md
# MAGIC # 🔍 Debug Descuadres Campos Numéricos — BGT Sports Bet Transactions
# MAGIC
# MAGIC Notebook para investigar manualmente descuadres entre origen (LHF `transaccionesps`) y destino Databricks.
# MAGIC Lanza celda a celda, revisa el resultado y usa los IDs encontrados para profundizar.
# MAGIC
# MAGIC | Campo origen | Campo destino | Tabla ETL intermedia |
# MAGIC |---|---|---|
# MAGIC | OpenStakes | open_stakes | step3/final (acct 3) |
# MAGIC | LostStakes | lost_stakes | step3/final (acct 9) |
# MAGIC | WonStakes | won_stakes | step3/final (acct 10) |
# MAGIC | CancelledStakes | cancelled_stakes | step3/final (acct 23) |
# MAGIC | WonAmount | won_amount | step3/final (acct 11) |
# MAGIC | BonusAmount | bonus_amount | step3/final (acct 105, ELSE NULL) |
# MAGIC | CancelledAmount | cancelled_amount | step3/final (acct 25) |
# MAGIC | RealWonAmount | real_won_amount | step3/final (acct 11 con signo + acct 102 tipos 120/121/150/151) |
# MAGIC | Tax1Amount | tax1_amount | step3/final (acct 2704 tipos 120/150 + acct 4 tipos 121/151) |
# MAGIC | Tax2Amount | tax2_amount | step3/final (acct 2705 tipos 120/150 + acct 2701 tipos 121/151) |
# MAGIC | PaidOutTax1 | paid_out_tax1 | step3/final (acct 2704 tipos 160-230/1170/1171 * -1 + acct 4 node=10111) |
# MAGIC | PaidOutTax2 | paid_out_tax2 | step3/final (acct 2705 tipos 160-230/1170/1171 * -1 + acct 2701 node=10111) |
# MAGIC | FreeBetOpenStakes | free_bet_open_stakes | final UNION ALL freebet (acct 3) |
# MAGIC | FreeBetLostStakes | free_bet_lost_stakes | final UNION ALL freebet (acct 9) |
# MAGIC | FreeBetWonStakes | free_bet_won_stakes | final UNION ALL freebet (acct 10) |
# MAGIC | FreeBetCancelledStakes | freebet_cancelled_stakes | final UNION ALL freebet (acct 23) |
# MAGIC | FreeBetWonAmount | free_bet_won_amount | final UNION ALL freebet (acct 11) |
# MAGIC | FreeBetCancelledAmount | free_bet_cancelled_amount | final UNION ALL freebet (acct 25) |
# MAGIC | FreeBetRealWonAmount | free_bet_real_won_amount | final UNION ALL freebet (acct 11+102) |
# MAGIC | FreeBetTax1Amount | free_bet_tax1_amount | final UNION ALL freebet (acct 2704+4) |
# MAGIC | FreeBetTax2Amount | free_bet_tax2_amount | final UNION ALL freebet (acct 2705+2701) |
# MAGIC | FreeBonusAmount | free_bonus_amount | final UNION ALL freebet (acct 105) |
# MAGIC | CodNodo2 | bgt_node_channel_id | step2B (nodo reasignado) |
# MAGIC | IsARC | is_arc | step2A (betresults subtype 201/202) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## ⚙️ Configuración — ajusta estos valores antes de lanzar

# COMMAND ----------

LICENSE = "victoria"     # victoria | valencia | madrid
SISTEMA = "2"          # victoria=2 | valencia=1 | madrid=3
FI      = "2025-01-01"
FF      = "2026-01-01"

FI_DH   = int(FI.replace('-', '')) * 100   # ej: 2023010100
FF_DH   = int(FF.replace('-', '')) * 100   # ej: 2024010100

T_ORIG    = "pr_lhf_esazstgaadd_codereframeworkbi_stg.stg.transaccionesps"
T_DEST    = f"qa_silver_staging.bgt.bgt_sports_bet_transactions_{LICENSE}"
T_ETL     = f"qa_silver_staging.etl.aux_bgt_sports_bet_transactions_{LICENSE}"
T_SRC_PAY = f"pr_silver_bgt_{LICENSE}.{LICENSE}_paymentservice"
T_SRC_BET = f"pr_silver_bgt_{LICENSE}.{LICENSE}_bettingservice"
T_SRC_BON = f"pr_silver_bgt_{LICENSE}.{LICENSE}_bonusservice"
T_NODES   = "pr_silver_staging.bgt.active_nodes_bgt"

print(f"LICENSE={LICENSE} | SISTEMA={SISTEMA} | FI={FI} | FF={FF}")
print(f"FI_DH={FI_DH} | FF_DH={FF_DH}")
print(f"ORIGEN : {T_ORIG}")
print(f"DESTINO: {T_DEST}")
print(f"ETL    : {T_ETL}_<step>")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 📊 U.0 — Resumen global de todos los campos numéricos
# MAGIC
# MAGIC Replica el sumario del QA report. `diff != 0` → ese campo necesita investigación.
# MAGIC Join por `t_TransactionsId = transactions_id AND Sistema = src_system_id`.

# COMMAND ----------

spark.sql(f"""
WITH m AS (
    SELECT
        CAST(tc.OpenStakes              AS DECIMAL(38,6)) o1,   CAST(v.open_stakes              AS DECIMAL(38,6)) d1,
        CAST(tc.LostStakes              AS DECIMAL(38,6)) o2,   CAST(v.lost_stakes              AS DECIMAL(38,6)) d2,
        CAST(tc.WonStakes               AS DECIMAL(38,6)) o3,   CAST(v.won_stakes               AS DECIMAL(38,6)) d3,
        CAST(tc.CancelledStakes         AS DECIMAL(38,6)) o4,   CAST(v.cancelled_stakes         AS DECIMAL(38,6)) d4,
        CAST(tc.WonAmount               AS DECIMAL(38,6)) o5,   CAST(v.won_amount               AS DECIMAL(38,6)) d5,
        CAST(tc.BonusAmount             AS DECIMAL(38,6)) o6,   CAST(v.bonus_amount             AS DECIMAL(38,6)) d6,
        CAST(tc.CancelledAmount         AS DECIMAL(38,6)) o7,   CAST(v.cancelled_amount         AS DECIMAL(38,6)) d7,
        CAST(tc.Tax1Amount              AS DECIMAL(38,6)) o8,   CAST(v.tax1_amount              AS DECIMAL(38,6)) d8,
        CAST(tc.Tax2Amount              AS DECIMAL(38,6)) o9,   CAST(v.tax2_amount              AS DECIMAL(38,6)) d9,
        CAST(tc.PaidOutTax1             AS DECIMAL(38,6)) o10,  CAST(v.paid_out_tax1            AS DECIMAL(38,6)) d10,
        CAST(tc.PaidOutTax2             AS DECIMAL(38,6)) o11,  CAST(v.paid_out_tax2            AS DECIMAL(38,6)) d11,
        CAST(tc.FreeBetOpenStakes       AS DECIMAL(38,6)) o12,  CAST(v.free_bet_open_stakes     AS DECIMAL(38,6)) d12,
        CAST(tc.FreeBetLostStakes       AS DECIMAL(38,6)) o13,  CAST(v.free_bet_lost_stakes     AS DECIMAL(38,6)) d13,
        CAST(tc.FreeBetWonStakes        AS DECIMAL(38,6)) o14,  CAST(v.free_bet_won_stakes      AS DECIMAL(38,6)) d14,
        CAST(tc.FreeBetCancelledStakes  AS DECIMAL(38,6)) o15,  CAST(v.freebet_cancelled_stakes AS DECIMAL(38,6)) d15,
        CAST(tc.RealWonAmount           AS DECIMAL(38,6)) o16,  CAST(v.real_won_amount          AS DECIMAL(38,6)) d16,
        CAST(tc.FreeBetWonAmount        AS DECIMAL(38,6)) o17,  CAST(v.free_bet_won_amount      AS DECIMAL(38,6)) d17,
        CAST(tc.FreeBetCancelledAmount  AS DECIMAL(38,6)) o18,  CAST(v.free_bet_cancelled_amount AS DECIMAL(38,6)) d18,
        CAST(tc.FreeBetRealWonAmount    AS DECIMAL(38,6)) o19,  CAST(v.free_bet_real_won_amount AS DECIMAL(38,6)) d19,
        CAST(tc.FreeBetTax1Amount       AS DECIMAL(38,6)) o20,  CAST(v.free_bet_tax1_amount     AS DECIMAL(38,6)) d20,
        CAST(tc.FreeBetTax2Amount       AS DECIMAL(38,6)) o21,  CAST(v.free_bet_tax2_amount     AS DECIMAL(38,6)) d21,
        CAST(tc.FreeBonusAmount         AS DECIMAL(38,6)) o22,  CAST(v.free_bonus_amount        AS DECIMAL(38,6)) d22
    FROM {T_ORIG} tc
    INNER JOIN {T_DEST} v
        ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
    WHERE tc.Sistema = '{SISTEMA}'
      AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
      AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
      AND v.transactions_local_creation_date_hour >= {FI_DH}
      AND v.transactions_local_creation_date_hour <  {FF_DH}
)
SELECT 'OpenStakes'             campo, 'open_stakes'               campo_dest, ROUND(SUM(o1),2)  s_orig, ROUND(SUM(d1),2)  s_dest, ROUND(SUM(o1)-SUM(d1),2)  diff FROM m
UNION ALL SELECT 'LostStakes',          'lost_stakes',              ROUND(SUM(o2),2),  ROUND(SUM(d2),2),  ROUND(SUM(o2)-SUM(d2),2)   FROM m
UNION ALL SELECT 'WonStakes',           'won_stakes',               ROUND(SUM(o3),2),  ROUND(SUM(d3),2),  ROUND(SUM(o3)-SUM(d3),2)   FROM m
UNION ALL SELECT 'CancelledStakes',     'cancelled_stakes',         ROUND(SUM(o4),2),  ROUND(SUM(d4),2),  ROUND(SUM(o4)-SUM(d4),2)   FROM m
UNION ALL SELECT 'WonAmount',           'won_amount',               ROUND(SUM(o5),2),  ROUND(SUM(d5),2),  ROUND(SUM(o5)-SUM(d5),2)   FROM m
UNION ALL SELECT 'BonusAmount',         'bonus_amount',             ROUND(SUM(o6),2),  ROUND(SUM(d6),2),  ROUND(SUM(o6)-SUM(d6),2)   FROM m
UNION ALL SELECT 'CancelledAmount',     'cancelled_amount',         ROUND(SUM(o7),2),  ROUND(SUM(d7),2),  ROUND(SUM(o7)-SUM(d7),2)   FROM m
UNION ALL SELECT 'Tax1Amount',          'tax1_amount',              ROUND(SUM(o8),2),  ROUND(SUM(d8),2),  ROUND(SUM(o8)-SUM(d8),2)   FROM m
UNION ALL SELECT 'Tax2Amount',          'tax2_amount',              ROUND(SUM(o9),2),  ROUND(SUM(d9),2),  ROUND(SUM(o9)-SUM(d9),2)   FROM m
UNION ALL SELECT 'PaidOutTax1',         'paid_out_tax1',            ROUND(SUM(o10),2), ROUND(SUM(d10),2), ROUND(SUM(o10)-SUM(d10),2) FROM m
UNION ALL SELECT 'PaidOutTax2',         'paid_out_tax2',            ROUND(SUM(o11),2), ROUND(SUM(d11),2), ROUND(SUM(o11)-SUM(d11),2) FROM m
UNION ALL SELECT 'FreeBetOpenStakes',   'free_bet_open_stakes',     ROUND(SUM(o12),2), ROUND(SUM(d12),2), ROUND(SUM(o12)-SUM(d12),2) FROM m
UNION ALL SELECT 'FreeBetLostStakes',   'free_bet_lost_stakes',     ROUND(SUM(o13),2), ROUND(SUM(d13),2), ROUND(SUM(o13)-SUM(d13),2) FROM m
UNION ALL SELECT 'FreeBetWonStakes',    'free_bet_won_stakes',      ROUND(SUM(o14),2), ROUND(SUM(d14),2), ROUND(SUM(o14)-SUM(d14),2) FROM m
UNION ALL SELECT 'FreeBetCancelledStakes','freebet_cancelled_stakes',ROUND(SUM(o15),2), ROUND(SUM(d15),2), ROUND(SUM(o15)-SUM(d15),2) FROM m
UNION ALL SELECT 'RealWonAmount',       'real_won_amount',          ROUND(SUM(o16),2), ROUND(SUM(d16),2), ROUND(SUM(o16)-SUM(d16),2) FROM m
UNION ALL SELECT 'FreeBetWonAmount',    'free_bet_won_amount',      ROUND(SUM(o17),2), ROUND(SUM(d17),2), ROUND(SUM(o17)-SUM(d17),2) FROM m
UNION ALL SELECT 'FreeBetCancelledAmount','free_bet_cancelled_amount',ROUND(SUM(o18),2),ROUND(SUM(d18),2), ROUND(SUM(o18)-SUM(d18),2) FROM m
UNION ALL SELECT 'FreeBetRealWonAmount','free_bet_real_won_amount',  ROUND(SUM(o19),2), ROUND(SUM(d19),2), ROUND(SUM(o19)-SUM(d19),2) FROM m
UNION ALL SELECT 'FreeBetTax1Amount',   'free_bet_tax1_amount',     ROUND(SUM(o20),2), ROUND(SUM(d20),2), ROUND(SUM(o20)-SUM(d20),2) FROM m
UNION ALL SELECT 'FreeBetTax2Amount',   'free_bet_tax2_amount',     ROUND(SUM(o21),2), ROUND(SUM(d21),2), ROUND(SUM(o21)-SUM(d21),2) FROM m
UNION ALL SELECT 'FreeBonusAmount',     'free_bonus_amount',        ROUND(SUM(o22),2), ROUND(SUM(d22),2), ROUND(SUM(o22)-SUM(d22),2) FROM m
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 1️⃣ Registros perdidos en la pipeline
# MAGIC
# MAGIC **Causas posibles de que una transacción esté en origen pero no en destino:**
# MAGIC 1. Sin `journalentries` con `j_StatusNr=100001` → excluida en step1.
# MAGIC 2. Su `a_AccountsId` apunta a un `a_AccountNamesNr` no contemplado (no in 3,4,9,10,23,11,25,2705,2704,102,105) → excluida en step3 INNER JOIN Accounts.
# MAGIC 3. El nodo asociado no está en `active_nodes_bgt` → excluida en step3 INNER JOIN.
# MAGIC 4. El nodo es de tipo 102 → filtrado en step3 WHERE.
# MAGIC 5. El ticket de esa transacción no tiene ninguna transacción con `t_transactiontypesnr IN (100, 101)` → step2B vacío → JOIN excluyente en final.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.1 — Top transacciones en origen sin correspondencia en destino

# COMMAND ----------

spark.sql(f"""
SELECT
    tc.t_TransactionsId,
    tc.Sistema,
    tc.DiaHoraCreacionTransaccion,
    tc.a_NodesNr,
    tc.t_BetTicketsNr,
    tc.CodProducto,
    tc.OpenStakes,
    tc.WonAmount
FROM {T_ORIG} tc
LEFT JOIN {T_DEST} v
    ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
WHERE tc.Sistema = '{SISTEMA}'
  AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
  AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
  AND v.transactions_id IS NULL
ORDER BY tc.DiaHoraCreacionTransaccion DESC
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.2 — ¿Fue capturada en step1?
# MAGIC Si no aparece en step1 → la transacción no tenía journalentries con `j_StatusNr=100001`.

# COMMAND ----------

TRANSACTION_ID = 0  # <- CAMBIAR por un ID de la celda 1.1

spark.sql(f"""
SELECT t_TransactionsId, TransactionUtcDate, t_TransactionTypesNr, t_BetTicketsNr,
       j_DebitAccountNr, j_CreditAccountNr, j_BalanceParam1, j_BalanceParam2, j_Amount
FROM {T_ETL}_step1
WHERE t_TransactionsId = {TRANSACTION_ID}
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.3 — ¿Por qué se perdió en step3? (Accounts + active_nodes_bgt)
# MAGIC Verifica si la cuenta de la transacción está en el set permitido y si el nodo existe en active_nodes_bgt.

# COMMAND ----------

spark.sql(f"""
SELECT
    j.j_TransactionsNr,
    j.j_DebitAccountNr,
    j.j_CreditAccountNr,
    a_deb.a_NodesNr    AS debit_NodesNr,
    a_deb.a_AccountNamesNr AS debit_AccountNamesNr,
    a_cre.a_NodesNr    AS credit_NodesNr,
    a_cre.a_AccountNamesNr AS credit_AccountNamesNr,
    n_deb.bgt_nodes_id AS debit_node_in_active,
    n_deb.bgt_node_types_cd AS debit_node_type,
    n_cre.bgt_nodes_id AS credit_node_in_active,
    n_cre.bgt_node_types_cd AS credit_node_type
FROM {T_SRC_PAY}.journalentries j
LEFT JOIN {T_SRC_PAY}.Accounts a_deb ON j.j_DebitAccountNr  = a_deb.a_AccountsId
LEFT JOIN {T_SRC_PAY}.Accounts a_cre ON j.j_CreditAccountNr = a_cre.a_AccountsId
LEFT JOIN {T_NODES} n_deb ON a_deb.a_NodesNr = n_deb.bgt_nodes_id AND n_deb.src_system_id = {SISTEMA} AND n_deb.is_test = false
LEFT JOIN {T_NODES} n_cre ON a_cre.a_NodesNr = n_cre.bgt_nodes_id AND n_cre.src_system_id = {SISTEMA} AND n_cre.is_test = false
WHERE j.j_TransactionsNr = {TRANSACTION_ID}
  AND j.j_StatusNr = 100001
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1.4 — ¿El ticket tiene transacciones tipo 100/101 para step2B?
# MAGIC Si no hay ninguna transacción con `t_transactiontypesnr IN (100, 101)` para el ticket → step2B no genera fila → JOIN excluyente en final → transacción no aparece en destino.

# COMMAND ----------

TICKET_ID_CHECK = 0  # <- CAMBIAR por el t_BetTicketsNr de la transacción

spark.sql(f"""
SELECT t_TransactionsId, t_transactiontypesnr, t_NodesNr1, t_NodesNr2, t_CreationDate
FROM {T_SRC_PAY}.transactions
WHERE t_betticketsnr = {TICKET_ID_CHECK}
  AND t_transactiontypesnr IN (100, 101)
ORDER BY t_TransactionsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 2️⃣ Stakes: open / lost / won / cancelled + cancelled_amount
# MAGIC
# MAGIC **Qué son:** Importes de apuesta abierta/perdida/ganada/cancelada y cancelados.
# MAGIC **ETL step:** `step3`/`final` — pivot de `a_AccountNamesNr` sobre `j_Amount` (débito negado, crédito positivo).
# MAGIC - `open_stakes` → acct 3
# MAGIC - `lost_stakes` → acct 9
# MAGIC - `won_stakes` → acct 10
# MAGIC - `cancelled_stakes` → acct 23
# MAGIC - `cancelled_amount` → acct 25
# MAGIC
# MAGIC **Causas habituales:** Transacción perdida en INNER JOIN Accounts/nodes → importe no sumado.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.1 — Top transacciones con diferencia en stakes

# COMMAND ----------

spark.sql(f"""
SELECT
    tc.t_TransactionsId         AS transactions_id,
    tc.a_NodesNr                AS bgt_nodes_id,
    tc.DiaHoraCreacionTransaccion,
    tc.t_BetTicketsNr           AS bet_ticket_id,
    CAST(tc.OpenStakes      AS DECIMAL(38,6)) AS open_stakes_orig,      CAST(v.open_stakes      AS DECIMAL(38,6)) AS open_stakes_dest,
    CAST(tc.LostStakes      AS DECIMAL(38,6)) AS lost_stakes_orig,      CAST(v.lost_stakes      AS DECIMAL(38,6)) AS lost_stakes_dest,
    CAST(tc.WonStakes       AS DECIMAL(38,6)) AS won_stakes_orig,       CAST(v.won_stakes       AS DECIMAL(38,6)) AS won_stakes_dest,
    CAST(tc.CancelledStakes AS DECIMAL(38,6)) AS cancelled_stakes_orig, CAST(v.cancelled_stakes AS DECIMAL(38,6)) AS cancelled_stakes_dest,
    CAST(tc.CancelledAmount AS DECIMAL(38,6)) AS cancelled_amt_orig,    CAST(v.cancelled_amount AS DECIMAL(38,6)) AS cancelled_amt_dest
FROM {T_ORIG} tc
INNER JOIN {T_DEST} v
    ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
WHERE tc.Sistema = '{SISTEMA}'
  AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
  AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
  AND v.transactions_local_creation_date_hour >= {FI_DH}
  AND v.transactions_local_creation_date_hour <  {FF_DH}
  AND (
      CAST(tc.OpenStakes      AS DECIMAL(38,6)) != CAST(v.open_stakes      AS DECIMAL(38,6))
      OR CAST(tc.LostStakes   AS DECIMAL(38,6)) != CAST(v.lost_stakes      AS DECIMAL(38,6))
      OR CAST(tc.WonStakes    AS DECIMAL(38,6)) != CAST(v.won_stakes       AS DECIMAL(38,6))
      OR CAST(tc.CancelledStakes AS DECIMAL(38,6)) != CAST(v.cancelled_stakes AS DECIMAL(38,6))
      OR CAST(tc.CancelledAmount AS DECIMAL(38,6)) != CAST(v.cancelled_amount AS DECIMAL(38,6))
      OR (tc.OpenStakes IS NOT NULL AND v.open_stakes IS NULL)
  )
ORDER BY ABS(COALESCE(CAST(tc.OpenStakes AS DECIMAL(38,6)), 0) - COALESCE(CAST(v.open_stakes AS DECIMAL(38,6)), 0)) DESC NULLS LAST
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 — ETL step3 para la transacción
# MAGIC Verifica qué cuentas (a_AccountNamesNr) y montos (Amount) llegaron a step3. Si faltan accts 3/9/10/23/25 → perdidas en INNER JOIN con Accounts o active_nodes_bgt.

# COMMAND ----------

TRANSACTION_ID = 0  # <- CAMBIAR por un ID de la celda 2.1

spark.sql(f"""
SELECT t_TransactionsId, t_BetTicketsNr, a_NodesNr, a_AccountNamesNr,
       bgt_node_types_cd, Amount, is_arc, TransactionLocalDate
FROM {T_ETL}_step3
WHERE t_TransactionsId = {TRANSACTION_ID}
ORDER BY a_AccountNamesNr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 — JournalEntries fuente para la transacción
# MAGIC Verifica el importe crudo en origen y las cuentas asociadas.

# COMMAND ----------

spark.sql(f"""
SELECT
    j.j_TransactionsNr, j.j_StatusNr,
    j.j_DebitAccountNr,  a_deb.a_AccountNamesNr AS debit_acct_name,
    j.j_CreditAccountNr, a_cre.a_AccountNamesNr AS credit_acct_name,
    j.j_Amount, j.j_BalanceParam1, j.j_BalanceParam2
FROM {T_SRC_PAY}.journalentries j
LEFT JOIN {T_SRC_PAY}.Accounts a_deb ON j.j_DebitAccountNr  = a_deb.a_AccountsId
LEFT JOIN {T_SRC_PAY}.Accounts a_cre ON j.j_CreditAccountNr = a_cre.a_AccountsId
WHERE j.j_TransactionsNr = {TRANSACTION_ID}
ORDER BY j.j_StatusNr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 3️⃣ WonAmount y RealWonAmount
# MAGIC
# MAGIC **Qué son:**
# MAGIC - `won_amount` → acct 11 (suma directa de Amount).
# MAGIC - `real_won_amount` → acct 11 con signo (`Amount < 0` o `Amount > 0`) + acct 102 para `t_TransactionTypesNr IN (120,121,150,151)`.
# MAGIC
# MAGIC **ETL step:** `step3`/`final`.
# MAGIC **Causas habituales:** acct 102 filtrada fuera de active_nodes_bgt → RealWonAmount no incluye parte de retención.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.1 — Top transacciones con diferencia en WonAmount o RealWonAmount

# COMMAND ----------

spark.sql(f"""
SELECT
    tc.t_TransactionsId         AS transactions_id,
    tc.a_NodesNr,
    tc.DiaHoraCreacionTransaccion,
    CAST(tc.WonAmount       AS DECIMAL(38,6)) AS won_amt_orig,     CAST(v.won_amount       AS DECIMAL(38,6)) AS won_amt_dest,
    ROUND(CAST(tc.WonAmount AS DECIMAL(38,6)) - CAST(v.won_amount AS DECIMAL(38,6)), 6) AS diff_won,
    CAST(tc.RealWonAmount   AS DECIMAL(38,6)) AS real_won_orig,    CAST(v.real_won_amount  AS DECIMAL(38,6)) AS real_won_dest,
    ROUND(CAST(tc.RealWonAmount AS DECIMAL(38,6)) - CAST(v.real_won_amount AS DECIMAL(38,6)), 6) AS diff_real_won
FROM {T_ORIG} tc
INNER JOIN {T_DEST} v
    ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
WHERE tc.Sistema = '{SISTEMA}'
  AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
  AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
  AND v.transactions_local_creation_date_hour >= {FI_DH}
  AND v.transactions_local_creation_date_hour <  {FF_DH}
  AND (
      CAST(tc.WonAmount     AS DECIMAL(38,6)) != CAST(v.won_amount     AS DECIMAL(38,6))
      OR CAST(tc.RealWonAmount AS DECIMAL(38,6)) != CAST(v.real_won_amount AS DECIMAL(38,6))
      OR (tc.WonAmount IS NOT NULL AND v.won_amount IS NULL)
      OR (tc.RealWonAmount IS NOT NULL AND v.real_won_amount IS NULL)
  )
ORDER BY ABS(ROUND(CAST(tc.RealWonAmount AS DECIMAL(38,6)) - CAST(v.real_won_amount AS DECIMAL(38,6)), 6)) DESC NULLS LAST
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 — ETL step3 para la transacción (accts 11 y 102)
# MAGIC Verifica los montos de acct 11 y 102 con sus `t_TransactionTypesNr`.
# MAGIC Si acct 102 no aparece → no llegó al step3 (nodo filtrado en INNER JOIN active_nodes_bgt).

# COMMAND ----------

TRANSACTION_ID = 0  # <- CAMBIAR por un ID de la celda 3.1

spark.sql(f"""
SELECT t_TransactionsId, a_AccountNamesNr, t_TransactionTypesNr, Amount, bgt_node_types_cd, a_NodesNr
FROM {T_ETL}_step3
WHERE t_TransactionsId = {TRANSACTION_ID}
  AND a_AccountNamesNr IN (11, 102)
ORDER BY a_AccountNamesNr, t_TransactionTypesNr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 4️⃣ BonusAmount
# MAGIC
# MAGIC **Qué es:** Importe de bono asociado a la transacción.
# MAGIC **ETL step:** `step3`/`final` — acct 105, `ELSE NULL` (no 0 → si no hay movimiento en acct 105, queda NULL en destino).
# MAGIC **Causas habituales:** El nodo de la cuenta 105 no está en active_nodes_bgt → Amount no capturado → NULL en destino.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.1 — Top transacciones con diferencia en BonusAmount

# COMMAND ----------

spark.sql(f"""
SELECT
    tc.t_TransactionsId         AS transactions_id,
    tc.a_NodesNr,
    tc.DiaHoraCreacionTransaccion,
    CAST(tc.BonusAmount AS DECIMAL(38,6)) AS bonus_orig,
    CAST(v.bonus_amount AS DECIMAL(38,6)) AS bonus_dest,
    ROUND(CAST(tc.BonusAmount AS DECIMAL(38,6)) - CAST(v.bonus_amount AS DECIMAL(38,6)), 6) AS diff
FROM {T_ORIG} tc
INNER JOIN {T_DEST} v
    ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
WHERE tc.Sistema = '{SISTEMA}'
  AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
  AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
  AND v.transactions_local_creation_date_hour >= {FI_DH}
  AND v.transactions_local_creation_date_hour <  {FF_DH}
  AND (
      CAST(tc.BonusAmount AS DECIMAL(38,6)) != CAST(v.bonus_amount AS DECIMAL(38,6))
      OR (tc.BonusAmount IS NOT NULL AND v.bonus_amount IS NULL)
      OR (tc.BonusAmount IS NULL     AND v.bonus_amount IS NOT NULL)
  )
ORDER BY ABS(ROUND(CAST(tc.BonusAmount AS DECIMAL(38,6)) - CAST(v.bonus_amount AS DECIMAL(38,6)), 6)) DESC NULLS LAST
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4.2 — ETL step3 para la transacción (acct 105)

# COMMAND ----------

TRANSACTION_ID = 0  # <- CAMBIAR por un ID de la celda 4.1

spark.sql(f"""
SELECT t_TransactionsId, a_AccountNamesNr, Amount, a_NodesNr, bgt_node_types_cd
FROM {T_ETL}_step3
WHERE t_TransactionsId = {TRANSACTION_ID}
  AND a_AccountNamesNr = 105
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 5️⃣ Tax1Amount y Tax2Amount
# MAGIC
# MAGIC **Qué son:** Importes de impuesto 1 y 2 (retenciones).
# MAGIC **ETL step:** `step3`/`final`:
# MAGIC - `tax1_amount` → acct 2704 (`t_TransactionTypesNr IN (120,150)`) + acct 4 (`IN (121,151)`)
# MAGIC - `tax2_amount` → acct 2705 (`IN (120,150)`) + acct 2701 (`IN (121,151)`)
# MAGIC
# MAGIC **Causas habituales:** Tipo de transacción fuera de los rangos contemplados → acumulado en 0 pero origen tiene valor.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 — Top transacciones con diferencia en Tax1Amount o Tax2Amount

# COMMAND ----------

spark.sql(f"""
SELECT
    tc.t_TransactionsId         AS transactions_id,
    tc.a_NodesNr,
    tc.DiaHoraCreacionTransaccion,
    CAST(tc.Tax1Amount AS DECIMAL(38,6)) AS tax1_orig,  CAST(v.tax1_amount AS DECIMAL(38,6)) AS tax1_dest,
    ROUND(CAST(tc.Tax1Amount AS DECIMAL(38,6)) - CAST(v.tax1_amount AS DECIMAL(38,6)), 6) AS diff_tax1,
    CAST(tc.Tax2Amount AS DECIMAL(38,6)) AS tax2_orig,  CAST(v.tax2_amount AS DECIMAL(38,6)) AS tax2_dest,
    ROUND(CAST(tc.Tax2Amount AS DECIMAL(38,6)) - CAST(v.tax2_amount AS DECIMAL(38,6)), 6) AS diff_tax2
FROM {T_ORIG} tc
INNER JOIN {T_DEST} v
    ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
WHERE tc.Sistema = '{SISTEMA}'
  AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
  AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
  AND v.transactions_local_creation_date_hour >= {FI_DH}
  AND v.transactions_local_creation_date_hour <  {FF_DH}
  AND (
      CAST(tc.Tax1Amount AS DECIMAL(38,6)) != CAST(v.tax1_amount AS DECIMAL(38,6))
      OR CAST(tc.Tax2Amount AS DECIMAL(38,6)) != CAST(v.tax2_amount AS DECIMAL(38,6))
      OR (tc.Tax1Amount IS NOT NULL AND v.tax1_amount IS NULL)
      OR (tc.Tax2Amount IS NOT NULL AND v.tax2_amount IS NULL)
  )
ORDER BY ABS(ROUND(CAST(tc.Tax1Amount AS DECIMAL(38,6)) - CAST(v.tax1_amount AS DECIMAL(38,6)), 6)) DESC NULLS LAST
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.2 — ETL step3 para la transacción (accts de impuesto + tipos)
# MAGIC Tipos contemplados: tax1 → (acct 2704, tipos 120/150) y (acct 4, tipos 121/151). tax2 → (acct 2705, tipos 120/150) y (acct 2701, tipos 121/151).
# MAGIC Si el tipo de transacción no está en esos rangos → la suma no se captura.

# COMMAND ----------

TRANSACTION_ID = 0  # <- CAMBIAR por un ID de la celda 5.1

spark.sql(f"""
SELECT t_TransactionsId, a_AccountNamesNr, t_TransactionTypesNr, Amount, a_NodesNr
FROM {T_ETL}_step3
WHERE t_TransactionsId = {TRANSACTION_ID}
  AND a_AccountNamesNr IN (2704, 4, 2705, 2701)
ORDER BY a_AccountNamesNr, t_TransactionTypesNr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 6️⃣ PaidOutTax1 y PaidOutTax2
# MAGIC
# MAGIC **Qué son:** Impuestos pagados al reembolso/retiro.
# MAGIC **ETL step:** `step3`/`final`, lógica compleja:
# MAGIC - `paid_out_tax1`: acct 2704 con tipos `(160,161,170,171,180,181,200,201,210,211,220,221,230,1170,1171)` AND `t_BetTicketsNr > 0` → `Amount * (-1)`;
# MAGIC   O acct 4 con `bgt_node_types_cd = 10111` → `Amount`
# MAGIC - `paid_out_tax2`: igual con accts 2705 y 2701.
# MAGIC
# MAGIC **Causas habituales:** `bgt_node_types_cd` del nodo no es 10111 cuando LHF espera que sí lo sea. O tipo de transacción fuera del rango.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.1 — Top transacciones con diferencia en PaidOutTax1 o PaidOutTax2

# COMMAND ----------

spark.sql(f"""
SELECT
    tc.t_TransactionsId         AS transactions_id,
    tc.a_NodesNr,
    tc.DiaHoraCreacionTransaccion,
    CAST(tc.PaidOutTax1 AS DECIMAL(38,6)) AS pot1_orig,  CAST(v.paid_out_tax1 AS DECIMAL(38,6)) AS pot1_dest,
    ROUND(CAST(tc.PaidOutTax1 AS DECIMAL(38,6)) - CAST(v.paid_out_tax1 AS DECIMAL(38,6)), 6) AS diff_pot1,
    CAST(tc.PaidOutTax2 AS DECIMAL(38,6)) AS pot2_orig,  CAST(v.paid_out_tax2 AS DECIMAL(38,6)) AS pot2_dest,
    ROUND(CAST(tc.PaidOutTax2 AS DECIMAL(38,6)) - CAST(v.paid_out_tax2 AS DECIMAL(38,6)), 6) AS diff_pot2
FROM {T_ORIG} tc
INNER JOIN {T_DEST} v
    ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
WHERE tc.Sistema = '{SISTEMA}'
  AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
  AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
  AND v.transactions_local_creation_date_hour >= {FI_DH}
  AND v.transactions_local_creation_date_hour <  {FF_DH}
  AND (
      CAST(tc.PaidOutTax1 AS DECIMAL(38,6)) != CAST(v.paid_out_tax1 AS DECIMAL(38,6))
      OR CAST(tc.PaidOutTax2 AS DECIMAL(38,6)) != CAST(v.paid_out_tax2 AS DECIMAL(38,6))
      OR (tc.PaidOutTax1 IS NOT NULL AND v.paid_out_tax1 IS NULL)
      OR (tc.PaidOutTax2 IS NOT NULL AND v.paid_out_tax2 IS NULL)
  )
ORDER BY ABS(ROUND(CAST(tc.PaidOutTax1 AS DECIMAL(38,6)) - CAST(v.paid_out_tax1 AS DECIMAL(38,6)), 6)) DESC NULLS LAST
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2 — ETL step3 para la transacción (PaidOut: accts 2704/2705/4/2701 con tipos y node_type)

# COMMAND ----------

TRANSACTION_ID = 0  # <- CAMBIAR por un ID de la celda 6.1

spark.sql(f"""
SELECT t_TransactionsId, a_AccountNamesNr, t_TransactionTypesNr, t_BetTicketsNr,
       bgt_node_types_cd, a_NodesNr, Amount
FROM {T_ETL}_step3
WHERE t_TransactionsId = {TRANSACTION_ID}
  AND a_AccountNamesNr IN (2704, 2705, 4, 2701)
ORDER BY a_AccountNamesNr, t_TransactionTypesNr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 7️⃣ Free-Bet: free_bet_open_stakes / ... / free_bonus_amount
# MAGIC
# MAGIC **Qué son:** Los mismos importes que las columnas normales pero para tickets free-bet (apostados con voucher).
# MAGIC **ETL step:** `final` — UNION ALL sobre step3 que aplica un JOIN triple:
# MAGIC 1. `betticketproperties` (`btp_keyTypesNr = BTP_KEYTYPESNR` OR `btp_Key = 'VoucherCode'`)
# MAGIC 2. `bonusvouchers` (`btp_Value = bv_BonusVoucherCode`)
# MAGIC 3. `bonusoffers` (`bv_BonusOfferNr = bo_BonusOfferId AND bo_BonusTypeNr IN (1,2,7)`)
# MAGIC
# MAGIC **Causas habituales:**
# MAGIC 1. El ticket tiene voucher pero `bo_BonusTypeNr` no es 1, 2 ni 7 → excluido del branch freebet.
# MAGIC 2. `btp_keyTypesNr` distinto del esperado por licencia (victoria/valencia=22, madrid=39) → no matchea.
# MAGIC 3. Voucher code no existe en `bonusvouchers` → JOIN falla silenciosamente.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.1 — Top transacciones con diferencia en campos FreeBet

# COMMAND ----------

spark.sql(f"""
SELECT
    tc.t_TransactionsId         AS transactions_id,
    tc.t_BetTicketsNr           AS bet_ticket_id,
    tc.DiaHoraCreacionTransaccion,
    CAST(tc.FreeBetOpenStakes  AS DECIMAL(38,6)) AS fb_open_orig,  CAST(v.free_bet_open_stakes  AS DECIMAL(38,6)) AS fb_open_dest,
    CAST(tc.FreeBetWonAmount   AS DECIMAL(38,6)) AS fb_won_orig,   CAST(v.free_bet_won_amount   AS DECIMAL(38,6)) AS fb_won_dest,
    CAST(tc.FreeBonusAmount    AS DECIMAL(38,6)) AS fb_bonus_orig, CAST(v.free_bonus_amount     AS DECIMAL(38,6)) AS fb_bonus_dest
FROM {T_ORIG} tc
INNER JOIN {T_DEST} v
    ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
WHERE tc.Sistema = '{SISTEMA}'
  AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
  AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
  AND v.transactions_local_creation_date_hour >= {FI_DH}
  AND v.transactions_local_creation_date_hour <  {FF_DH}
  AND (
      CAST(tc.FreeBetOpenStakes AS DECIMAL(38,6)) != COALESCE(CAST(v.free_bet_open_stakes AS DECIMAL(38,6)), 0)
      OR CAST(tc.FreeBetWonAmount AS DECIMAL(38,6)) != COALESCE(CAST(v.free_bet_won_amount AS DECIMAL(38,6)), 0)
      OR (tc.FreeBetOpenStakes IS NOT NULL AND v.free_bet_open_stakes IS NULL)
  )
ORDER BY ABS(COALESCE(CAST(tc.FreeBetOpenStakes AS DECIMAL(38,6)),0) - COALESCE(CAST(v.free_bet_open_stakes AS DECIMAL(38,6)),0)) DESC NULLS LAST
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.2 — betticketproperties para el ticket
# MAGIC Verifica si existe fila con `btp_keyTypesNr` = BTP_KEYTYPESNR (22 ó 39 según licencia) o `btp_Key = 'VoucherCode'`.

# COMMAND ----------

TICKET_ID = 0  # <- CAMBIAR por el t_BetTicketsNr de la celda 7.1

spark.sql(f"""
SELECT btp_BetTicketsNr, btp_keyTypesNr, btp_Key, btp_Value
FROM {T_SRC_BET}.betticketproperties
WHERE btp_BetTicketsNr = {TICKET_ID}
ORDER BY btp_keyTypesNr
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.3 — bonusvouchers + bonusoffers para el ticket
# MAGIC Si `bo_BonusTypeNr` no está en (1, 2, 7) → ticket excluido del branch freebet.

# COMMAND ----------

spark.sql(f"""
SELECT
    btp.btp_Value         AS voucher_code,
    bv.bv_BonusVoucherCode,
    bv.bv_BonusOfferNr,
    bo.bo_BonusOfferId,
    bo.bo_BonusTypeNr,
    CASE WHEN bo.bo_BonusTypeNr IN (1,2,7) THEN 'FREEBET ✓' ELSE 'NO FREEBET ✗' END AS es_freebet
FROM {T_SRC_BET}.betticketproperties btp
LEFT JOIN {T_SRC_BON}.bonusvouchers bv  ON btp.btp_Value = bv.bv_BonusVoucherCode
LEFT JOIN {T_SRC_BON}.bonusoffers   bo  ON bv.bv_BonusOfferNr = bo.bo_BonusOfferId
WHERE btp.btp_BetTicketsNr = {TICKET_ID}
  AND (btp.btp_Key = 'VoucherCode' OR btp.btp_keyTypesNr IN (22, 39))
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 8️⃣ bgt_node_channel_id (nodo reasignado — step2B)
# MAGIC
# MAGIC **Qué es:** Nodo de canal del ticket (`CodNodo2` en origen → `bgt_node_channel_id` en destino).
# MAGIC **ETL step:** `step2B` — para cada ticket distinto en step1, busca la primera transacción con
# MAGIC `t_transactiontypesnr IN (100, 101)` y toma `COALESCE(t_NodesNr2, 0) = 0 → t_NodesNr1 ELSE t_NodesNr2`.
# MAGIC
# MAGIC **Causas habituales:**
# MAGIC 1. El ticket no tiene ninguna transacción tipo 100/101 → step2B sin fila → JOIN excluyente → transacción NO aparece en destino.
# MAGIC 2. Hay múltiples transacciones tipo 100/101 y la primera (ORDER BY t_TransactionsId) no es la esperada.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.1 — Top transacciones con CodNodo2 diferente a bgt_node_channel_id

# COMMAND ----------

spark.sql(f"""
SELECT
    tc.t_TransactionsId         AS transactions_id,
    tc.t_BetTicketsNr           AS bet_ticket_id,
    tc.DiaHoraCreacionTransaccion,
    tc.CodNodo2                 AS canal_origen,
    v.bgt_node_channel_id       AS canal_destino
FROM {T_ORIG} tc
INNER JOIN {T_DEST} v
    ON tc.t_TransactionsId = v.transactions_id AND tc.Sistema = v.src_system_id
WHERE tc.Sistema = '{SISTEMA}'
  AND tc.DiaHoraCreacionTransaccion >= {FI_DH}
  AND tc.DiaHoraCreacionTransaccion <  {FF_DH}
  AND v.transactions_local_creation_date_hour >= {FI_DH}
  AND v.transactions_local_creation_date_hour <  {FF_DH}
  AND (
      tc.CodNodo2 != v.bgt_node_channel_id
      OR (tc.CodNodo2 IS NOT NULL AND v.bgt_node_channel_id IS NULL)
      OR (tc.CodNodo2 IS NULL     AND v.bgt_node_channel_id IS NOT NULL)
  )
ORDER BY tc.DiaHoraCreacionTransaccion DESC
LIMIT 20
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.2 — ETL step2B para el ticket
# MAGIC Verifica qué CodNodoReasignado calculó el ETL para ese ticket.

# COMMAND ----------

TICKET_ID = 0  # <- CAMBIAR por el t_BetTicketsNr de la celda 8.1

spark.sql(f"""
SELECT TicketId, CodNodoReasignado
FROM {T_ETL}_step2B
WHERE TicketId = {TICKET_ID}
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 8.3 — Transacciones tipo 100/101 en fuente para el ticket
# MAGIC La primera por `t_TransactionsId` determina `CodNodoReasignado`.
# MAGIC `t_NodesNr2 = 0 o NULL → usa t_NodesNr1; si no → usa t_NodesNr2`.

# COMMAND ----------

spark.sql(f"""
SELECT
    t_TransactionsId, t_transactiontypesnr,
    t_NodesNr1, t_NodesNr2,
    CASE WHEN COALESCE(t_NodesNr2, 0) = 0 THEN t_NodesNr1 ELSE t_NodesNr2 END AS CodNodoReasignado_calculado,
    t_CreationDate
FROM {T_SRC_PAY}.transactions
WHERE t_betticketsnr = {TICKET_ID}
  AND t_transactiontypesnr IN (100, 101)
ORDER BY t_TransactionsId
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## 🔎 Utilidades

# COMMAND ----------

# MAGIC %md
# MAGIC ### U.1 — Transacción completa en origen

# COMMAND ----------

TRANSACTION_ID = 295312153  # <- CAMBIAR

spark.sql(f"""
SELECT * FROM {T_ORIG}
WHERE t_TransactionsId = {TRANSACTION_ID} AND Sistema = '{SISTEMA}'
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### U.2 — Transacción completa en destino

# COMMAND ----------

spark.sql(f"""
SELECT * FROM {T_DEST}
WHERE transactions_id = {TRANSACTION_ID} AND src_system_id = {SISTEMA}
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### U.3 — Todas las tablas ETL intermedias de un vistazo

# COMMAND ----------

spark.sql(f"SELECT * FROM {T_ETL}_step1  WHERE t_TransactionsId = {TRANSACTION_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_step3  WHERE t_TransactionsId = {TRANSACTION_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_final  WHERE transactions_id  = {TRANSACTION_ID}").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### U.4 — step2A y step2B para el ticket de la transacción

# COMMAND ----------

TICKET_ID = 295312153  # <- CAMBIAR por el t_BetTicketsNr de la transacción

spark.sql(f"SELECT * FROM {T_ETL}_step2A WHERE TicketId = {TICKET_ID}").display()
spark.sql(f"SELECT * FROM {T_ETL}_step2B WHERE TicketId = {TICKET_ID}").display()
