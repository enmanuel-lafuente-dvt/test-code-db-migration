# Databricks notebook source

# MAGIC %md
# MAGIC # Gold — Fact Slot Player Session (Panama)
# MAGIC
# MAGIC Player session facts enriched with machine master data.
# MAGIC
# MAGIC **Source sessions:** Silver Wigos (`play_sessions + accounts + terminals`)
# MAGIC **Source master:** `dv_gold_products.slots.dim_slot_machine_pan` (machine attributes)
# MAGIC **Target:** `dv_gold_products.slots.fact_slot_player_session_pan`
# MAGIC
# MAGIC | Mode | Behavior |
# MAGIC |---|---|
# MAGIC | `full` | Loop sites + overwrite |
# MAGIC | `incremental` | Loop sites + checkpoint MAX(start_date) + delete 3 days + upsert |
# MAGIC | `reprocess` | Loop sites + DELETE with reprocess_condition + upsert |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.context import ctx_context
from dbx_library.catalog import ensure_schema, ensure_table
from dbx_library.writers import overwrite_table, upsert_to_table
from pyspark.sql.utils import AnalysisException
from pyspark.sql import functions as F
from functools import reduce

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Initialization

# COMMAND ----------

init_framework()
context = ctx_context.get()

PAIS = dbutils.widgets.get("PAIS")

target_catalog = context.target_catalog_name
target_schema  = context.task.target_schema_name
target_table   = context.task.target_table_name
target_full    = f"{target_catalog}.{target_schema}.{target_table}"

# Source: Silver Wigos (play_sessions + accounts + terminals)
source_schema = f"{context.task.source.catalog_name}.{context.task.source.schema_name}."

# Bronze Wigos (sites)
bronze_sites = f"{context.env_short}_bronze_wigos.{context.task.source.schema_name}.sites"

# Machine master: gold
master_table = f"{target_catalog}.{target_schema}.dim_slot_machine_pan"

country_code = "PAN"
PK_COLS = ["session_id", "src_slot_id", "src_hall_id", "start_date"]

print("=" * 60)
print(f"  Target:       {target_full}")
print(f"  Source:       {source_schema}")
print(f"  Master:       {master_table}")
print(f"  Bronze sites: {bronze_sites}")
print(f"  Write mode:   {context.task.write_mode}")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Machine master — latest record per slot

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW master_clean AS
SELECT *
FROM (
    SELECT
        src_slot_id,
        manufacturer,
        theme,
        denomination,
        theoretical_hold,
        start_date AS master_start_date,
        end_date   AS master_end_date,
        ROW_NUMBER() OVER (
            PARTITION BY src_slot_id
            ORDER BY COALESCE(end_date, CURRENT_DATE()) DESC NULLS LAST, start_date DESC
        ) AS rn
    FROM {master_table}
)
WHERE rn = 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Helpers

# COMMAND ----------

def _get_sites():
    """Active halls from Bronze."""
    return [
        int(r.id_sala)
        for r in spark.sql(f"""
            SELECT DISTINCT COD_SALA AS id_sala
            FROM {bronze_sites}
            WHERE Habilitado = 1
            ORDER BY id_sala
        """).collect()
    ]


def _build_query(site_id, incremental_filter=""):
    """Build enriched session query for a site — joins with machine master."""
    return f"""
    SELECT DISTINCT
        '{country_code}'                                                                AS cod_country,
        T.te_serial_number                                                              AS src_slot_id,
        X.ps_site_id                                                                    AS src_hall_id,
        M.manufacturer                                                                  AS manufacturer,
        M.theme                                                                         AS theme,
        M.denomination                                                                  AS denomination,
        M.theoretical_hold                                                              AS theoretical_hold,
        X.ps_play_session_id                                                            AS session_id,
        CAST(X.ps_started AS DATE)                                                      AS start_date,
        CAST(X.ps_started AS TIMESTAMP)                                                 AS start_time,
        CAST((unix_timestamp(X.ps_finished) - unix_timestamp(X.ps_started)) AS BIGINT)  AS duration,
        CASE WHEN Y.ac_user_type = 1 THEN Y.ac_account_id ELSE NULL END                AS src_player_id,
        X.ps_played_amount                                                              AS coin_in,
        X.ps_won_amount                                                                 AS coin_out,
        X.ps_played_count                                                               AS num_spins
    FROM {source_schema}play_sessions AS X
    LEFT JOIN {source_schema}accounts AS Y
        ON X.ps_account_id = Y.ac_account_id
    LEFT JOIN {bronze_sites} AS Z
        ON COALESCE(X.ps_site_id, 0) = Z.COD_SALA
    LEFT JOIN {source_schema}terminals AS T
        ON X.ps_terminal_id = T.te_terminal_id AND X.ps_site_id = T.te_site_id
    LEFT JOIN master_clean AS M
        ON T.te_serial_number = M.src_slot_id
    WHERE X.ps_played_count > 0
      AND ps_site_id = {site_id} {incremental_filter}
      AND X.ps_started >= CAST('2023-01-01' AS DATE)
    """

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Execution

# COMMAND ----------

ensure_schema(spark, target_catalog, target_schema)

sites = _get_sites()
sites_ok = []
sites_skip = []
sites_error = []

match context.task.write_mode:

    case "full":
        dfs = []
        for site_id in sites:
            try:
                df_new = spark.sql(_build_query(site_id))
                if df_new.count() == 0:
                    sites_skip.append(site_id)
                    continue
                dfs.append(df_new)
                sites_ok.append(site_id)
            except Exception as e:
                sites_error.append((site_id, str(e)[:120]))
                continue

        if dfs:
            combined = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
            ensure_table(
                spark=spark,
                catalog_name=target_catalog, schema_name=target_schema, table_name=target_table,
                schema=combined.schema, schema_evolution=True,
            )
            overwrite_table(
                df=combined,
                catalog_name=target_catalog, schema_name=target_schema, table_name=target_table,
            )

    case "incremental":
        for site_id in sites:
            try:
                try:
                    result = spark.sql(f"""
                        SELECT MAX(start_date) AS last_upd
                        FROM {target_full}
                        WHERE src_hall_id = {site_id}
                    """).collect()
                    last_ts = result[0][0] if result else None
                except AnalysisException:
                    last_ts = None

                if last_ts:
                    delete_from_date = spark.sql(f"""
                        SELECT date_sub(cast('{last_ts}' as date), 3) as delete_date
                    """).collect()[0][0]

                    spark.sql(f"""
                        DELETE FROM {target_full}
                        WHERE src_hall_id = {site_id}
                        AND start_date >= cast('{delete_from_date}' as date)
                    """)

                    incremental_filter = f"AND CAST(ps_started AS DATE) >= CAST('{delete_from_date}' AS DATE)"
                else:
                    incremental_filter = ""

                df_new = spark.sql(_build_query(site_id, incremental_filter))
                if df_new.count() == 0:
                    sites_skip.append(site_id)
                    continue

                df_new = df_new.cache()

                ensure_table(
                    spark=spark,
                    catalog_name=target_catalog, schema_name=target_schema, table_name=target_table,
                    schema=df_new.schema, schema_evolution=True,
                )

                upsert_to_table(
                    spark=spark, df=df_new,
                    catalog_name=target_catalog, schema_name=target_schema, table_name=target_table,
                    primary_keys=PK_COLS,
                )
                sites_ok.append(site_id)

            except Exception as e:
                sites_error.append((site_id, str(e)[:120]))
                continue
            finally:
                try:
                    df_new.unpersist()
                except Exception:
                    pass

    case "reprocess":
        reprocess_condition = context.task.reprocess_condition
        if not reprocess_condition:
            raise ValueError("reprocess requires reprocess_condition in task parameters")

        for site_id in sites:
            try:
                spark.sql(f"DELETE FROM {target_full} WHERE src_hall_id = {site_id} AND {reprocess_condition}")

                df_new = spark.sql(_build_query(site_id, f"AND {reprocess_condition}"))
                if df_new.count() == 0:
                    sites_skip.append(site_id)
                    continue

                df_new = df_new.cache()

                ensure_table(
                    spark=spark,
                    catalog_name=target_catalog, schema_name=target_schema, table_name=target_table,
                    schema=df_new.schema, schema_evolution=True,
                )

                upsert_to_table(
                    spark=spark, df=df_new,
                    catalog_name=target_catalog, schema_name=target_schema, table_name=target_table,
                    primary_keys=PK_COLS,
                )
                sites_ok.append(site_id)

            except Exception as e:
                sites_error.append((site_id, str(e)[:120]))
                continue
            finally:
                try:
                    df_new.unpersist()
                except Exception:
                    pass

    case _:
        raise ValueError(f"write_mode not supported: {context.task.write_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Summary

# COMMAND ----------

print("=" * 80)
print(f"RESULT {target_table} [{context.task.write_mode}]")
print(f"  OK:        {len(sites_ok)} sites {sites_ok}")
print(f"  NO DATA:   {len(sites_skip)} sites {sites_skip}")
print(f"  ERROR:     {len(sites_error)} sites")
for sid, err in sites_error:
    print(f"    site {sid}: {err}")
print("=" * 80)

if sites_error:
    raise RuntimeError(f"{len(sites_error)} sites failed out of {len(sites_ok) + len(sites_skip) + len(sites_error)} total. See details above.")
