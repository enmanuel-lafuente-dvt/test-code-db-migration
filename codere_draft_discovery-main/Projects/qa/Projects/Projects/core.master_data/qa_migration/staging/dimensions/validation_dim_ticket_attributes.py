# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.atributosticket` (LHF) vs `dim_ticket_attributes` (Gold Incremental)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_ticket_attributes`, teniendo en cuenta que
# MAGIC el incremental (`dim_atributes_tickets.py`) **no lee de LHF**: reconstruye combinaciones
# MAGIC únicas de atributos desde staging (Valencia/Madrid/Victoria) y hace `MERGE` por los
# MAGIC **4 valores de atributo en sí** (`bank_legs`, `be_x`, `be_y`, `be_number_of_ways`), no por
# MAGIC `id_attributes`.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 0. Fila especial `DESCONOCIDO` (`id_attributes = 0`) y riesgo de colisión con combinaciones
# MAGIC    reales "todo cero"
# MAGIC 1. Correspondencia de `id_attributes` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en claves
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs reconciliados vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados nunca tocados
# MAGIC 5. Duplicados por clave de negocio (los 4 atributos) en destino
# MAGIC 6. Población de la clave de negocio en LHF (nulos que nunca serán reconocidos por el MERGE)
# MAGIC 7. Integridad estructural de destino (atributos no nulos, segmentación coherente) —
# MAGIC    NO se valida trazabilidad contra staging por ser de ingesta continua (ver nota)
# MAGIC 8. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Notas de diseño importantes:**
# MAGIC - Esta dimensión es estructuralmente más simple que las anteriores: las únicas columnas de
# MAGIC   contenido (`bank_legs`, `be_x`, `be_y`, `be_number_of_ways`) son literalmente la clave de
# MAGIC   negocio del `MERGE`. Un match por clave de negocio implica contenido idéntico por
# MAGIC   construcción — no existe la noción de "reconciliado con drift de contenido" que sí había
# MAGIC   en `dim_casino_games`. Por eso no hay una sección de comparativa "blanda" campo a campo.
# MAGIC - `$sq_execution_id` (LHF) no tiene equivalente en destino — campo técnico de ejecución de
# MAGIC   carga, excluido de toda comparación.
# MAGIC - **Riesgo de colisión documentado, no corregido**: la extracción de staging usa
# MAGIC   `COALESCE(..., 0)` sobre los 4 atributos. Cualquier ticket real con los 4 atributos nulos
# MAGIC   produce la misma combinación `(0,0,0,0)` que la fila `DESCONOCIDO`, y el `MERGE` los funde
# MAGIC   en el mismo registro sin generar duplicados — pero mezcla conceptualmente "sin atributos"
# MAGIC   con "atributo desconocido". La sección 0 mide cuántos registros de LHF caen en ese caso.
# MAGIC - Se asume el mismo comportamiento de `functions_delta.add_audit_columns` que en el resto
# MAGIC   de dimensiones del proyecto (mantiene `insert_date` en la primera carga, actualiza
# MAGIC   `update_date` en cada `MERGE` posterior) para la segmentación de la sección 3.
# MAGIC - **No se valida trazabilidad contra las tablas de staging**: son de ingesta continua, así
# MAGIC   que releerlas tras el `MERGE` devuelve un conjunto de combinaciones distinto al que vio
# MAGIC   el incremental. Comparar destino contra un staging móvil produce falsos "huérfanos" por
# MAGIC   diseño, no incidencias reales. La sección 7 valida en su lugar propiedades deterministas
# MAGIC   de destino; la trazabilidad real contra staging solo puede hacerse dentro del incremental,
# MAGIC   en el mismo punto de ejecución del `MERGE`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import col, upper, trim, coalesce, lit, concat_ws, sha2, count
from datetime import datetime

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros de configuración

# COMMAND ----------

# Tabla origen (LHF)
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.atributosticket"

# Tabla destino (Gold incremental)
DST_FULL = f"{CATALOG_PREFIX}gold_products.online.dim_ticket_attributes"

# Fuentes de staging que unifica el incremental
TABLE_VALENCIA_TICKETS = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_valencia"
TABLE_MADRID_TICKETS   = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_madrid"
TABLE_VICTORIA_TICKETS = f"{CATALOG_PREFIX}silver_staging.bgt.bgt_sport_bet_ticket_victoria"

# Clave surrogada (solo válida para el segmento "untouched")
KEY = "id_attributes"

# Fila especial manual que inserta el propio incremental, no viene de LHF
SPECIAL_IDS = [0]

# Clave de negocio real del MERGE del incremental: los propios atributos
BUSINESS_KEY_COLS = ["bank_legs", "be_x", "be_y", "be_number_of_ways"]

# Mapeo LHF -> destino, igual que en migration_dim_ticket_attributes.py
# $sq_execution_id se excluye: campo técnico de ejecución de carga en LHF.
COLUMN_MAPPING = {
    "IdAtributos":     ("id_attributes",     "bigint"),
    "BankLeg":         ("bank_legs",         "int"),
    "be_X":            ("be_x",              "int"),
    "be_Y":            ("be_y",              "int"),
    "be_NumberOfWays": ("be_number_of_ways", "int"),
}

# Todas las columnas de contenido son la propia clave de negocio: un match por clave implica
# contenido idéntico por construcción. Se hashea igualmente para detectar cualquier anomalía
# de cast (p. ej. truncamientos) en el segmento "untouched".
HASH_COLS = BUSINESS_KEY_COLS

VALIDATION_TS = datetime.now()

print(f"Origen  : {SRC_FULL}")
print(f"Destino : {DST_FULL}")
print(f"Fecha de ejecución: {VALIDATION_TS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar de forma robusta

# COMMAND ----------

def norm(c):
    """Normaliza un campo para comparación: string, mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))


def row_hash(df, columns, alias):
    normalized = [norm(col(c)) for c in columns]
    return df.withColumn(alias, sha2(concat_ws("|", *normalized), 256))


def business_key_expr(df):
    return concat_ws("|", *[norm(col(c)) for c in BUSINESS_KEY_COLS])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Fila especial `DESCONOCIDO` (id_attributes = 0) y riesgo de colisión
# MAGIC
# MAGIC La inserta el propio `dim_atributes_tickets.py` si no existe todavía, con los 4 atributos
# MAGIC a `0`. Se comprueba que exista, y cuántos registros de LHF (aparte del propio `id=0`)
# MAGIC comparten esa misma combinación "todo cero" — ver nota de cabecera sobre este riesgo.

# COMMAND ----------

df_dst_full_raw = spark.table(DST_FULL)

df_special_dst = df_dst_full_raw.filter(col(KEY).isin(SPECIAL_IDS))
print("Contenido actual de la fila especial en destino:")
display(df_special_dst.select(KEY, *BUSINESS_KEY_COLS))

cnt_special_present = df_special_dst.select(KEY).distinct().count()
print(f"Fila especial presente en destino: {cnt_special_present} / {len(SPECIAL_IDS)}")

cnt_zero_combo_in_src = (
    spark.table(SRC_FULL)
    .filter(~col("IdAtributos").isin(SPECIAL_IDS))
    .filter(coalesce(col("BankLeg").cast("int"), lit(-1)) == 0)
    .filter(coalesce(col("be_X").cast("int"), lit(-1)) == 0)
    .filter(coalesce(col("be_Y").cast("int"), lit(-1)) == 0)
    .filter(coalesce(col("be_NumberOfWays").cast("int"), lit(-1)) == 0)
    .count()
)
print(f"Registros en LHF (id != 0) con combinación 'todo cero' (colisión potencial con DESCONOCIDO): {cnt_zero_combo_in_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Carga y mapeo de LHF (origen)

# COMMAND ----------

df_src_raw = spark.table(SRC_FULL)

df_expected = df_src_raw
for src_col, (dst_col, dtype) in COLUMN_MAPPING.items():
    df_expected = df_expected.withColumn(dst_col, col(src_col).cast(dtype))

mapped_cols = [v[0] for v in COLUMN_MAPPING.values()]
df_expected = df_expected.select(mapped_cols)
df_expected = df_expected.filter(~col(KEY).isin(SPECIAL_IDS))
df_expected = row_hash(df_expected, HASH_COLS, "hash_untouched")
df_expected = df_expected.withColumn("business_key", business_key_expr(df_expected))
df_expected.cache()

total_src = df_expected.count()
print(f"Total registros LHF (origen, mapeados, excl. fila especial): {total_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carga de destino y segmentación
# MAGIC
# MAGIC Se separa `dim_ticket_attributes` (excluida la fila especial) en tres grupos frente a LHF:
# MAGIC - **untouched**: `id_attributes` viene de la migración y `insert_date == update_date`.
# MAGIC - **reconciled**: `id_attributes` viene de la migración pero `update_date > insert_date`
# MAGIC   (el `MERGE` volvió a encontrar esa combinación en staging y refrescó la auditoría).
# MAGIC - **new**: `id_attributes` NO existe en LHF (combinación vista solo en staging).

# COMMAND ----------

df_dst_raw = df_dst_full_raw.filter(~col(KEY).isin(SPECIAL_IDS))
df_dst_raw = row_hash(df_dst_raw, HASH_COLS, "hash_untouched")
df_dst_raw = df_dst_raw.withColumn("business_key", business_key_expr(df_dst_raw))
df_dst_raw.cache()

total_dst = df_dst_raw.count()

df_dst_migrated = df_dst_raw.join(df_expected.select(KEY), on=KEY, how="inner")
df_dst_new = df_dst_raw.join(df_expected.select(KEY), on=KEY, how="left_anti")

df_dst_untouched = df_dst_migrated.filter(col("update_date") == col("insert_date"))
df_dst_reconciled = df_dst_migrated.filter(col("update_date") > col("insert_date"))

cnt_untouched = df_dst_untouched.count()
cnt_reconciled = df_dst_reconciled.count()
cnt_new = df_dst_new.count()

print(f"Total registros destino (excl. fila especial)             : {total_dst}")
print(f"  - Migrados, nunca tocados por incremental      : {cnt_untouched}")
print(f"  - Migrados, reconciliados por incremental      : {cnt_reconciled}")
print(f"  - Altas nuevas (no vienen de la migración LHF) : {cnt_new}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Correspondencia de IDs, duplicados y nulos

# COMMAND ----------

df_ids_missing_in_dst = df_expected.select(KEY).distinct().join(
    df_dst_raw.select(KEY).distinct(), on=KEY, how="left_anti"
)
cnt_ids_missing_in_dst = df_ids_missing_in_dst.count()
print(f"IDs en LHF que faltan en destino: {cnt_ids_missing_in_dst}")
display(df_ids_missing_in_dst.limit(1000))

df_dup_src = df_expected.groupBy(KEY).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
df_dup_dst = df_dst_raw.groupBy(KEY).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
cnt_dup_src = df_dup_src.count()
cnt_dup_dst = df_dup_dst.count()
print(f"IDs duplicados en LHF     : {cnt_dup_src}")
print(f"IDs duplicados en destino : {cnt_dup_dst}")
if cnt_dup_src > 0:
    display(df_dup_src)
if cnt_dup_dst > 0:
    display(df_dup_dst)

cnt_null_ids_dst = df_dst_raw.filter(col(KEY).isNull()).count()
print(f"IDs nulos en destino: {cnt_null_ids_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Integridad de valores — hash exacto (solo registros NUNCA tocados)

# COMMAND ----------

df_compare_untouched = df_expected.select(KEY, "hash_untouched").join(
    df_dst_untouched.select(KEY, col("hash_untouched").alias("hash_dst")),
    on=KEY, how="inner",
)

df_mismatch_untouched = df_compare_untouched.filter(col("hash_untouched") != col("hash_dst"))
cnt_mismatch_untouched = df_mismatch_untouched.count()
cnt_match_untouched = cnt_untouched - cnt_mismatch_untouched

print(f"Registros 'untouched' con hash idéntico a LHF   : {cnt_match_untouched} / {cnt_untouched}")
print(f"Registros 'untouched' con contenido distinto    : {cnt_mismatch_untouched}")
if cnt_mismatch_untouched > 0:
    display(df_mismatch_untouched.select(KEY))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Duplicados por clave de negocio (los 4 atributos) en destino
# MAGIC
# MAGIC No deberían existir: el `MERGE` usa exactamente estos 4 campos como clave, así que dos
# MAGIC `id_attributes` distintos con la misma combinación indicarían un fallo de reconciliación
# MAGIC (p. ej. NULLs no coalescidos de forma consistente entre la migración y el incremental).

# COMMAND ----------

df_business_key_dup_ids = (
    df_dst_raw.groupBy("business_key")
    .agg(count("*").alias("cnt"))
    .filter(col("cnt") > 1)
)

cnt_business_key_dups = df_business_key_dup_ids.count()
print(f"Claves de negocio con más de un id_attributes en destino: {cnt_business_key_dups}")

if cnt_business_key_dups > 0:
    df_business_key_dup_detail = (
        df_dst_raw.join(df_business_key_dup_ids.select("business_key"), on="business_key", how="inner")
        .select("business_key", KEY, *BUSINESS_KEY_COLS, "insert_date", "update_date")
        .orderBy("business_key", KEY)
    )
    display(df_business_key_dup_detail.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Población de la clave de negocio en LHF
# MAGIC
# MAGIC Si algún atributo viene `NULL` en LHF (a diferencia de staging, que siempre resuelve a
# MAGIC `0` vía `COALESCE`), ese registro migrado nunca podrá ser encontrado por el `MERGE` del
# MAGIC incremental — quedará "untouched" para siempre, lo cual es un caso esperable pero se
# MAGIC documenta aquí para tener visibilidad.

# COMMAND ----------

null_counts = {
    c: df_expected.filter(col(c).isNull()).count()
    for c in BUSINESS_KEY_COLS
}
for c, n in null_counts.items():
    print(f"  - {c}: {n} / {total_src} nulos en LHF ({round(n / total_src * 100, 2) if total_src else 0}%)")

cnt_business_key_dups_src = (
    df_expected.groupBy("business_key").agg(count("*").alias("cnt")).filter(col("cnt") > 1).count()
)
print(f"Claves de negocio duplicadas ya en LHF (antes de llegar al incremental): {cnt_business_key_dups_src}")
if cnt_business_key_dups_src > 0:
    display(
        df_expected.groupBy("business_key").agg(count("*").alias("cnt")).filter(col("cnt") > 1)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Integridad estructural de destino (checks estables)
# MAGIC
# MAGIC **Nota importante:** NO se valida trazabilidad contra las tablas de staging
# MAGIC (`bgt_sport_bet_ticket_valencia/madrid/victoria`) porque son de **ingesta continua**: el
# MAGIC conjunto de combinaciones cambia entre lecturas, así que releerlas después del `MERGE`
# MAGIC devuelve un universo distinto al que vio el incremental. Una comprobación de "huérfanos
# MAGIC frente a staging" daría falsos positivos por diseño (una combinación insertada como alta
# MAGIC nueva puede haber rotado fuera de staging antes de que la validación la relea), no una
# MAGIC incidencia real. La trazabilidad real contra staging solo puede hacerse dentro del propio
# MAGIC incremental, en el mismo punto de ejecución del `MERGE`. Aquí se validan en su lugar
# MAGIC propiedades de destino que sí son deterministas.

# COMMAND ----------

# 7.1 Integridad de los atributos en destino: ninguno debe ser NULL. El incremental hace
# COALESCE(...,0) sobre staging y la migración mapea enteros desde LHF, así que cualquier NULL
# aquí sería una anomalía de carga, no un dato legítimo.
null_attr_conditions = None
for c in BUSINESS_KEY_COLS:
    cond = col(c).isNull()
    null_attr_conditions = cond if null_attr_conditions is None else (null_attr_conditions | cond)

cnt_dst_null_attrs = df_dst_raw.filter(null_attr_conditions).count()
print(f"Registros en destino con algún atributo NULL: {cnt_dst_null_attrs}")
if cnt_dst_null_attrs > 0:
    display(df_dst_raw.filter(null_attr_conditions).select(KEY, *BUSINESS_KEY_COLS).limit(1000))

# 7.2 Altas nuevas: su clave de negocio debe estar bien formada (sin NULLs). Es lo único que
# podemos afirmar de forma estable sobre las altas que no vienen de LHF.
if cnt_new > 0:
    cnt_new_bad_key = df_dst_new.filter(null_attr_conditions).count()
    print(f"Altas nuevas con clave de negocio mal formada (algún atributo NULL): {cnt_new_bad_key}")
else:
    cnt_new_bad_key = 0
    print("No hay altas nuevas que validar.")

# 7.3 Coherencia de la segmentación: untouched + reconciled + new debe cuadrar con el total.
seg_ok = (cnt_untouched + cnt_reconciled + cnt_new) == total_dst
print(f"Segmentación coherente (untouched+reconciled+new == total destino): {seg_ok}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (altas nuevas, atributos nulos en LHF).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_business_key_nulls = sum(null_counts.values())

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino (excl. fila especial)", str(total_dst), "INFO"),
    ("Migrados nunca tocados por incremental", str(cnt_untouched), "INFO"),
    ("Migrados reconciliados por incremental", str(cnt_reconciled), "INFO"),
    ("Altas nuevas (no vienen de LHF)", str(cnt_new), "INFO"),
    ("Fila especial (id_attributes=0) presente en destino", f"{cnt_special_present}/{len(SPECIAL_IDS)}",
        "OK" if cnt_special_present == len(SPECIAL_IDS) else "REVISAR"),
    ("Registros LHF con combinación 'todo cero' (colisión potencial con DESCONOCIDO)", str(cnt_zero_combo_in_src),
        "OK" if cnt_zero_combo_in_src == 0 else "REVISAR"),
    ("IDs de LHF faltantes en destino", str(cnt_ids_missing_in_dst),
        "OK" if cnt_ids_missing_in_dst == 0 else "KO"),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Integridad hash — registros NO tocados", f"{cnt_match_untouched}/{cnt_untouched} ({pct_match_untouched}%)",
        "OK" if cnt_mismatch_untouched == 0 else "KO"),
    ("Duplicados por clave de negocio en destino", str(cnt_business_key_dups),
        "OK" if cnt_business_key_dups == 0 else "KO"),
    ("Nulos en clave de negocio (LHF)", str(total_business_key_nulls),
        "OK" if total_business_key_nulls == 0 else "REVISAR"),
    ("Claves de negocio duplicadas ya en LHF", str(cnt_business_key_dups_src),
        "OK" if cnt_business_key_dups_src == 0 else "REVISAR"),
    ("Registros en destino con algún atributo NULL", str(cnt_dst_null_attrs),
        "OK" if cnt_dst_null_attrs == 0 else "KO"),
    ("Altas nuevas con clave de negocio mal formada", str(cnt_new_bad_key),
        "OK" if cnt_new_bad_key == 0 else "KO"),
    ("Segmentación coherente (untouched+reconciled+new == total)", "Sí" if seg_ok else "No",
        "OK" if seg_ok else "KO"),
]

schema_resumen = ["validacion", "resultado", "estado"]
df_resumen = spark.createDataFrame(resumen, schema=schema_resumen) \
    .withColumn("fecha_validacion", lit(VALIDATION_TS.strftime("%Y-%m-%d %H:%M:%S"))) \
    .withColumn("tabla_origen", lit(SRC_FULL)) \
    .withColumn("tabla_destino", lit(DST_FULL))

estado_global = "OK"
if any(r[2] == "KO" for r in resumen):
    estado_global = "KO"
elif any(r[2] == "REVISAR" for r in resumen):
    estado_global = "REVISAR"

print("=" * 70)
print(f"  ESTADO GLOBAL DE LA VALIDACIÓN: {estado_global}")
print("=" * 70)

display(df_resumen.select("validacion", "resultado", "estado"))

# COMMAND ----------

print("## VALIDACIÓN COMPLETADA ##")
