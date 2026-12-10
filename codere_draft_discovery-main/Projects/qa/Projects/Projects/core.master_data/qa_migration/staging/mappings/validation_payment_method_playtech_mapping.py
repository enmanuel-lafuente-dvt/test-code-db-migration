# Databricks notebook source
# MAGIC %md
# MAGIC # Cotejo `TraduccionPaymentMethods` vs `playtech_payment_method_mapping_mx`
# MAGIC
# MAGIC Notebook en PySpark para validar que los datos de la tabla de referencia `qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traduccionpaymentmethods`están **contenidos** en la tabla desarrollada `xx_silver_staging.playtech.playtech_payment_method_mapping_mx`.
# MAGIC
# MAGIC **Nota sobre la clave de comparación:**  `PaymentMethodCodeCdrid` (equivalente a `cdrid_payment_method_code`) NO es único — un mismo método de pago CDRID puede tener varios códigos Playtech asociados (ej. `754310010` "Visa" tiene 5 códigos Playtech distintos: `52`,`61`, `62`, `241` y un registro adicional con código `NULL`). Por eso la clave real de comparación es la combinación **(PaymentMethodCodeCdrid, PaymentMethodCodePlaytech)**.
# MAGIC
# MAGIC **Nota sobre `NULL`s en la clave:** muchos métodos de pago no tienen contraparte Playtech (`PaymentMethodCodePlaytech` es `NULL`). Un join
# MAGIC estándar de Spark no empareja `NULL = NULL`, así que la condición de join usa comparación *null-safe* (`eqNullSafe`) para que estos registros sí se
# MAGIC comparen correctamente.

# COMMAND ----------

# MAGIC %md
# MAGIC ##Constants

# COMMAND ----------

# MAGIC %run ../../../src/python/constants

# COMMAND ----------

# MAGIC %md
# MAGIC ##Validacion

# COMMAND ----------

# 0) Parámetros y lectura de las dos fuentes


from pyspark.sql import functions as F

ORIGEN_TABLE = "qa_lhf_esazstgaadd_playtechcodereonlinemx_stg.stg.traduccionpaymentmethods"
DESTINO_TABLE = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_payment_method_mapping_mx"

# Clave compuesta (null-safe en la parte Playtech, ver nota arriba)
KEY_CDRID = "PaymentMethodCodeCdrid"       # <-> cdrid_payment_method_code
KEY_PLAYTECH = "PaymentMethodCodePlaytech"  # <-> playtechmx_payment_method_code

# Columnas comparables (nombre homogeneizado -> columna en cada fuente)
COMPARE_COLS = [
    "PaymentMethodCdrid",
    "PaymentMethodPlaytech",
    "PaymentMethodDescriptionPlaytech",
    "PaymentSubMethodPlaytech",
]

# COMMAND ----------

# 1) Cargar y homogeneizar nombres de columnas

df_dest_raw = spark.table(DESTINO_TABLE)

rename_map = {
    "cdrid_payment_method_id": "PaymentMethodSourceCodeCdrid",
    "cdrid_payment_method_code": "PaymentMethodCodeCdrid",
    "cdrid_payment_method": "PaymentMethodCdrid",
    "playtechmx_payment_method_code": "PaymentMethodCodePlaytech",
    "playtechmx_payment_method": "PaymentMethodPlaytech",
    "playtechmx_payment_method_desc": "PaymentMethodDescriptionPlaytech",
    "playtechmx_payment_sub_method": "PaymentSubMethodPlaytech",
}

# Solo renombramos las columnas que realmente existen en destino
df_dest = df_dest_raw
for col_dest, col_orig_name in rename_map.items():
    if col_dest in df_dest_raw.columns:
        df_dest = df_dest.withColumnRenamed(col_dest, col_orig_name)

df_orig = spark.table(ORIGEN_TABLE)

# Ajustamos COMPARE_COLS a las columnas que de verdad están en ambas fuentes
COMPARE_COLS = [c for c in COMPARE_COLS if c in df_dest.columns and c in df_orig.columns]
cols_faltantes_en_destino = [c for c in ["PaymentMethodCdrid", "PaymentMethodPlaytech", "PaymentMethodDescriptionPlaytech", "PaymentSubMethodPlaytech"] if c not in df_dest.columns]
if cols_faltantes_en_destino:
    print(f"AVISO: columnas presentes en origen pero ausentes en destino (no se comparan): {cols_faltantes_en_destino}")

print(f"traduccionpaymentmethods (origen)          -> filas: {df_orig.count()}, columnas: {df_orig.columns}")
print(f"playtech_payment_method_mapping_mx (destino) -> filas: {df_dest.count()}, columnas: {df_dest.columns}")

# COMMAND ----------

# 2) Conteo de filas en cada fuente


df_counts = (
    df_orig.select(F.lit("traduccionpaymentmethods").alias("tabla"), F.count("*").alias("num_filas"))
    .unionByName(
        df_dest.select(F.lit("playtech_payment_method_mapping_mx").alias("tabla"), F.count("*").alias("num_filas"))
    )
)
display(df_counts)

# COMMAND ----------

# 3) Duplicados de clave compuesta dentro de cada fuente (control de integridad)

df_dup_orig = (
    df_orig.groupBy(KEY_CDRID, KEY_PLAYTECH).count().filter("count > 1")
)
df_dup_dest = (
    df_dest.groupBy(KEY_CDRID, KEY_PLAYTECH).count().filter("count > 1")
)

print(f"Duplicados de clave compuesta en traduccionpaymentmethods: {df_dup_orig.count()}")
display(df_dup_orig)

print(f"Duplicados de clave compuesta en playtech_payment_method_mapping_mx: {df_dup_dest.count()}")
display(df_dup_dest)

# COMMAND ----------

# 3.1) Informativo: cuántos PaymentMethodCodeCdrid tienen más de un código Playtech (esperado, no es un error, solo contexto)


df_multi_playtech = (
    df_dest.groupBy(KEY_CDRID)
    .agg(F.countDistinct(KEY_PLAYTECH).alias("num_codigos_playtech"))
    .filter("num_codigos_playtech > 1")
)

print(f"PaymentMethodCodeCdrid con múltiples códigos Playtech en destino: {df_multi_playtech.count()}")
display(df_multi_playtech)

# COMMAND ----------

# 4) Condición de join null-safe para la clave compuesta

join_condition = (
    (F.col(f"o.{KEY_CDRID}") == F.col(f"d.{KEY_CDRID}"))
    & (F.col(f"o.{KEY_PLAYTECH}").eqNullSafe(F.col(f"d.{KEY_PLAYTECH}")))
)

# COMMAND ----------

# 5) Claves presentes en `traduccionpaymentmethods` (origen) pero NO en `playtech_payment_method_mapping_mx` (destino)

df_only_in_orig = (
    df_orig.alias("o")
    .join(df_dest.alias("d"), on=join_condition, how="left_anti")
    .orderBy(KEY_CDRID, KEY_PLAYTECH)
)

print(f"Registros de traduccionpaymentmethods SIN correspondencia en playtech_payment_method_mapping_mx: {df_only_in_orig.count()}")
display(df_only_in_orig)

# COMMAND ----------

# 6) Claves presentes en `playtech_payment_method_mapping_mx` (destino) pero NO en `traduccionpaymentmethods` (origen)

df_only_in_dest = (
    df_dest.alias("d")
    .join(df_orig.alias("o"), on=join_condition, how="left_anti")
    .orderBy(KEY_CDRID, KEY_PLAYTECH)
)

print(f"Registros de playtech_payment_method_mapping_mx SIN correspondencia en traduccionpaymentmethods (informativo): {df_only_in_dest.count()}")
display(df_only_in_dest)

# COMMAND ----------

# 7) Discrepancias campo a campo en las claves comunes

df_common = df_orig.alias("o").join(df_dest.alias("d"), on=join_condition, how="inner")

diff_dfs = []
for col in COMPARE_COLS:
    col_o = F.col(f"o.{col}")
    col_d = F.col(f"d.{col}")
    df_diff_col = (
        df_common
        .filter(~(col_o.eqNullSafe(col_d)))
        .select(
            F.col(f"o.{KEY_CDRID}").alias(KEY_CDRID),
            F.col(f"o.{KEY_PLAYTECH}").alias(KEY_PLAYTECH),
            F.lit(col).alias("campo"),
            col_o.cast("string").alias("valor_origen"),
            col_d.cast("string").alias("valor_destino"),
        )
    )
    diff_dfs.append(df_diff_col)

df_diffs = diff_dfs[0]
for d in diff_dfs[1:]:
    df_diffs = df_diffs.unionByName(d)

df_diffs = df_diffs.orderBy(KEY_CDRID, KEY_PLAYTECH, "campo")

print(f"Total de discrepancias campo a campo: {df_diffs.count()}")
display(df_diffs)

# COMMAND ----------

# 8) Comparación de esquemas

cols_dest_raw = set(df_dest_raw.columns) - set(rename_map.keys())
cols_orig = set(df_orig.columns)
cols_mapeadas = set(COMPARE_COLS) | {KEY_CDRID, KEY_PLAYTECH, "PaymentMethodSourceCodeCdrid"}

print(f"Columnas de playtech_payment_method_mapping_mx SIN equivalente en traduccionpaymentmethods: {sorted(cols_dest_raw)}")
print(f"Columnas de traduccionpaymentmethods SIN equivalente en playtech_payment_method_mapping_mx: {sorted(cols_orig - cols_mapeadas)}")

# COMMAND ----------

# 9) Resumen ejecutivo (generado automáticamente)

n_orig = df_orig.count()
n_dest = df_dest.count()
n_only_orig = df_only_in_orig.count()
n_only_dest = df_only_in_dest.count()
n_diff_rows = df_diffs.select(KEY_CDRID, KEY_PLAYTECH).distinct().count()
n_diff_fields = df_diffs.count()
contenido_ok = (n_only_orig == 0) and (n_diff_fields == 0)

print("=" * 70)
print("RESUMEN EJECUTIVO")
print("=" * 70)
print(f"- Filas en traduccionpaymentmethods (origen)                     : {n_orig}")
print(f"- Filas en playtech_payment_method_mapping_mx (destino)          : {n_dest}")
print(f"- Registros de origen SIN correspondencia en destino (deben ser 0): {n_only_orig}")
print(f"- Registros SOLO en destino (esperado 0 en este caso, ver notas) : {n_only_dest}")
print(f"- Registros comunes con al menos un campo distinto                : {n_diff_rows}")
print(f"- Total de discrepancias campo a campo                            : {n_diff_fields}")
print("-" * 70)
print(f"¿Origen contenido correctamente en destino?  {'SI' if contenido_ok else 'NO'}")
print("=" * 70)
