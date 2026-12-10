# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.juegoslots` (LHF) vs `dim_casino_games` (Gold Incremental)
# MAGIC
# MAGIC **Objetivo:** Verificar la integridad y correspondencia de datos entre la migración
# MAGIC histórica desde LHF y el estado actual de `dim_casino_games`, teniendo en cuenta que el
# MAGIC incremental (`dim_casino_games.py`) **no lee de LHF**: reconstruye la tabla unificando
# MAGIC tres fuentes (Playtech, CABA, CDRID) y hace `MERGE` usando una **clave compuesta**
# MAGIC (`source_code`, `external_id`, `subprovider_name`) — NO `id_game`.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 0. Fila especial `DESCONOCIDO` (`id_game = 0`)
# MAGIC 1. Correspondencia de `id_game` entre ambas tablas (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en claves
# MAGIC 3. Segmentación de destino: migrados nunca tocados vs reconciliados vs altas nuevas
# MAGIC 4. Igualdad de contenido mediante hash — **solo** sobre migrados nunca tocados
# MAGIC 5. Duplicados por clave de negocio compuesta normalizada (detección de fallos del MERGE)
# MAGIC 6. Población de la clave de negocio compuesta en LHF (riesgo de reinserción infinita)
# MAGIC 7. Comparativa "blanda" de reconciliados vs LHF
# MAGIC 8. Trazabilidad de reconciliados + altas nuevas frente a las 3 fuentes origen
# MAGIC 9. Diagnóstico de resolución de proveedor (`id_game_provider = -1`)
# MAGIC 10. Counts agregados por `family_name` y por `source_code`
# MAGIC 11. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC **Notas de diseño importantes (leer antes de interpretar resultados):**
# MAGIC - La tabla LHF real que se lee es `dimensiones.juegoslots` (una única "s"), tal cual la usa
# MAGIC   `migration_10_casino_games.py` — el nombre en su celda markdown ("juegosslots", doble "s")
# MAGIC   es un error de documentación, no afecta a la ejecución.
# MAGIC - `id_game` solo sirve para el chequeo de correspondencia 1:1 y para identificar el
# MAGIC   segmento "untouched"; la clave real de negocio del incremental es la compuesta.
# MAGIC - `delete_date` se excluye del hash: no existe en ningún punto de la lógica del incremental
# MAGIC   (ni se lee ni se escribe), es puramente asimétrica.
# MAGIC - `fecha_utc_carga` se excluye del hash: no existe en el esquema del incremental.
# MAGIC - `id_game_provider` y `src_gameprovider_id` se excluyen de la comparativa "blanda" en
# MAGIC   reconciliados: en el incremental `id_game_provider` se recalcula por `LEFT JOIN` contra
# MAGIC   `dim_casino_game_providers` (fuente distinta a LHF), así que una diferencia ahí es
# MAGIC   esperada, no un error — mismo patrón que en `dim_license` con `id_system`.
# MAGIC - Se asume confirmado que `functions_delta.add_audit_columns` gestiona `insert_date`/
# MAGIC   `update_date` igual que en el resto de dimensiones (mantiene `insert_date` en la primera
# MAGIC   carga, actualiza `update_date` en cada `MERGE` posterior), pese a que la vista unificada
# MAGIC   ya trae su propia columna `insert_date`.
# MAGIC - **Criterio de tipos aplicado en migración e incremental** (ambos `CREATE TABLE` ahora
# MAGIC   idénticos): todo `STRING` salvo `id_game`/`id_game_provider` (`BIGINT`, PK/FK), `rtp`
# MAGIC   (`DOUBLE`) y `min_bet` (`DECIMAL(23,10)`) como decimales reales, `source_code` (`INT`,
# MAGIC   enum de control y clave del MERGE) y `insert_date`/`update_date` (`TIMESTAMP`, auditoría
# MAGIC   del framework). Conteos (`lines/reels/rows_number`), booleanos de negocio
# MAGIC   (`is_live_game`, `is_new_game`, `jackpot`) y fechas de negocio (`delete_date`,
# MAGIC   `expiration_date`) pasan a `STRING`. `rtp`/`min_bet` se normalizan con `norm_decimal()`
# MAGIC   para no fallar por formato decimal.
# MAGIC - En el incremental, el `drop_duplicates` previo al MERGE se ha alineado EXACTAMENTE a la
# MAGIC   clave del MERGE (`source_code`, `external_id`, `subprovider_name`); antes deduplicaba
# MAGIC   también por `game`, lo que podía dejar varias filas por clave destino y volver el MERGE
# MAGIC   no determinista. La sección 5 vigila que ese riesgo esté efectivamente cerrado.
# MAGIC - `omni_channel` se lee ahora por casteo directo del BOOLEAN nativo (`cdr_omniChannel`),
# MAGIC   sin unir contra `stringmapbase` (que no tiene entradas para ese atributo). Es un cambio
# MAGIC   de contenido esperado: en destino aparecerá como `'true'/'false'`. Si LHF trae otro
# MAGIC   formato para `OmniChannel`, puede aflorar como diferencia en la sección 4 o 7 — revisar
# MAGIC   entonces si hay que normalizar `'true'/'1'` vs `'false'/'0'`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import col, upper, trim, coalesce, lit, concat_ws, sha2, count, when
from pyspark.sql.functions import round as sql_round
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
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.juegoslots"

# Source environment
SRC_CATALOG_PREFIX = 'pr_'

# Tabla destino (Gold incremental)
DST_FULL = f"{CATALOG_PREFIX}gold_products.online.dim_casino_games"

# Fuentes que unifica dim_casino_games.py
TABLE_GAMELIST_PLAYTECH = f"{SRC_CATALOG_PREFIX}silver_playtech.coderemex.gamelist"
TABLE_CABA_GAME_BASE = f"{SRC_CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_gamebase"
TABLE_CDRID_GAME_BASE = f"{SRC_CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_gamebase"

# Clave surrogada (solo válida para el segmento "untouched")
KEY = "id_game"

# Fila especial manual que inserta el propio incremental, no viene de LHF
SPECIAL_IDS = [0]

# Clave de negocio real del MERGE del incremental
BUSINESS_KEY_COLS = ["source_code", "external_id", "subprovider_name"]

# Mapeo LHF -> destino, igual que en migration_10_casino_games.py
COLUMN_MAPPING = {
    "IdJuego":                  ("id_game",              "bigint"),
    "JuegoDynId":               ("src_game_id",          "string"),
    "NombreJuego":               ("game",                 "string"),
    "IdProveedorJuegos":        ("id_game_provider",     "bigint"),
    "ProveedorJuegosDynId":     ("src_gameprovider_id",  "string"),
    "CodTipoJuego":              ("cod_game_type",        "string"),
    "TipoJuego":                 ("game_type",            "string"),
    "CodEstado":                 ("cod_status",           "string"),
    "Estado":                    ("status",               "string"),
    "FechaUtcCarga":            ("fecha_utc_carga",      "string"),
    "Familia":                   ("family_name",          "string"),
    "FechaEliminado":           ("delete_date",          "string"),
    "TipoJuegoCDON":            ("game_type_cdon",       "string"),
    "GameHelpUrl":               ("game_help_url",        "string"),
    "IdPaymentTable":           ("id_payment_table",     "bigint"),
    "Rtp":                       ("rtp",                  "string"),
    "SourceCode":                ("source_code",          "int"),
    "ExternalId":                ("external_id",          "string"),
    "SubProveedor":              ("subprovider_name",     "string"),
    "SciTipo":                   ("sci_type",             "string"),
    "SciSubTipo":                ("sci_subtype",          "string"),
    "ApuestaMin":                ("min_bet",              "string"),
    "NumLineas":                 ("lines_number",         "bigint"),
    "NumCarretes":               ("reels_number",         "bigint"),
    "NumFilas":                  ("rows_number",          "bigint"),
    "OmniChannel":               ("omni_channel",         "string"),
    "ProveedorReal":            ("real_provider_name",   "string"),
    "Volatibilidad":            ("volatility",           "string"),
    "Notas":                     ("notes",                "string"),
    "CaracteristicasEspeciales": ("special_features",     "string"),
    "Temas":                     ("themes",               "string"),
    "CodigoCategoria":          ("cod_category",         "string"),
    "Categoria":                 ("category",             "string"),
    "Juegoenvivo":               ("is_live_game",         "boolean"),
    "FlagNuevoJuego":           ("is_new_game",          "boolean"),
    "Jackpot":                   ("jackpot",              "string"),
    "FechaVencimiento":         ("expiration_date",      "string"),
}

# Campos comparables por hash cuando el registro NO ha sido tocado por el incremental
# (excluye fecha_utc_carga y delete_date, asimétricas; excluye id_game_provider/src_gameprovider_id,
# ver nota de cabecera). Separados en string / decimal / yes-no porque cada tipo requiere una
# normalización distinta antes de comparar.
HASH_COLS_STRING = [
    "src_game_id", "game", "cod_game_type", "game_type", "cod_status", "status", "family_name",
    "game_type_cdon", "game_help_url", "id_payment_table", "source_code", "external_id",
    "subprovider_name", "sci_type", "sci_subtype", "lines_number", "reels_number",
    "rows_number", "real_provider_name", "volatility", "notes",
    "special_features", "themes", "cod_category", "category", "is_live_game", "is_new_game",
    "jackpot", "expiration_date",
]
HASH_COLS_DECIMAL = ["rtp", "min_bet"]
# LHF usa 'Yes'/'No'/NULL; el incremental castea el BOOLEAN nativo de Dynamics a 'true'/'false'.
# Se normalizan ambos a un valor común antes de comparar (ver norm_yes_no()).
HASH_COLS_YESNO = ["omni_channel"]

# Comparativa blanda en reconciliados: mismo subconjunto sin id_game_provider/src_gameprovider_id
SOFT_COMPARE_COLS_STRING = HASH_COLS_STRING
SOFT_COMPARE_COLS_DECIMAL = HASH_COLS_DECIMAL
SOFT_COMPARE_COLS_YESNO = HASH_COLS_YESNO

# Columnas que solo pueblan uno de los dos procesos (asimetría conocida)
ASYMMETRIC_COLS = ["fecha_utc_carga", "delete_date"]

VALIDATION_TS = datetime.now()

print(f"Origen           : {SRC_FULL}")
print(f"Destino          : {DST_FULL}")
print(f"Fecha de ejecución: {VALIDATION_TS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar texto de forma robusta

# COMMAND ----------

def norm(c):
    """Normaliza un campo para comparación: string, mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))


def norm_decimal(c, scale=6):
    """Normaliza un campo decimal/double: redondea a una escala fija antes de convertir a
    string, para no generar falsos mismatches por distinto número de decimales entre LHF
    y las fuentes del incremental."""
    return coalesce(sql_round(c.cast("double"), scale).cast("string"), lit(""))


def norm_yes_no(c):
    """Normaliza campos booleanos con representación heterogénea: LHF usa 'Yes'/'No'/NULL,
    el incremental castea un BOOLEAN nativo a 'true'/'false'. Todo se lleva a 'TRUE'/'FALSE'/''
    antes de comparar."""
    v = upper(trim(coalesce(c.cast("string"), lit(""))))
    return when(v.isin("YES", "TRUE", "1", "S", "SI", "SÍ", "Y"), lit("TRUE")) \
        .when(v.isin("NO", "FALSE", "0", "N"), lit("FALSE")) \
        .otherwise(lit(""))


def norm_null_as(c, replacement):
    """Normaliza tratando NULL/vacío como equivalente a un valor concreto. Uso: campos donde
    LHF no clasifica (deja NULL) y el incremental sí calcula un valor explícito para 'sin
    categoría' — equivalencia de representación acordada con negocio, no fallo de contenido."""
    n = norm(c)
    return when(n == "", lit(replacement)).otherwise(n)


# Campos con equivalencia NULL/vacío -> valor concreto acordada explícitamente con negocio.
# game_type_cdon: LHF deja NULL cuando no clasifica (99.7% de los juegos "POP" no tienen
# TipoJuegoCDON informado); el incremental calcula 'DESCONOCIDO' de forma explícita para el
# mismo caso. Son equivalentes, no un mismatch de contenido — confirmado con negocio.
NULL_AS_OVERRIDES = {
    "game_type_cdon": "DESCONOCIDO",
}


def norm_string_col(c_name, c):
    """Aplica norm() salvo que la columna tenga una equivalencia NULL-as registrada."""
    if c_name in NULL_AS_OVERRIDES:
        return norm_null_as(c, NULL_AS_OVERRIDES[c_name])
    return norm(c)


def row_hash(df, string_columns, decimal_columns, yesno_columns, alias):
    normalized = [norm_string_col(c, col(c)) for c in string_columns] + \
                 [norm_decimal(col(c)) for c in decimal_columns] + \
                 [norm_yes_no(col(c)) for c in yesno_columns]
    return df.withColumn(alias, sha2(concat_ws("|", *normalized), 256))


def business_key_expr(df):
    return concat_ws("|", *[norm(col(c)) for c in BUSINESS_KEY_COLS])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Fila especial `DESCONOCIDO` (id_game = 0)
# MAGIC
# MAGIC La inserta el propio `dim_casino_games.py` si no existe todavía, y no viene de LHF. Se
# MAGIC comprueba que exista y si por casualidad LHF también trae `IdJuego = 0` (solapamiento
# MAGIC potencial con el ID preservado por la migración).

# COMMAND ----------

df_dst_full_raw = spark.table(DST_FULL)

df_special_dst = df_dst_full_raw.filter(col(KEY).isin(SPECIAL_IDS)).select(
    KEY, "src_game_id", "game", "cod_status", "status", "source_code"
)
print("Contenido actual de la fila especial en destino:")
display(df_special_dst)

cnt_special_present = df_special_dst.select(KEY).distinct().count()
print(f"Fila especial presente en destino: {cnt_special_present} / {len(SPECIAL_IDS)}")

cnt_special_in_src = spark.table(SRC_FULL).filter(col("IdJuego").isin(SPECIAL_IDS)).count()
print(f"IDs {SPECIAL_IDS} también presentes en LHF (solapamiento potencial): {cnt_special_in_src}")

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
df_expected = row_hash(df_expected, HASH_COLS_STRING, HASH_COLS_DECIMAL, HASH_COLS_YESNO, "hash_untouched")
df_expected = df_expected.withColumn("business_key", business_key_expr(df_expected))
df_expected.cache()

total_src = df_expected.count()
print(f"Total registros LHF (origen, mapeados, excl. fila especial): {total_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Carga de destino y segmentación
# MAGIC
# MAGIC Se separa `dim_casino_games` (excluida la fila especial) en tres grupos frente a LHF:
# MAGIC - **untouched**: `id_game` viene de la migración y `insert_date == update_date`.
# MAGIC - **reconciled**: `id_game` viene de la migración pero `update_date > insert_date`.
# MAGIC - **new**: `id_game` NO existe en LHF (alta pura del incremental).
# MAGIC
# MAGIC Ver supuesto sobre `insert_date`/`update_date` en la cabecera del notebook.

# COMMAND ----------

df_dst_raw = df_dst_full_raw.filter(~col(KEY).isin(SPECIAL_IDS))
df_dst_raw = row_hash(df_dst_raw, HASH_COLS_STRING, HASH_COLS_DECIMAL, HASH_COLS_YESNO, "hash_untouched")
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
# MAGIC ## 5. Duplicados por clave de negocio compuesta normalizada
# MAGIC
# MAGIC `source_code|external_id|subprovider_name` normalizado (mayúsculas + trim). Si el MERGE
# MAGIC del incremental no reconoce como "existente" una fila ya cargada (por un valor NULL en
# MAGIC alguno de los tres campos, o por diferencias de formato), la reinsertará con un `id_game`
# MAGIC nuevo cada vez que corra — esto lo detecta.

# COMMAND ----------

df_business_key_dup_ids = (
    df_dst_raw.groupBy("business_key")
    .agg(count("*").alias("cnt"))
    .filter((col("cnt") > 1) & (col("business_key") != "||"))
)

cnt_business_key_dups = df_business_key_dup_ids.count()
print(f"Claves de negocio con más de un id_game en destino: {cnt_business_key_dups}")

if cnt_business_key_dups > 0:
    df_business_key_dup_detail = (
        df_dst_raw.join(df_business_key_dup_ids.select("business_key"), on="business_key", how="inner")
        .select("business_key", KEY, "source_code", "external_id", "subprovider_name",
                 "insert_date", "update_date")
        .orderBy("business_key", KEY)
    )
    display(df_business_key_dup_detail.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Población de la clave de negocio compuesta en LHF
# MAGIC
# MAGIC Si la migración deja `source_code`, `external_id` o `subprovider_name` sin poblar en
# MAGIC muchas filas, el incremental nunca las reconocerá como existentes y las reinsertará en
# MAGIC cada ejecución — riesgo recurrente descrito en el contexto del proyecto.

# COMMAND ----------

null_counts = {
    c: df_expected.filter(col(c).isNull() | (trim(col(c).cast("string")) == "")).count()
    for c in BUSINESS_KEY_COLS
}
for c, n in null_counts.items():
    print(f"  - {c}: {n} / {total_src} nulos o vacíos en LHF ({round(n / total_src * 100, 1) if total_src else 0}%)")

cnt_business_key_dups_src = (
    df_expected.groupBy("business_key").agg(count("*").alias("cnt")).filter(col("cnt") > 1).count()
)
print(f"Claves de negocio duplicadas ya en LHF (antes de llegar al incremental): {cnt_business_key_dups_src}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Comparativa "blanda" de reconciliados vs LHF
# MAGIC
# MAGIC Diferencias aquí no son necesariamente un error: pueden reflejar cambios reales en las
# MAGIC fuentes origen desde que se tomó la foto de LHF. Se informa campo a campo, no es KO.

# COMMAND ----------

if cnt_reconciled == 0:
    print("No hay registros reconciliados que comparar todavía.")
    soft_diff_counts = {}
else:
    all_soft_cols = SOFT_COMPARE_COLS_STRING + SOFT_COMPARE_COLS_DECIMAL + SOFT_COMPARE_COLS_YESNO
    df_expected_r = df_expected.select(KEY, *all_soft_cols)
    df_dst_r = df_dst_reconciled.select(KEY, *all_soft_cols)

    soft_diff_counts = {}
    for c in all_soft_cols:
        if c in SOFT_COMPARE_COLS_DECIMAL:
            normalizer = norm_decimal
        elif c in SOFT_COMPARE_COLS_YESNO:
            normalizer = norm_yes_no
        elif c in NULL_AS_OVERRIDES:
            normalizer = lambda column, _c=c: norm_null_as(column, NULL_AS_OVERRIDES[_c])
        else:
            normalizer = norm
        diff_cnt = (
            df_expected_r.select(KEY, normalizer(col(c)).alias("v_src"))
            .join(df_dst_r.select(KEY, normalizer(col(c)).alias("v_dst")), on=KEY, how="inner")
            .filter(col("v_src") != col("v_dst"))
            .count()
        )
        soft_diff_counts[c] = diff_cnt
        print(f"  - {c}: {diff_cnt} diferencias / {cnt_reconciled} reconciliados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Trazabilidad de reconciliados + altas nuevas frente a las fuentes origen
# MAGIC
# MAGIC Comprueba que `(source_code, external_id)` de todo registro tocado por el incremental
# MAGIC exista en la fuente cruda correspondiente (Playtech / CABA / CDRID).

# COMMAND ----------

df_touched_by_incremental = df_dst_reconciled.unionByName(df_dst_new)
cnt_touched_by_incremental = cnt_reconciled + cnt_new

if cnt_touched_by_incremental == 0:
    print("No hay registros reconciliados ni altas nuevas que validar todavía.")
    cnt_orphan_touched = 0
else:
    df_playtech_ids = (
        spark.table(TABLE_GAMELIST_PLAYTECH)
        .select(upper(trim(col("TYPE").cast("string"))).alias("external_id"))
        .distinct()
        .withColumn("source_code", lit(6))
    )
    df_caba_ids = (
        spark.table(TABLE_CABA_GAME_BASE)
        .select(upper(trim(col("cdr_gameId").cast("string"))).alias("external_id"))
        .distinct()
        .withColumn("source_code", lit(5))
    )
    df_cdrid_ids = (
        spark.table(TABLE_CDRID_GAME_BASE)
        .select(upper(trim(col("cdr_gameId").cast("string"))).alias("external_id"))
        .distinct()
        .withColumn("source_code", lit(2))
    )
    df_all_source_ids = df_playtech_ids.unionByName(df_caba_ids).unionByName(df_cdrid_ids)

    df_touched_norm = df_touched_by_incremental.select(
        KEY, "source_code", upper(trim(col("external_id"))).alias("external_id")
    )

    df_orphan_touched = df_touched_norm.join(df_all_source_ids, on=["source_code", "external_id"], how="left_anti")
    cnt_orphan_touched = df_orphan_touched.count()

    print(f"Reconciliados + altas nuevas sin match en fuente origen: {cnt_orphan_touched} / {cnt_touched_by_incremental}")
    if cnt_orphan_touched > 0:
        display(df_orphan_touched.select(KEY, "source_code", "external_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Diagnóstico de resolución de proveedor (`id_game_provider = -1`)
# MAGIC
# MAGIC En CABA/CDRID, `id_game_provider` se resuelve por `LEFT JOIN` contra
# MAGIC `dim_casino_game_providers`, cayendo a `-1` si no hay match. Un volumen alto aquí puede
# MAGIC indicar el mismo riesgo de sensibilidad a mayúsculas/minúsculas en el GUID de proveedor
# MAGIC detectado en la revisión de `dim_casino_game_providers` — informativo, no bloquea.

# COMMAND ----------

df_unresolved_provider = df_dst_raw.filter((col("id_game_provider") == -1) & (col("source_code").isin([2, 5])))
cnt_unresolved_provider = df_unresolved_provider.count()
cnt_dst_caba_cdrid = df_dst_raw.filter(col("source_code").isin([2, 5])).count()
pct_unresolved = round(cnt_unresolved_provider / cnt_dst_caba_cdrid * 100, 2) if cnt_dst_caba_cdrid > 0 else 0.0
print(f"Registros CABA/CDRID sin proveedor resuelto (id_game_provider = -1): {cnt_unresolved_provider} / {cnt_dst_caba_cdrid} ({pct_unresolved}%)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Counts agregados por `family_name` y por `source_code`

# COMMAND ----------

df_src_by_family = df_expected.groupBy("family_name").agg(count("*").alias("cnt_src"))
df_dst_by_family = df_dst_raw.groupBy("family_name").agg(count("*").alias("cnt_dst"))

df_family_compare = (
    df_src_by_family.join(df_dst_by_family, on="family_name", how="full_outer")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)
cnt_family_diffs = df_family_compare.filter(col("diff") != 0).count()
print(f"Valores de family_name con diferencias de conteo: {cnt_family_diffs}")
display(df_family_compare)

df_dst_by_source_code = df_dst_raw.groupBy("source_code").agg(count("*").alias("cnt_dst"))
print("Distribución en destino por source_code (informativo, LHF no distingue Playtech/CABA/CDRID):")
display(df_dst_by_source_code.orderBy("source_code"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias.
# MAGIC - **REVISAR**: hay diferencias esperables por diseño (reconciliación, altas nuevas).
# MAGIC - **KO**: hay incidencias que requieren investigación.

# COMMAND ----------

pct_match_untouched = round((cnt_match_untouched / cnt_untouched) * 100, 2) if cnt_untouched > 0 else 100.0
total_soft_diffs = sum(soft_diff_counts.values()) if soft_diff_counts else 0
total_business_key_nulls = sum(null_counts.values())

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino (excl. fila especial)", str(total_dst), "INFO"),
    ("Migrados nunca tocados por incremental", str(cnt_untouched), "INFO"),
    ("Migrados reconciliados por incremental", str(cnt_reconciled), "INFO"),
    ("Altas nuevas (no vienen de LHF)", str(cnt_new), "INFO"),
    ("Fila especial (id_game=0) presente en destino", f"{cnt_special_present}/{len(SPECIAL_IDS)}",
        "OK" if cnt_special_present == len(SPECIAL_IDS) else "REVISAR"),
    ("IDs de LHF faltantes en destino", str(cnt_ids_missing_in_dst),
        "OK" if cnt_ids_missing_in_dst == 0 else "KO"),
    ("IDs duplicados en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("IDs duplicados en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("IDs nulos en destino", str(cnt_null_ids_dst), "OK" if cnt_null_ids_dst == 0 else "KO"),
    ("Integridad hash — registros NO tocados", f"{cnt_match_untouched}/{cnt_untouched} ({pct_match_untouched}%)",
        "OK" if cnt_mismatch_untouched == 0 else "KO"),
    ("Duplicados por clave de negocio compuesta en destino", str(cnt_business_key_dups),
        "OK" if cnt_business_key_dups == 0 else "KO"),
    ("Nulos/vacíos en clave de negocio compuesta (LHF)", str(total_business_key_nulls),
        "OK" if total_business_key_nulls == 0 else "REVISAR"),
    ("Trazabilidad reconciliados + altas nuevas vs fuente origen",
        f"{cnt_touched_by_incremental - cnt_orphan_touched}/{cnt_touched_by_incremental}" if cnt_touched_by_incremental > 0 else "N/A",
        "OK" if cnt_orphan_touched == 0 else "KO"),
    ("Proveedor sin resolver en CABA/CDRID (id_game_provider=-1)", f"{cnt_unresolved_provider} ({pct_unresolved}%)",
        "OK" if cnt_unresolved_provider == 0 else "REVISAR"),
    ("Diferencias 'blandas' en reconciliados vs LHF", str(total_soft_diffs),
        "OK" if total_soft_diffs == 0 else "REVISAR"),
    ("Valores de family_name con diferencias de conteo", str(cnt_family_diffs),
        "OK" if cnt_family_diffs == 0 else "REVISAR"),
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
