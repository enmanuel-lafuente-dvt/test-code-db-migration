# Databricks notebook source
# MAGIC %md
# MAGIC # VALIDACIÓN: `dimensiones.gestoronline` (LHF) vs `dim_managers_online` (Gold)
# MAGIC
# MAGIC **Notebook de validación.** junta la validación de integridad general
# MAGIC con el seguimiento específico de las incidencias conocidas.
# MAGIC
# MAGIC **Comprueba:**
# MAGIC 1. Correspondencia de la clave de negocio entre LHF y destino (faltantes / nuevos)
# MAGIC 2. Duplicados / nulos en clave de negocio
# MAGIC 3. Contenido: registros que coinciden, y explicación paso a paso de los que no
# MAGIC    (3.1 coincidencias exactas, 3.2 universo de mismatches, 3.3 detalle, 3.4 Paso 1 —
# MAGIC    apellidos, 3.5 Paso 2 — rotación CDRID, 3.6 Paso 3 — limpieza LHF, 3.7 Paso 4 — baja a
# MAGIC    Inactivo en destino, 3.8 residuo sin explicar)
# MAGIC 4. Counts agregados por `status_name`
# MAGIC 5. Incidencia 3 — Duplicados de alta automática en CABA
# MAGIC 6. Validación por email — contención LHF-destino, independiente del ID
# MAGIC 7. Resumen ejecutivo final con estado OK / REVISAR / KO
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Apartado 3 — Cómo se explican los mismatches (embudo)
# MAGIC
# MAGIC El apartado 3 parte del universo completo de mismatches (misma clave, contenido distinto — 3.2) y
# MAGIC va restando, en orden, lo que cada incidencia conocida explica (3.4 a 3.7). Un caso ya explicado en
# MAGIC un paso no se reevalúa en los siguientes — **el orden importa**. Lo que sobrevive a los cuatro pasos
# MAGIC es, en 3.8, el conjunto de mismatches sin explicación conocida.
# MAGIC
# MAGIC | Paso | Sección | Explica | Condición |
# MAGIC |---|---|---|---|
# MAGIC | 1 | 3.4 | Incidencia 1 — Apellidos intercambiados | `lastname`/`second_lastname` difieren campo a campo, pero el conjunto `{lastname, second_lastname}` (normalizado: mayúsculas, sin espacios, `NULL`→`''`, insensible al orden) es igual en ambos lados |
# MAGIC | 2 | 3.5 | Incidencia 2 — Rotación de "plaza" en CDRID | `source_code = 2`, nombre o email distintos; en Dynamics vivo `ModifiedOn > CreatedOn`, **y además** el nombre "antiguo" (LHF) es coherente con su propio email, el "nuevo" (destino) es coherente con el suyo, y son identidades realmente distintas (no la misma persona con el email corregido) |
# MAGIC | 3 | 3.6 | Incidencia 2b — Limpieza de duplicados/inactivos en LHF | De los mismatches CDRID donde `CreatedOn = ModifiedOn` (sin edición real en Dynamics): el titular "antiguo" de LHF constaba `Inactivo`, o tenía un duplicado en LHF con el mismo nombre y el mismo conjunto de apellidos bajo otra clave |
# MAGIC | 4 | 3.7 | Baja a Inactivo en destino | `status_name` difiere entre LHF y destino, y el valor actual en destino ya no es `Activo` — LHF es una foto congelada, destino lee Dynamics en vivo, así que una baja posterior a la foto es esperada |
# MAGIC
# MAGIC Todas las comparaciones de texto son *null-safe*: un campo `NULL` en un lado y con valor en el otro
# MAGIC cuenta como diferencia real, no se descarta por la lógica de tres valores de SQL (`NULL != 'X'` no
# MAGIC es `TRUE`, es `NULL`, y un `filter()` normal lo trataría como "no hay mismatch" incorrectamente).
# MAGIC
# MAGIC ### Incidencia 1 — Apellidos intercambiados
# MAGIC LHF y Dynamics difieren, para un mismo gestor, en qué campo (`lastname` vs `second_lastname`)
# MAGIC contiene cada apellido. Es una discrepancia de captura en el origen, no un bug del pipeline, y no
# MAGIC existe un criterio determinista para decidir cuál de los dos está "bien" sin revisión manual.
# MAGIC No se modifica el pipeline; se valida con una comparación insensible al orden.
# MAGIC
# MAGIC ### Incidencia 2 — Rotación de "plaza" en CDRID
# MAGIC `cdr_vipmanagerId` en CDRID identifica una plaza/cartera, no una persona: cuando cambia el
# MAGIC titular, Dynamics edita el mismo registro (mismo GUID) en vez de crear uno nuevo. Confirmado con
# MAGIC casos reales donde `ModifiedOn` es muy posterior a `CreatedOn` (ej. Oliver→Juan). Es comportamiento
# MAGIC de negocio esperado; no se modifica el pipeline, se valida que los mismatches de nombre/email bajo
# MAGIC la misma clave sigan correspondiéndose con una edición real en origen.
# MAGIC
# MAGIC `ModifiedOn > CreatedOn` por sí solo solo confirma que *algo* se editó, no que el cambio sea
# MAGIC específicamente una rotación de titular. Por eso se corrobora con una comprobación de identidad
# MAGIC (mismo truco que en la Incidencia 1: contrastar el nombre contra la parte local del email,
# MAGIC `nombre.apellido@codere.com`): el nombre "antiguo" debe ser coherente con su propio email, el
# MAGIC "nuevo" con el suyo, y ambos deben ser identidades realmente distintas. Los editados que no superan
# MAGIC esta corroboración (`EDITADO_SIN_ROTACION_CLARA`) NO se dan por explicados — quedan pendientes para
# MAGIC revisión manual en vez de asumirse como rotación.
# MAGIC
# MAGIC **Sub-caso confirmado — ANOMALO_SIN_EDICION:** un pequeño subconjunto de estos mismatches tiene
# MAGIC `CreatedOn = ModifiedOn` (el registro vivo de Dynamics nunca se editó), así que no encajan en la
# MAGIC rotación "normal". Investigación manual de los 5 casos detectados confirmó el patrón: el titular
# MAGIC que aparece en LHF para esa clave estaba **Inactivo**, o tenía **un duplicado en LHF** (mismo
# MAGIC nombre, apellidos en distinto orden, o una segunda ficha del mismo nombre) del que solo una fila
# MAGIC era la versión correcta. El titular que muestra hoy Dynamics/destino ya existía en LHF bajo una
# MAGIC clave propia distinta. Conclusión: **no es un error del pipeline** — el pipeline está reflejando
# MAGIC correctamente el estado actual de Dynamics, y de paso corrige una inconsistencia que ya existía en
# MAGIC LHF (fichas duplicadas o obsoletas). Se valida automáticamente cuántos de estos casos quedan
# MAGIC explicados por alguno de los dos patrones (inactivo / duplicado en LHF).
# MAGIC
# MAGIC ### Incidencia 3 — Duplicados de alta automática en CABA ("Martin Aguero")
# MAGIC Un proceso automatizado de origen crea repetidamente registros nuevos con el mismo nombre y email
# MAGIC nulo en vez de reutilizar uno existente (352 casos detectados en el diagnóstico, ~3 altas/día
# MAGIC desde enero 2026, activo). Pendiente de decisión de negocio (senior) sobre si deben eliminarse.
# MAGIC **No se aplica ningún filtro en el pipeline** — se dejan pasar y se informa aquí del volumen y su
# MAGIC evolución para que la decisión se tome con visibilidad completa, sin bloquear ni limpiar nada
# MAGIC unilateralmente desde este notebook.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Includes

# COMMAND ----------

from pyspark.sql.functions import (
    col, upper, trim, coalesce, lit, concat_ws, sha2, count, countDistinct,
    sort_array, array, min as sql_min, max as sql_max, datediff, when,
    expr, lower, substring_index, split, element_at,
)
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

CATALOG_PREFIX_LOCAL = 'pr_'

# Tabla origen (LHF) — foto de referencia, vía Lakehouse Federation sobre SQL Server
SRC_FULL = "pr_lhf_bitabular_database_windows_net_coderebi.dimensiones.gestoronline"

# Tabla destino (Gold incremental)
DST_FULL = f"{CATALOG_PREFIX}gold_products.online.dim_managers_online"

# Tablas fuente Dynamics (para cruzar CreatedOn/ModifiedOn reales, incidencias 2 y 3)
TABLE_CDRID_VIPMANAGER = f"{CATALOG_PREFIX_LOCAL}silver_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"
TABLE_CABA_VIPMANAGER = f"{CATALOG_PREFIX_LOCAL}silver_dynamics.caba_mscrm.cdr_vipmanagerbase"

# Clave de negocio de comparación (misma que usa el MERGE del incremental, fix incidencia 5)
KEY_COLS = ["source_code", "external_id_key"]

# Incidencia 3: patrón conocido (pendiente de decisión de negocio, no se filtra en el pipeline)
KNOWN_DUP_NAME = "Martin Aguero"
KNOWN_DUP_BASELINE = 352          # volumen detectado en el diagnóstico original
KNOWN_DUP_MARGIN = 50             # margen tolerado antes de escalar por crecimiento
ANOMALY_MIN_COUNT = 5             # umbral para detectar nombres con patrón similar aún no catalogados

# Tabla opcional donde guardar el histórico de resultados de validación (auditoría).
# NO es una fuente de negocio: es solo un log de esta validación. Desactivado por defecto.
SAVE_RESULTS = False
RESULTS_TABLE = f"{CATALOG_PREFIX}gold_products.online.validation_log_dim_managers_online"

VALIDATION_TS = datetime.now()

print(f"Origen (LHF)       : {SRC_FULL}")
print(f"Destino            : {DST_FULL}")
print(f"Dynamics CDRID     : {TABLE_CDRID_VIPMANAGER}")
print(f"Dynamics CABA      : {TABLE_CABA_VIPMANAGER}")
print(f"Fecha de ejecución : {VALIDATION_TS}")
print(f"Guardar histórico  : {SAVE_RESULTS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Utilidad: normalización para comparar texto, fechas y números de forma robusta
# MAGIC
# MAGIC Nota: la migración declara `creation_date`/`creation_local_date`/`leave_date`/
# MAGIC `leave_local_date`/`creation_local_date_key`/`leave_local_date_key` como `STRING`, mientras que
# MAGIC el incremental los declara `TIMESTAMP`/`INT`. Se normalizan ambos lados antes de comparar para no
# MAGIC generar falsos mismatches por este conflicto de esquema (pendiente de resolver aparte, fuera del
# MAGIC alcance de esta validación).

# COMMAND ----------

def norm(c):
    """Normaliza un campo de texto para comparación: string, mayúsculas, sin espacios, NULL -> ''."""
    return upper(trim(coalesce(c.cast("string"), lit(""))))

def norm_ts(c):
    """Normaliza una fecha/hora a timestamp antes de comparar como texto."""
    return upper(trim(coalesce(c.cast("timestamp").cast("string"), lit(""))))

def norm_int(c):
    """Normaliza un campo numérico a int antes de comparar como texto."""
    return upper(trim(coalesce(c.cast("int").cast("string"), lit(""))))

def surname_set(lastname_col, second_lastname_col):
    """Conjunto ordenado de apellidos, insensible a en qué campo esté cada uno."""
    return sort_array(array(
        upper(trim(coalesce(lastname_col, lit("")))),
        upper(trim(coalesce(second_lastname_col, lit(""))))
    ))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Carga de tablas, clave de negocio normalizada y hash por registro
# MAGIC
# MAGIC `GestorDynId` en LHF es `uniqueidentifier` en el SQL Server origen (federado vía Lakehouse
# MAGIC Federation). `TRIM` nativo de T-SQL no admite ese tipo, así que se castea explícitamente a
# MAGIC `STRING` antes de aplicar cualquier función de texto, para evitar que el pushdown a SQL Server
# MAGIC intente ejecutar `TRIM` directamente sobre un `uniqueidentifier` (error
# MAGIC `SQLServerException: Argument data type uniqueidentifier is invalid for argument 1 of Trim function`).

# COMMAND ----------

df_src_raw = spark.table(SRC_FULL)
df_dst_raw = spark.table(DST_FULL)

df_src = df_src_raw.select(
    col("SourceCode").cast("int").alias("source_code"),
    # external_id se basa en GestorDynId (GUID): GestorId/cdr_vipmanagerIdPK no existe en
    # Silver Dynamics para el incremental, así que la clave de negocio real es el GUID.
    upper(trim(col("GestorDynId").cast("string"))).alias("external_id_key"),
    col("GestorDynId").cast("string").alias("external_id"),
    upper(trim(col("GestorDynId").cast("string"))).alias("src_id_manager_online_key"),
    col("GestorDynId").cast("string").alias("src_id_manager_online"),
    col("GestorNombre").alias("manager_online_name"),
    col("Email").alias("email"),
    col("`NIF-NIE`").alias("document_number"),
    col("NumeroTelefono").alias("phone_number"),
    col("PrimerApellido").alias("lastname"),
    col("SegundoApellido").alias("second_lastname"),
    col("CodEstado").alias("status_cd"),
    col("Estado").alias("status_name"),
    col("FechaUtcAlta").alias("creation_date"),
    col("FechaAlta").alias("creation_local_date"),
    col("FechaAltaKey").alias("creation_local_date_key"),
    col("FechaUtcBaja").alias("leave_date"),
    col("FechaBaja").alias("leave_local_date"),
    col("FechaBajaKey").alias("leave_local_date_key"),
).withColumn(
    "row_hash",
    sha2(
        concat_ws(
            "|",
            norm(col("manager_online_name")),
            norm(col("email")),
            norm(col("document_number")),
            norm(col("phone_number")),
            norm(col("lastname")),
            norm(col("second_lastname")),
            norm(col("status_cd")),
            norm(col("status_name")),
            norm_ts(col("creation_date")),
            norm_ts(col("creation_local_date")),
            norm_int(col("creation_local_date_key")),
            norm_ts(col("leave_date")),
            norm_ts(col("leave_local_date")),
            norm_int(col("leave_local_date_key")),
        ),
        256,
    ),
).withColumn(
    "surname_set", surname_set(col("lastname"), col("second_lastname"))
)

df_dst = df_dst_raw.select(
    col("source_code"),
    upper(trim(col("external_id"))).alias("external_id_key"),
    col("external_id"),
    upper(trim(col("src_id_manager_online"))).alias("src_id_manager_online_key"),
    col("src_id_manager_online"),
    col("id_manager_online"),
    col("manager_online_name"),
    col("email"),
    col("document_number"),
    col("phone_number"),
    col("lastname"),
    col("second_lastname"),
    col("status_cd"),
    col("status_name"),
    col("creation_date"),
    col("creation_local_date"),
    col("creation_local_date_key"),
    col("leave_date"),
    col("leave_local_date"),
    col("leave_local_date_key"),
    col("insert_date"),
).withColumn(
    "row_hash",
    sha2(
        concat_ws(
            "|",
            norm(col("manager_online_name")),
            norm(col("email")),
            norm(col("document_number")),
            norm(col("phone_number")),
            norm(col("lastname")),
            norm(col("second_lastname")),
            norm(col("status_cd")),
            norm(col("status_name")),
            norm_ts(col("creation_date")),
            norm_ts(col("creation_local_date")),
            norm_int(col("creation_local_date_key")),
            norm_ts(col("leave_date")),
            norm_ts(col("leave_local_date")),
            norm_int(col("leave_local_date_key")),
        ),
        256,
    ),
).withColumn(
    "surname_set", surname_set(col("lastname"), col("second_lastname"))
)

df_src.cache()
df_dst.cache()

total_src = df_src.count()
total_dst = df_dst.count()

print(f"Total registros origen (LHF) : {total_src}")
print(f"Total registros destino      : {total_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Correspondencia de la clave de negocio
# MAGIC
# MAGIC ### 2.1 En LHF que NO existen en destino (faltan por cargar)

# COMMAND ----------

df_missing_in_dst = df_src.select(*KEY_COLS).distinct().join(
    df_dst.select(*KEY_COLS).distinct(), on=KEY_COLS, how="left_anti",
)
cnt_missing_in_dst = df_missing_in_dst.count()
print(f"Claves en LHF que faltan en destino: {cnt_missing_in_dst}")
display(df_missing_in_dst.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 En destino que NO están en LHF
# MAGIC
# MAGIC Esperado: altas nuevas de gestores dados de alta en Dynamics después de la última foto de LHF.

# COMMAND ----------

df_new_in_dst = df_dst.select(*KEY_COLS).distinct().join(
    df_src.select(*KEY_COLS).distinct(), on=KEY_COLS, how="left_anti",
)
cnt_new_in_dst = df_new_in_dst.count()
print(f"Claves en destino que NO están en LHF: {cnt_new_in_dst}")
display(df_new_in_dst.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 Claves duplicadas en cada tabla (deberían ser 0 en ambas)
# MAGIC
# MAGIC Duplicados en destino serían indicio de que la clave de MERGE (incidencia 5) no está
# MAGIC deduplicando correctamente en la práctica.

# COMMAND ----------

df_dup_src = df_src.groupBy(*KEY_COLS).agg(count("*").alias("cnt")).filter(col("cnt") > 1)
df_dup_dst = df_dst.groupBy(*KEY_COLS).agg(count("*").alias("cnt")).filter(col("cnt") > 1)

cnt_dup_src = df_dup_src.count()
cnt_dup_dst = df_dup_dst.count()

print(f"Claves duplicadas en LHF     : {cnt_dup_src}")
print(f"Claves duplicadas en destino : {cnt_dup_dst}")

if cnt_dup_src > 0:
    display(df_dup_src.limit(1000))
if cnt_dup_dst > 0:
    display(df_dup_dst.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.4 Claves con `external_id` nulo en destino (no debería haber ninguna)

# COMMAND ----------

cnt_null_key_dst = df_dst.filter(col("external_id_key").isNull()).count()
print(f"Registros con external_id nulo en destino: {cnt_null_key_dst}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Comparación de contenido mediante hash
# MAGIC
# MAGIC ### 3.1 Registros que coinciden exactamente (misma clave, mismo contenido)

# COMMAND ----------

df_matched = df_src.select(*KEY_COLS, "row_hash").join(
    df_dst.select(*KEY_COLS, "row_hash"), on=[*KEY_COLS, "row_hash"], how="inner",
)
cnt_matched = df_matched.count()
print(f"Registros que coinciden exactamente (clave + contenido): {cnt_matched}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 Registros con misma clave pero contenido distinto (universo a explicar)
# MAGIC
# MAGIC Punto de partida de todo el apartado 3: el conjunto de claves que coinciden entre LHF y destino
# MAGIC pero cuyo contenido difiere. En 3.3-3.7 se va restando, paso a paso, lo que cada incidencia
# MAGIC conocida explica, hasta quedarnos con lo que de verdad no tiene explicación.

# COMMAND ----------

df_mismatch_keys_hash = (
    df_src.select(*KEY_COLS, col("row_hash").alias("hash_src"))
    .join(df_dst.select(*KEY_COLS, col("row_hash").alias("hash_dst")), on=KEY_COLS, how="inner")
    .filter(col("hash_src") != col("hash_dst"))
)
cnt_mismatch = df_mismatch_keys_hash.count()
print(f"Registros con misma clave pero contenido distinto: {cnt_mismatch}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.3 Detalle enriquecido de los mismatches (base de trabajo para 3.4-3.8)
# MAGIC
# MAGIC Incluye **todos** los campos que forman parte del `row_hash` (no solo nombre/email/apellidos),
# MAGIC para poder ver exactamente qué campo cambió en cada caso — incluido `campos_distintos`, que lista
# MAGIC por nombre los campos con valor diferente entre LHF y destino (comparados ya normalizados, igual
# MAGIC que el hash).

# COMMAND ----------

df_mismatch_detail = (
    df_src.alias("s")
    .join(df_mismatch_keys_hash.select(*KEY_COLS), on=KEY_COLS, how="inner")
    .join(df_dst.alias("d"), on=KEY_COLS, how="inner")
    .select(
        *KEY_COLS,
        col("s.external_id").alias("external_id"),
        col("s.src_id_manager_online").alias("src_id_manager_online"),
        col("s.manager_online_name").alias("src_manager_online_name"), col("d.manager_online_name").alias("dst_manager_online_name"),
        col("s.email").alias("src_email"), col("d.email").alias("dst_email"),
        col("s.document_number").alias("src_document_number"), col("d.document_number").alias("dst_document_number"),
        col("s.phone_number").alias("src_phone_number"), col("d.phone_number").alias("dst_phone_number"),
        col("s.lastname").alias("src_lastname"), col("d.lastname").alias("dst_lastname"),
        col("s.second_lastname").alias("src_second_lastname"), col("d.second_lastname").alias("dst_second_lastname"),
        col("s.surname_set").alias("src_surname_set"), col("d.surname_set").alias("dst_surname_set"),
        col("s.status_cd").alias("src_status_cd"), col("d.status_cd").alias("dst_status_cd"),
        col("s.status_name").alias("src_status_name"), col("d.status_name").alias("dst_status_name"),
        col("s.creation_date").alias("src_creation_date"), col("d.creation_date").alias("dst_creation_date"),
        col("s.creation_local_date").alias("src_creation_local_date"), col("d.creation_local_date").alias("dst_creation_local_date"),
        col("s.creation_local_date_key").alias("src_creation_local_date_key"), col("d.creation_local_date_key").alias("dst_creation_local_date_key"),
        col("s.leave_date").alias("src_leave_date"), col("d.leave_date").alias("dst_leave_date"),
        col("s.leave_local_date").alias("src_leave_local_date"), col("d.leave_local_date").alias("dst_leave_local_date"),
        col("s.leave_local_date_key").alias("src_leave_local_date_key"), col("d.leave_local_date_key").alias("dst_leave_local_date_key"),
    )
    .withColumn(
        "campos_distintos",
        concat_ws(
            ", ",
            when(norm(col("src_manager_online_name")) != norm(col("dst_manager_online_name")), lit("manager_online_name")),
            when(norm(col("src_email")) != norm(col("dst_email")), lit("email")),
            when(norm(col("src_document_number")) != norm(col("dst_document_number")), lit("document_number")),
            when(norm(col("src_phone_number")) != norm(col("dst_phone_number")), lit("phone_number")),
            when(norm(col("src_lastname")) != norm(col("dst_lastname")), lit("lastname")),
            when(norm(col("src_second_lastname")) != norm(col("dst_second_lastname")), lit("second_lastname")),
            when(norm(col("src_status_cd")) != norm(col("dst_status_cd")), lit("status_cd")),
            when(norm(col("src_status_name")) != norm(col("dst_status_name")), lit("status_name")),
            when(norm_ts(col("src_creation_date")) != norm_ts(col("dst_creation_date")), lit("creation_date")),
            when(norm_ts(col("src_creation_local_date")) != norm_ts(col("dst_creation_local_date")), lit("creation_local_date")),
            when(norm_int(col("src_creation_local_date_key")) != norm_int(col("dst_creation_local_date_key")), lit("creation_local_date_key")),
            when(norm_ts(col("src_leave_date")) != norm_ts(col("dst_leave_date")), lit("leave_date")),
            when(norm_ts(col("src_leave_local_date")) != norm_ts(col("dst_leave_local_date")), lit("leave_local_date")),
            when(norm_int(col("src_leave_local_date_key")) != norm_int(col("dst_leave_local_date_key")), lit("leave_local_date_key")),
        ),
    )
)
df_mismatch_detail.cache()
display(df_mismatch_detail.limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.4 Paso 1 — Incidencia 1: Apellidos intercambiados
# MAGIC
# MAGIC Se explican los casos donde `lastname`/`second_lastname` difieren campo a campo pero coinciden
# MAGIC como conjunto (insensible al orden): es un simple intercambio de columna, no una diferencia real.
# MAGIC Lo que quede con apellidos distintos incluso como conjunto NO se explica aquí y sigue pendiente.
# MAGIC
# MAGIC Además, para cada caso explicado se comprueba cuál de los dos `lastname` (el de LHF o el de
# MAGIC destino) aparece dentro de la parte local del email (formato `nombre.apellido@codere.com`), como
# MAGIC pista de cuál de los dos lados tiene el valor "correcto" en ese campo.

# COMMAND ----------

df_surname_field_mismatch = df_mismatch_detail.filter(
    (norm(col("src_lastname")) != norm(col("dst_lastname"))) |
    (norm(col("src_second_lastname")) != norm(col("dst_second_lastname")))
)
cnt_surname_field_mismatch = df_surname_field_mismatch.count()

df_explicado_apellidos = df_surname_field_mismatch.filter(col("src_surname_set") == col("dst_surname_set"))
cnt_surname_only_swap = df_explicado_apellidos.count()

df_surname_real_mismatch = df_surname_field_mismatch.filter(col("src_surname_set") != col("dst_surname_set"))
cnt_surname_real_mismatch = df_surname_real_mismatch.count()

df_pendiente_1 = df_mismatch_detail.join(df_explicado_apellidos.select(*KEY_COLS), on=KEY_COLS, how="left_anti")
cnt_pendiente_1 = df_pendiente_1.count()

print(f"Mismatches campo a campo en apellidos          : {cnt_surname_field_mismatch}")
print(f"  -> Explicados (solo intercambio de orden)    : {cnt_surname_only_swap}")
print(f"  -> Contenido realmente distinto (sigue pend.): {cnt_surname_real_mismatch}")
print(f"Pendientes tras Paso 1                         : {cnt_pendiente_1} de {cnt_mismatch}")

if cnt_surname_only_swap > 0:
    print("Casos explicados en este paso (solo intercambio de apellidos):")

    df_explicado_apellidos_email = (
        df_explicado_apellidos
        .withColumn("src_email_local", lower(substring_index(coalesce(col("src_email"), lit("")), "@", 1)))
        .withColumn("dst_email_local", lower(substring_index(coalesce(col("dst_email"), lit("")), "@", 1)))
        .withColumn(
            "src_lastname_en_email",
            expr("trim(coalesce(src_lastname,'')) <> '' AND instr(src_email_local, lower(trim(src_lastname))) > 0"),
        )
        .withColumn(
            "dst_lastname_en_email",
            expr("trim(coalesce(dst_lastname,'')) <> '' AND instr(dst_email_local, lower(trim(dst_lastname))) > 0"),
        )
        .withColumn(
            "lastname_correcto_segun_email",
            when(col("src_lastname_en_email") & ~col("dst_lastname_en_email"), lit("src"))
            .when(col("dst_lastname_en_email") & ~col("src_lastname_en_email"), lit("dst"))
            .when(col("src_lastname_en_email") & col("dst_lastname_en_email"), lit("ambos"))
            .otherwise(lit("ninguno"))
        )
    )

    display(
        df_explicado_apellidos_email.select(
            "source_code", "external_id",
            "src_email", "dst_email",
            "src_lastname", "dst_lastname", "src_second_lastname", "dst_second_lastname",
            "src_lastname_en_email", "dst_lastname_en_email", "lastname_correcto_segun_email",
        ).orderBy("source_code", "external_id")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.5 Paso 2 — Incidencia 2: Rotación de "plaza" en CDRID
# MAGIC
# MAGIC De lo que queda pendiente, se cruzan los mismatches de nombre/email en `source_code = 2` (CDRID)
# MAGIC contra la tabla viva de Dynamics: si `ModifiedOn` es posterior a `CreatedOn`, es una edición real
# MAGIC de titular (esperado, se explica). El resto (`ANOMALO_SIN_EDICION` y `SIN_MATCH_EN_DYNAMICS`)
# MAGIC sigue pendiente y pasa al Paso 3.

# COMMAND ----------

df_cdrid_dynamics = spark.table(TABLE_CDRID_VIPMANAGER).select(
    col("cdr_vipmanagerId").cast("string").alias("src_id_manager_online"),
    col("CreatedOn").alias("dyn_created_on"),
    col("ModifiedOn").alias("dyn_modified_on"),
)

df_candidatos_rotacion = df_pendiente_1.filter(
    (col("source_code") == 2) &
    (
        (upper(trim(col("src_manager_online_name"))) != upper(trim(col("dst_manager_online_name")))) |
        (upper(trim(coalesce(col("src_email"), lit("")))) != upper(trim(coalesce(col("dst_email"), lit("")))))
    )
)

df_rotation_check = (
    df_candidatos_rotacion
    .join(df_cdrid_dynamics, on="src_id_manager_online", how="left")
    .withColumn("dias_entre_alta_y_modificacion", datediff(col("dyn_modified_on"), col("dyn_created_on")))
    # Parte local del email (antes de la @), para contrastar contra el primer nombre de cada lado
    .withColumn("src_email_local", lower(substring_index(coalesce(col("src_email"), lit("")), "@", 1)))
    .withColumn("dst_email_local", lower(substring_index(coalesce(col("dst_email"), lit("")), "@", 1)))
    .withColumn("src_primer_nombre", lower(trim(coalesce(element_at(split(col("src_manager_online_name"), " "), 1), lit("")))))
    .withColumn("dst_primer_nombre", lower(trim(coalesce(element_at(split(col("dst_manager_online_name"), " "), 1), lit("")))))
    # ¿El nombre "antiguo" (LHF) es coherente con su propio email? Y ¿el "nuevo" (destino) con el suyo?
    .withColumn(
        "src_identidad_consistente",
        expr("src_primer_nombre <> '' AND instr(src_email_local, src_primer_nombre) > 0"),
    )
    .withColumn(
        "dst_identidad_consistente",
        expr("dst_primer_nombre <> '' AND instr(dst_email_local, dst_primer_nombre) > 0"),
    )
    # ¿Son realmente dos personas distintas, y no la misma persona con el email corregido?
    .withColumn(
        "identidad_realmente_distinta",
        (norm(col("src_manager_online_name")) != norm(col("dst_manager_online_name"))) &
        (col("src_email_local") != col("dst_email_local"))
    )
    .withColumn(
        "clasificacion",
        when(col("dyn_created_on").isNull(), lit("SIN_MATCH_EN_DYNAMICS"))
        .when(col("dias_entre_alta_y_modificacion") < 1, lit("ANOMALO_SIN_EDICION"))
        .when(
            col("src_identidad_consistente") & col("dst_identidad_consistente") & col("identidad_realmente_distinta"),
            lit("ROTACION_ESPERADA"),
        )
        .otherwise(lit("EDITADO_SIN_ROTACION_CLARA"))
    )
)
df_rotation_check.cache()

cnt_total_mismatch_cdrid = df_rotation_check.count()
df_explicado_rotacion = df_rotation_check.filter(col("clasificacion") == "ROTACION_ESPERADA")
cnt_rotacion_esperada = df_explicado_rotacion.count()
cnt_anomalo_sin_edicion = df_rotation_check.filter(col("clasificacion") == "ANOMALO_SIN_EDICION").count()
cnt_sin_match_dynamics = df_rotation_check.filter(col("clasificacion") == "SIN_MATCH_EN_DYNAMICS").count()
cnt_editado_sin_rotacion_clara = df_rotation_check.filter(col("clasificacion") == "EDITADO_SIN_ROTACION_CLARA").count()

df_pendiente_2 = df_pendiente_1.join(df_explicado_rotacion.select(*KEY_COLS), on=KEY_COLS, how="left_anti")
cnt_pendiente_2 = df_pendiente_2.count()

print(f"Candidatos CDRID (nombre/email distinto)                : {cnt_total_mismatch_cdrid}")
print(f"  -> Explicados (rotación corroborada: identidad + edición): {cnt_rotacion_esperada}")
print(f"  -> Editados pero sin rotación clara (revisar!)         : {cnt_editado_sin_rotacion_clara}")
print(f"  -> Anómalos sin edición (pasan a Paso 3)                : {cnt_anomalo_sin_edicion}")
print(f"  -> Sin match en Dynamics vivo (sigue pendiente)         : {cnt_sin_match_dynamics}")
print(f"Pendientes tras Paso 2                                     : {cnt_pendiente_2} de {cnt_mismatch}")

if cnt_rotacion_esperada > 0:
    print("Casos explicados en este paso (rotación corroborada):")
    display(
        df_explicado_rotacion.select(
            "external_id", "src_manager_online_name", "dst_manager_online_name",
            "src_email", "dst_email", "dyn_created_on", "dyn_modified_on", "dias_entre_alta_y_modificacion",
            "src_identidad_consistente", "dst_identidad_consistente", "identidad_realmente_distinta",
        ).orderBy("external_id")
    )

if cnt_editado_sin_rotacion_clara > 0:
    print("Casos editados en Dynamics pero SIN corroboración clara de rotación (siguen pendientes):")
    display(
        df_rotation_check.filter(col("clasificacion") == "EDITADO_SIN_ROTACION_CLARA").select(
            "external_id", "src_manager_online_name", "dst_manager_online_name",
            "src_email", "dst_email", "dyn_created_on", "dyn_modified_on", "dias_entre_alta_y_modificacion",
            "src_identidad_consistente", "dst_identidad_consistente", "identidad_realmente_distinta",
        ).orderBy("external_id")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.6 Paso 3 — Incidencia 2b: Limpieza de duplicados/inactivos en LHF
# MAGIC
# MAGIC De los `ANOMALO_SIN_EDICION` (el registro vivo de Dynamics nunca se editó, así que no es rotación
# MAGIC en caliente), se explican los casos donde el titular "antiguo" de LHF estaba `Inactivo`, o tenía
# MAGIC un duplicado en LHF con el mismo nombre y el mismo conjunto de apellidos bajo otra clave.

# COMMAND ----------

df_anomalo_sin_edicion = df_rotation_check.filter(col("clasificacion") == "ANOMALO_SIN_EDICION")

df_src_name_surname = df_src.select(
    "external_id",
    upper(trim(col("manager_online_name"))).alias("nombre_norm"),
    "surname_set",
)
df_lhf_duplicado = (
    df_src_name_surname.alias("x")
    .join(
        df_src_name_surname.alias("y"),
        (col("x.nombre_norm") == col("y.nombre_norm")) &
        (col("x.surname_set") == col("y.surname_set")) &
        (col("x.external_id") != col("y.external_id")),
        how="inner",
    )
    .select(col("x.external_id")).distinct()
    .withColumn("tenia_duplicado_en_lhf", lit(True))
)

df_anomalo_check = (
    df_anomalo_sin_edicion
    .join(df_lhf_duplicado, on="external_id", how="left")
    .withColumn("tenia_duplicado_en_lhf", coalesce(col("tenia_duplicado_en_lhf"), lit(False)))
    .withColumn("src_estaba_inactivo", upper(trim(coalesce(col("src_status_name"), lit("")))) != lit("ACTIVO"))
    .withColumn("explicado_limpieza_lhf", col("src_estaba_inactivo") | col("tenia_duplicado_en_lhf"))
)

df_explicado_limpieza_lhf = df_anomalo_check.filter(col("explicado_limpieza_lhf"))
cnt_anomalo_explicado = df_explicado_limpieza_lhf.count()

df_pendiente_3 = df_pendiente_2.join(df_explicado_limpieza_lhf.select(*KEY_COLS), on=KEY_COLS, how="left_anti")
cnt_pendiente_3 = df_pendiente_3.count()

print(f"Casos ANOMALO_SIN_EDICION                          : {cnt_anomalo_sin_edicion}")
print(f"  -> Explicados (inactivo o duplicado en LHF)      : {cnt_anomalo_explicado}")
print(f"Pendientes tras Paso 3                                : {cnt_pendiente_3} de {cnt_mismatch}")

if cnt_anomalo_sin_edicion > 0:
    print("Casos de este paso (True = explicado por limpieza en LHF, False = sigue pendiente):")
    display(df_anomalo_check.orderBy(col("explicado_limpieza_lhf").asc()))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.7 Paso 4 — El gestor ha pasado a Inactivo en destino
# MAGIC
# MAGIC Destino lee Dynamics en vivo mientras que LHF es una foto congelada (ver apartado 4): es normal
# MAGIC y esperado que un gestor que en LHF constaba con un estado distinto ahora aparezca `Inactivo` en
# MAGIC destino porque se ha dado de baja después de la foto. Se explica cualquier mismatch pendiente
# MAGIC donde el `status_name` cambió y el valor actual en destino ya no es `Activo`.

# COMMAND ----------

df_explicado_inactivo = df_pendiente_3.filter(
    (norm(col("src_status_name")) != norm(col("dst_status_name"))) &
    (upper(trim(coalesce(col("dst_status_name"), lit("")))) != lit("ACTIVO"))
)
cnt_explicado_inactivo = df_explicado_inactivo.count()

df_pendiente_4 = df_pendiente_3.join(df_explicado_inactivo.select(*KEY_COLS), on=KEY_COLS, how="left_anti")
cnt_pendiente_4 = df_pendiente_4.count()

print(f"Explicados (el gestor ha pasado a Inactivo en destino): {cnt_explicado_inactivo}")
print(f"Pendientes tras Paso 4                                : {cnt_pendiente_4} de {cnt_mismatch}")

if cnt_explicado_inactivo > 0:
    print("Casos explicados en este paso (baja tras la foto de LHF):")
    display(
        df_explicado_inactivo.select(
            "source_code", "external_id", "campos_distintos",
            "src_status_name", "dst_status_name",
        ).orderBy("source_code", "external_id")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.8 Resultado: mismatches sin explicación tras aplicar las incidencias 1, 2, 2b y 4

# COMMAND ----------

cnt_sin_explicar = cnt_pendiente_4
print(f"De los {cnt_mismatch} mismatches iniciales, quedan {cnt_sin_explicar} sin explicación conocida.")
if cnt_sin_explicar > 0:
    cols_orden = ["campos_distintos"] + [c for c in df_pendiente_4.columns if c != "campos_distintos"]
    display(df_pendiente_4.select(*cols_orden).orderBy("source_code", "external_id").limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Counts agregados por `status_name`

# COMMAND ----------

STATUS_NULL_SENTINEL = "(SIN STATUS_NAME)"
 
df_src_by_status = (
    df_src
    .withColumn("status_name_norm", coalesce(col("status_name"), lit(STATUS_NULL_SENTINEL)))
    .groupBy("status_name_norm").agg(count("*").alias("cnt_src"))
)
df_dst_by_status = (
    df_dst
    .withColumn("status_name_norm", coalesce(col("status_name"), lit(STATUS_NULL_SENTINEL)))
    .groupBy("status_name_norm").agg(count("*").alias("cnt_dst"))
)
 
df_status_compare = (
    df_src_by_status.join(df_dst_by_status, on="status_name_norm", how="full_outer")
    .withColumnRenamed("status_name_norm", "status_name")
    .withColumn("cnt_src", coalesce(col("cnt_src"), lit(0)))
    .withColumn("cnt_dst", coalesce(col("cnt_dst"), lit(0)))
    .withColumn("diff", col("cnt_src") - col("cnt_dst"))
    .orderBy(col("diff").desc())
)
 
cnt_status_diffs = df_status_compare.filter(col("diff") != 0).count()
print(f"Valores de status_name con diferencias de conteo: {cnt_status_diffs}")
display(df_status_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. INCIDENCIA 3: Duplicados de alta automática en CABA
# MAGIC
# MAGIC Solo informativo — no se filtra nada. Se reporta el volumen actual en origen, cuántos de esos
# MAGIC registros ya han llegado a destino (para que la decisión de negocio se tome con el alcance real
# MAGIC del posible borrado), y si han aparecido nombres nuevos con el mismo patrón.

# COMMAND ----------

df_caba_dynamics = spark.table(TABLE_CABA_VIPMANAGER)

# 1. Volumen actual del caso conocido en origen (CABA)
df_known_dup_src = df_caba_dynamics.filter(
    (col("cdr_name") == KNOWN_DUP_NAME) & (col("cdr_email").isNull())
)
cnt_known_dup_current = df_known_dup_src.count()

estado_volumen = "OK"
if cnt_known_dup_current > KNOWN_DUP_BASELINE + KNOWN_DUP_MARGIN:
    estado_volumen = "KO"
elif cnt_known_dup_current > KNOWN_DUP_BASELINE:
    estado_volumen = "REVISAR"

print(f"Volumen actual '{KNOWN_DUP_NAME}' (email nulo) en CABA : {cnt_known_dup_current}")
print(f"Baseline registrado en el diagnóstico original         : {KNOWN_DUP_BASELINE}")
print(f"Estado (evolución del volumen)                          : {estado_volumen}")

# 2. Cuántos ya han llegado a destino (informativo, para dimensionar una posible limpieza futura)
df_known_dup_in_dst = df_dst_raw.filter(
    (col("manager_online_name") == KNOWN_DUP_NAME) &
    (col("email").isNull()) &
    (col("source_code") == 5)
).select("id_manager_online", "src_id_manager_online", "insert_date", "source_code")

cnt_known_dup_in_dst = df_known_dup_in_dst.count()
print(f"Registros de '{KNOWN_DUP_NAME}' ya presentes en destino (pendiente decisión negocio): {cnt_known_dup_in_dst}")
if cnt_known_dup_in_dst > 0:
    display(df_known_dup_in_dst.orderBy("insert_date").limit(1000))

# 3. Nombres nuevos con patrón similar aún no catalogados
df_new_anomalies = (
    df_caba_dynamics
    .filter(col("cdr_email").isNull())
    .groupBy("cdr_name")
    .agg(
        count("*").alias("n_ids"),
        sql_min("CreatedOn").alias("primera_alta"),
        sql_max("CreatedOn").alias("ultima_alta"),
    )
    .filter((col("n_ids") > ANOMALY_MIN_COUNT) & (col("cdr_name") != KNOWN_DUP_NAME))
)
cnt_new_anomalies = df_new_anomalies.count()

print(f"Nombres nuevos con patrón de duplicado (>{ANOMALY_MIN_COUNT} altas, email nulo): {cnt_new_anomalies}")
if cnt_new_anomalies > 0:
    display(df_new_anomalies.orderBy(col("n_ids").desc()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validación por email (independiente del ID)
# MAGIC
# MAGIC Todo lo anterior compara por `source_code + src_id_manager_online`, que ya sabemos que a veces
# MAGIC no es fiable (incidencias 2 y 6b: el mismo ID puede dejar de representar a la misma persona).
# MAGIC El email es una identidad más robusta frente a ese ruido, así que aquí se valida a ese nivel,
# MAGIC deliberadamente sin usar la clave de ID:
# MAGIC
# MAGIC 1. Todo email presente en LHF debería seguir presente en destino (venga con el ID que venga).
# MAGIC 2. Las excepciones a lo anterior solo deberían ser emails que en LHF ya constaban `Inactivo`
# MAGIC    (esperado: causaron baja y no tienen por qué seguir en Dynamics).
# MAGIC 3. Los emails de destino que no estaban en LHF son altas nuevas posteriores a la foto — esperado.
# MAGIC
# MAGIC Se excluyen registros con email `NULL` de ambos lados (no aportan identidad comparable; ya se
# MAGIC tratan aparte en la incidencia 3).

# COMMAND ----------

# 1. Email de LHF, normalizado, con si tuvo alguna aparición "Activo" (para juzgar si la ausencia
#    en destino está justificada por baja, o no)
df_lhf_email_status = (
    df_src.filter(col("email").isNotNull())
    .withColumn("email_norm", upper(trim(col("email"))))
    .groupBy("email_norm")
    .agg(sql_max(when(col("status_name") == "Activo", 1).otherwise(0)).alias("tuvo_alguna_activa_en_lhf"))
)
cnt_lhf_emails_total = df_lhf_email_status.count()

# 2. Emails de destino, normalizados
df_dst_emails = (
    df_dst.filter(col("email").isNotNull())
    .withColumn("email_norm", upper(trim(col("email"))))
    .select("email_norm")
    .distinct()
)

# 3. Emails de LHF que NO aparecen en destino (bajo ningún ID)
df_lhf_email_missing = df_lhf_email_status.join(df_dst_emails, on="email_norm", how="left_anti")
cnt_lhf_email_missing_total = df_lhf_email_missing.count()

df_lhf_email_missing_explicado = df_lhf_email_missing.filter(col("tuvo_alguna_activa_en_lhf") == 0)
cnt_lhf_email_missing_explicado = df_lhf_email_missing_explicado.count()

df_lhf_email_missing_sin_explicar = df_lhf_email_missing.filter(col("tuvo_alguna_activa_en_lhf") == 1)
cnt_lhf_email_missing_sin_explicar = df_lhf_email_missing_sin_explicar.count()

pct_email_contenido = round(
    ((cnt_lhf_emails_total - cnt_lhf_email_missing_total) / cnt_lhf_emails_total) * 100, 2
) if cnt_lhf_emails_total > 0 else 0.0

print(f"Emails distintos en LHF (no nulos)                          : {cnt_lhf_emails_total}")
print(f"Contenidos en destino (bajo cualquier ID)                   : {pct_email_contenido}%")
print(f"Emails de LHF ausentes por completo en destino               : {cnt_lhf_email_missing_total}")
print(f"  -> Explicado: en LHF constaban solo como Inactivo (OK)     : {cnt_lhf_email_missing_explicado}")
print(f"  -> SIN explicar: LHF los tuvo como Activo, y no aparecen   : {cnt_lhf_email_missing_sin_explicar}")

if cnt_lhf_email_missing_sin_explicar > 0:
    print("Emails de LHF (con alguna aparición Activo) que no están en destino bajo ningún ID:")
    display(df_lhf_email_missing_sin_explicar.orderBy("email_norm").limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6b. Emails nuevos en destino (no estaban en LHF)
# MAGIC
# MAGIC Esperado: altas posteriores a la foto de LHF. Se muestran para que se puedan revisar a ojo, no
# MAGIC porque se consideren una incidencia.

# COMMAND ----------

df_dst_email_new = df_dst_emails.join(
    df_lhf_email_status.select("email_norm"), on="email_norm", how="left_anti"
)
cnt_dst_email_new = df_dst_email_new.count()

print(f"Emails en destino que no estaban en LHF (altas nuevas, esperado): {cnt_dst_email_new}")
if cnt_dst_email_new > 0:
    display(df_dst_email_new.orderBy("email_norm").limit(1000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Resumen ejecutivo
# MAGIC
# MAGIC - **OK**: la validación pasa sin incidencias, o es la incidencia conocida comportándose como se espera.
# MAGIC - **REVISAR**: hay diferencias que pueden ser esperadas o pendientes de decisión de negocio.
# MAGIC - **KO**: incidencia que requiere investigación o indica que un fix de código no está funcionando.
# MAGIC - **INFO**: dato de contexto, no implica ningún estado de salud del proceso.

# COMMAND ----------

pct_matched = round((cnt_matched / total_src) * 100, 2) if total_src > 0 else 0.0

resumen = [
    ("Total registros LHF (origen)", str(total_src), "INFO"),
    ("Total registros destino", str(total_dst), "INFO"),
    ("Registros coincidentes (clave + contenido)", f"{cnt_matched} ({pct_matched}% del origen)",
        "OK" if pct_matched == 100.0 else ("REVISAR" if pct_matched >= 95 else "KO")),
    ("Claves de LHF faltantes en destino", str(cnt_missing_in_dst),
        "OK" if cnt_missing_in_dst == 0 else "KO"),
    ("Claves nuevas en destino (no en LHF: altas posteriores en Dynamics)", str(cnt_new_in_dst),
        "OK" if cnt_new_in_dst == 0 else "REVISAR"),
    ("Registros con misma clave pero contenido distinto (total)", str(cnt_mismatch),
        "OK" if cnt_mismatch == 0 else "REVISAR"),
    ("Claves duplicadas en LHF", str(cnt_dup_src), "OK" if cnt_dup_src == 0 else "KO"),
    ("Claves duplicadas en destino", str(cnt_dup_dst), "OK" if cnt_dup_dst == 0 else "KO"),
    ("external_id nulos en destino", str(cnt_null_key_dst), "OK" if cnt_null_key_dst == 0 else "KO"),
    ("Valores de status_name con diferencias de conteo", str(cnt_status_diffs),
        "OK" if cnt_status_diffs == 0 else "REVISAR"),

    ("Inc.1 - Apellidos: solo intercambio (esperado)", str(cnt_surname_only_swap), "OK"),
    ("Inc.1 - Apellidos: contenido realmente distinto", str(cnt_surname_real_mismatch),
        "OK" if cnt_surname_real_mismatch == 0 else "REVISAR"),

    ("Inc.2 - CDRID: mismatches nombre/email totales", str(cnt_total_mismatch_cdrid), "INFO"),
    ("Inc.2 - CDRID: rotación corroborada (esperada)", str(cnt_rotacion_esperada), "OK"),
    ("Inc.2 - CDRID: editados pero sin rotación clara", str(cnt_editado_sin_rotacion_clara),
        "OK" if cnt_editado_sin_rotacion_clara == 0 else "REVISAR"),
    ("Inc.2 - CDRID: anómalos sin edición real", str(cnt_anomalo_sin_edicion),
        "OK" if cnt_anomalo_sin_edicion == 0 else "KO"),
    ("Inc.2 - CDRID: sin match en Dynamics vivo", str(cnt_sin_match_dynamics),
        "OK" if cnt_sin_match_dynamics == 0 else "REVISAR"),

    ("Inc.2b - ANOMALO_SIN_EDICION explicados por limpieza de LHF (inactivo/duplicado)",
        f"{cnt_anomalo_explicado} de {cnt_anomalo_sin_edicion}",
        "OK" if cnt_anomalo_explicado == cnt_anomalo_sin_edicion else "REVISAR"),

    ("Inc.4 - Mismatches explicados por baja a Inactivo en destino", str(cnt_explicado_inactivo), "OK"),

    ("Mismatches SIN explicar tras aplicar incidencias 1, 2, 2b y 4", f"{cnt_sin_explicar} de {cnt_mismatch}",
        "OK" if cnt_sin_explicar == 0 else "REVISAR"),

    (f"Inc.3 - CABA: volumen '{KNOWN_DUP_NAME}' vs baseline ({KNOWN_DUP_BASELINE})",
        str(cnt_known_dup_current), estado_volumen),
    (f"Inc.3 - CABA: '{KNOWN_DUP_NAME}' ya en destino (pendiente decisión negocio)",
        str(cnt_known_dup_in_dst), "REVISAR" if cnt_known_dup_in_dst > 0 else "OK"),
    ("Inc.3 - CABA: nombres nuevos con patrón de duplicado", str(cnt_new_anomalies),
        "OK" if cnt_new_anomalies == 0 else "REVISAR"),

    ("Emails LHF contenidos en destino (%)", f"{pct_email_contenido}%",
        "OK" if pct_email_contenido == 100.0 else ("REVISAR" if pct_email_contenido >= 95 else "KO")),
    ("Emails LHF ausentes en destino, explicados por baja (Inactivo)", str(cnt_lhf_email_missing_explicado), "OK"),
    ("Emails LHF ausentes en destino SIN explicar (constaban Activo)", str(cnt_lhf_email_missing_sin_explicar),
        "OK" if cnt_lhf_email_missing_sin_explicar == 0 else "KO"),
    ("Emails nuevos en destino, no estaban en LHF (altas esperadas)", str(cnt_dst_email_new), "INFO"),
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

# MAGIC %md
# MAGIC ## Casos Dummy (Martin Aguero)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- nombres con muchos IDs distintos y email siempre nulo
# MAGIC SELECT
# MAGIC     cdr_name,
# MAGIC     COUNT(*)                AS n_ids,
# MAGIC     MIN(CreatedOn)           AS primera_alta,
# MAGIC     MAX(CreatedOn)           AS ultima_alta,
# MAGIC     SUM(CASE WHEN cdr_email IS NULL THEN 1 ELSE 0 END) AS con_email_null
# MAGIC FROM pr_silver_dynamics.caba_mscrm.cdr_vipmanagerbase
# MAGIC WHERE cdr_email IS NULL
# MAGIC GROUP BY cdr_name
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY n_ids DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- aquí CreatedOn = ModifiedOn en TODAS las filas: cada registro nace y no se vuelve a tocar = un alta automática repetida.
# MAGIC SELECT
# MAGIC     cdr_vipmanagerId,
# MAGIC     cdr_name,
# MAGIC     cdr_email,
# MAGIC     statuscode,
# MAGIC     CreatedOn,
# MAGIC     ModifiedOn,
# MAGIC     (CreatedOn = ModifiedOn) AS nunca_editado
# MAGIC FROM pr_silver_dynamics.caba_mscrm.cdr_vipmanagerbase
# MAGIC WHERE cdr_name = 'Martin Aguero' AND cdr_email IS NULL
# MAGIC ORDER BY CreatedOn
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- altas por mes, es un procesosostenido y activo
# MAGIC SELECT
# MAGIC     DATE_FORMAT(CreatedOn, 'yyyy-MM') AS mes,
# MAGIC     COUNT(*)                          AS altas_en_el_mes
# MAGIC FROM pr_silver_dynamics.caba_mscrm.cdr_vipmanagerbase
# MAGIC WHERE cdr_name = 'Martin Aguero' AND cdr_email IS NULL
# MAGIC GROUP BY DATE_FORMAT(CreatedOn, 'yyyy-MM')
# MAGIC ORDER BY mes;
