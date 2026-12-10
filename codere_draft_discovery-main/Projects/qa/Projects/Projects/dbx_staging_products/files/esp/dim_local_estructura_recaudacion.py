# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_local_estructura_recaudacion (Staging)
# MAGIC
# MAGIC Framework: **dbx_library**
# MAGIC
# MAGIC Este notebook replica el proceso SSIS **"DM Crear dim_local_estructura_recaudacion"** del paquete **EstructuraComercial.dtsx**.
# MAGIC
# MAGIC ## Diagrama de Flujo
# MAGIC
# MAGIC ```
# MAGIC â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC â”‚                              FLUJO DE DATOS                                             â”‚
# MAGIC â”‚                 (Réplica de SSIS: DM Crear dim_local_estructura_recaudacion)            â”‚
# MAGIC â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC
# MAGIC     â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC     â”‚  local_zonarec   â”‚  â”€â”€â”€ Staging (réplica de BISTGESP.dbo.local_zonarec)
# MAGIC     â”‚  (id_local,      â”‚      WHERE inicio <= getdate() AND (fin IS NULL OR fin > getdate())
# MAGIC     â”‚   id_zona)       â”‚
# MAGIC     â””â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC              â”‚
# MAGIC              â–¼
# MAGIC     â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”      â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”      â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC     â”‚   gtzona_nodo    â”‚ â”€â”€â”€â–º â”‚  htorganigestion â”‚ â”€â”€â”€â–º â”‚  htestrucgestion â”‚
# MAGIC     â”‚                  â”‚      â”‚                  â”‚      â”‚                  â”‚
# MAGIC     â”‚  Zona â†” Nodo     â”‚      â”‚  Nodo â†” Persona  â”‚      â”‚  Jerarquía org.  â”‚
# MAGIC     â”‚  organizativo    â”‚      â”‚  (intid)         â”‚      â”‚  (estidsup)      â”‚
# MAGIC     â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜      â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜      â””â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                                                   â”‚
# MAGIC                                                                   â–¼
# MAGIC                                                         â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC                                                         â”‚    NAVEGACIÓN    â”‚
# MAGIC                                                         â”‚    JERÁRQUICA    â”‚
# MAGIC                                                         â”‚                  â”‚
# MAGIC                                                         â”‚  Sube niveles    â”‚
# MAGIC                                                         â”‚  usando estidsup â”‚
# MAGIC                                                         â”‚  hasta encontrar â”‚
# MAGIC                                                         â”‚  la función      â”‚
# MAGIC                                                         â””â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                                                   â”‚
# MAGIC           â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¼â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC           â”‚                                                       â”‚                                                       â”‚
# MAGIC           â–¼                                                       â–¼                                                       â–¼
# MAGIC  â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”                              â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”                              â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC  â”‚ idinterlocutor_    â”‚                              â”‚ idinterlocutor_    â”‚                              â”‚ idinterlocutor_    â”‚
# MAGIC  â”‚ estructura(zona,   â”‚                              â”‚ estructura(zona,   â”‚                              â”‚ estructura(zona,   â”‚
# MAGIC  â”‚ 30, getdate())     â”‚                              â”‚ 25, getdate())     â”‚                              â”‚ 17, getdate())     â”‚
# MAGIC  â”‚                    â”‚                              â”‚                    â”‚                              â”‚                    â”‚
# MAGIC  â”‚   RECAUDADOR       â”‚                              â”‚   COMERCIAL        â”‚                              â”‚ JEFE EXPLOTACIÓN   â”‚
# MAGIC  â”‚  â†’ id_recaudador   â”‚                              â”‚  â†’ id_comercial    â”‚                              â”‚  â†’ id_jefe_exp     â”‚
# MAGIC  â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜                              â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜                              â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¬â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC            â”‚                                                   â”‚                                                   â”‚
# MAGIC            â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”¼â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC                                                                â”‚
# MAGIC                                                                â–¼
# MAGIC                                                  â”Œâ”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”
# MAGIC                                                  â”‚     dim_local_estructura_recaudacion     â”‚
# MAGIC                                                  â”‚                                          â”‚
# MAGIC                                                  â”‚  estlocid (IDENTITY - SK)               â”‚
# MAGIC                                                  â”‚  id_local                                â”‚
# MAGIC                                                  â”‚  id_zona                                 â”‚
# MAGIC                                                  â”‚  id_recaudador                           â”‚
# MAGIC                                                  â”‚  id_comercial                            â”‚
# MAGIC                                                  â”‚  id_jefe_explotacion                     â”‚
# MAGIC                                                  â”‚  fcreacion                               â”‚
# MAGIC                                                  â””â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”˜
# MAGIC ```
# MAGIC
# MAGIC ## Lógica de Negocio
# MAGIC Para cada local con zona de recaudación vigente, se obtienen los responsables de la estructura jerárquica:
# MAGIC - **Recaudador** (función 30)
# MAGIC - **Comercial** (función 25)
# MAGIC - **Jefe de Explotación** (función 17)
# MAGIC
# MAGIC ## Orígenes (Silver/Staging)
# MAGIC | Tabla | Descripción |
# MAGIC |-------|-------------|
# MAGIC | `ibm.local_zonarec` | **Vista materializada** Local â†” Zona (réplica de dbo.local_zonarec de BISTGESP) |
# MAGIC | `siccod.htestrucgestion` | Jerarquía de estructura organizativa |
# MAGIC | `siccod.htorganigestion` | Asignación de interlocutores a posiciones |
# MAGIC | `siccod.gtzona_nodo` | Relación Zona â†” Nodo organizativo |
# MAGIC | `siccod.xtfuncion` | Catálogo de funciones/roles |
# MAGIC
# MAGIC ## Destino
# MAGIC `{env}_silver_staging.ibm.dim_local_estructura_recaudacion`
# MAGIC
# MAGIC ## Modo de Carga
# MAGIC **OVERWRITE** (TRUNCATE + INSERT) - Sobrescritura completa de registros vigentes.
# MAGIC
# MAGIC ## Mapping Final
# MAGIC | Columna Destino | Origen |
# MAGIC |-----------------|--------|
# MAGIC | `id_local` | gtzona_local.locid |
# MAGIC | `id_zona` | gtzona_local.zonid |
# MAGIC | `id_recaudador` | Navegación jerárquica (función=30) |
# MAGIC | `id_comercial` | Navegación jerárquica (función=25) |
# MAGIC | `id_jefe_explotacion` | Navegación jerárquica (función=17) |

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
from datetime import datetime
from dbx_library.utils import get_spark
from dbx_library.catalog import get_catalog_name, ensure_table
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

# Widgets para selección de entorno
from dbx_library.params import get_env
ENV = get_env()

print(f"ðŸ”§ Entorno seleccionado: {ENV}")

# COMMAND ----------

# Inicialización
spark = get_spark()

# --- CONFIGURACIÓN ---
SOURCE_CATALOG_SILVER = get_catalog_name(base_catalog="silver_ibm", env=ENV)
TARGET_CATALOG_STAGING = get_catalog_name(base_catalog="silver_staging", env=ENV)
source_schema = "siccod"
target_schema = "ibm"

# Tablas Origen
# NOTA: local_zonarec viene del staging (réplica de BISTGESP.dbo.local_zonarec en SSIS)
table_local_zonarec = f"{TARGET_CATALOG_STAGING}.{target_schema}.local_zonarec"

# Tabla Destino
target_table = "dim_local_estructura_recaudacion"

print(f"ðŸ“… Ejecutando carga: {datetime.now()}")
print(f"Orígenes:")
print(f"  - {table_local_zonarec} (staging)")
print(f"  - {SOURCE_CATALOG_SILVER}.{source_schema}.htestrucgestion")
print(f"  - {SOURCE_CATALOG_SILVER}.{source_schema}.htorganigestion")
print(f"  - {SOURCE_CATALOG_SILVER}.{source_schema}.gtzona_nodo")
print(f"  - {SOURCE_CATALOG_SILVER}.{source_schema}.xtfuncion")
print(f"Destino: {TARGET_CATALOG_STAGING}.{target_schema}.{target_table}")

# COMMAND ----------

# --- 0. DDL: CREACIÓN DE TABLA DESTINO ---
# Réplica del DDL original de SQL Server (BIDMESP.dbo.dim_local_estructura_recaudacion)
# NOTA: Delta no soporta IDENTITY nativamente, se usa spark.sql con GENERATED ALWAYS AS IDENTITY
print(f"Verificando/Creando tabla {TARGET_CATALOG_STAGING}.{target_schema}.{target_table}...")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TARGET_CATALOG_STAGING}.{target_schema}.{target_table} (
    estlocid BIGINT GENERATED ALWAYS AS IDENTITY COMMENT 'SK - Surrogate Key (IDENTITY en origen)',
    id_local INT COMMENT 'ID del local',
    id_zona INT COMMENT 'ID de la zona de recaudación',
    id_recaudador INT COMMENT 'ID interlocutor - Recaudador (función 30)',
    id_comercial INT COMMENT 'ID interlocutor - Comercial (función 25)',
    id_jefe_explotacion INT COMMENT 'ID interlocutor - Jefe Explotación (función 17)',
    fcreacion TIMESTAMP COMMENT 'Fecha de creación'
) USING DELTA
TBLPROPERTIES (
    'delta.feature.allowColumnDefaults' = 'supported',
    'delta.enableChangeDataFeed' = 'true'
)
COMMENT 'Dimensión que relaciona locales con su estructura de recaudación (recaudador, comercial, jefe explotación)'
""")

# Crear índices equivalentes a los de SQL Server
# En Delta Lake se usa OPTIMIZE con ZORDER para optimizar queries por columnas frecuentes
print("Configurando ZORDER para optimización de consultas...")
spark.sql(f"OPTIMIZE {TARGET_CATALOG_STAGING}.{target_schema}.{target_table} ZORDER BY (id_local, id_zona)")
print("âœ… DDL ejecutado.")

# COMMAND ----------

# --- 1. LECTURA DE TABLAS ORIGEN ---
print("ðŸ”„ Leyendo tablas origen...")

# Locales con zonas de recaudación (vigentes)
# NOTA: Usamos local_zonarec de staging (igual que SSIS usa BISTGESP.dbo.local_zonarec)
# La tabla ya tiene las columnas: id_local, id_zona, inicio, fin
df_local_zona = spark.table(table_local_zonarec).filter(
    (F.col("inicio") <= F.current_date()) &
    (F.col("fin").isNull() | (F.col("fin") > F.current_date()))
).select(
    F.col("id_local"),
    F.col("id_zona")
)

# Estructura de gestión (vigente)
df_estructura = read_catalog(spark, SOURCE_CATALOG_SILVER, source_schema, "htestrucgestion").filter(
    (F.col("estfecini") < F.current_date()) &
    (F.col("estfecfin").isNull() | (F.col("estfecfin") >= F.current_date()))
).select("estid", "tpcid", "estidsup", "estfecini", "estfecfin")

# Organigrama (asignación persona-puesto, vigente)
df_organigrama = read_catalog(spark, SOURCE_CATALOG_SILVER, source_schema, "htorganigestion").filter(
    (F.col("orgfecini") < F.current_date()) &
    (F.col("orgfecfin").isNull() | (F.col("orgfecfin") >= F.current_date()))
).select("orgid", "estid", "intid", "orgfecini", "orgfecfin")

# Zona-Nodo (vigente)
df_zona_nodo = read_catalog(spark, SOURCE_CATALOG_SILVER, source_schema, "gtzona_nodo").filter(
    (F.col("rzlfecent") < F.current_date()) &
    (F.col("rzlfecsal").isNull() | (F.col("rzlfecsal") >= F.current_date()))
).select("rznid", "orgid", "zonid", "rzlfecent", "rzlfecsal")

# Catálogo de funciones
df_funcion = read_catalog(spark, SOURCE_CATALOG_SILVER, source_schema, "xtfuncion").select("tpcid", "tpcdescri")

print(f"  âœ… local_zona: {df_local_zona.count():,} registros vigentes")
print(f"  âœ… estructura: {df_estructura.count():,} registros vigentes")
print(f"  âœ… organigrama: {df_organigrama.count():,} registros vigentes")
print(f"  âœ… zona_nodo: {df_zona_nodo.count():,} registros vigentes")

# COMMAND ----------

# --- 2. CREAR VISTA MATERIALIZADA DE LA JERARQUÍA ---
# Esta vista une zona_nodo -> organigrama -> estructura para obtener el punto de entrada
# desde una zona hacia la estructura jerárquica

print("ðŸ”„ Construyendo jerarquía base...")

df_jerarquia_base = df_zona_nodo.alias("zn") \
    .join(df_organigrama.alias("org"), F.col("zn.orgid") == F.col("org.orgid"), "inner") \
    .join(df_estructura.alias("est"), F.col("org.estid") == F.col("est.estid"), "inner") \
    .select(
        F.col("zn.zonid"),
        F.col("zn.rznid"),
        F.col("org.intid"),
        F.col("est.estid"),
        F.col("est.tpcid"),
        F.col("est.estidsup")
    )

# Cachear para uso en la UDF
df_jerarquia_base.cache()
print(f"  âœ… Jerarquía base construida: {df_jerarquia_base.count():,} registros")

# COMMAND ----------

# --- 3. IMPLEMENTACIÓN DE LA FUNCIÓN idinterlocutor_estructura ---
# Replica la lógica de la función SQL Server que navega la jerarquía

# Crear tablas temporales para que la UDF pueda acceder
df_estructura.createOrReplaceTempView("tmp_estructura")
df_organigrama.createOrReplaceTempView("tmp_organigrama")
df_jerarquia_base.createOrReplaceTempView("tmp_jerarquia_base")

# COMMAND ----------

# --- 4. ENFOQUE ALTERNATIVO: SQL PURO (más performante) ---
# En lugar de UDF fila a fila, usamos JOINs y lógica de conjuntos

print("ðŸ”„ Calculando estructura por zona usando SQL...")

# Crear vista con la jerarquía completa navegable
# NOTA: tmp_jerarquia_base ya contiene el JOIN de zona_nodo -> organigrama -> estructura
# con las columnas: zonid, rznid, intid, estid, tpcid, estidsup
spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW v_estructura_completa AS
    WITH jerarquia_inicial AS (
        -- Punto de entrada: Ya tenemos la jerarquía base con zona -> estructura
        SELECT 
            zonid,
            estid,
            tpcid,
            estidsup,
            intid,
            0 as nivel
        FROM tmp_jerarquia_base
    ),
    -- Nivel 1: Subimos un nivel en la jerarquía
    nivel_1 AS (
        SELECT 
            ji.zonid,
            e1.estid,
            e1.tpcid,
            e1.estidsup,
            COALESCE(o1.intid, ji.intid) as intid,
            1 as nivel
        FROM jerarquia_inicial ji
        LEFT JOIN tmp_estructura e1 ON ji.estidsup = e1.estid
        LEFT JOIN tmp_organigrama o1 ON e1.estid = o1.estid
        WHERE ji.estidsup IS NOT NULL
    ),
    -- Nivel 2
    nivel_2 AS (
        SELECT 
            n1.zonid,
            e2.estid,
            e2.tpcid,
            e2.estidsup,
            COALESCE(o2.intid, n1.intid) as intid,
            2 as nivel
        FROM nivel_1 n1
        LEFT JOIN tmp_estructura e2 ON n1.estidsup = e2.estid
        LEFT JOIN tmp_organigrama o2 ON e2.estid = o2.estid
        WHERE n1.estidsup IS NOT NULL
    ),
    -- Nivel 3
    nivel_3 AS (
        SELECT 
            n2.zonid,
            e3.estid,
            e3.tpcid,
            e3.estidsup,
            COALESCE(o3.intid, n2.intid) as intid,
            3 as nivel
        FROM nivel_2 n2
        LEFT JOIN tmp_estructura e3 ON n2.estidsup = e3.estid
        LEFT JOIN tmp_organigrama o3 ON e3.estid = o3.estid
        WHERE n2.estidsup IS NOT NULL
    ),
    -- Nivel 4
    nivel_4 AS (
        SELECT 
            n3.zonid,
            e4.estid,
            e4.tpcid,
            e4.estidsup,
            COALESCE(o4.intid, n3.intid) as intid,
            4 as nivel
        FROM nivel_3 n3
        LEFT JOIN tmp_estructura e4 ON n3.estidsup = e4.estid
        LEFT JOIN tmp_organigrama o4 ON e4.estid = o4.estid
        WHERE n3.estidsup IS NOT NULL
    ),
    -- Nivel 5 (máximo esperado en la jerarquía)
    nivel_5 AS (
        SELECT 
            n4.zonid,
            e5.estid,
            e5.tpcid,
            e5.estidsup,
            COALESCE(o5.intid, n4.intid) as intid,
            5 as nivel
        FROM nivel_4 n4
        LEFT JOIN tmp_estructura e5 ON n4.estidsup = e5.estid
        LEFT JOIN tmp_organigrama o5 ON e5.estid = o5.estid
        WHERE n4.estidsup IS NOT NULL
    ),
    -- Unión de todos los niveles
    todos_niveles AS (
        SELECT * FROM jerarquia_inicial
        UNION ALL SELECT * FROM nivel_1
        UNION ALL SELECT * FROM nivel_2
        UNION ALL SELECT * FROM nivel_3
        UNION ALL SELECT * FROM nivel_4
        UNION ALL SELECT * FROM nivel_5
    )
    SELECT * FROM todos_niveles
""")

# COMMAND ----------

# --- 5. OBTENER INTERLOCUTORES POR FUNCIÓN ---
print("ðŸ”„ Extrayendo interlocutores por función...")

# Recaudador (función 30)
df_recaudador = spark.sql("""
    SELECT zonid as id_zona, intid as id_recaudador
    FROM v_estructura_completa
    WHERE tpcid = 30 AND intid IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY zonid ORDER BY nivel ASC) = 1
""")

# Comercial (función 25)
df_comercial = spark.sql("""
    SELECT zonid as id_zona, intid as id_comercial
    FROM v_estructura_completa
    WHERE tpcid = 25 AND intid IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY zonid ORDER BY nivel ASC) = 1
""")

# Jefe de Explotación (función 17)
df_jefe_explotacion = spark.sql("""
    SELECT zonid as id_zona, intid as id_jefe_explotacion
    FROM v_estructura_completa
    WHERE tpcid = 17 AND intid IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (PARTITION BY zonid ORDER BY nivel ASC) = 1
""")

print(f"  âœ… Recaudadores encontrados: {df_recaudador.count():,}")
print(f"  âœ… Comerciales encontrados: {df_comercial.count():,}")
print(f"  âœ… Jefes de Explotación encontrados: {df_jefe_explotacion.count():,}")

# COMMAND ----------

# --- 6. CONSTRUCCIÓN DEL DATAFRAME FINAL ---
print("ðŸ”„ Construyendo DataFrame final...")

df_final = df_local_zona \
    .join(df_recaudador, "id_zona", "left") \
    .join(df_comercial, "id_zona", "left") \
    .join(df_jefe_explotacion, "id_zona", "left") \
    .select(
        "id_local",
        "id_zona",
        F.col("id_recaudador").cast(IntegerType()),
        F.col("id_comercial").cast(IntegerType()),
        F.col("id_jefe_explotacion").cast(IntegerType())
    ).withColumn(
        "fcreacion", F.current_timestamp()
    )

print(f"  âœ… Registros a cargar: {df_final.count():,}")
df_final.show(10, truncate=False)

# COMMAND ----------

# --- 7. ESCRITURA CON OVERWRITE (TRUNCATE + INSERT) ---
print(f"ðŸ”„ Ejecutando OVERWRITE en {TARGET_CATALOG_STAGING}.{target_schema}.{target_table}...")

# NOTA: Replicamos comportamiento DTSX original (TRUNCATE + INSERT)
# Solo se mantienen registros vigentes, eliminando zonas antiguas
target_qualified = f"{TARGET_CATALOG_STAGING}.{target_schema}.{target_table}"

# Escribir con OVERWRITE (borra y recarga completo)
result = overwrite_table(
    df=df_final,
    catalog_name=TARGET_CATALOG_STAGING,
    schema_name=target_schema,
    table_name=target_table,
    writer_options={"overwriteSchema": "false"}  # Mantener schema con IDENTITY
)

print(f"âœ… Carga OVERWRITE completada en {target_qualified}")
print(f"   {result}")

# COMMAND ----------

# --- 8. VALIDACIONES ---
print("ðŸ” Validaciones post-carga:")

# Total de registros
total = spark.sql(f"SELECT COUNT(*) as total FROM {target_qualified}").first()['total']
print(f"ðŸ“Š Total registros en tabla: {total:,}")

# Registros sin recaudador
sin_recaudador = spark.sql(f"""
    SELECT COUNT(*) as count FROM {target_qualified} WHERE id_recaudador IS NULL
""").first()['count']
print(f"{'âš ï¸' if sin_recaudador > 0 else 'âœ…'} Locales sin recaudador asignado: {sin_recaudador:,}")

# Registros sin comercial
sin_comercial = spark.sql(f"""
    SELECT COUNT(*) as count FROM {target_qualified} WHERE id_comercial IS NULL
""").first()['count']
print(f"{'âš ï¸' if sin_comercial > 0 else 'âœ…'} Locales sin comercial asignado: {sin_comercial:,}")

# Registros sin jefe de explotación
sin_jefe = spark.sql(f"""
    SELECT COUNT(*) as count FROM {target_qualified} WHERE id_jefe_explotacion IS NULL
""").first()['count']
print(f"{'âš ï¸' if sin_jefe > 0 else 'âœ…'} Locales sin jefe de explotación asignado: {sin_jefe:,}")

# Duplicados por local+zona
duplicados = spark.sql(f"""
    SELECT id_local, id_zona, COUNT(*) as count
    FROM {target_qualified}
    GROUP BY id_local, id_zona
    HAVING COUNT(*) > 1
""")
dup_count = duplicados.count()
print(f"{'âŒ' if dup_count > 0 else 'âœ…'} Duplicados (local+zona): {dup_count}")

print("âœ… Carga de dim_local_estructura_recaudacion completada")

# COMMAND ----------

# --- 9. LIMPIEZA ---
# Liberar caché
df_jerarquia_base.unpersist()

# Eliminar vistas temporales
spark.catalog.dropTempView("tmp_estructura")
spark.catalog.dropTempView("tmp_organigrama")
spark.catalog.dropTempView("tmp_jerarquia_base")
spark.catalog.dropTempView("v_estructura_completa")

print("ðŸ§¹ Limpieza de recursos completada")
