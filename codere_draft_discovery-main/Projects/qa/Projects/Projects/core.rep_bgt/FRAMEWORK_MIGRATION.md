# Introduction
Trabajamos con Databricks.
Queremos migrar 33 table en formato de codigo antiguo a uno nuevo.

Actualmente tenemos un framework con lo siguiente:
- Un módulo para leer (readers.py)
- Un módulo para escribir (writers.py)
- Un módulo para gestionar el catálogo (crear tables, etc). (catalog.py)
- Un módulo de checkpoints que permite leer un checkpoint y escribir otro.

El framework está sobretodo pensado para usarse desde un workflow parametrizando parametros, entre los que puede estar, por ejemplo, una pushdown query para leer de un server remoto.

De las 33 tablas, no todas tienen un estilo/flujo igual de procesamiento.
Habrá primero que identificar los distintos estilos, y migrar de más sencillo y genérico a menos.

# Ejemplos notebooks que hacen una carga sencilla de tablas bronze
Estos notebooks cargan desde un origen (catalogo externo, un jdbc a un sqlserver, etc), al catálogo de Databricks.

### Ejemplo con checkpoint
```
# Databricks notebook source
import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from dbx_library import init_framework
from dbx_library.context import ctx_context, Context
from dbx_library.checkpoints import Checkpoint, read_checkpoint, upsert_checkpoint
from dbx_library.readers import read_catalog
from dbx_library.writers import upsert_to_table, overwrite_table, overwrite_where_table
from dbx_library.catalog import ensure_table
from dbx_library.logging import get_logger
from dbx_library.utils import get_spark

# COMMAND ----------

spark = get_spark()
init_framework()
logger = get_logger()

def transform_and_ensure_table(df: DataFrame) -> DataFrame:
    df = df.withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
    ensure_table(
        spark=spark,
        catalog_name=context.target_catalog_name,
        schema_name=context.task.target_schema_name,
        table_name=context.task.target_table_name,
        schema=df.schema,
    )
    return df

# COMMAND ----------

context: Context = ctx_context.get()
match context.task.write_mode:
    case "incremental":
        if (context.task.checkpoint_key is None) or (context.task.checkpoint_type is None):
            raise RuntimeError("`checkpoint_key` and `checkpoint_type` are required for this incremental write mode implementation")
        checkpoint: Checkpoint | None = read_checkpoint(
            spark=spark,
            checkpoint_catalog_name=context.checkpoint_catalog_name,
            checkpoint_schema_name=context.checkpoint_schema_name,
            checkpoint_table_name=context.checkpoint_table_name,
            target_catalog_name=context.target_catalog_name,
            target_schema_name=context.task.target_schema_name,
            target_table_name=context.task.target_table_name,
        )
        df = context.task.source.read(
            spark=spark,
            checkpoint=checkpoint,
        )
        df = transform_and_ensure_table(df)
        upsert_to_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
            primary_keys=context.task.primary_keys,
        )
    case "full":
        df = context.task.source.read(
            spark=spark,
        )
        df = transform_and_ensure_table(df)
        overwrite_table(
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
        )
    case "reprocess":
        df = context.task.source.read(
            spark=spark,
        )
        df = transform_and_ensure_table(df)
        overwrite_where_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            delete_condition=context.task.reprocess_condition,
        )
    case _:
        raise ValueError("Unsupported `write_mode`")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upsert checkpoint
# MAGIC The same strategy is reused for all.

# COMMAND ----------

df = read_catalog(
    spark=spark,
    catalog_name=context.task.source.catalog_name,
    schema_name=context.task.source.schema_name,
    table_name=context.task.source.table_name,
)
max_checkpoint_value = df.select(F.max(context.task.checkpoint_key)).first()[0]
new_checkpoint = Checkpoint(
    target_catalog_name=context.target_catalog_name,
    target_schema_name=context.task.target_schema_name,
    target_table_name=context.task.target_table_name,
    checkpoint_key=context.task.checkpoint_key,
    checkpoint_value=max_checkpoint_value,
    checkpoint_type=context.task.checkpoint_type,
)
upsert_checkpoint(
    spark=spark,
    checkpoint_catalog_name=context.checkpoint_catalog_name,
    checkpoint_schema_name=context.checkpoint_schema_name,
    checkpoint_table_name=context.checkpoint_table_name,
    checkpoint=new_checkpoint,
)

```

### Ejemplo sin checkpoints
```
# Databricks notebook source
from pyspark.sql import DataFrame
import pyspark.sql.functions as F

from dbx_library import init_framework
from dbx_library.context import ctx_context, Context
from dbx_library.writers import upsert_to_table, overwrite_table, overwrite_where_table
from dbx_library.catalog import ensure_table
from dbx_library.logging import get_logger
from dbx_library.utils import get_spark

# COMMAND ----------

init_framework()
logger = get_logger()
spark = get_spark()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write strategy
# MAGIC - `incremental`: leverages the checkpoint
# MAGIC - `full`: a complete overwrite
# MAGIC - `reprocess`: a partial overwrite

# COMMAND ----------

def transform_and_ensure_table(df: DataFrame) -> DataFrame:
    df = df.withColumn("_bronze_ingestion_timestamp", F.current_timestamp())
    ensure_table(
        spark=spark,
        catalog_name=context.target_catalog_name,
        schema_name=context.task.target_schema_name,
        table_name=context.task.target_table_name,
        schema=df.schema,
    )
    return df

# COMMAND ----------

context: Context = ctx_context.get()
match context.task.write_mode:
    case "incremental":
        df = context.task.source.read(spark=spark)
        df = transform_and_ensure_table(df)
        upsert_to_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
            primary_keys=context.task.primary_keys,
        )
    case "full":
        df = context.task.source.read(spark=spark)
        df = transform_and_ensure_table(df)
        overwrite_table(
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
        )
    case "reprocess":
        if (context.task.reprocess_condition is None):
            raise RuntimeError("Reprocess condition cannot be none for this incremental write mode implementation")
        df = context.task.source.read(spark=spark)
        df = transform_and_ensure_table(df)
        overwrite_where_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            delete_condition=context.task.reprocess_condition,
        )
    case _:
        raise ValueError("Unsupported `write_mode`")
```

# Tareas
Identifica de las 33 tables que hay en BGT Madrid, cuales tienen las ETLs más sencillas
(e.g. leer y escribir). Enumeralas.

Vamos a empezar sobre estas.

