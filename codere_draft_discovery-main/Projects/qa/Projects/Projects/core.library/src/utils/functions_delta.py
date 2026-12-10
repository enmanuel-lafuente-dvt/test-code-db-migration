from pyspark.sql import Row, SparkSession, DataFrame
from datetime import datetime
import pytz
from pyspark.sql.functions import *
from pyspark.sql.types import *

# --- Exported functions (para usar con import *) ---
__all__ = ["create_checkpoint_table_if_not_exists", "register_checkpoint", "insert_data_uc_schema_evolution_by_key","create_table_uc_if_notExist_from_df", "insert_data_uc_schema_evolution_append","insert_data_uc_schema_evolution_replace","merge_data_uc_schema_evolution_by_key","add_audit_columns","merge_data_uc_schema_evolution_by_key_for_audit_columns","playtech_add_audit_columns", "playtech_insert_data_uc_with_audit_append", "playtech_merge_data_uc_with_audit", "playtech_replace_data_uc_with_audit"]

#############################################################################################################
def create_checkpoint_table_if_not_exists(spark: SparkSession, catalog: str, schema: str, table_name: str = "load_checkpoint"):
    """
    Crea una tabla Delta en Unity Catalog para registrar los checkpoints de cargas, 
    si no existe. Incluye comentarios descriptivos en las columnas.
    Args:
        catalog (str): Nombre del catálogo (ej. '{dv_}raw_dynamics').
        schema (str): Nombre del esquema donde crear la tabla (ej. 'config').
        table_name (str, optional): Nombre de la tabla de control. Por defecto es 'load_checkpoint'.

    Returns:
        None
    """
    try:
        full_table_name = f"{catalog}.{schema}.{table_name}"
        # Crear la tabla con comentarios por columna
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {full_table_name} (
            source_name STRING COMMENT 'Nombre de la fuente de datos origen (ej. tabla origen, API, etc.)',
            schema_name STRING COMMENT 'Nombre del esquema destino',
            table_name STRING COMMENT 'Nombre de la tabla destino',
            last_id STRING COMMENT 'Último ID procesado en la carga',
            last_data_date TIMESTAMP COMMENT 'Última fecha de del dato procesada en la carga',  
            column_name_data_date STRING COMMENT 'Nombre de la columna de fecha del dato que se registro en last_data_date ',         
            load_type STRING COMMENT 'Tipo de carga: full o incremental',
            type_key STRING COMMENT 'Clave de Tipo Carga Incremental (por Por Fechas createdon/modifiedon, ID, etc.)',
            process_date TIMESTAMP COMMENT 'Fecha y hora de la carga de datos UTC'        
        )
        USING DELTA
        COMMENT 'Tabla de control para registrar el estado de las cargas de datos'
        """
        spark.sql(create_table_sql)
        print(f"Tabla de checkpoint creada o ya existente: {full_table_name}")
    except Exception as ex:
        raise ValueError(f"Error Custom func create_checkpoint_table_if_not_exists al crear la tabla {catalog}.{schema}.{table_name}: {str(ex)}")
##############################################################################################################
def register_checkpoint(spark: SparkSession, catalog: str, schema: str, table_name_control: str,
                        source_name: str,
                        schema_name: str,
                        table_name: str,
                        last_id: str,
                        last_data_date: datetime,
                        column_name_data_date: str,
                        load_type: str,
                        type_key: str):
    
        """
        Registra un checkpoint (último dato procesado) para una tabla específica.
        Reemplaza el registro existente si ya hay uno con el mismo `schema_name` y `table_name`.
        Para process_date (datetime): Timestamp de la carga. Si no se especifica, se usa `now()` UTC.
        Args:
            catalog (str): Catálogo donde está la tabla de control.
            schema (str): Esquema donde está la tabla de control.
            table_name_control (str): Nombre de la tabla de control.
            source_name (str): Fuente de origen de los datos (tabla, API, etc.).
            schema_name (str): Esquema de destino de la tabla de datos.
            table_name (str): Tabla de destino de los datos.
            last_id (str): Último ID procesado.
            last_data_date (datetime): Fecha del último dato procesado.
            load_type (str): Tipo de carga (full o incremental).
            type_key (str): Tipo de clave para incremental (por fecha o ID).
            process_date (datetime, optional): Timestamp de la carga. Si no se especifica, se usa `now()`.

        Returns:
            None
        """

        full_table_name = f"{catalog}.{schema}.{table_name_control}"
        process_date = datetime.now()        
        # Crear un DataFrame con los nuevos datos
        new_data = spark.createDataFrame([
            Row(
                source_name=source_name,
                schema_name=schema_name,
                table_name=table_name,
                last_id=last_id,
                last_data_date=last_data_date,
                column_name_data_date=column_name_data_date,
                load_type=load_type,
                type_key=type_key,
                process_date=process_date
            )
        ])

        # Usar INSERT INTO ... REPLACE WHERE
        try: 
            spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)                
            new_data.createOrReplaceTempView("tmp_checkpoint")
            spark.sql(f"""
                INSERT INTO TABLE {full_table_name}
                REPLACE WHERE schema_name = '{schema_name}' AND table_name = '{table_name}'
                SELECT * FROM tmp_checkpoint
            """) 
            spark.catalog.dropTempView("tmp_checkpoint")
            print(f" Checkpoint actualizado para {full_table_name}")

        except Exception as ex:        
            raise ValueError(f"Error Custom func create_checkpoint_table_if_not_exists Error al registrar checkpoint {full_table_name}: {str(ex)}")
###############################################################################################################
def insert_data_uc_schema_evolution_by_key(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list):
    """
    Realiza un MERGE INTO con schema evolution habilitado.
    Args:
        spark (SparkSession): Sesión Spark activa.
        table_name (str): Tabla destino (catalog.schema.table).
        df_source (DataFrame): DataFrame fuente.
        lst_key (list): Claves del MERGE.
    """
    try:
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)
        df_source.createOrReplaceTempView("df_source_TempView")
        merge_condition = " AND ".join([f"delta_table.{col} <=> source.{col}" for col in lst_key])
        query = f"""
            MERGE INTO {table_name} AS delta_table
            USING df_source_TempView AS source
            ON {merge_condition}
            WHEN MATCHED THEN UPDATE SET delta_table.process_date=source.process_date
            WHEN NOT MATCHED THEN INSERT *
        """
        spark.sql(query)
        spark.catalog.dropTempView("df_source_TempView")
    except Exception as ex:
        raise ValueError(f"Error in insert_data_uc_schema_evolution_by_key: {ex}")
###############################################################################################################
def create_table_uc_if_notExist_from_df(spark: SparkSession,catalog: str,schema: str, table_name: str, df: DataFrame, CDF: bool = False):
    """
    Crea una tabla Delta en Unity Catalog si no existe, utilizando el esquema de un DataFrame.
    Args:
        spark (SparkSession): Sesión Spark activa.
        catalog (str): Nombre del catálogo en Unity Catalog.
        schema (str): Nombre del esquema.
        table_name (str): Nombre de la tabla a crear.
        df (DataFrame): DataFrame del cual se derivará el esquema.
        CDF (bool, optional): Indica si se habilita el Change Data Feed (CDF). Por defecto es False.
    Raises:
        ValueError: Si ocurre un error durante la creación de la tabla.
    """
    try:
        # Generate the schema string dynamically
        schema_tb = ", ".join([f"{field[0]} {field[1].upper()}" for field in df.dtypes])
        # Execute the SQL statement to create the Delta table
        full_table_name = f"{catalog}.{schema}.{table_name}"
        create_table_sql = f"""
            CREATE TABLE IF NOT EXISTS {full_table_name} (
                {schema_tb}
            )
            USING DELTA
            CLUSTER BY AUTO
            TBLPROPERTIES (
                delta.enableChangeDataFeed = {CDF},
                delta.autoOptimize.optimizeWrite = true,
                delta.autoOptimize.autoCompact = true
            )
        """
        spark.sql(create_table_sql)
    except Exception as ex:
        raise ValueError(f"Error en create_table_uc_if_notExist_from_df: {ex}")
###############################################################################################################
def insert_data_uc_schema_evolution_append(spark: SparkSession, table_name: str, df_source: DataFrame):
    """
    Realiza un INSERT (APPEND) con schema evolution habilitado.
    Args:
        spark (SparkSession): Sesión Spark activa.
        table_name (str): Tabla destino (catalog.schema.table).
        df_source (DataFrame): DataFrame fuente.
    """
    try:
        # Habilitar schema evolution para permitir nuevas columnas
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)
        # Optimizaciones Delta para mejor rendimiento
        spark.conf.set("spark.databricks.delta.autoOptimize.optimizeWrite", True)  # Optimiza la escritura en disco automáticamente, agrupa los datos en archivos del tamaño óptimo 
        spark.conf.set("spark.databricks.delta.autoOptimize.autoCompact", True)   # Compacata archivos pequeños automáticamente en segundo plano, mejora las lecturas y evita la necesidad de ejecutar OPTIMIZE manualmente
        df_source.createOrReplaceTempView("df_source_TempView")
        # Obtener las columnas de la tabla destino y del dataframe fuente
        table_schema = spark.table(table_name).schema
        view_schema = spark.table("df_source_TempView").schema
        columns_table = [f"`{field.name}`" for field in table_schema]
        columns_view = [f"`{field.name}`" for field in view_schema]
        # Generar SELECT con columnas ordenadas y nombradas poniendo al final las columnas del dataframe fuente que no existen en la tabla destino
        select_columns_list = columns_table + [item for item in columns_view if item not in columns_table]
        select_columns = ", ".join(select_columns_list)
        query = f"""
            INSERT INTO {table_name} 
			SELECT {select_columns}
			FROM df_source_TempView AS source
        """
        spark.sql(query)
        spark.catalog.dropTempView("df_source_TempView")
    except Exception as ex:
        raise ValueError(f"Error in insert_data_uc_schema_evolution_append: {ex}")
###############################################################################################################
def insert_data_uc_schema_evolution_replace(spark: SparkSession, table_name: str, df_source: DataFrame, replace_field: str, start: str, end: str):
    """
    Realiza un INSERT (REPLACE) con schema evolution habilitado.
    Args:
        spark (SparkSession): Sesión Spark activa.
        table_name (str): Tabla destino (catalog.schema.table).
        df_source (DataFrame): DataFrame fuente.
        replace_field (str): Campo de la tabla destino sobre el que se realiza el REPLACE (si el tipo es fecha o string se tiene que pasar valores entre '').
        start (str): Valor inicial del rango.
        end (str): Valor final del rango.
    """
    try:
        # Habilitar schema evolution para permitir nuevas columnas
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)
        # Optimizaciones Delta para mejor rendimiento
        spark.conf.set("spark.databricks.delta.autoOptimize.optimizeWrite", True)  # Optimiza la escritura en disco automáticamente, agrupa los datos en archivos del tamaño óptimo 
        spark.conf.set("spark.databricks.delta.autoOptimize.autoCompact", True)   # Compacata archivos pequeños automáticamente en segundo plano, mejora las lecturas y evita la necesidad de ejecutar OPTIMIZE manualmente
        df_source.createOrReplaceTempView("df_source_TempView")
        # Obtener las columnas de la tabla destino y del dataframe fuente
        table_schema = spark.table(table_name).schema
        view_schema = spark.table("df_source_TempView").schema
        columns_table = [f"`{field.name}`" for field in table_schema]
        columns_view = [f"`{field.name}`" for field in view_schema]
        # Generar SELECT con columnas ordenadas y nombradas poniendo al final las columnas del dataframe fuente que no existen en la tabla destino
        select_columns_list = columns_table + [item for item in columns_view if item not in columns_table]
        select_columns = ", ".join(select_columns_list)
        query = f"""
        INSERT INTO {table_name} REPLACE WHERE {replace_field} BETWEEN {start} AND {end}
        SELECT {select_columns}
        FROM df_source_TempView AS source where source.{replace_field} BETWEEN {start} AND {end}
        """
        spark.sql(query)
        spark.catalog.dropTempView("df_source_TempView")
    except Exception as ex:
        raise ValueError(f"Error in insert_data_uc_schema_evolution_replace: {ex}")
###############################################################################################################  
def merge_data_uc_schema_evolution_by_key(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list):
    """
    Realiza un MERGE INTO con schema evolution habilitado actualizando todas las columnas.
    Args:
        spark (SparkSession): Sesión Spark activa.
        table_name (str): Tabla destino (catalog.schema.table).
        df_source (DataFrame): DataFrame fuente.
        lst_key (list): Claves del MERGE.
    """
    try:
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)
        df_source.createOrReplaceTempView("df_source_TempView")
        merge_condition = " AND ".join([f"delta_table.{col} <=> source.{col}" for col in lst_key])
        query = f"""
            MERGE  WITH SCHEMA EVOLUTION INTO {table_name} AS delta_table
            USING df_source_TempView AS source
            ON {merge_condition}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """
        spark.sql(query)
        spark.catalog.dropTempView("df_source_TempView")
    except Exception as ex:
        raise ValueError(f"Error in merge_data_uc_schema_evolution_by_key: {ex}")
###############################################################################################################  
def add_audit_columns(spark: SparkSession, df_source: DataFrame):
    """
    Añade las columnas de audit: hashcode, insert_date and update_date.
    Args:
        spark (SparkSession): Sesión Spark activa.
        df_source (DataFrame): DataFrame fuente.
    Returns:
    Dataframe
    """
    try:
    # Concatenate all columns with a separator 
        columns = df_source.columns
        df_source = df_source.withColumn("hashcode", concat_ws("-",*[col(c).cast("string") for c in columns] ))
        # Create hashcode
        df_source = df_source.withColumn("hashcode", sha2(col("hashcode"), 256))
        # Add insert_date and update_date to the df
        df_source = df_source.withColumn("insert_date", current_timestamp())
        df_source = df_source.withColumn("update_date", current_timestamp())
        return df_source
    except Exception as ex:
        raise ValueError(f"Error in add_audit_columns: {ex}")
############################################################################################################### 
def merge_data_uc_schema_evolution_by_key_for_audit_columns(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list):
    """
    Realiza un MERGE INTO con schema evolution habilitado actualizando todas las columnas excepto insert_date y revisando si hay cambios en el hashcode.
    Args:
        spark (SparkSession): Sesión Spark activa.
        table_name (str): Tabla destino (catalog.schema.table).
        df_source (DataFrame): DataFrame fuente.
        lst_key (list): Claves del MERGE.
    """
    try:
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)
        df_source.createOrReplaceTempView("df_source_TempView")
        merge_condition = " AND ".join([f"delta_table.{col} <=> source.{col}" for col in lst_key])
        
        query = f"""
            MERGE  WITH SCHEMA EVOLUTION INTO {table_name} AS delta_table
            USING df_source_TempView AS source
            ON {merge_condition}
            WHEN MATCHED and delta_table.hashcode <> source.hashcode THEN UPDATE SET * EXCEPT (insert_date)
            WHEN NOT MATCHED THEN INSERT *
        """
        spark.sql(query)
        spark.catalog.dropTempView("df_source_TempView")
    except Exception as ex:
        raise ValueError(f"Error in merge_data_uc_schema_evolution_by_key_for_audit_columns: {ex}")
###############################################################################################################
def playtech_add_audit_columns(spark: SparkSession, df_source: DataFrame):
    """
    Añade audit_creation_date y audit_modification_date al DataFrame.
    Ambas se inicializan con el timestamp actual.
    
    Args:
        spark: Sesión Spark activa
        df_source: DataFrame fuente
    
    Returns:
        DataFrame con columnas de auditoría añadidas
    """
    try:
        df_source = df_source.withColumn("audit_creation_date", current_timestamp())
        df_source = df_source.withColumn("audit_modification_date", current_timestamp())
        return df_source
    except Exception as ex:
        raise ValueError(f"Error in playtech_add_audit_columns: {ex}")
###############################################################################################################
def playtech_insert_data_uc_with_audit_append(spark: SparkSession, table_name: str, df_source: DataFrame):
    """
    Insert append añadiendo columnas de auditoría.
    Los registros se insertan con audit_creation_date = audit_modification_date = NOW()
    
    Args:
        spark: Sesión Spark activa
        table_name: Tabla destino (catalog.schema.table)
        df_source: DataFrame fuente (sin columnas de auditoría)
    """
    try:
        # Añadir columnas de auditoría
        df_with_audit = playtech_add_audit_columns(spark, df_source)
        
        # Configuración para schema evolution
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)
        spark.conf.set("spark.databricks.delta.autoOptimize.optimizeWrite", True)
        spark.conf.set("spark.databricks.delta.autoOptimize.autoCompact", True)
        
        # Crear vista temporal del DataFrame con auditoría
        df_with_audit.createOrReplaceTempView("df_source_TempView")
        
        # Obtener las columnas de la tabla destino y del dataframe fuente
        table_schema = spark.table(table_name).schema
        view_schema = spark.table("df_source_TempView").schema
        
        # Crear listas de columnas con backticks para manejar nombres especiales
        columns_table = [f"`{field.name}`" for field in table_schema]
        columns_view = [f"`{field.name}`" for field in view_schema]
        
        # Generar SELECT con manejo de columnas faltantes
        select_columns_list = []
        
        # Para cada columna de la tabla destino
        for col in columns_table:
            if col in columns_view:
                # Columna existe en DataFrame - usar directamente
                select_columns_list.append(col)
            else:
                # Columna NO existe en DataFrame - insertar NULL
                col_name = col.strip('`')
                select_columns_list.append(f"NULL as `{col_name}`")
        
        # Añadir columnas nuevas del DataFrame que no existen en la tabla
        for col in columns_view:
            if col not in columns_table:
                select_columns_list.append(col)
        
        select_columns = ", ".join(select_columns_list)
        
        # Ejecutar INSERT INTO con columnas ordenadas
        query = f"""
            INSERT INTO {table_name}
            SELECT {select_columns}
            FROM df_source_TempView AS source
        """
        
        spark.sql(query)
        
        # Limpiar vista temporal
        spark.catalog.dropTempView("df_source_TempView")
        
        print(f"Datos insertados en {table_name}")
        
    except Exception as ex:
        raise ValueError(f"Error in insert_data_uc_with_audit_append: {ex}")
###############################################################################################################
def playtech_merge_data_uc_with_audit(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list):
    """
    Merge que actualiza TODOS los campos cuando encuentra coincidencia con PK's y distinto hash:
    - MATCHED: Actualiza todo EXCEPTO audit_creation_date, actualiza audit_modification_date a NOW()
    - NOT MATCHED: Inserta con audit_creation_date = audit_modification_date = NOW()
    """
    try:
        # Habilitamos la evolución de esquema para que se pueda añadir la columna 'hashcode'
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)

        # Siempre calculamos el hash en el origen. Es necesario para poder insertarlo
        # en la tabla destino y para poder compararlo si la columna ya existe.
        exclude_cols = lst_key + ['audit_creation_date', 'audit_modification_date', 'sq_row_hash', 'hashcode']
        hash_columns = sorted([c for c in df_source.columns if c not in exclude_cols])
        
        df_with_hash = df_source.withColumn("hashcode", sha2(concat_ws("-", *[coalesce(col(c), lit("NULL")).cast("string") for c in hash_columns]), 256))
        
        df_with_hash.createOrReplaceTempView("df_source_TempView")
        
        target_columns = [c.name.lower() for c in spark.catalog.listColumns(table_name)]
        
        if "hashcode" in target_columns:
            when_matched_clause = "WHEN MATCHED AND delta_table.hashcode <> source.hashcode THEN UPDATE SET * EXCEPT (audit_creation_date)"
        else:
            when_matched_clause = "WHEN MATCHED THEN UPDATE SET * EXCEPT (audit_creation_date)"

        merge_condition = " AND ".join([f"delta_table.{col} <=> source.{col}" for col in lst_key])
        
        query = f"""
            MERGE INTO {table_name} AS delta_table
            USING df_source_TempView AS source
            ON {merge_condition}
            {when_matched_clause}
            WHEN NOT MATCHED THEN
              INSERT *
        """
        
        spark.sql(query)
        spark.catalog.dropTempView("df_source_TempView")
        
        print(f"Merge completado en {table_name}")
        
    except Exception as ex:
        raise ValueError(f"Error: {ex}")
###############################################################################################################
def playtech_replace_data_uc_with_audit(spark: SparkSession, table_name: str, df_source: DataFrame, 
                               replace_field: str, start: str, end: str):
    """
    Reemplaza datos en un rango específico usando INSERT INTO ... REPLACE WHERE.
    Los nuevos registros se insertan con audit_creation_date = audit_modification_date = NOW()
    
    Args:
        spark: Sesión Spark activa
        table_name: Tabla destino (catalog.schema.table)
        df_source: DataFrame fuente (sin columnas de auditoría)
        replace_field: Campo sobre el que se aplica el rango
        start: Valor inicial del rango (con comillas si es fecha/string)
        end: Valor final del rango (con comillas si es fecha/string)
    """
    try:
        # Configuración para schema evolution
        spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", True)
        spark.conf.set("spark.databricks.delta.autoOptimize.optimizeWrite", True)
        spark.conf.set("spark.databricks.delta.autoOptimize.autoCompact", True)
        
        # Filtrar source para el rango y añadir audit columns
        df_filtered = df_source.filter(f"{replace_field} BETWEEN {start} AND {end}")
        df_with_audit = playtech_add_audit_columns(spark, df_filtered)
        
        # Crear vista temporal
        df_with_audit.createOrReplaceTempView("df_source_TempView")
        
        # Obtener las columnas de la tabla destino y del dataframe fuente
        table_schema = spark.table(table_name).schema
        view_schema = spark.table("df_source_TempView").schema
        columns_table = [f"`{field.name}`" for field in table_schema]
        columns_view = [f"`{field.name}`" for field in view_schema]
        
        # Generar SELECT con manejo de columnas faltantes
        select_columns_list = []
        
        # Para cada columna de la tabla destino
        for col in columns_table:
            if col in columns_view:
                # Columna existe en DataFrame - usar directamente
                select_columns_list.append(col)
            else:
                # Columna NO existe en DataFrame - insertar NULL
                col_name = col.strip('`')
                select_columns_list.append(f"NULL as `{col_name}`")
        
        # Añadir columnas nuevas del DataFrame que no existen en la tabla
        for col in columns_view:
            if col not in columns_table:
                select_columns_list.append(col)
        
        select_columns = ", ".join(select_columns_list)
        
        # Ejecutar INSERT INTO ... REPLACE WHERE
        query = f"""
            INSERT INTO {table_name} 
            REPLACE WHERE {replace_field} BETWEEN {start} AND {end}
            SELECT {select_columns}
            FROM df_source_TempView AS source 
            WHERE source.{replace_field} BETWEEN {start} AND {end}
        """
        
        spark.sql(query)
        spark.catalog.dropTempView("df_source_TempView")
        
        print(f"Replace completado en {table_name} para rango {start} - {end}")
        
    except Exception as ex:
        raise ValueError(f"Error in replace_data_uc_with_audit: {ex}")



