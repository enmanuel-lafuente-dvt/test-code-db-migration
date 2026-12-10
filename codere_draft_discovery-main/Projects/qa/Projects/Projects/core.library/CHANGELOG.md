> # Changelog

Todos los cambios notables en este proyecto se documentan en este archivo.

Este proyecto sigue las recomendaciones de [Keep a Changelog](https://keepachangelog.com/es-ES/1.0.0/) y emplea [versionado semántico](https://semver.org/lang/es/).

## [0.0.26] - 2026-04-29
### Modificado
- Se añade retry a la funcion `api_csv_to_df`


## [0.0.25] - 2026-02-11
### Modificado
- Sin cambios en la librería.
- Solo un cambio en el archivo `install_core_library.sh`
Sin cambios en la librería.

---

## [0.0.24] - 2025-12-03
### Modificado
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Modificado `merge_data_uc_schema_evolution_by_key_for_audit_columns(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list)`
Cambiado update poniendo `* EXCEPT` en lugar de las columnas explicitas

---

## [0.0.23] - 2025-09-25
### Modificado
- Módulo `functions_utils.py` Con funciones reutilizables de envio de email .
- Modificado `send_database_alert(subject, database, table, timestamp, error_details, smtp_config, 
                       recipients, dataframe=None, context_json=None,  data_loss=None, df_max_rows=10)`

---
## [0.0.22] - 2025-09-19
### Modificado
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Modificado `add_audit_columns(spark: SparkSession, df_source: DataFrame)`
Quitado `lit()` desde `concat_ws()`

---
## [0.0.21] - 2025-09-09
### Modificado
Corregido `playtech_insert_data_uc_with_audit_append()` para manejar columnas que existen en la tabla destino pero no en el DataFrame fuente, insertando NULL para columnas faltantes en lugar de generar error UNRESOLVED_COLUMN.
Corregido `playtech_replace_data_uc_with_audit()` para manejar columnas que existen en la tabla destino pero no en el DataFrame fuente, insertando NULL para columnas faltantes en lugar de generar error UNRESOLVED_COLUMN.

---
## [0.0.20] - 2025-08-08
### Añadido
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Añadido `playtech_add_audit_columns(spark: SparkSession, df_source: DataFrame)`
Añade columnas de auditoría audit_creation_date y audit_modification_date al DataFrame, ambas inicializadas con el timestamp actual.
- Añadido `playtech_insert_data_uc_with_audit_append(spark: SparkSession, table_name: str, df_source: DataFrame)`
Realiza un INSERT INTO con schema evolution habilitado, añadiendo columnas de auditoría con audit_creation_date = audit_modification_date = NOW() para nuevos registros.
- Añadido `playtech_merge_data_uc_with_audit(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list)`
Realiza un MERGE INTO con schema evolution habilitado. En coincidencias actualiza todos los campos excepto audit_creation_date y actualiza audit_modification_date a NOW(). Para registros nuevos inserta con audit_creation_date = audit_modification_date = NOW().
- Añadido `playtech_replace_data_uc_with_audit(spark: SparkSession, table_name: str, df_source: DataFrame, replace_field: str, start: str, end: str)`
Reemplaza datos en un rango específico usando INSERT INTO ... REPLACE WHERE con schema evolution habilitado. Los nuevos registros se insertan con audit_creation_date = audit_modification_date = NOW().

---
## [0.0.19] - 2025-07-24
### Añadido
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Añadido `add_audit_columns(spark: SparkSession, df_source: DataFrame)` 
Añade a un dataframe las columnas de audit: hashcode, insert_date and update_date.
- Añadido `merge_data_uc_schema_evolution_by_key_for_audit_columns(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list)` 
Realiza un MERGE INTO con schema evolution habilitado actualizando todas las columnas excepto insert_date y revisando si hay cambios en el hashcode.
---

---
## [0.0.18] - 2025-06-18
### Añadido
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Añadido `merge_data_uc_schema_evolution_by_key(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list)` 
Realiza un MERGE INTO con schema evolution habilitado actualizando todas las columnas.
---

---
## [0.0.17] - 2025-06-17
### Actualizado
- Módulo `functions_api.py` Contiene funciones reutilizables para interactuar con APIs externas
Añadido import libreria "re" para la función `clean_column_name(col)`
---

---
## [0.0.16] - 2025-06-16
### Añadido y Actualizado
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Añadido `insert_data_uc_schema_evolution_replace(spark: SparkSession, table_name: str, df_source: DataFrame, replace_field: str, start: str, end: str)` 
Realiza un INSERT (REPLACE) con schema evolution habilitado.
- Actualizado `insert_data_uc_schema_evolution_append(spark: SparkSession, table_name: str, df_source: DataFrame)` 
Cambio para que funcione schema evolution.

---

## [0.0.15] - 2025-06-16
### Actualizado
- Módulo `functions_util.py` Con funciones reutilizables de envio de email .
- Función `send_database_alert(subject, alert_type, database, table, timestamp, error_details, dbutils, 
                       config_dict, recipients, dataframe=None, context_json=None, data_loss=None, df_max_rows=10)`
Se modifica la función para que tenga el orden correcto de parametros olbigatorios y opcionales.

---

---
## [0.0.14] - 2025-06-16
### Actualizado
- Módulo `functions_api.py` Contiene funciones reutilizables para interactuar con APIs externas 
- Función `clean_column_name(col)` 
Creada para la limpieza de los nombres de los campos de los csv.
- Función api_csv_to_df(spark: SparkSession, api_url: str, volume_path: str, filename: str = None, 
                  headers: dict = None, has_header: bool = True, delimiter: str = ",", 
                  encoding: str = "utf-8", method: str = "GET", params: dict = None)`
Modificada para que acepte la nueva funcion de limpieza.
- Módulo `functions_util.py` Con funciones reutilizables de envio de email .
- Función get_email_template():
Modificada para que acepte alertas dinamicas.

---
## [0.0.13] - 2025-06-12
### Actualizado
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Función `insert_data_uc_schema_evolution_append(spark: SparkSession, table_name: str, df_source: DataFrame)` 
Actualizada la funcion INSERT (APPEND) para que inserta los valores en base al nombre de columna y no al orden.

---
## [0.0.12] - 2025-06-11
### Añadido
- Módulo `functions_sql.py` con funciones reutilizables de Conexiones y lecturas SQL.
- Función Moificada funcion `readSQLQuery(spark: SparkSession, url: str, query: str, , prepare_query: str = "" )` Se ha añadido un parametro prepare_query por defecto tiene "", usar para SQL complejas que contienen cláusulas WITH (CTEs)

---
## [0.0.11] - 2025-06-10
### Añadido
- Módulo `functions_api.py` Contiene funciones reutilizables para interactuar con APIs externas 
- Función `api_csv_to_df(spark: SparkSession, api_url: str, volume_path: str, filename: str = None, headers: dict = None, has_header: bool = True, delimiter: str = ",", encoding: str = "utf-8", method: str = "GET", params: dict = None)` 
Descarga un CSV desde una API (con GET o POST), lo guarda en un volumen (UC, DBFS, mnt...) y devuelve un Spark DataFrame.

---
## [0.0.10] - 2025-06-02
### Añadido
- Módulo `functions_util.py` Con funciones reutilizables de envio de email .
- Función `dataframe_to_html_table(), format_json_context(), generate_actions_html(), validate_inputs(), get_email_template(), send_database_alert() ` 
Creadas funciones auxiliares que permiten el envio de json, dataframe, modificación del template y modificada la send_database_alert para que admita estas.

---
## [0.0.9] - 2025-05-30
### Añadido
- Módulo `functions_util.py` Con funciones reutilizables de envio de email .
- Función `send_databasae_alert()` 
Función que envia alertas automarizadas a correos electronicos.


---
## [0.0.8] - 2025-05-28
### Añadido
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Función `insert_data_uc_schema_evolution_append(spark: SparkSession, table_name: str, df_source: DataFrame)` 
Agregado que realiza INSERT (APPEND) con schema evolution habilitado.

---

---
## [0.0.7] - 2025-05-21
### Añadido
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Función `insert_data_uc_schema_evolution_by_key(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list)` 
Agregado que actualiza process_date en el MERGE.

---

---
## [0.0.6] - 2025-05-19
### Añadido
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Función `create_table_uc_if_notExist_from_df(spark: SparkSession,catalog: str,schema: str, table_name: str, df: DataFrame, CDF: bool = False)` 
Agregado que habilita por defecto Liquid Clustering By Auto.
Agregado parametro CDF (bool, optional) que habilita el Change Data Feed (CDF). Por defecto es False.

---

---
## [0.0.5] - 2025-05-13
### Añadido
- Módulo `log.py` con funciones reutilizables de Conexiones y lecturas SQL.
- Función `merge_logs(self)` Unifica todas las prts de log en un unico fichero
---

## [0.0.4] - 2025-05-07
### Añadido
- Módulo `functions_sql.py` con funciones reutilizables de Conexiones y lecturas SQL.
- Función `readSQLQuery(spark: SparkSession, url: str, query: str )` Ejecuta una consulta SQL a una base de datos JDBC y devuelve el resultado como un DataFrame de Spark.
- Función `readSQLTable(spark: SparkSession, url: str, table: str)`  Lee una tabla completa(**SOLO PARA TABLAS MUY PEQUIÑAS**) desde una base de datos JDBC y devuelve el resultado como un DataFrame de Spark.
---
## [0.0.3] - 2025-05-07
### Añadido
- Módulo `functions_delta.py` Con funciones reutilizables DeltaTable CreateTable, Merge  etc .
- Función `create_checkpoint_table_if_not_exists(spark: SparkSession, catalog: str, schema: str, table_name: str = "load_checkpoint")` Crea una tabla Delta en Unity Catalog para registrar los checkpoints de cargas, si no existe. Incluye comentarios descriptivos en las columnas.
- Función `register_checkpoint(spark: SparkSession, catalog: str, schema: str, table_name_control: str,
                        source_name: str,
                        schema_name: str,
                        table_name: str,
                        last_id: str,
                        last_data_date: datetime,
                        column_name_data_date: str,
                        load_type: str,
                        type_key: str):`  Registra un checkpoint (último dato procesado) para una tabla específica.
        Reemplaza el registro existente si ya hay uno con el mismo `schema_name` y `table_name`.
        Para process_date (datetime): Timestamp de la carga. Si no se especifica, se usa `now()` UTC.
- Función `insert_data_uc_schema_evolution_by_key(spark: SparkSession, table_name: str, df_source: DataFrame, lst_key: list)` Realiza un MERGE INTO con schema evolution habilitado.
- Función `reate_table_uc_if_notExist_from_df(spark: SparkSession,catalog: str,schema: str, table_name: str, df: DataFrame)` Crea una tabla Delta en Unity Catalog si no existe, utilizando el esquema de un DataFrame.  
---

## [0.0.1] - 2025-04-30
### Añadido
- Módulo `logs.py` con funciones reutilizables de validación de esquemas.
- Función `Log()` para escribir logs estandarizados.

---

## [0.0.0] - 2025-04-15
### Inicial
- Estructura básica del proyecto.
- Funciones iniciales de ingestión y utilidades comunes.
- Configuración estándar.
