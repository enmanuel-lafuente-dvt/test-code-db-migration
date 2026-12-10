from pyspark.sql import SparkSession
import time

# --- Exported functions (para usar con import *) ---
__all__ = ["readSQLQuery", "readSQLTable"]

#############################################
# READ SQL TABLE USING A QUERY
#############################################

def readSQLQuery(spark: SparkSession, url: str, query: str, prepare_query: str = "" ): 
  """
      Ejecuta una consulta SQL a una base de datos JDBC y devuelve el resultado como un DataFrame de Spark.
      
      Parámetros:
      - spark (SparkSession): Sesión activa de Spark.
      - url (str): URL de conexión JDBC a la base de datos.
      - query (str): Consulta SQL a ejecutar.
      - prepare_query (str): SQL complejas que contienen cláusulas WITH (CTEs), Default value ""
      
      Retorna:
      - DataFrame: Resultado de la consulta en un DataFrame de Spark.
      
      Lanza:
      - ValueError: Si no se puede conectar después de 3 intentos.
  """
  retries = 0
  while retries < 3:
    try:
      dataframe = spark.read \
        .format("jdbc") \
        .option("url", url) \
        .option("prepareQuery", prepare_query) \
        .option("query", query) \
        .option("numPartitions", 100)\
        .load()  
      return dataframe
    except Exception as e:
      print("Error connecting to Database: Retry {}".format(retries + 1))
      print(e)
      retries += 1
      time.sleep(10)
    raise ValueError("Could not connect to Database")

#############################################
# READ SQL TABLE 
#############################################
def readSQLTable(spark: SparkSession, url: str, table: str):
  """
    Lee una tabla completa desde una base de datos JDBC y devuelve el resultado como un DataFrame de Spark.
    
    Parámetros:
    - spark (SparkSession): Sesión activa de Spark.
    - url (str): URL de conexión JDBC a la base de datos.
    - table (str): Nombre de la tabla a leer.
    
    Retorna:
    - DataFrame: Contenido completo de la tabla en un DataFrame de Spark.
    
    Lanza:
    - ValueError: Si no se puede conectar después de 3 intentos.
  """
  retries = 0
  while retries < 3:
    try:
      df = spark.read \
        .format("jdbc") \
        .option("url", url) \
        .option("dbtable", table)\
        .load()
      return df
    except Exception as e:
      print("Error connecting to Database: Retry {}".format(retries + 1))
      print(e)
      retries += 1
      time.sleep(10)
  raise ValueError("Could not connect to Database")