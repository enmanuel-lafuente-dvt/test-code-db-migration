from pyspark.sql import Row, SparkSession, DataFrame
from datetime import datetime
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import os
from pyspark.storagelevel import StorageLevel
import re

# --- Exported functions (para usar con import *) ---
__all__ = ["api_csv_to_df"]


# --- Constantes de red ---
# connect: tiempo máximo para abrir socket TCP + TLS handshake
# read: tiempo máximo entre dos paquetes recibidos (no es tiempo total)
_CONNECT_TIMEOUT = 45
_READ_TIMEOUT = 300


#############################################################################################################
def _build_session():
    """
    Crea una sesión de requests con reintentos automáticos para códigos transitorios
    (429, 5xx) con backoff exponencial: 2s, 4s, 8s.
    """
    retry = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    s = requests.Session()
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    return s


#############################################################################################################
def clean_column_name(col):
    """
    Limpia el nombre de una columna.
    
    :param col: Nombre original de la columna
    :return: Nombre limpio de la columna
    """
    # Convertir a minúsculas
    col = col.lower()
    
    # Reemplazos específicos
    replacements = {
        '%': '_pct',
        '&': '_and_',
        '+': '_plus_',
        '=': '_eq_',
        '*': '_star_',
        '#': '_num_',
        '@': '_at_'
    }
    
    for old, new in replacements.items():
        col = col.replace(old, new)
    
    # Reemplazar cualquier carácter no alfanumérico por guión bajo
    col = re.sub(r'[^a-z0-9_]', '_', col)
    
    # Eliminar guiones bajos múltiples consecutivos
    col = re.sub(r'_+', '_', col)
    
    # Eliminar guiones bajos al inicio y final
    col = col.strip('_')
    
    # Si queda vacío o es solo números, agregar prefijo
    if not col or col.isdigit():
        col = f"col_{col if col else 'empty'}"
    
    return col

#############################################################################################################
def api_csv_to_df(spark: SparkSession, api_url: str, volume_path: str, filename: str = None, headers: dict = None, has_header: bool = True, delimiter: str = ",", encoding: str = "utf-8", method: str = "GET", params: dict = None):
    """
        Descarga un CSV desde una API y lo guarda temporalmente en un volumen UC, lo lee como DataFrame Spark, y elimina el archivo si la lectura es exitosa.
        :param spark: Sesión activa de Spark.
        :param api_url: URL de la API que devuelve un CSV.
        :param volume_path: Ruta  del Volumen de UC donde guardar el archivo temp.
        :param filename: Nombre del archivo CSV (opcional).
        :param headers: Cabeceras HTTP opcionales.
        :param has_header: Indica si el CSV tiene cabecera.
        :param delimiter: Delimitador de columnas.
        :param encoding: Encoding del archivo.
        :param method: Método HTTP ('GET' o 'POST').
        :param params: Parámetros de consulta o cuerpo.             
        :return: Spark DataFrame.
        """
    temp_file_path = None
    full_volume_path = None
    try:
        session = _build_session()
        timeout = (_CONNECT_TIMEOUT, _READ_TIMEOUT)

        if method.upper() == "GET":
            response = session.get(api_url, headers=headers, params=params, timeout=timeout)
        elif method.upper() == "POST":
            response = session.post(api_url, headers=headers, data=params, timeout=timeout)
        else:
            raise ValueError("Método HTTP no soportado: solo 'GET' o 'POST'")
        if response.status_code != 200:
            raise Exception(f"Error {response.status_code} al acceder a {api_url}: {response.text}")
        # Generar nombre del archivo si no se pasa
        if not filename:
            filename = "tmp"
        full_volume_path = f"{volume_path.rstrip('/')}/{filename}_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.csv"            
        # Escribir CSV a Volume
        with open(full_volume_path, 'w') as f:
            f.write(response.text)
        print(f"Archivo temporal creado: {full_volume_path}")
        # Leer con Spark
        df = (
            spark.read
            .option("header", str(has_header).lower())
            .option("delimiter", delimiter)
            .option("encoding", encoding)
            .option("multiline", "true")       
            .option("escape", '"')                  
            .option("quote", '"')    
            .csv(full_volume_path)
        )   
        # Persistir en disco (no en memoria)
        df = df.persist(StorageLevel.DISK_ONLY)     
        if df.count() == 0:
            raise ValueError("El CSV descargado no contiene datos.")

        # Limpiar nombres de columnas
        new_columns = [clean_column_name(col) for col in df.columns]
        df = df.toDF(*new_columns)

        # Eliminar archivo temporal
        os.remove(full_volume_path)
        print(f"Archivo temporal eliminado: {full_volume_path}")
        return df
    except Exception as ex:
        raise ValueError(f"Error Custom func api_csv_to_df al descargar {api_url} : {str(ex)}")
##############################################################################################################