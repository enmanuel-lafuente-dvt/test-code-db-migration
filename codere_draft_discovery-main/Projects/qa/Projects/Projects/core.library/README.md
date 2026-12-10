
# 🧱 Proyecto Core Library CODERE

## 📚 Índice

- [📌Descripción General](#descripcion-general)
- [🧠 Filosofía de diseño](#filosofia-de-diseño)
    - [✅ Permitido](#permitido)
    - [❌ Prohibido](#prohibido)
- [🛠 Buenas prácticas para modificar la core library](#buenas-practicas-lib)
- [🔄 Versionado y despliegue](#versionado-despliegue)
    - [🙌 Despliegue manual](#despliegue-manual)
    - [⚡Despliegue automático](#despliegue-automatico)
- [🚀 Uso](#uso)
- [🎯 Organización de código en módulos Python](#organizacion)
- [🌿 Uso de Git y ramas](#uso-de-git-y-ramas)
- [✅ Buenas prácticas adicionales](#buenas-practicas-adicionales)

<a id="descripcion-general"></a>
## 📌 Descripción General
📝 Este proyecto tiene como objetivo **centralizar la lógica común y reutilizable** utilizada en los distintos proyectos de datos dentro de Codere. 

❗La core library permite consolidar funcionalidades clave como:

- Funciones auxiliares (helpers, UDFs)
- Validaciones estándar
- Lógica de ingestión y estandarización
- Logging y gestión de errores 

✅ Con esta centralización se busca reducir duplicidad de código, mejorar la mantenibilidad y garantizar coherencia en la implementación entre diferentes workspaces y sistemas.

---
<a id="filosofia-de-diseño"></a>
## 🧠 Filosofía de diseño

La core library está pensada para ser:

- **Estable**: no deben introducirse cambios que rompan proyectos dependientes.
- **Segura**: cada modificación debe ser revisada y probada.
- **Evolutiva**: se puede extender sin afectar la compatibilidad hacia atrás.  

<a id="permitido"></a>
### ✅ Permitido

- Añadir nuevas funciones o módulos.
- Extender funciones con **parámetros opcionales** con valores por defecto, sin modificar la lógica actual.
- Documentar adecuadamente cada función nueva o modificada.

<a id="prohibido"></a>
### ❌ Prohibido

- Eliminar o renombrar funciones sin una migración controlada.
- Cambiar el comportamiento por defecto de funciones existentes.
- Añadir o eliminar **parámetros obligatorios** de funciones ya en uso.

---
<a id="buenas-practicas-lib"></a>
## 🛠 Buenas prácticas para modificar la core library
❗ Antes de realizar cambios en una función existente:


1. **Analiza el impacto**: verifica qué proyectos están utilizando la función.
2. **Evalúa si crear una nueva función**: si la lógica cambia significativamente, crea una variante (`func_v2`, `func_strict`, etc.).
3. **Usa parámetros opcionales**:
    ```python
    def parse_dates(df, column, convert_to_utc=True):
        if convert_to_utc:
            # lógica para convertir a UTC
    ```
4. **Mantén compatibilidad retroactiva**: todos los proyectos deben seguir funcionando sin necesidad de cambios.
5. **Documenta los cambios**: en el `CHANGELOG.md` y en los docstrings.
---
<a id="versionado-despliegue"></a>
## 🔄 Versionado y despliegue

Esta librería se versiona de forma semántica (MAJOR.MINOR.PATCH) y se distribuye mediante:

- Repositorio Git (para `Repos` en Databricks)
- Paquete `.whl` generado y publicado para entornos productivos 
- Se publica en el Volumen `{dv_}resources.default.lib`, donde tambien se encuentra el script de la instalacion de la ultima version en el cluster  

#### 📌 Flujo de despliegues

<a id="despliegue-manual"></a>
# 🙌 Despliegue manual (durante el desarrollo)
Para probar una nueva función en desarrollo:

1. Edita el notebook install_lib.
2. Cambia la versión que deseas instalar, por ejemplo: 
`env["PACKAGE_VERSION"] = "1.3.0" `  
3. Ejecuta el notebook. Esto:
    - Empaqueta la core library con la nueva versión.
    - Publica el archivo .whl en el volumen interno:  
    `/Volumes/{dv_}resources.default.lib/ `  
4. Documenta los cambios: en el CHANGELOG.md y en los docstrings.
5. Reinicia el cluster. Esto: Esto va a ejecutar el script `install_core_library.sh`  
    Este script:  
       - Busca automáticamente la última versión publicada en el volumen. 
       - Instala dicho artefacto en el entorno del clúster.
       - Limpia el directorio de logs de instalación. 
       - Carga nuevos logs de instalación en:  
       `LOGFILE="${LOG_DIR}/init_${CLUSTER_ID}_$(date +%Y%m%d_%H%M%S).log"` 

 Así podemos inspeccionar en cualquier momento qué versión se instaló en cada clúster.
Este script incluye además un mecanismo de limpieza que elimina automáticamente los logs más antiguos de 5 días. La limpieza se configura a partir de: `TTL_MINUTES=7200  # 5 días = 7200 minutos`
Este procedimiento se encarga de que el tamaño del histórico de logs se mantenga bajo control, eliminando los más obsoletos.

📝 Este procedimiento se encarga de que el tamaño del histórico de logs se mantenga bajo control, eliminando los más obsoletos.

<a id="despliegue-automatico"></a>
#⚡Despliegue automático (vía pipeline) 
El despliegue de la librería se lleva a cabo automáticamente cuando se hace un **Pull Request hacia la rama development**.  
Este procedimiento tiene en cuenta que:    
✅ La versión ha sido actualizada en el CHANGELOG.md.  
✅ La versión aparece bajo un encabezado del estilo:
`## [x.x.x] - yyyy-MM-dd`  
Este cambio activa automáticamente un pipeline en DevOps (core/core.library) que:  
- Construye el nuevo artefacto.  
- Publica el .whl en el volumen.
- Una vez finalizado el deploy automáticamente, si así se requiere, reiniciar los clusters para que instalen la última versión en el inicio.
En cada clúster el script install_core_library.sh se encarga de: 
 - Instalar automáticamente la última versión publicada.  
 - Limpiar el directorio de logs de instalación.  
 - Aplicar el mecanismo de limpieza de logs más antiguos de 5 días.  
 - Crear nuevos logs de instalación en el fichero: 
 `LOGFILE="${LOG_DIR}/init_${CLUSTER_ID}_$(date +%Y%m%d_%H%M%S).log"`

        ❗📁 Los logs de instalación están ubicados en: 
        `/Volumes/{dv_}resources/default/logs/init_cluster/`

🔁 **Esquema de distribución**  

            +--------------------+
            |   Core Library     |
            |     (v1.2.0)       |
            +--------------------+
                     |
    +-----------+ +------------+ +-------------+  
    | Proyecto A | | Proyecto B | | Proyecto C |  
    +-----------+ +------------+ +-------------+  
      (v1.2.0)        (v1.2.0)      (v1.1.0)  

    📝 Cada proyecto puede fijar una versión específica de la core library, lo que permite evolucionar sin afectar versiones anteriores en producción.
---
<a id="uso"></a>
## 🚀 Uso
Instalada como paquete Python en Databricks:  
**Ejemplo en notebook Proyecto X:**

```python
from from utils import functions_util, functions_delta

 functions_delta.create_table_uc_if_notExist_from_df(spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source) 
```
---
<a id="organizacion"></a>
## 🎯 Organización de código en módulos Python
 📝 Esta librería está diseñada para ser usada como un paquete Python real, no como un conjunto de notebooks. A continuación se explican las razones clave de diseño y algunos patrones que se usan en el código:

    ❓ ¿Por qué usar .py en vez de notebooks .ipynb o .dbc?  
    ✅ Modularidad real: Los archivos .py permiten definir módulos que se pueden importar desde cualquier proyecto o notebook.  
    ✅ Control de versiones: Son más fáciles de manejar en Git, con menos conflictos y mejor legibilidad.  
    ✅ Reutilización: Se empaquetan y distribuyen como una librería (por ejemplo, en un .whl).  
    ✅ Automatización: Permiten testing, linting y CI/CD con herramientas estándar como pytest, flake8, etc.  

📦 ¿Qué significa `__all__` = [...]?

``` 
__all__ = [
    "create_checkpoint_table_if_not_exists",
    "register_checkpoint",
    "insert_data_uc_schema_evolution_by_key",
    "create_table_uc_if_notExist_from_df"
]
```
✅ Estamos declarando explícitamente qué funciones queremos exponer cuando se hace:  
` from core.checkpoint import * `

#### 🗒️ ¿Por qué documentar y comentar?
💡 Facilita el mantenimiento por parte de otros desarrolladores.   
📚 Mejora la comprensión de la lógica sin necesidad de leer todo el código.  
🔧 Permite generar documentación automática si se usan herramientas como Sphinx o pdoc.  
Ejemplo recomendado de docstring:
```
def create_ejemplo(spark: SparkSession, catalog: str, schema: str, table_name: str = "load_checkpoint"):
    """
    Crea una tabla de checkpoint en Unity Catalog si no existe.

    Args:
        spark (SparkSession): Sesión activa de Spark.
        catalog (str): Catálogo UC donde se creará la tabla.
        schema (str): Esquema UC donde se creará la tabla.
        table_name (str): Nombre de la tabla de checkpoint. Por defecto 'load_checkpoint'.
    """
```
---
<a id="uso-de-git-y-ramas"></a>
## 🌿 Uso de Git y ramas:  
Se deben seguir las buenas prácticas de Git:  
Ramas:
- deployment  *Rama del **desarrollo estable**
- staging *Rama **QA**
- production *rama de **PRODUCCION**
- feature/<ejemplo_BettingService> *para nuevas funcionalidades.
- fix/<ejemplo_PaymentService> *para correcciones describe si es una solución de un bug.
- refactor/<ejemplo_PaymentService> *Describe si se ha añadido un refactor del código
- test/<ejemplo_ejemplo> *para pruebas.

❗ Todo cambio debe pasar por revisión vía Pull Request. 

❗ Commits claros y descriptivos.  

### Recomendaciones
✅ Trabajar con **Git** de manera efectiva implica seguir buenas prácticas
que faciliten la colaboración y la gestión del código. Una de las prácticas esenciales es realizar "pull requests" (PR) de manera regular.
Aquí hay algunas recomendaciones:  
**Frecuencia de Pull Requests:**  
- Completar Pull request Squash commit, cuando se fusiona Squash, es una buena práctica **eliminar la rama de origen**.
- La eliminación de la rama de origen **evita la confusión**, ya que la rama del tema en sí no tiene una confirmación que la fusione con la rama predeterminada.  

**Pequeños y Frecuentes:**
- Realiza pull requests pequeños y frecuentes en lugar de grandes cambios masivos. Esto facilita la revisión y la integración continua.  

**Al Finalizar Funcionalidades o Tareas:**
- Haz pull requests al completar **una tarea o una funcionalidad**. Esto permite una revisión más enfocada y ayuda a mantener un historial claro de los cambios.  

**Preferiblemente Diarios o Semanales:**
- Dependiendo del ritmo de desarrollo de tu equipo, considera hacer pull requests diarios o al menos semanalmente. Esto ayuda a evitar conflictos importantes y a mantener una integración continua.  

**Ramas de Funcionalidad:**
**Crea Ramas Separadas:**
- Trabaja en ramas específicas para **cada funcionalidad o tarea**. Esto facilita la revisión y la integración, además de minimizar conflictos  

 **Nombre Descriptivo:**
- Dale nombres descriptivos a tus ramas para que otros desarrolladores puedan entender fácilmente el propósito de cada una.  

**Comentarios y Descripciones Claras:**  
**Explica Cambios Relevantes:**   
- Añade descripciones claras a tus pull requests explicando qué cambios realizaste y por qué. Esto ayuda a los revisores a entender y validar tus modificaciones.  

**Incluye Contexto:** 

- Proporciona contexto sobre el problema que estás abordando o la función que estás implementando. Esto facilita la revisión y la toma de decisiones.

<a id="buenas-practicas-adicionales"></a>
## ✅ Buenas prácticas adicionales
 
- Revisar dependencias y versiones antes de publicar nuevas librerías.
- Mantener el README.md actualizado con cualquier cambio estructural relevante.
- Incluir tests mínimos cuando se modifiquen funciones críticas.
- Documentar cualquier decisión técnica significativa.
- ⚠️ Incluir gráficos, esquemas o cualquier información visual/técnica útil que facilite la comprensión del proyecto y sus componentes.
