# Informe Técnico Consolidado: Levantamiento de Arquitectura y Procesos en Azure Databricks (AADD)

Este informe recopila, de manera exhaustiva y 100% fiel a las transcripciones de las tres sesiones de trabajo, toda la información técnica, decisiones de arquitectura, reglas de negocio y consideraciones operativas compartidas por los equipos de **Codere**, **Devoteam** y el equipo de ingeniería de datos responsable de la plataforma actual en **Azure Databricks**.

---

## 1. Participantes y Roles en las Sesiones

* **Gonzalo Perales**: Ingeniero de datos responsable del desarrollo e implantación de los pipelines y workflows en Azure Databricks (presentador principal).
* **Juan Carlos Basurto Dávila**: Responsable de la plataforma de datos / Data Management en Codere (gestión operativa, SLAs de negocio, servicio de guardias y validación funcional).
* **Pablo Martínez Aragón**: Lead Data Architect / Data Lead en Codere (arquitectura técnica, infraestructura de cómputo, seguridad/tokens, capas analíticas y modelos tabulares).
* **José Antonio Pilartes**: Ingeniero de datos de Devoteam (equipo de Discovery / migración a Google Cloud).
* **Alejandro (Alex) / Vicente (Vicent)**: Equipo técnico de ingeniería de datos de Codere involucrado en el desarrollo y validación de tablas y hechos.

---

## 2. Estructura de Repositorios y Framework de Desarrollo

### 2.1. Documentación Técnica de Referencia
* Existe un **documento técnico general** alojado en SharePoint elaborado por la primera arquitecta del proyecto (**Paloma**) en enero del año anterior.
* Aunque contiene nomenclaturas antiguas, la descripción de la arquitectura de fuentes de origen y flujos generales sigue siendo válida.

### 2.2. Mapa de Repositorios en Azure DevOps
Todo el código perteneciente al ámbito de **Apuestas Deportivas** se agrupa bajo la nomenclatura de repositorios con el prefijo **`CORE`**:
1. **`core.rep_bgt`**: Procesos de ingesta y replicación de las fuentes del sistema BGT (SQL Server).
2. **`core.rep_doing_online` / `core.rep_dynamics`**: Ingesta de sistemas CRM y retail/online (Codere ID, Cava, Casino, ficheros de Traders, Cosmos).
3. **`core.rep_playtech_online`**: Ingesta del sistema Playtech (orígenes MySQL y API de GemBet).
4. **`core.library`**: Librería compartida de funciones reutilizables (`util.log`, `util.delta_sql`, gestión de checkpoints, merges, auditoría y clustering).
5. **`core.master_data_rep`**: Contiene la capa de transformación intermedia (**Silver Staging**) y la capa analítica final (**Gold**).
6. **`core.workflows`**: Repositorio donde residen las definiciones de Databricks Asset Bundles (DABs), configuración de entornos y definición de Jobs (actualmente compartido con otros proyectos).

* *Nota sobre otros repositorios*:
  * **`core.data_quality`**: Es un repositorio nuevo creado en septiembre, ajeno al desarrollo original de apuestas deportivas.
  * Los repositorios con prefijo `DBX_` corresponden a proyectos y nomenclaturas posteriores de otros equipos y no contienen lógica de apuestas deportivas.

### 2.3. Framework Viejo vs. Nuevo Framework
* En los repositorios de ingesta (especialmente en BGT) conviven dos implementaciones:
  * **Nuevo Framework**: Reconocible por el prefijo `ETL_` o autoría de Guillermo. Actualmente se encuentra **pausado**.
  * **Viejo Framework**: Es el framework que **corre activamente en producción**, basado en *wrappers* de parámetros y notebooks *main*.

### 2.4. Patrón de Notebooks: Wrappers y Mains
* La arquitectura de código no duplica lógica por tabla, sino que estandariza dos tipos de notebooks:
  1. **Wrappers de Parámetros**: Notebooks ligeros por tabla que definen conexiones, catálogos/esquemas origen y destino, claves primarias (`primary_keys`), campos incrementales y transformaciones específicas.
  2. **Notebooks Main**: Lógica de ejecución centralizada invocada por los wrappers:
     * `main_standard_process`: Utilizado para ejecuciones **incrementales**.
     * `main_by_block_process`: Utilizado para ejecuciones **full / por bloques de IDs** (migración histórica).
     * `main_api_ingesting`: Utilizado específicamente para la ingesta de la API de Playtech/GemBet.
* En el entorno de desarrollo (Azure DevOps), los archivos no son notebooks `.ipynb`, sino scripts de Python puros (`.py`) formateados con comentarios directiva de Databricks (`# COMMAND ----------`, `# MAGIC %...`).

---

## 3. Fuentes de Origen y Estrategia de Ingesta (Bronze y Silver)

```
[Fuentes Origen]
  ├── BGT (SQL Server: 4 licencias) ----> [Bronze] ────────┐
  │                                                        ├─> [Silver] ─> [Silver Staging] ─> [Gold]
  ├── Playtech (MySQL 3 días + API) ----> [Bronze (sep.)] ─┘
  └── Dynamics / CRMs / Traders ───────────────────────────┘ (Carga directa a Silver)
```

### 3.1. BGT (Best Gaming Technology / Betting System)
* **Origen**: Instancias de Microsoft SQL Server atacadas directamente mediante conexión JDBC / SQL connection.
* **Licencias geográficas (4)**: Madrid, Valencia, Vitoria y Viena.
* **Subdominios (Betting Services)**: `Bonus`, `General`, `Payment`, `User Services`.
* **Capas Bronze y Silver**:
  * **Bronze**: Replicación directa 1 a 1 de las tablas de SQL Server (ej. `bet_definitions`, `bet_result_properties`, `bet_ticket_lines`, etc.).
  * **Silver**: Limpieza de duplicados, aplicando la regla de conservar siempre el registro más reciente.
* **Particularidad de diseño**: En el origen de BGT no existían campos de fecha fiables para controlar deltas en tablas históricas gigantes. Se implementó un generador de rangos por ID (`generate_id_range`) que calculaba `MIN(id)` y `MAX(id)` para extraer datos en bloques/lotes concurrentes.
* **Saturación en origen**: Se intentó migrar con 8 procesos concurrentes en paralelo, pero la base de datos origen se colapsaba. Se tuvo que reducir a 3 o 4 hilos, e incluso a concurrencia 1 en tablas pesadas como `bet_result_properties`.

### 3.2. Playtech Online
* Fue la última fuente en integrarse; se adaptó al patrón de BGT y Dynamics.
* **Fuentes híbridas**:
  1. **Datos Históricos**: Extraídos de un *Lego Federation* (sistema legado que se apagará en el futuro).
  2. **Datos Incrementales**:
     * **MySQL / MariaDB**: Almacena únicamente una **ventana deslizante de 3 días** (el origen borra los datos más antiguos).
     * **API de GemBet**: Funciona en la práctica como un *scraper* HTTP GET (se envía usuario y filtros en la URL; la API devuelve archivos CSV que se descargan al vuelo en un volumen de Databricks y se persisten en tablas Delta).
* **Gestión de Secretos/Tokens**:
  * Usuario y contraseña administrados en **Azure Key Vault**.
  * Tienen **caducidad forzosa cada 90 días**. Recientemente hubo una caída en producción por expiración de la contraseña; se debe actualizar en el portal de Gent o mediante ticket de soporte.
* **Unificación en Silver**:
  * En Bronze, la migración histórica y el incremental residen en directorios/esquemas separados.
  * En Silver se unifican mediante un diccionario de tipado y mapeo (`constant_map_gembet`), ya que los nombres de columnas de la API diferían de los del histórico, evitando errores silenciosos de Spark por incompatibilidad de tipos o pérdida de campos.

### 3.3. Dynamics y Fuentes Auxiliares
* **Carga Directa a Silver**: A diferencia de BGT y Playtech, Dynamics **no tiene capa Bronze**. Ataca al origen y escribe directamente en Silver (sin etapa intermedia ni deduplicación posterior).
* **Orígenes englobados**:
  * CRMs de Codere: **Codere ID**, **Cava**, **Casino**.
  * **Ficheros de Traders**: Cargas manuales/semimanuales generadas por el equipo de Trading.
  * **Cosmos**.
* **Validación de conexión en Cava**: Antes de iniciar la carga, un paso inicial valida si la base de datos de Cava está activa. Si responde `OK`, continúa el pipeline; si no, aborta y envía una alerta por correo electrónico.

---

## 4. Transformaciones Intermedias y Capas Analíticas (Silver Staging y Gold)

### 4.1. Decisión de Arquitectura: Tablas Delta Físicas en Esquema `ETL` vs. Vistas Temporales
Durante la sesión técnica, se debatió en profundidad por qué no se emplearon vistas temporales de Spark (`createOrReplaceTempView`):
1. **Saturación de Memoria y Spill a Disco**:
   * Inicialmente se implementó con vistas temporales. Sin embargo, al encadenar transformaciones de alta volumetría con agregaciones complejas, la memoria RAM de los nodos del clúster se desbordaba.
   * Esto provocaba que Spark realizara *disk spill* (volcado de memoria a disco local), disparando el tiempo de procesamiento y el coste de computación en Azure.
2. **Imposibilidad de Debugging Operativo**:
   * Las vistas temporales residen únicamente en la memoria de la sesión del clúster. Si una tarea fallaba y el clúster job se apagaba, los datos intermedios desaparecían por completo, impidiendo diagnosticar en qué paso de la ETL se produjo el fallo.
3. **Solución Implementada**:
   * Siguiendo la recomendación de los arquitectos de Databricks, se creó un **esquema físico en Staging llamado `ETL`** (equivalente a las tablas intermedias de staging `$$` de SSIS).
   * Cada etapa de transformación pesada persiste su resultado en una tabla Delta intermedia en dicho esquema, liberando la memoria RAM antes de que el siguiente paso lea de ella.
   * *Excepción*: Las vistas temporales solo se conservan para dimensiones de baja volumetría que no comprometen la memoria del clúster.

### 4.2. Emulación de Lookups de SSIS en Spark
Uno de los mayores desafíos de la migración fue reproducir el comportamiento de los componentes **Lookup** de SQL Server Integration Services (SSIS):
* **Comportamiento en SSIS**: Cuando una tabla de caché contiene registros duplicados para una misma clave, el componente Lookup devuelve de forma arbitraria/no determinista el **primer registro que encuentra**, sin duplicar la fila principal.
* **Problema en Spark**: Al traducir los Lookups a `LEFT JOIN` estándar, la presencia de duplicados en las tablas dimensionales generaba una explosión cartesiana de filas y millones de duplicados en Databricks.
* **Solución aplicada**:
  * Emulación determinista mediante funciones de ventana:
    ```sql
    ROW_NUMBER() OVER (PARTITION BY [clave] ORDER BY [fecha_proceso/actualizacion] DESC) = 1
    ```
  * O bien, ejecución de deduplicaciones posteriores (`dropDuplicates([clave])`) al finalizar los cruces.
  * Manejo estandarizado del registro con clave `-1` / "Desconocido" en todas las tablas dimensionales.

### 4.3. Casos de Estudio Analizados
* **`BGT Sport Bet Ticket` (Ticket Cabecera)**:
  * Homólogo en Databricks del proceso SSIS de cabeceras de apuestas.
  * Consolidó tres procesos SSIS que antes corrían por separado (Ticket Madrid, Ticket Valencia, Ticket Vitoria) en un único código Python parametrizado por licencia.
  * Añade columnas de auditoría estándar generadas por `core.library`: `insert_date`, `update_date` y un `hashcode` (para control de cambios incrementales y detección de modificaciones).
* **`Dim Customer Card`**:
  * Emulación de lookups complejos mediante `LEFT JOIN` sucesivos contra licencias y partners, rematando con una deduplicación determinista por clave de negocio (`alis_key`).
* **`Dim Contactos / Dim Customer` (Desacoplamiento Staging y Gold)**:
  * **En Staging**: Existen notebooks desacoplados por fuente de origen (`customer_codere_id`, `customer_cava`, `customer_playtech`). Cada uno ejecuta las transformaciones duras y reglas específicas de su aplicativo.
  * **En Gold**: Un notebook unificado lee las tablas de staging de cada origen, valida conteos de integridad, realiza un `UNION`, enriquece los clientes con atributos comunes de negocio (manager, gestor, holding, licencia) y persiste la dimensión final unificada.
  * **Extensibilidad**: Si entra una fuente nueva (ej. `customer_greenplay`), solo se programa su notebook en staging y en Gold se añade una línea adicional al `UNION`.
  * **Borrado Lógico vs. Físico**: **No se eliminan registros físicamente**. Se aplica un borrado lógico actualizando el estado (`client_status = 'eliminado'`) y registrando la fecha del evento (`elimination_date`).

---

## 5. Orquestación, Infraestructura y Operación de Workflows

### 5.1. Databricks Asset Bundles (DABs) y Clústeres
* Los workflows se gestionan como infraestructura como código mediante archivos YAML (`databricks.yml`).
* Se definen tipologías de clústeres reutilizables:
  * `Small Cluster Job`
  * `Medium Cluster Job`
  * `Large Cluster Job`
* Los clústeres atacan a instancias con un identificador de grupo predefinido (`pool_id`).
* **Regla crítica de Databricks**: **No se puede compartir un cluster job entre diferentes workflows**. Cada workflow instancia su propio clúster de ejecución.
* **Gobernanza de Entornos**: Toda variable o secreto nuevo definido en desarrollo (`Dev`) debe replicarse obligatoriamente en `QA` y `Producción`. Si un workflow se despliega en producción sin su variable correspondiente en el YAML de entorno, la ejecución falla de inmediato.

### 5.2. Modos de Ejecución y Alerta sobre Cargas Full en Producción
Los workflows admiten tres modos de parámetro:
1. `incremental`: Ejecución regular orientada a deltas basada en checkpoints de control.
2. `by_date`: Reprocesamiento histórico acotado mediante parámetros `date_ini` y `date_fin`.
3. `full`: Truncado completo de tablas y reprocesamiento integral desde el origen.

* **Alerta Operativa planteada por Juan Carlos Basurto**:
  * El modo `full` ejecuta una sentencia `TRUNCATE TABLE`, eliminando todo el histórico de la tabla Delta.
  * **Requerimiento**: Deshabilitar el modo `full` en producción o restringir estrictamente sus permisos. El servicio de **Guardias** (que atiende incidencias en fines de semana) necesita permisos para recargar datos de BGT, pero bajo ningún concepto debe poder ejecutar un `full` accidental que destruya los datos productivos.
  * Gonzalo aclaró que los workflows incrementales productivos actuales (`workflow_orquestacion_incremental_*`) no contienen la tarea de `TRUNCATE TABLE` habilitada; solo admiten `incremental` y `by_date`.

### 5.3. Recuperación de Tablas en Delta Lake (`UNDROP`)
* Ante el riesgo de un borrado accidental de tablas completas, Gonzalo explicó que Delta Lake permite recuperar tablas eliminadas mediante la instrucción **`UNDROP TABLE`**, aprovechando los metadatos y el historial de transacciones.
* A la consulta de Juan Carlos sobre el impacto de recuperar tablas de **9.000 millones de registros**, Gonzalo confirmó que el `UNDROP` es casi instantáneo a nivel de metadatos en Delta Lake. El verdadero cuello de botella del sistema es la reingesta desde los servidores SQL Server a través del firewall corporativo.

---

## 6. Frecuencias de Ejecución y Conflicto de SLAs con el Negocio

Durante la Sesión 2 se identificó un desfase crítico entre la configuración actual de Databricks y los requisitos obligatorios de negocio:

| Proceso | Configuración Actual en Databricks | Requisito Real de Negocio (SQL Server / Trading) |
| :--- | :--- | :--- |
| **Ingesta BGT (Bronze + Silver)** | Cada **6 horas** | Cada **5 minutos** (ejecución continua) |
| **Transformaciones Staging** | Cada **24 horas** | En sincronía con las cargas del Data Warehouse |
| **Capa Gold / Data Warehouse** | Cada **24 horas** (en validación) | **3 cargas diarias obligatorias** para Trading |
| **Procesamiento de Cubo** | Desacoplado | 3 veces al día tras el cierre de cada carga de DWH |

* **Motivo del desfase actual**: La configuración de 6 horas para Bronze/Silver y 24 horas para Staging fue una directriz técnica temporal para **reducir costes de computación** en Azure Databricks mientras el sistema estaba en pruebas.
* **Postura de Negocio (Juan Carlos Basurto)**:
  * **Inviabilidad en Producción**: Con un retraso de 24 horas en Staging/DWH no se puede salir a producción bajo ninguna circunstancia.
  * Mientras que otras áreas de Codere admiten cierres a 24 horas, el equipo de **Trading requiere obligatoriamente 3 cargas al día del Data Warehouse y del cubo procesado** para gestionar el riesgo, las cuotas en vivo y la liquidación con proveedores de juego.
  * Se acordó que para la arquitectura objetivo en **Google Cloud (BigQuery/GCP)** se deberán diseñar pipelines que garanticen los SLAs necesarios para las 3 cargas diarias de Trading sin incurrir en costes desmedidos.

---

## 7. Retos Técnicos Pendientes y Estado de Validación

1. **Incompatibilidad de Hashing de SSIS (Microsoft Binaries)**:
   * En los procesos legados de SSIS existe una librería específica para generar claves *hash* binarias.
   * Al intentar reproducir dicho hash en Databricks sobre los campos de tipo binario/byte, el algoritmo arrojó diferencias en los valores generados debido a cómo Spark y Python leen y almacenan los bytes frente al motor de Microsoft.
   * La consulta se elevó al soporte técnico de Databricks pero quedó estancada sin solución técnica nativa. Se maneja como alternativa transitoria mantener la generación previa o evaluar herramientas en la fase de migración a Google.
2. **Estado Actual de la Migración**:
   * **Capa Bronze y Silver**: Totalmente implementadas y ejecutándose en modo incremental.
   * **Capa Dimensiones**: Migrada al 100% y validada frente a los resultados de SSIS.
   * **Capa de Hechos (Facts)**: En fase final de validación funcional en el entorno de QA (comparando resultados tabla a tabla entre SSIS y Databricks para cerrar discrepancias de lógica antes del traspaso definitivo).
