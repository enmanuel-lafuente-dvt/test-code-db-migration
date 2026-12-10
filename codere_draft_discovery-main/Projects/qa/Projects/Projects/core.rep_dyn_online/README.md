# 🧱 Proyecto Core CODEREID 
## 📚 Índice

- [📌Descripción General](#descripcion-general)
- [🧭Contexto del Proyecto](#contexto-del-proyecto)
- [🔄 Estrategia de Carga](#estrategia-de-carga)
- [🔌 Acceso a orígenes de datos](#acceso-a-origenes-de-datos)
- [🧱 Estructura del Proyecto](#estructura-del-proyecto)
  - [📥 Bronze - Landing Data Layer (Raw)](#bronze)
  - [🔄 Silver - Standardized Data Layer (Curated)](#silver)
- [🗂️ Orígenes de datos](#origenes-de-datos)
- [🧪 Uso de notebooks y plantilla base](#uso-de-notebooks-y-plantilla-base)
- [🧠 Valoración actual: Notebooks](#valoración-actual-notebooks)
- [🎯 Objetivo técnico](#objetivo-tecnico)
- [🔧 Buenas prácticas en desarrollo](#buenas-practicas-en-desarrollo)
- [🌿 Uso de Git y ramas](#uso-de-git-y-ramas)
- [✅ Buenas prácticas adicionales](#buenas-practicas-adicionales)
- [⚙️ Workflows de carga](#workflow-de-carga)
- [📦 Pipeline de Carga por Bloques](#carga-por-bloques)

<a id="descripcion-general"></a>
## 📌 Descripción General

Este proyecto centraliza la lógica de ingesta y control de calidad de datos provenientes del sistema **Dynamics CRM para los entornos CodereID**.

El proyecto se implementa sobre la arquitectura Delta Lakehouse de Databricks y sigue una estrategia de diseño modular, reutilizable y escalable para manejar tanto la carga histórica como la incremental de datos provenientes de múltiples orígenes.

---

📝 Este proyecto busca establecer una base común sólida y escalable para el tratamiento de datos de Dynamics CRM. La estandarización y consistencia son claves para su éxito.

<a id="contexto-del-proyecto"></a>
## 🧭 Contexto del Proyecto

Los datos se extraen directamente desde las bases de datos réplica de **Dynamics CRM**. Estas réplicas **pueden presentar lag** respecto al sistema primario, lo que puede afectar la actualidad de los datos extraídos.


<a id="estrategia-de-carga"></a>
## 🔄 Estrategia de Carga

⚡ Control de lag

- Existe una tabla de control llamada ControlRepLagAG que registra el lag en milisegundos por esquema y base de datos.

- Se debe comprobar el valor de lag antes de ejecutar cualquier proceso de extracción.

- Política de ejecución: Si el lag es superior a 15 minutos, no se debe procesar la información de esa base de datos.


---
### 📌 Detalles de la estrategia:

- Los datos del sistema se actualizan cada 15 minutos en la capa Curated.

- Se debe desarrollar un proceso de alerta automática sobre LHF (Lag Health Factor) que identifique y notifique cuándo los lags superan el umbral permitido.

- En cuanto se levante el proceso hay que mirar si el lag >= 15 minutos  
❗Tabla tiene los siguiente campos mas relevantes : 
  - FechaH : que es cuando se chequea el lag en el availability group del always on de la replica
  - EstimatedDataLoos que son los segundos de lag a la FechaH 
  - AvailabilityDatabaseName : que es la base de datos   
  Ejemplo:
  ```
  select  round(EstimatedDataLoss/ 60,0) minutos , AvailabilityDatabaseName ,FechaH
   from  [Monitoring].[dbo].[ControlRepLagAG]
   ```
   ![alt text](resources/img_ejemplo_lag.png)

🚨 Nota: Este proyecto está sujeto a validaciones constantes por posibles problemas de sincronización en las réplicas. Se recomienda monitoreo continuo de la tabla de control de lag.

---

<a id="acceso-a-origenes-de-datos"></a>
## 🔌Acceso a orígenes de datos
**Existen dos tipos de acceso a los orígenes:**  

🔹 **SIN** LakeHouse Federation
- Acceso directo mediante una llamada única a la instancia SQL.  
- Requiere recuperar el parámetro secret value correspondiente a la conexión:  Key Vault bajo el `scope`: `dbx-core-sc`  
- Se realiza una pushdown query, que se ejecuta directamente en el motor SQL.  

🔹 **CON** LakeHouse Federation   
- Extracción a través de LakeHouse Federation.
- Se extraen parámetros de configuración de la entidad (por ejemplo, última fecha o último ID cargado).
- Las condiciones deben agregarse directamente a la pushdown `query sin joins` .

### 📋 Pre-requisitos:

- Tablas de configuración para gestionar la extracción por fecha de última ejecución o por último ID procesado.
- Existen funciones comunes en la librería `core.library` para la creación y actualización de la tabla `config.load_checkpoint`
---

<a id="estructura-del-proyecto"></a>
## 🧱 Estructura del Proyecto
<a id="bronze"></a>
### 📥 Bronze - Landing Data Layer (Raw)

- Primer punto de entrada de datos, sin transformaciones.
- Conserva información cruda útil para la historización o debugging.
- Requiere ingestas batch por ID en entidades con datetime sensibles.

Ejemplos: 🛠 Consulta la lista completa en la documentación técnica interna
- `dv_raw_dynamics`

<a id="silver"></a>
### 🔄 Silver - Standardized Data Layer (Curated)

- Contiene datos limpios, con formatos estandarizados y consistentes (por ejemplo, fechas en UTC).
- Aplicación de lógica de negocio ligera, joins básicos y mappings.
- Agrega lógica más avanzada de validación, reglas de negocio, y consolidación.
- Representa la “fuente de verdad” operativa para cada dominio funcional.

---
<a id="origenes-de-datos"></a>
### 🗂️ Orígenes de datos

Casino se compone de varios orígenes y corresponden a las entidades con el nombre: cdr_gametransactionBase dentro del PR25NDP-Origenes-AADD-R_1_0.xls 

Todas las entidades cdr_gametransctionBase han de cargarse para el histórico, pero solo mas entidades sin incluir proceso incremental que se encuentran en codereId y en caba  

Entidades incrementales que se encuentran en una base de datos de Azure que es alimentado directamente por las transacciones de casino online, localizadas en : 

| Catálogo                       | Comentarios                                         |
|--------------------------------|-----------------------------------------------------|
| dv_lhf_caba_aux_cdrid          | Conexión a database: AUX_CDRID                      |
| dv_lhf_codereid_monitoring     | Conexión a database: Monitoring (ControlRepLagAG)   |
| dv_lhf_caba_monitoring         | Conexión a database: Monitoring (ControlRepLagAG)   |
| dv_lhf_caba_mscrm              | Conexión a database: CABA_MSCRM                     |
| dv_lhf_codereid_playtechmx     | Conexión a database: PlaytechMX                     |
| dv_lhf_codereid_cdrid_mscrm    | Conexión a database: CDRID_MSCRM                    |

    🛠 Consulta la lista completa en la documentación técnica interna

---
<a id="uso-de-notebooks-y-plantilla-base"></a>
## 🧪 Uso de notebooks y plantilla base

El proyecto incluye una **plantilla de notebook (`template`)**, que debe ser clonada al iniciar el desarrollo de cualquier nuevo proceso.

### ✅ ¿Cómo usarla?

1. Clona el notebook template.
2. Renómbralo de forma descriptiva.
3. **Elimina el bloque de descripción inicial** (está marcado con comentarios).
4. Agrega la lógica de extracción, transformación y carga según el caso de uso.

---
<a id="valoración-actual-notebooks"></a>
## 🧠 Valoración actual: Notebooks 

Se está analizando si conviene:

- Crear un único notebook común que gestione las tablas de forma centralizada.
- O desarrollar notebooks separados para permitir una lógica más localizada.

Esta decisión debe basarse en el grado de similitud entre las lógicas de procesamiento. Si **hay muchas diferencias**, es preferible mantener notebooks separados para facilitar el mantenimiento y comprensión. En cambio, **si la lógica es mayoritariamente común**, un enfoque centralizado podría optimizar el desarrollo.

---
<a id="objetivo-tecnico"></a>
## 🎯 Objetivo técnico
- Añadir controles en relación con la información que se ha cargado en la tabla `config.load_checkpoint`  
- Incluir controles para detectar datos no mapeados o falta de información que impidan completar correctamente los procesos, con el fin de tomar acciones desde el punto de vista de la calidad de la información.

<a id="buenas-practicas-en-desarrollo"></a>
## 🔧 Buenas prácticas en desarrollo  
✅ Estructura clara y consistente:
Todos los notebooks del proyecto deben mantener una estructura homogénea que facilite su comprensión, revisión y mantenimiento. Es importante que cada notebook esté bien organizado con las siguientes secciones diferenciadas:

- Carga de librerías y configuración
- Parámetros y variables de entorno
- Lógica de lectura y transformación
- Validaciones y logs
- Escritura final

🧩 Centralización de funciones comunes:
Todas las funciones reutilizables (por ejemplo, lectura de bases de datos, logs, validaciones, funciones de fecha, etc.) deben ser definidas en librerías comunes **core.library** y **no duplicadas en los notebooks**. Esto asegura que cualquier cambio futuro solo requiera modificación en un único lugar, manteniendo el proyecto más limpio y escalable.

📂 Estructura de carpetas:
Se debe seguir una jerarquía de carpetas bien definida que agrupe notebooks por dominio, sistema origen, o capa del data lake (**raw, curated**), asegurando una localización lógica y estandarizada.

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

<a id="workflow-de-carga"></a>
## ⚙️ Workflows de carga

En  CODEREID, el proceso de carga de datos se orquesta a través de workflows diseñados para ser claros, reutilizables y fácilmente mantenibles. La estructura general se basa en una ejecución MAIN que coordina dos etapas clave: primero carga los datos en raw y luego al terminar, carga de datos en la capa stnd.

🧱 Componentes principales:
El workflow principal (main) se compone de dos tareas secuenciales:

- Carga de datos RAW
- Carga de datos STND

y se ve de la siguiente manera: 

![](/Workspace/Users/gian.paniagua@codere.com/resources/wf_main.png)

Esto asegura un flujo lineal, auditable y controlado de los datos desde su origen hasta su formato estandarizado.


#### 🏷️ Nomenclatura de Workflows
Todos los workflows siguen una convención estándar a la hora de armar su nombre para facilitar su identificación y búsqueda:

**wf _ CAPA _ ORIGEN _ BBDD _ TABLA**
Donde:

- wf: prefijo obligatorio que indica que es un workflow.
- CAPA: puede ser raw o stnd, dependiendo de la etapa del procesamiento.
- ORIGEN: origen del sistema (por ejemplo: codereid, bgt, caba, etc.).
- BBDD: nombre de la base de datos de origen.
- TABLA: nombre de la tabla que se está procesando.

Ejemplos:

- wf_raw_bgt_victoria_bettingservice_bets
- wf_stnd_codereid_cdrid_mscrm_account

<a id="parametros-generales"></a>

#### ⚙️ Parámetros generales utilizados
Los workflows MAIN utilizan principalmente tres parámetros clave para controlar su ejecución:

- DATE_INI: fecha de inicio (vacío por defecto)       - Los datos tienen que ser YYYY-MM-DD
- DATE_FIN: fecha de finalizacion (vacío por defecto) - Los datos tienen que ser YYYY-MM-DD
- MODE: Modo de carga (vacío por defecto)

✅ Para ejecutar una recarga de una fecha específica, se deben completar DATE_INI, DATE_FIN (en formato YYYY-MM-DD) y establecer MODE = `ByDate`.
Cuando se define esta configuración en el workflow main, ambas cargas RAW y STND heredarán estos parámetros y ejecutarán el proceso correspondiente para esa ventana de tiempo unicamente.

✅ Del mismo modo si se establece el parametro MODE con valor `Full` ambas cargas RAW y STND heredara estos parámetros y ejecutarán la carga de manera Full sin importar si ya se encontraba cargada la tabla con los datos al dia de la fecha. Es importante entender las consecuencias de ejecutar este metodo en tablas de alta volumetria de datos.

<a id="tags-workflows"></a>

🏷️ Tags de identificación en workflows

Los workflows estan etiquetados para facilitar su clasificación, búsqueda y monitoreo:

**_origen_**: indica el sistema o fuente de origen de los datos. Ej: codereid, bgt, caba.

**_bbdd_**: nombre de la base de datos. Ej: cdrid_mscrm, aux_cdrid, playtechmx.

**_historico_**: flag booleano que indica si el workflow dentro ejecuta una carga histórica.


### 📥 Detalle del workflow RAW / STND
El pipeline de RAW representa la ingesta desde la fuente original hacia la capa raw del data lake. Un workflow que utiliza un modo incremental se va a estructural de la siguiente manera: 
![](/Workspace/Users/gian.paniagua@codere.com/resources/wf_raw.png)

Las task que observamos son 3:
-   1 - **Monitoring**:
Este proceso es propio de la carga que se hace a los origenes de CODEREID/CABA ya que tiene el objetivo comprobar que la bbdd replica que tomamos como origen tenga los servidores en estado correcto y no contega Lag. Esta explicacion se encuentra en el punto anteriormente mencionado en este documento en la seccion 📌 Detalles de la estrategia.
-   2 - **check_mode_(raw/stnd)**: 
Este notebook tiene como objetivo verificar si la tabla de destino contiene un valor de punto de control guardado o si tiene valores. Dependiendo de esta verificación, se establece el modo de carga de datos (MODE) como 'Full' o 'Incremental'. Este proceso asegura que la carga de datos se realice de manera adecuada según el estado actual de la tabla de destino y su punto de control. 
-   3 - **incremental_(raw/stnd)_iteration**
En la task "incremental_raw_iteration" se encuentra el notebook "padre" especifico de la tabla a cargar. Dentro se hace una comprobacion de el tipo de valor de la variable (MODE) para ejecutar la carga calculada anteriormente. Ademas de comprobar los valores de Fechas agregadas en las variables, para siempre garantizar los datos correctos.


**Parámetros requeridos**:
Además de los tres parámetros comunes (DATE_INI, DATE_FIN, MODE), este workflow requiere la configuración de los siguientes campos:


* `BLOCK_FIELD`: Campo de la tabla que se utiliza para generar una agrupación por bloque. Si la tabla no se genera por bloque se deja vacio
* `DST_CATALOG`: Catálogo destino
* `DST_SCHEMA`: Esquema destino
* `DST_TABLE`: Nombre de la tabla destino
* `SRC_CATALOG`: Catálogo fuente
* `SRC_SCHEMA`: Esquema fuente
* `SRC_TABLE`: Nombre de la tabla fuente
* `PRIMARY_KEY`: Clave primaria de la tabla

En el caso de las cargas de CODEREID/CABA ademas se suman los valores de parametros para controlar el estado de las bbdd replicas que seran nuestro origen:

* `MONITORING_DATABASE`: Base de datos que queremos monitorizar sus replica y salud. Este valor va a cambiar dependiendo de la base de datos que sera nuestro origen
* `MONITORING_SOURCE`: Datos de la bbdd en el catalogo de Databricks donde se aloja nuestra tabla monitoreo
* `MONITORING_SCHEMA`: Esquema de la tabla de monitoreo
* `MONITORING_TABLE`: Tabla que contiene la informacion de salud de las bases replicas.


<a id="carga-por-bloques"></a>
## 📦 Pipeline de Carga por Bloques 
Dentro del workflow de carga explicado anteriormente, ademas se desarrollo para optimizar la carga de tablas de gran volumen en Databricks, utilizando un enfoque basado en bloques de fechas que permite paralelizar las cargas masivas.

![](/Workspace/Users/gian.paniagua@codere.com/resources/by_block.png)

El proceso AGREGA 3 task a los ya explicados y son los siguientes:

-   1 - **generate_ranges_dates**

Este notebook se encarga de generar bloques de fechas (en formato JSON) a partir de la tabla de origen y los datos que contiene dentro, a partir de la fecha minima y maxima registrada y el conteo general de filas que contiene la tabla. A partir de estos datos se generan bloques de datos serán utilizados posteriormente para realizar cargas de manera paralelizada e iterativa con el objetivo de mejorar la performance de carga. 


-   2 - **For_Each**

Esta task es de tipo For_Each y ejecuta de manera concurrente, como mencionamos anteriormente, al notebook "Padre" (definido para cada tabla específica) por los datos especificos de fechas en cada bloque. 

-   3 - **update_checkpoint_table_stnd**

Esta task tiene como objetivo que al finalizar la carga completa por bloques, se guarde dentro de la tabla de checkpoint correspondiente los ultimos valores cargados para tener el seguimiento para la carga incremental. (Esto se hace por fuera de la carga por bloques debido a que sino se genera un error de concurrencia en databricks).


⚠️ **Importante**:

> Consideraciones Importantes

> ❗En el pipeline si alguna iteración de la carga por bloque falla, no se guardará el checkpoint. Esto se debe a que el task if full depende de que todas las tareas anteriores hayan sido exitosas.

> ❗En cargas Full, se realiza una ingesta del tipo INSERT, no MERGE, por lo tanto: Es fundamental comprobar correctamente el campo PRIMARY_KEY a utilizar

> ❗Si una carga por bloques falla, se debe ejecutar manualmente el bloque fallido usando el mode = "ByDate", con los valores de date_ini y date_fin correspondientes dentro del paso 3