# 🧱 Proyecto Core Proveedor Playtech 
## 📚 Índice

- [📌Descripción General](#descripcion-general)
- [🧭Contexto del Proyecto](#contexto-del-proyecto)
- [🔌 Acceso a orígenes de datos](#acceso-a-origenes-de-datos)
  - [🗄️ Playtech](#Playtech_org)
  - [🗄️ Genbet](#Genbet_org)
- [🔄 Estrategia de Carga](#estrategia-de-carga)
   - [⚡ Playtech](#Playtech)
   - [⚡ Genbet](#Genbet)
- [🧱 Estructura del Proyecto](#estructura-del-proyecto)
  - [📥 Bronze - Landing Data Layer (Raw)](#bronze)
  - [🔄 Silver - Standardized Data Layer (Curated)](#silver)
- [🧪 Uso de notebooks y plantilla base](#uso-de-notebooks-y-plantilla-base)
- [🧠 Valoración actual: Notebooks](#valoración-actual-notebooks)
- [🎯 Objetivo técnico](#objetivo-tecnico)
- [🔧 Buenas prácticas en desarrollo](#buenas-practicas-en-desarrollo)
- [🌿 Uso de Git y ramas](#uso-de-git-y-ramas)
- [✅ Buenas prácticas adicionales](#buenas-practicas-adicionales)

<a id="descripcion-general"></a>
## 📌 Descripción General

Este proyecto centraliza la lógica de ingesta y control de calidad de datos provenientes del sistema **Playtech**.

El proyecto se implementa sobre la arquitectura Delta Lakehouse de Databricks y sigue una estrategia de diseño modular, reutilizable y escalable para manejar tanto la carga histórica como la incremental de datos provenientes de múltiples orígenes.

---

📝 Este proyecto busca establecer una base común sólida y escalable para el tratamiento de datos de Playtech/Genbet. La estandarización y consistencia son claves para su éxito.

<a id="contexto-del-proyecto"></a>
## 🧭 Contexto del Proyecto

Debido a que los datos de México **están disponibles por 3 días hábiles**, los datos históricos **no pueden ser cargados directamente desde el origen**, sin embargo, están disponibles en el entorno stg actual de apuesta deportivas. 

Revisar el anexo PR25NDP-Origenes-AADD-R_1_0.xls donde aparece los orígenes de los históricos mapeados 
<a id="acceso-a-origenes-de-datos"></a>
## 🔌 Acceso a orígenes de datos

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

| Catálogo                        |  Servidor        | Comentarios                            |  
|---------------------------------|------------------|----------------------------------------|
|dv_lhf_playtechcodereonlinemx_stg|esazstgaadd.cdrsbg.com:1433| Conexion a database : der_stg , genbet_stg para carga inicial de historicos|
| | |

**Los datos históricos de Playtech y Genbet** se encuentran almacenados en una misma base de datos, diferenciados por schemas independientes. Esta estructura permite una separación lógica entre ambos sistemas dentro de un mismo servidor de base de datos.

Base de datos histórica: Compartida por Playtech y Genbet.

Schemas:
* **der_stg**: contiene las tablas históricas de Playtech.  
* **genbet_stg**: contiene las tablas históricas de Genbet.

<a id="Playtech_org"></a>
## 🗄️ Playtech
  **Datos Incrementales – Playtech**  
Los datos incrementales de Playtech se cargan desde la base de datos LHF MySQL, concretamente desde la instancia:

Instancia origen: `dv_lhf_der_coderemx`
**Limitación en el origen.**: 

Las tablas origen de **Playtech en LHF MySQL** almacenan **únicamente un volumen de datos de aproximadamente 3 días**.   
Por tanto, cualquier proceso de ingestión que dependa de este origen debe ejecutarse con una frecuencia suficiente para evitar pérdida de información.  
 📘 Ver más información en el documento: [DER Guide V 1.66](https://codere.sharepoint.com/:b:/s/BAU-BI/EW9zCYq_L_9Ep5bmF8mGw3MBelOzhfWCDOwf2wRruzY4Kw?e=UiAXvZ)


<a id="Genbet_org"></a>
## 🗄️ Genbet
 **Datos Incrementales – Genbet**    
 La carga **incremental de Genbet** se realiza mediante consultas a la API de GenBet External Reporting, que expone la información operativa actualizada del sistema.

  📘 Ver más información en el documento de integración de la API: [GenBet_External_Reporting_Interface_v1_1](https://codere.sharepoint.com/:b:/s/BAU-BI/ES7ZIj7Mt4hPjOCwZJ7F7UIBdWiLNj0Iu6SXspfEv60h6Q?e=Qa1DC5)


<a id="estrategia-de-carga"></a>
## 🔄 Estrategia de Carga
<a id="Genbet"></a>
⚡ Genbet  

La carga incremental de Genbet se realiza mediante consultas a la API de GenBet External Reporting, que expone la información operativa actualizada del sistema en **formato CSV**.  
1.  Descarga del archivo CSV  
La API devuelve los datos como un archivo CSV, el cual se descarga y guarda temporalmente en un volumen accesible por el entorno de procesamiento ({env_}raw_playtech.genbet_api.tmp_genbet_external_reporting)

2. Lectura con Spark
Una vez descargado, el archivo se lee con Spark, que transforma el contenido para su procesamiento y posterior carga en la capa Bronze(Raw) del Data Lake.

3. Política de borrado y control de errores  
* El archivo CSV se elimina del volumen independientemente de si fue procesado correctamente o no.  

* Si la lectura o el procesamiento falla, se registra un error asociado a las fechas de carga que fallaron.  

* El sistema vuelve a invocar la API para reintentar la descarga de los datos de esas fechas, asegurando una carga satisfactoria y sin pérdida de información.

🛡️ Este enfoque garantiza idempotencia y resiliencia ante fallos temporales, sin requerir almacenamiento persistente de archivos intermedios.

**Datos históricos:**  
* Se almacenan por tabla en: `{env_}raw_playtech.genbet.<TableName>`   

**Datos incrementales (descargados desde la API):**  
* Se almacenan por tabla en:`{env_}raw_playtech.genbet_api.<TableName>` 

<a id="Playtech"></a>
⚡ Playtech(Der) = coderemex 
**Datos históricos:**  
* Se almacenan por tabla en: `{env_}raw_playtech.der.<TableName>`   

**Datos incrementales (descargados desde la API):**  
* Se almacenan por tabla en:`{env_}raw_playtech.coderemex.<TableName>` 
Configuracion de la API:

 ![alt text](resources/Config_api_req.png)

**Capa Curated (Standard)**
En la capa Curated (también referida como Standard), los datos históricos e incrementales se unifican para ofrecer una vista consolidada y limpia.

* Se aplican reglas de calidad y estandarización.  
* Se manejan posibles solapamientos o duplicados entre históricos e incrementales.  
* Se versionan las tablas cuando corresponde (CDC, lógica de SCD, etc.).

Grafico explicativo del proveedor playtech  
![alt text](<resources/proveedor playtech.png>)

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