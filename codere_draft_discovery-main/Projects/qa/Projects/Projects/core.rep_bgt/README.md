# 🧱 Proyecto Core BGT
## 📚 Índice
- [📌Descripción General](#descripcion-general)
- [🧭Contexto del Proyecto](#contexto-del-proyecto)
- [🔄 Estrategia de Carga](#estrategia-de-carga)
- [🗄️ Bases de datos y servidores](#bases-de-datos-y-servidores)
- [🔌 Acceso a orígenes de datos](#acceso-a-origenes-de-datos)
- [🔐 Conexiones (Key Vault)](#conexiones-key-vault)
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

Este proyecto forma parte del ecosistema de procesamiento de datos de **Sistema de apuestas de BGT**, y tiene como objetivo centralizar la lógica de ingestión y estandarización de datos para el sistema de apuestas **BGT**, que actualmente opera en tres localizaciones: **Madrid**, **Valencia** y **Vitoria**.

El proyecto se implementa sobre la arquitectura Delta Lakehouse de Databricks y sigue una estrategia de diseño modular, reutilizable y escalable para manejar tanto la carga histórica como la incremental de datos provenientes de múltiples orígenes.

---

📝 Este proyecto busca establecer una base común sólida y escalable para el tratamiento de datos de apuestas BGT. La estandarización y consistencia son claves para su éxito.

<a id="contexto-del-proyecto"></a>
## 🧭 Contexto del Proyecto

Actualmente, los tres sistemas de BGT están siendo migrados a una **nueva localización**, lo cual impacta directamente en cómo se registran los campos de fecha/hora en las entidades:

- En la localización actual, las fechas están registradas en **CET**.
- En la nueva infraestructura, todas las fechas se registrarán en **UTC**.
---

<a id="estrategia-de-carga"></a>
## 🔄 Estrategia de Carga

El objetivo principal es obtener la información en **UTC** en la **Standardized Data Layer**, con el menor impacto posible en el código ya desarrollado, debido a la migración de los sistemas BGT.


---
### 📌 Detalles de la estrategia:

- Los orígenes de datos cambiarán de las bases de datos de replicación actuales a las nuevas bases **STG_BI_Madrid**, **STG_BI_Valencia** y **STG_BI_Victoria**.
- Estas bases incluirán los **schemas correspondientes** a las bases de datos replicadas originales.
- En cada una de ellas se desplegarán **vistas con el mismo nombre que las entidades originales**, lo que permite minimizar los cambios en el código existente.
- Las entidades que contienen columnas de tipo `datetime` serán **cast a UTC** en estas vistas temporalmente.
- Cuando la migración finalice, las vistas serán **actualizadas para eliminar el cast**, manteniendo los datos ya en UTC.
- Todas las entidades en origen deberán ser cargadas en modo **batch (por ID, clave primaria)** para soportar la carga de históricos sin inconsistencias.

![alt text](resources/img_shema_etl.png)

---

<a id="bases-de-datos-y-servidores"></a>
## 🗄️ Bases de datos y servidores

| Base de Datos       | Servidores                              |
|---------------------|------------------------------------------|
| STG_BI_MADRID       | `CLUAZRSBD.cdrsbg.com`, `VRVCOBD.CDRSBG.COM` |
| STG_BI_VALENCIA     | `CLUAZRSBD.cdrsbg.com`, `VRVCOBD.CDRSBG.COM` |
| STG_BI_VICTORIA     | `CLUAZRSBD.cdrsbg.com`, `VRVCOBD.CDRSBG.COM` |

<a id="acceso-a-origenes-de-datos"></a>
### 🔌 Acceso a orígenes de datos
**Existen dos tipos de acceso a los orígenes:**  

🔹 **SIN** LakeHouse Federation
- Acceso directo mediante una llamada única a la instancia SQL.  
- Requiere recuperar el parámetro secret value correspondiente a la conexión:  Key Vault bajo el `scope`: `dbx-core-sc`  
- Se realiza una pushdown query, que se ejecuta directamente en el motor SQL.  

🔹 **CON** LakeHouse Federation   
- Extracción a través de LakeHouse Federation.
- Se extraen parámetros de configuración de la entidad (por ejemplo, última fecha o último ID cargado).
- Las condiciones deben agregarse directamente a la pushdown `query sin joins`.

---
<a id="conexiones-key-vault"></a>
## 🔐 Conexiones (Key Vault)

Las cadenas de conexión están definidas en Azure Key Vault bajo el `scope`: `dbx-core-sc`.

Ejemplos de keys por ciudad y servicio:

- `sql-connectionString-bgt-madrid-BettingService`
- `sql-connectionString-bgt-victoria-UserService`
- `sql-connectionString-bgt-valencia-PaymentService`

> 🛠 Consulta la lista completa de keys en la documentación técnica interna o en los notebooks de **constants** apartado SQL CONNECTIONS .

---
<a id="estructura-del-proyecto"></a>
## 🧱 Estructura del Proyecto
<a id="bronze"></a>
### 📥 Bronze - Landing Data Layer (Raw)

- Primer punto de entrada de datos, sin transformaciones.
- Conserva información cruda útil para la historización o debugging.
- Requiere ingestas batch por ID en entidades con datetime sensibles.

Ejemplos: 🛠 Consulta la lista completa en la documentación técnica interna
- `dv_raw_bgt_madrid.madrid_bettingservice`
- `dv_raw_bgt_valencia.valencia_userservice`
- `dv_raw_bgt_victoria.victoria_paymentservice`  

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

- Crear un único notebook común para manejar las tablas  de las tres ciudades (Madrid, Valencia, Vitoria).
- O desarrollar notebooks separados por ciudad para permitir una lógica más localizada.

---
<a id="objetivo-tecnico"></a>
## 🎯 Objetivo técnico

Obtener los datos de los sistemas de BGT en **UTC**, estandarizados y consolidados en la **Standardized Data Layer**, minimizando el impacto en el código durante la migración y garantizando la trazabilidad en todos los procesos.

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
