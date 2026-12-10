# Codere&nbsp;&nbsp;

# Migración Databricks

## Discovery

&nbsp;

&nbsp;

&nbsp;

&nbsp;

&nbsp;

&nbsp;

&nbsp;

&nbsp;

**Hoja de control**

&nbsp;

**Control de documentación**

| | |
| :--- | :--- |
| **Document Code** | Codere - Migración Databricks - Entregable Discovery |
| **Preparado por:** | Jose Antonio Pilartes Magalhaes, Miguel Traspuesto |
| **Fecha** | 28/09/2026 |

&nbsp;

&nbsp;

&nbsp;

**Control de versiones**

| Versión | Autor | Fecha | Comentarios |
| :--- | :--- | :--- | :--- |
| v1.0 | José António Pilartes | 21 Sept 2026 | Versión funcional entregable Discovery |
| v1.1 | José António Pilartes, Miguel Traspuesto | 28 Sept 2026 | Actualización exhaustiva incorporando las sesiones de Levantamiento Data (23/09) y Alcance Funcional del Cubo de Apuestas (25/09): mapeo de repositorios Azure DevOps (datacore), capa Landing, alcance funcional y métricas auditadas SOX del Cubo de Producto, bicalendario, consumo en Microsoft Fabric F64 / Excel, costes de egress y criterios Good to Go. |
| v1.2 | José António Pilartes | 01 Oct 2026 | Inclusión de disclaimer pautante sobre el alcance de la Fase 1 (Lift and Shift) y clarificación de exclusión de iniciativas futuras (Knowledge Catalog, modernización, refactorización y adaptación de Lakehouse Federation). Incorporación de puntos de dolor relativos a la desviación de volumetría (10 TB vs. 28 TB) y la ausencia de similitud nativa para LHF en BigQuery. |

&nbsp;

&nbsp;

&nbsp;

**Control de revisión y aprobación**

| | Nombre | Fecha | Firma |
| :--- | :--- | :--- | :--- |
| **Revisado por** | | | |
| **Aprobado por** | | | |

# 

&nbsp;

---

### **Aviso Importante / Disclaimer de Alcance** {#disclaimer-de-alcance}

> ### ⚠️ **Aspectos Pautantes del Discovery: Alcance Fase 1 (*Lift & Shift*) vs. Fases Futuras**
>
> El presente documento de **Discovery** define y formaliza el diagnóstico técnico, funcional y arquitectónico orientado a la ejecución de la **Fase 1** del proyecto de migración a **Google Cloud Platform (GCP)**. Con el objetivo de alinear expectativas y pautar formalmente los límites de esta entrega, se establece lo siguiente:
>
> 1. **Alcance Estricto de la Fase 1 (*Lift & Shift*):**  
>    El alcance de esta primera fase corresponde única y exclusivamente a una migración tecnológica bajo la modalidad **Lift and Shift** (traslado y adaptación directa de los pipelines, lógica de procesamiento y flujos actuales en Azure Databricks hacia GCP mediante Dataproc y BigQuery). El compromiso primordial es garantizar la continuidad operativa, la equivalencia funcional del 100% y la **inmutabilidad estricta de las definiciones, esquemas y métricas auditadas bajo normativa SOX** del Cubo de Producto, sin alterar las reglas de negocio existentes.
>
> 2. **Iniciativas Documentadas por Interés de Codere para Fases Futuras:**  
>    A lo largo de este informe se analizan e incluyen aspectos relativos a la **implementación de herramientas de gobierno y catálogo de datos (Knowledge Catalog / Google Dataplex), modernización integral de pipelines y refactorización profunda de la arquitectura**. Se hace constar que dichos aspectos han sido recopilados y documentados en respuesta al **interés estratégico manifestado por Codere** para servir como guía y visión de evolución en **fases futuras**.
>
> 3. **Exclusión Expresa en la Presente Fase:**  
>    **Queda expresamente establecido que la implementación de Knowledge Catalog / Dataplex, la modernización de pipelines y la refactorización de la arquitectura NO se aplicarán en esta primera fase.** Todas estas iniciativas quedan formalmente excluidas del alcance de ejecución inmediato y se abordarán en fases posteriores, una vez completada la migración *Lift & Shift* inicial, validada conforme a los criterios *Good to Go* y estabilizada en producción.

---

&nbsp;

&nbsp;

## Índice

&nbsp;

[**Aviso Importante / Disclaimer de Alcance**](#disclaimer-de-alcance)

[**1\. Introducción y contexto	6**](#1.-introducción-y-contexto)

[1.1. Propósito del documento	6](#1.1.-propósito-del-documento)

[1.2 Contexto de Negocio	6](#1.2-contexto-de-negocio)

[1.3 Metodología y stakeholders involucrados	7](#1.3-metodología-y-stakeholders-involucrados)

[1.3.1 Sesiones de Trabajo	7](#1.3.1-sesiones-de-trabajo)

[1.3.2 Stakeholders involucrados	8](#1.3.2-stakeholders-involucrados)

[**2\. Definición de objetivos y requisitos	9**](#2.-definición-de-objetivos-y-requisitos)

[2.1 Objetivos Estratégicos de Negocio	9](#2.1-objetivos-estratégicos-de-negocio)

[2.2. Casos de uso prioritarios	9](#2.2.-casos-de-uso-prioritarios)

[2.3. Requisitos del Sistema	10](#2.3.-requisitos-del-sistema)

[2.3.1. Requisitos funcionales	10](#2.3.1.-requisitos-funcionales)

[2.3.2. Requisitos técnicos (no funcionales)	11](#2.3.2.-requisitos-técnicos-\(no-funcionales\))

[**3\. Análisis de la arquitectura y plataforma actual (AS-IS)	12**](#3.-análisis-de-la-arquitectura-y-plataforma-actual-\(as-is\))

[3.1. Visión general de la arquitectura	12](#3.1.-visión-general-de-la-arquitectura)

[3.2. Stack tecnológico	14](#3.2.-stack-tecnológico)

[3.2.1. Fuentes de datos	14](#3.2.1.-fuentes-de-datos)

[3.2.2. Almacenamiento de datos	16](#3.2.2.-almacenamiento-de-datos)

[3.2.3. Ingesta de datos y capa Landing	17](#3.2.3.-ingesta-de-datos-y-capa-landing)

[3.2.4. Procesamiento y transformación	17](#3.2.4.-procesamiento-y-transformación)

[3.2.5. Orquestación y automatización	18](#3.2.5.-orquestación-y-automatización)

[3.2.5.1. Inventario y Clasificación de Jobs de Databricks por Repositorio	19](#3.2.5.1.-inventario-y-clasificación-de-jobs-de-databricks-por-repositorio)

[3.2.6. Modelado y Arquitectura de datos	21](#3.2.6.-modelado-y-arquitectura-de-datos)

[3.2.7. Computing y Networks	22](#3.2.7.-computing-y-networks)

[3.2.8. Explotación de datos (BI & Reporting en Microsoft Fabric / Excel)	23](#3.2.8.-explotación-de-datos-\(bi-&-reporting-en-microsoft-fabric-/-excel\))

[3.3. Análisis de flujos de datos	24](#3.3.-análisis-de-flujos-de-datos)

[3.3.1. Patrones de ingesta y latencia	24](#3.3.1.-patrones-de-ingesta-y-latencia)

[3.3.2. Trazabilidad y ciclo de vida (end-to-end)	25](#3.3.2.-trazabilidad-y-ciclo-de-vida-\(end-to-end\))

[**4\. Gobierno, seguridad y operaciones	26**](#4.-gobierno,-seguridad-y-operaciones)

[4.1. Seguridad y Gestión de identidades (IAM)	26](#4.1.-seguridad-y-gestión-de-identidades-\(iam\))

[4.1.1. Análisis de roles y permisos	26](#4.1.1.-análisis-de-roles-y-permisos)

[4.1.2. Gestión de credenciales	26](#4.1.2.-gestión-de-credenciales)

[4.2. Organización de Recursos Cloud y Repositorios	27](#4.2.-organización-de-recursos-cloud-y-repositorios)

[4.3. Gobierno y Calidad del Dato	27](#4.3.-gobierno-y-calidad-del-dato)

[4.3.1. Catálogo de Datos y Glosario	27](#4.3.1.-catálogo-de-datos-y-glosario)

[4.3.2. Linaje del dato	28](#4.3.2.-linaje-del-dato)

[4.3.3. Calidad y Criterios de Validación Good to Go	28](#4.3.3.-calidad-y-criterios-de-validación-good-to-go)

[4.3.4. Seguridad del Dato y Auditoría SOX	29](#4.3.4.-seguridad-del-dato-y-auditoría-sox)

[4.4. Fundamentos de ingeniería y DevOps	29](#4.4.-fundamentos-de-ingeniería-y-devops)

[4.4.1. Organización del Código (Git / Azure DevOps)	29](#4.4.1.-organización-del-código-\(git-/-azure-devops\))

[4.4.2. Ciclo de Vida y Despliegue (CI/CD)	30](#4.4.2.-ciclo-de-vida-y-despliegue-\(ci/cd\))

[4.4.3. Estándares y Framework de Desarrollo	30](#4.4.3.-estándares-y-framework-de-desarrollo)

[**5\. Análisis de costes y Eficiencia	31**](#5.-análisis-de-costes-y-eficiencia)

[**6\. Hallazgos principales y recomendaciones	33**](#6.-hallazgos-principales-y-recomendaciones)

[6.1. Resumen de fortalezas de la arquitectura actual	33](#6.1.-resumen-de-fortalezas-de-la-arquitectura-actual)

[6.2. Identificación de puntos de dolor	33](#6.2.-identificación-de-puntos-de-dolor)

[6.3. Recomendaciones y puntos de mejora	34](#6.3.-recomendaciones-y-puntos-de-mejora)

[**About Devoteam	36**](#about-devoteam)

# **1. Introducción y contexto** {#1.-introducción-y-contexto}

## 1.1. Propósito del documento {#1.1.-propósito-del-documento}

El objetivo de este documento es **formalizar y consolidar los hallazgos** obtenidos durante la fase de *Discovery* del proyecto **Migración de Plataforma de Datos a GCP (GCP AADD Migration)**. Su finalidad es presentar un análisis integral del estado actual (*AS IS*) de la infraestructura de datos, la arquitectura y procesos operativos de **Codere** que permita anticipar desafíos técnicos y eliminar suposiciones.

Este entregable actúa como **herramienta de diagnóstico** orientada a:

* **Garantizar la alineación estratégica**: Unificar la visión y expectativas de todos los stakeholders (técnicos y de negocio) validando el alcance inicial frente a las necesidades reales detectadas, gestionando posibles desviaciones.

* **Formalizar y priorizar objetivos:** Identificar los objetivos y casos de uso estratégicos, transformándolos en requisitos priorizados según la urgencia y el valor indicados por el cliente.

* **Mapear el ecosistema actual:** Proporcionar visibilidad sobre las fuentes de datos, flujos de información y sistemas existentes, en el contexto de los procesos de negocio que soportan.

* **Diagnosticar puntos de dolor y brechas**: Identificar de forma explícita las ineficiencias técnicas, silos de información o limitaciones de la infraestructura actual que están impactando en la agilidad o la toma de decisiones de negocio.

* **Detectar oportunidades de mejora**: Proponer líneas de acción estratégicas y recomendaciones de alto nivel basadas en la evidencia encontrada, que servirán como punto de partida para la fase de diseño y la creación de un roadmap de implementación secuencial: Propuesta de Arquitectura GCP -> Plan de Migración -> Plan de Validación -> Plan de Comisionamiento.

En esencia, este documento es fundamental para garantizar que la solución final no solo sea técnicamente viable y escalable, sino que aporte un valor tangible y medible al negocio, respondiendo eficazmente a los desafíos y oportunidades identificadas.

## 1.2 Contexto de Negocio {#1.2-contexto-de-negocio}

**Codere**, en su área de Apuestas Deportivas, gestiona un ecosistema de datos complejo y distribuido. Actualmente, su plataforma analítica centralizada se basa en tecnologías de Microsoft en la nube de Azure (Azure Databricks, Azure Data Lake Storage Gen2, Azure Data Factory, Microsoft Fabric / Power BI y Azure DevOps), complementada con fuentes on-premise y servicios externos.

El principal desafío operativo es la necesidad de modernizar su plataforma de datos y optimizar los costes asociados, lo que ha llevado a la decisión estratégica de migrar su infraestructura analítica a Google Cloud Platform (GCP). Los objetivos de alto nivel incluyen:
1. Una migración tecnológica basada inicialmente en un enfoque *lift & shift* estricto de la lógica de procesamiento (de Databricks a Dataproc y BigQuery).
2. La preservación íntegra de las definiciones y métricas auditadas bajo normativa SOX del modelo semántico central ("Cubo de Producto").
3. La optimización del modelo de costes operativos (reducción del gasto derivado de clústeres siempre activos y control de costes de salida de red/egress).
4. La habilitación futura de nuevas capacidades analíticas y de Inteligencia Artificial (IA) / Machine Learning (ML).

La colaboración con Devoteam surge del requerimiento de un socio tecnológico con experiencia en migraciones cloud a GCP para guiar a Codere a través de este proceso de transformación, asegurando una transición eficiente, transparente para los usuarios de negocio y plenamente validada.

## 1.3 Metodología y stakeholders involucrados {#1.3-metodología-y-stakeholders-involucrados}

La metodología empleada durante la fase de Discovery se ha centrado en la **recopilación sistemática de información**, la revisión de la base de código real y la colaboración estrecha con los responsables técnicos y funcionales de **Codere**. El proceso se ha estructurado en sesiones de trabajo iterativas y monográficos especializados.

El análisis se ha estructurado en torno a los siguientes **ejes de trabajo**:

*   **Levantamiento de requisitos y alcance funcional**: Identificación de objetivos de negocio, análisis funcional exhaustivo del Cubo de Producto y fijación de criterios de aceptación.
*   **Auditoría de Datos y Fuentes**: Revisión de orígenes (BGT, Dynamics, Playtech, Cosmos DB, Customer Service, Siebel), esquemas, volumetrías, granularidades y ventanas temporales (bicalendario local vs. negocio).
*   **Análisis de Arquitectura y Código**: Inspección de repositorios de Azure DevOps (`datacore`), estructura de capas Medallion (Landing, Bronze, Silver, Silver Staging, Gold), notebooks, pipelines de Databricks Asset Bundles y dependencias.
*   **Evaluación de Consumo, Operaciones y Costes**: Análisis del ecosistema de reporting en Microsoft Fabric (capacidad F64), consultas vía Excel/DAX Studio, impacto de transferencia de red (egress) y definición de criterios Good to Go.

### 1.3.1 Sesiones de Trabajo {#1.3.1-sesiones-de-trabajo}

A continuación, se detallan las sesiones conjuntas de trabajo realizadas para la recopilación, análisis y validación de la información técnica y funcional:

| Fecha | Objetivo de la sesión | Asistentes | Referencia |
| --- | --- | --- | --- |
| 16/09/2026 | Levantamiento inicial de información y profundización técnica de arquitectura | Miguel Traspuesto, Jose Antonio PILARTES, Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez | `minuta/sesion1.md`, `minuta/sesion2.md` |
| 21/09/2026 | Análisis profundo de Apuestas Deportivas, framework y arquitectura objetivo | Miguel Traspuesto, Urbano Llamas, Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez, Anderson Ramírez Celis | `minuta/sesion3.md` |
| 23/09/2026 | Levantamiento Información Data: análisis de repositorios Azure DevOps (`datacore`), capas Medallion (Landing/Bronze/Silver/Silver Staging/Gold), acceso a Databricks, gestión de dependencias, entornos Fabric F64 y definición de criterios de validación / Good to Go | Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez, Jose Antonio PILARTES, Ángel, Miguel Traspuesto | `minuta/transcripciones/Levantamiento Informacion Data-20260923-es-ES.md` |
| 25/09/2026 | Revisión del Alcance Funcional del Cubo de Apuestas: modelo semántico de producto (Retail, Online, CSS, Alertas, Club Codere), inmutabilidad de métricas auditadas (SOX), lógica de reparto de tickets, bicalendario (local vs. negocio), consumo mediante Power BI y Excel, análisis de conectividad a BigQuery y costes de network egress | Juan Carlos Basurto Davila, Pablo Martinez Aragón, Miguel Traspuesto, Jose Antonio PILARTES, Ángel | `minuta/transcripciones/Revisión Alcance Funcional de Cubo de Apuestas-20260925-es-ES.md` |

### 1.3.2 Stakeholders involucrados {#1.3.2-stakeholders-involucrados}

En el desarrollo del presente documento y durante la ejecución de la fase de *Discovery*, han participado los siguientes perfiles de Devoteam y Codere:

| Empresa | Nombre | Rol / Cargo | Responsabilidad en el proyecto |
| --- | --- | --- | --- |
| Devoteam | Miguel Traspuesto | Data Lead / Architect | Entrevistador, responsable técnico de la solución y diseño de arquitectura GCP |
| Devoteam | Jose Antonio PILARTES | Data Architect / Engineer | Entrevistador, análisis de ingeniería de datos, código y modelos semánticos |
| Devoteam | Urbano Llamas | Senior Data Lead | Entrevistador, supervisión estratégica de arquitectura y delivery |
| Devoteam | Ángel | Data Engineer | Análisis técnico de código, accesos y validación de componentes |
| Codere | Juan Carlos Basurto Davila | Data Lead / Arquitectura | Coordinación técnica de la plataforma de datos, repositorios y gobierno de TI |
| Codere | Pablo Martinez Aragón | Data Architect / Technical Lead | Arquitectura técnica de datos, diseño del Cubo de Producto y orígenes BGT/Data |
| Codere | Ana Belén de la Morena Álvarez | Lead de Negocio y Plataforma de Datos | Alineamiento funcional, entregables, matriz RACI, framework y gobierno |
| Codere | Anderson Ramírez Celis | Data Engineer | Soporte técnico sobre pipelines y framework de desarrollo PySpark |

# **2\. Definición de objetivos y requisitos** {#2.-definición-de-objetivos-y-requisitos}

## 2.1 Objetivos Estratégicos de Negocio {#2.1-objetivos-estratégicos-de-negocio}

*   **Optimización y Control de Costes (FinOps):** Reducir el coste operativo asociado al mantenimiento de clústeres siempre activos en Azure Databricks mediante una arquitectura elástica y serverless en GCP (BigQuery, Dataproc Serverless). Controlar rigurosamente los costes de transferencia de datos (*egress*) entre la nueva plataforma en GCP y las herramientas de reporting en Azure.
*   **Inmutabilidad y Cumplimiento Normativo (SOX):** Mantener intactas las fórmulas de cálculo, nomenclaturas y definiciones analíticas de las métricas de negocio auditadas en el Cubo de Producto.
*   **Transparencia Operativa para el Negocio:** Preservar la experiencia de usuario de los entre 190 y 200 usuarios que consumen actualmente la capa analítica mediante Power BI y Microsoft Excel, garantizando que no requieran cambiar sus flujos de trabajo ni realizar consultas SQL directas contra BigQuery.
*   **Modernización y Escalabilidad:** Establecer una base técnica homogénea en GCP que facilite futuras ampliaciones hacia otras áreas de negocio y la integración con servicios analíticos avanzados.
*   **Alineamiento con Gobierno de TI:** Asegurar que los entregables y cronogramas respeten las fases formalizadas por Gobierno de TI (María Dávila / Anastasía): Propuesta de Arquitectura -> Plan de Migración -> Plan de Validación -> Plan de Comisionamiento.

## 2.2. Casos de uso prioritarios {#2.2.-casos-de-uso-prioritarios}

| ID | Caso de uso | Descripción breve | Consumidor | Prioridad |
| --- | --- | --- | --- | --- |
| UC-01 | Reporting Corporativo en Power BI (Microsoft Fabric F64) | Continuidad absoluta del servicio de reporting corporativo. Conexión del modelo semántico alojado en Fabric/Power BI contra BigQuery (DirectQuery/Live Connection), asegurando paridad métrica y visualización sin fricción. | 190-200 usuarios de múltiples áreas de negocio | Crítica (5) |
| UC-02 | Explotación Analítica en Microsoft Excel y DAX Studio | Soporte para usuarios financieros y analistas que consumen el modelo tabular a través de tablas dinámicas de Excel y herramientas de diagnóstico como DAX Studio, abstrayendo credenciales técnicas mediante el modelo semántico central. | Finanzas, Traders, Control de Gestión | Crítica (5) |
| UC-03 | Validación y Criterios Good to Go | Protocolo de validación cuantitativa y cualitativa entre Databricks y GCP: conciliación de jobs en verde, cuadre de recuentos de filas, verificación de KPIs en ventanas temporales clave, SLAs de tiempo y control de costes de cómputo y egress. | Equipos de Data Codere y Devoteam | Crítica (5) |
| UC-04 | Ingesta y Procesamiento Medallion (Landing a Gold) | Replicación del flujo de ingesta desde fuentes heterogéneas (BGT, Dynamics, Playtech, Cosmos DB Wallet, Ficheros externos) estructurado en Landing, Bronze, Silver, Silver Staging y Gold en GCP. | Plataforma de Datos | Alta (4) |
| UC-05 | Acceso para Analítica Avanzada / IA | Exposición de capas Silver y Gold procesadas para casos de uso de Machine Learning del equipo de Analítica Avanzada en fases posteriores. | Equipo de Advanced Analytics | Media (3) |

## 2.3. Requisitos del Sistema {#2.3.-requisitos-del-sistema}

### 2.3.1. Requisitos funcionales {#2.3.1.-requisitos-funcionales}

*   **Inmutabilidad Estricta de Métricas Auditadas (Compliance SOX):**
    *   Todas las métricas y dimensiones del Cubo de Producto y de la capa Gold están formalmente auditadas.
    *   **Prohibición de modificar nombres, identificadores o fórmulas de cálculo** de métricas preexistentes (cantidades jugadas, GGR, importes de tickets, premios, aportaciones a jackpot, saldos, etc.). La migración debe ser una traducción exacta ("foto fiel") del comportamiento actual.
*   **Soporte Multidominio del Cubo de Producto:**
    *   El modelo debe integrar los cinco ejes funcionales actuales: Retail (salas/terminales/caja), Online (apuestas deportivas y casino/juegos de azar), Customer Service (incidencias y centralita telefónica), Alertas Operativas de terminales (Dynamics) y Club Codere España (fidelización).
*   **Lógica de Reparto y Ponderación de Tickets:**
    *   Implementación exacta del reparto distribuido de importes a nivel de ticket entre sus selecciones o líneas individuales (distribuciones lineales o ponderadas por cuota/riesgo), necesario para la gestión de traders y liquidaciones financieras con proveedores de juegos.
*   **Gestión del Bicalendario (Temporalidad Local vs. Negocio):**
    *   La plataforma debe soportar dos ejes temporales concurrentes mediante columnas dedicadas:
        *   **Calendario Local:** Registra la fecha/hora local de la transacción en la geografía de operación, con nivel de corte y agregación mínimo por hora.
        *   **Calendario de Negocio:** Aplica un desplazamiento fijo de **-7 horas** sobre la hora local (en España, jornada definida de 07:00 a 06:59 del día siguiente) para garantizar el cierre diario contable, arqueo y cuadre de saldos de clientes.
*   **Reconciliación y Arqueo Diario de Saldos:**
    *   Verificación matemática diaria de saldos de clientes (Wallet): Saldo Inicial + Movimientos (Depósitos - Retiradas + Premios - Apuestas) = Saldo Final, consistente entre transaccional y analítico.
*   **Ingesta de Ficheros de Negocio y Capa Landing:**
    *   Habilitación de una zona de aterrizaje (*Landing*) en el Data Lake para la recepción de ficheros externos procedentes de rutas compartidas, SFTP o Blob Storage antes de su ingesta en Bronze/Silver.

### 2.3.2. Requisitos técnicos (no funcionales) {#2.3.2.-requisitos-técnicos-(no-funcionales)}

*   **Estrategia Lift & Shift de Procesamiento:**
    *   Traducción directa de los pipelines de PySpark desarrollados bajo el framework propio de Databricks hacia **Dataproc / BigQuery**, manteniendo idéntica semántica de transformación.
*   **Orquestación Unificada:**
    *   Sustitución de los workflows de Databricks (`core.workflows`) y paquetes SSIS por orquestadores gestionados en GCP (**Cloud Composer / Apache Airflow**).
*   **Rendimiento y SLAs Operativos:**
    *   Los pipelines en GCP deben respetar los tiempos de ejecución actuales; no se admitirán incrementos de latencia significativos en las ventanas de carga nocturnas o micro-batch.
*   **Control de Costes de Red (Network Egress):**
    *   Minimización y monitorización continua del volumen de datos transferido desde BigQuery hacia Microsoft Fabric / Power BI y clientes Excel externos para evitar sobrecostes imprevistos de salida de datos cloud.
*   **Seguridad, Autenticación y Transparencia:**
    *   El acceso a BigQuery desde herramientas de BI debe resolverse mediante credenciales delegadas/IAM o Service Accounts centralizadas administradas por la plataforma, **evitando la dispersión de ficheros de claves JSON en estaciones de usuario**.
    *   Replicación del modelo de seguridad segmentado en tres niveles: red, infraestructura y datos.
*   **Protocolo Formal de Good to Go:**
    *   Aprobación formal del pase a producción supeditada al cumplimiento de los 6 criterios consensuados:
        1. Estado de jobs en verde en Databricks y Dataproc/BigQuery.
        2. Coincidencia del 100% en el conteo de registros (row counts).
        3. Conciliación exacta de KPIs de negocio sobre muestras históricas representativas.
        4. Verificación de SLAs de rendimiento en pipelines.
        5. Validación de estimaciones de coste de cómputo, almacenamiento y egress.
        6. Cumplimiento de estándares de seguridad corporativa y auditoría SOX.

# **3\. Análisis de la arquitectura y plataforma actual (AS-IS)** {#3.-análisis-de-la-arquitectura-y-plataforma-actual-(as-is)}

## 3.1. Visión general de la arquitectura {#3.1.-visión-general-de-la-arquitectura}

La plataforma analítica actual de Codere para Apuestas Deportivas está desplegada en Microsoft Azure siguiendo una arquitectura de **Data Lakehouse** basada en el modelo **Medallion**. Esta arquitectura integra sistemas transaccionales heterogéneos (on-premise, cloud y APIs de terceros) y desacopla la replicación de datos fuente de la consolidación de modelos analíticos finales.

### Flujo de Pipelines y Capas de Datos

1.  **Capa Landing (Recepción de Ficheros):**
    *   Ubicada conceptualmente como el punto de aterrizaje previo dentro de Azure Data Lake Storage Gen2.
    *   Aloja ficheros de negocio y datos externos transferidos desde servidores SFTP, rutas de red compartidas o Azure Storage Accounts externas antes de iniciar su procesamiento.
    *   El movimiento y volcado de estos ficheros hacia la capa Landing es ejecutado directamente mediante Azure Data Factory o a través de jobs y notebooks específicos de Azure Databricks.
2.  **Capa Bronce (Bronze / Raw):**
    *   Contiene réplicas directas y fidedignas de las tablas de los orígenes transaccionales, estructuradas por fuente y tipología.
    *   La ingesta se orquesta mediante Azure Data Factory (ADF) y notebooks de Azure Databricks apoyados en el framework estándar de la compañía.
3.  **Capa Plata (Silver / Consolidated — Persistencia Histórica Operacional):**
    *   Los datos se limpian, tipifican, validan y estructuran bajo esquemas normalizados.
    *   Las transformaciones de replicación de cada sistema transaccional (BGT, Dynamics, Playtech) culminan en esta capa.
    *   *Rol Estratégico como Capa de Persistencia Histórica (Minutas 21/09 y 25/09):* Tal como detallaron Ana Belén de la Morena y Pablo Martínez Aragón en las sesiones de levantamiento, la capa Silver opera en Codere como una **capa de persistencia y salvaguarda histórica** diseñada expresamente para suplir las severas limitaciones de retención de los sistemas operacionales de origen. Diversas fuentes transaccionales clave carecen de almacenamiento histórico a medio/largo plazo, no guardan histórico en frío o purgan automáticamente sus tablas tras ventanas temporales muy breves; un caso paradigmático es el motor transaccional de apuestas online **Playtech / Yembet (Gembet)** para México, cuya base de datos relacional (MySQL/MariaDB) purga las transacciones cada **3 días**.
    *   *Garantía de Disponibilidad y Espejo ABM:* Gracias a la persistencia en la capa Silver, si un analista, auditor o proceso requiere consultar la foto transaccional de hace una semana o varios meses, la información permanece disponible e inalterada con todo su histórico de Altas, Bajas y Modificaciones (ABM), a pesar de haber desaparecido físicamente de las bases de datos de origen.
    *   *Desdoblamiento del Enfoque Medallion:* Esta necesidad de negocio justifica que Codere adapte la arquitectura Medallion tradicional en cuatro capas activas: **Silver** actúa como persistencia histórica espejo de las fuentes operacionales (cubriendo su déficit de retención), mientras que **Silver Staging** asume el rol clásico de homologación técnica, resolución de inconsistencias temporales y ensamblado analítico hacia Gold.
4.  **Capa Plata Staging (Silver Staging):**
    *   Capa técnica intermedia crítica dentro del repositorio central `core.master_data`.
    *   Diseñada para gestionar inconsistencias temporales, regeneración de históricos, recálculos incrementales y preparación de modelos agregados sin requerir reprocesar la capa Bronce completa.
5.  **Capa Oro (Gold / Enriched):**
    *   Materializa el modelo dimensional corporativo (tablas de hechos `fact_*`, dimensiones `dim_*` y vistas analíticas de producto).
    *   Reside en `core.master_data` y actúa como la capa de persistencia analítica final que alimenta el Cubo de Producto y proyectos downstream.
6.  **Capa de Exposición y Consumo Semántico:**
    *   **Cubo de Analysis Services / Power BI:** Modelo semántico unificado que expone métricas y dimensiones a herramientas de visualización (Microsoft Fabric F64, Power BI) y clientes de hoja de cálculo (Excel) o herramientas de análisis (DAX Studio).

### Estructura de Repositorios en Azure DevOps (`datacore`)

El código fuente de la plataforma se encuentra versionado y estructurado en el proyecto **`datacore`** de Azure DevOps en torno a un conjunto de repositorios especializados:

*   **`core.rep_bgt`**: Contiene la lógica de extracción y replicación de datos de **BGT** (origen core de apuestas) hasta la capa Silver. Se divide por regiones geográficas:
    *   *Regiones:* Madrid, Valencia, Victoria y Viena.
    *   *Microservicios / Módulos de datos:*
        *   `Betting Service`: Tablas transaccionales de apuestas, selecciones y tickets (`pet_legs`, `pet_tickets`, `ticket_properties`).
        *   `Bonus Service`: Bonos, incentivos y promociones asignados a jugadores.
        *   `Payment`: Transacciones monetarias y flujos de caja.
        *   `User`: Definición y jerarquía de "nodos" (terminales, salas, usuarios).
        *   `General Service`: Tablas de configuración global del sistema y parámetros operativos.
*   **`core.rep_dyn_online`**: Pipeline de replicación de **Microsoft Dynamics** hacia Silver, enfocado en clientes, actividad online y soporte.
*   **`core.rep_playtech_online`**: Pipeline de replicación de **Playtech** (plataforma transaccional online para México) hacia Silver.
*   **`core.master_data`**: Es el repositorio central de mayor envergadura. Contiene la lógica de transformación avanzada desde Silver hacia **Silver Staging** y **Gold Products**:
    *   Definición de tablas dimensionales corporativas (`dim_*`) y tablas de hechos (`fact_*`) para apuestas, terminales, máquinas, clientes y contadores.
    *   Definiciones de despliegue mediante Databricks Asset Bundles (`databricks.yml`, `pipeline-notebooks.yml`).
*   **`core.workflows`**: Contiene las orquestaciones de clústeres y flujos de trabajo de Databricks (`org_wf_*`, como `org_wf_codere_id`, workflows de BGT Victoria Betting Service, Bonus Service, etc.), gestionados como infraestructura como código (Terraform/YAML).

## 3.2. Stack tecnológico {#3.2.-stack-tecnológico}

### 3.2.1. Fuentes de datos {#3.2.1.-fuentes-de-datos}

*   **BGT (Best Gaming Technology):** Sistema neurálgico de apuestas retail y online. Modela entidades bajo el concepto unificado de "nodo" (terminal físico, sala o usuario web). Descompuesto en microservicios transaccionales (`Betting Service`, `Bonus Service`, `Payment`, `User`, `General Service`).
*   **Microsoft Dynamics:** Plataforma CRM y transaccional que gestiona cuentas de clientes, actividad en salas y el sistema de alertado operativo de máquinas y terminales de apuestas.
*   **Playtech:** Plataforma de juego online para el mercado de México (registro, transacciones y sesiones).
*   **Codere ID / Codere ID CABA:** Sistemas de identidad y sesión para España, Colombia, Panamá y Argentina (CABA).
*   **Azure Cosmos DB (Wallet):** Repositorio NoSQL que almacena en tiempo real los saldos, depósitos, retiradas y movimientos monetarios de jugadores online. Se consulta mediante Synapse Serverless y cuenta con espejo en Microsoft Fabric.
*   **Customer Service (CSS):** Sistema de soporte y atención al cliente. Registra incidencias, tickets de soporte y llamadas telefónicas de centralita (clientes y soporte IT a salas), así como métricas de caídas de servicio de terminales en salas. *(Actualmente no migrado a Databricks; alimenta el cubo de Analysis Services directamente).*
*   **Siebel (Club Codere España):** Programa de fidelización de apuestas deportivas en España (escaneo de boletos, asignación de puntos, redención por freebets y merchandising). *(No migrado a Databricks; consolidado en el cubo actual).*
*   **Yembet (Gembet):** Motor transaccional de apuestas online en México con retención en base de datos origen limitada a 3 días, requiriendo ingesta urgente hacia capas intermedias.

### 3.2.2. Almacenamiento de datos {#3.2.2.-almacenamiento-de-datos}

*   **Azure Data Lake Storage Gen2 (ADLS Gen2):** Repositorio principal de datos (`azdisprddatastorage` y `azdisweeumegastorage`), organizado en contenedores correspondientes a las capas Medallion: `Landing`, `Bronze`, `Silver`, `Silver Staging` y `Gold`.
*   **Azure Synapse Analytical Storage:** Almacén de columnas sincronizado para analítica sobre Cosmos DB.
*   **Azure Log Analytics / Unity Catalog:** Monitorización y almacenamiento de trazas de ejecución de pipelines.

### 3.2.3. Ingesta de datos y capa Landing {#3.2.3.-ingesta-de-datos-y-capa-landing}

La ingesta de datos en el ecosistema actual de Codere combina servicios gestionados en la nube con ejecuciones directas de cómputo Spark y componentes legacy:

*   **Herramientas de Ingesta (y rol de la capa Landing):**
    *   **Azure Data Factory (ADF):** Herramienta central de orquestación y copia de datos utilizada para extraer periódicamente la información desde fuentes transaccionales estructuradas (on-premise y cloud) y volcarla en formato crudo hacia el Data Lake (ADLS Gen2).
    *   **Jobs y Notebooks de Azure Databricks (Ingesta y gestión de Landing):**
        *   *Rol de la capa Landing:* Zona de aterrizaje intermedia dentro del Data Lake (ADLS Gen2) dedicada a recibir ficheros externos de negocio antes de su procesamiento analítico.
        *   *Mecanismo de ingesta:* En diversos flujos de integración, en lugar de utilizar ADF, se emplean jobs y notebooks propios de Databricks para conectarse a los repositorios origen, descargar los ficheros y depositarlos en la capa Landing. Posteriormente, otros procesos de Databricks leen dicha capa Landing para transformar y promocionar los datos hacia las capas Bronze y Silver.
    *   **SQL Server Integration Services (SSIS):** Herramienta de integración legacy utilizada para orquestar la ingesta y transformación periódica de sistemas que no fueron migrados a Databricks (Customer Service / CSS y Siebel / Club Codere España) hacia bases de datos intermedias y el cubo de Analysis Services.
    *   **Azure Synapse Serverless (Funciones de Consulta / Ingesta):** Empleado para consultar directamente el dato crudo transaccional y los saldos de clientes almacenados en Azure Cosmos DB (Wallet) hacia las capas analíticas.

*   **Mecanismos de Conectividad:**
    *   **Self-Hosted Integration Runtime (SHIR):** Agente de ejecución híbrido instalado en la infraestructura on-premise de Codere para permitir a Azure Data Factory comunicarse de forma segura con bases de datos locales (SQL Server, Oracle) sorteando restricciones de red y firewalls corporativos.
    *   **Conectores JDBC / ODBC:** Conexiones directas a motores de bases de datos relacionales transaccionales (ej. sistemas de salas como Querétaro Wigos/Smac, microservicios de BGT y MySQL/MariaDB de Yembet).
    *   **Lakehouse Federation (Databricks):** Mecanismo de federación integrado en Databricks para consultar directamente tablas en orígenes relacionales externos sin necesidad de realizar una extracción masiva previa.
    *   **Protocolo SFTP (Secure File Transfer Protocol):** Conexiones seguras y programadas para la transferencia de ficheros planos desde servidores externos (ej. plataforma Mexos).
    *   **Rutas de Red Compartidas (SMB / CIFS / UNC):** Conexión a carpetas compartidas internas donde equipos operacionales depositan periódicamente ficheros de negocio.
    *   **Conectores Nube de Azure Blob Storage / Storage Accounts:** Acceso nativo mediante credenciales gestionadas o SAS tokens a contenedores cloud de almacenamiento para la recepción de ficheros.
    *   **APIs REST y Web Services:** Consumo de endpoints HTTPS para la integración con servicios web transaccionales (ej. Wallet / saldos de jugadores, APIs de apuestas de Playtech y Yembet).

### 3.2.4. Procesamiento y transformación {#3.2.4.-procesamiento-y-transformación}

En esta sección se evalúan los motores de cómputo, frameworks, lenguajes de programación y paradigmas de procesamiento aplicados para limpiar, normalizar y enriquecer los datos a lo largo de las capas Medallion.

*   **Frameworks y Herramientas:**
    *   **Azure Databricks (Apache Spark):** Motor central de procesamiento distribuido que ejecuta aproximadamente el **70% de la carga analítica** de Apuestas Deportivas. En Databricks opera el framework de desarrollo propio de Codere, que estandariza las operaciones de transformación a través de las capas Bronze, Silver, Silver Staging y Gold.
    *   **SQL Server Integration Services (SSIS):** Herramienta de integración legacy utilizada para el **30% restante de la carga analítica**, encargada del procesamiento y carga de los módulos de Customer Service (CSS) y Siebel (Club Codere España) hacia bases de datos intermedias y el cubo de Analysis Services.
    *   **Azure Synapse Serverless SQL / Stored Procedures en SQL Server:** Motores relacionales complementarios utilizados para consultas ad-hoc, funciones de lectura sobre Cosmos DB y ejecución de procedimientos almacenados en la capa del Data Warehouse legacy.

*   **Lenguajes y Paradigmas:**
    *   **Lenguajes de Programación y Consulta:**
        *   **Python (PySpark):** Es el lenguaje predominante y vertebrador de la plataforma moderna (70% del ecosistema). Todo el código de transformación y lógica de negocio en Azure Databricks está implementado en Python sobre las APIs de PySpark (DataFrames y Spark SQL), estructurado en módulos orientados a objetos dentro de la carpeta `src/python/` de los repositorios (`core.rep_bgt`, `core.rep_dyn_online`, `core.rep_playtech_online`, `core.master_data`).
        *   **SQL (Spark SQL / Transact-SQL):** Utilizado de forma extensiva en transformaciones relacionales, scripts de soporte (`src/sql/` en `core.rep_bgt`), vistas analíticas y procedimientos almacenados en SQL Server para la preparación de datos y tablas de la capa Gold.
        *   **DAX (Data Analysis Expressions):** Lenguaje analítico empleado en el Cubo de Producto (Analysis Services / Microsoft Fabric F64) para la formulación de todas las medidas calculadas, agregaciones temporales (YTD), ratios de rentabilidad y métricas de negocio auditadas bajo normativa SOX.
        *   **Expresiones SSIS / C# (.NET):** Lenguajes empleados en la lógica procedimental interna de los paquetes de Integration Services legacy (`.dtsx`).
        *   **YAML y JSON:** Lenguajes declarativos utilizados para la definición de Databricks Asset Bundles (`databricks.yml`, `pipeline-notebooks.yml`, `clusters.yml`, `connections.yml`), metadatos de despliegue y orquestaciones.
    *   **Paradigmas de Procesamiento y Arquitectura:**
        *   **Paradigma ELT (Extract, Load, Transform) en Databricks vs. ETL en Legacy:**
            *   *Enfoque ELT (Moderno):* En la plataforma de Databricks, los datos se extraen de las fuentes transaccionales y se cargan primero en crudo en el Data Lake (*Landing* y *Bronze*). Posteriormente, las transformaciones, tipados, depuraciones y agregaciones se realizan dentro del propio motor de cómputo Spark hacia *Silver*, *Silver Staging* y *Gold*.
            *   *Enfoque ETL (Legacy):* En los flujos gestionados por SSIS, los datos son extraídos, transformados en memoria dentro del servidor de integración de SQL Server y cargados finalmente en el Data Warehouse.
        *   **Procesamiento Batch y Micro-batch:**
            *   Toda la arquitectura analítica opera bajo el paradigma de **lotes (Batch y Micro-batch)**; no existen pipelines de procesamiento continuo en streaming en esta fase.
            *   Las frecuencias de ejecución están parametrizadas en ventanas de micro-batch (intervalos de cada 15 minutos para ciertas ingestas críticas), cargas horarias y procesos batch nocturnos diarios para el cierre contable, cuadre de saldos de clientes y consolidación del Cubo de Producto.
        *   **Paradigma Medallion Extendido con Capa Intermedia Técnica (Silver Staging):**
            *   Progresión estructurada del refinamiento del dato: *Bronze* (Raw) $\rightarrow$ *Silver* (Consolidated) $\rightarrow$ *Silver Staging* (Technical Staging / Historical Recalculations) $\rightarrow$ *Gold* (Business Dimensional Model).
            *   *Silver Staging* representa un paradigma diferenciador en Codere: actúa como buffer técnico para gestionar cambios temporales, recálculos incrementales y regeneración de históricos sin requerir recargas completas desde Bronze.
        *   **Estandarización y Modularidad mediante Framework Propio:**
            *   El framework corporativo en Python encapsula en clases reutilizables la lógica común de lectura y escritura optimizada sobre Delta Lake, desduplicación de registros, control de esquemas y monitorización de logs hacia Unity Catalog y Grafana.

*   **Observaciones y Diagnóstico:**
    *   El fuerte acoplamiento del framework de desarrollo actual a PySpark y Delta Lake requiere que en GCP la estrategia de migración inicial adopte **Dataproc / Dataproc Serverless** para mantener la paridad del código y acelerar el *lift & shift*.
    *   La presencia de lógica en paquetes SSIS y procedimientos almacenados T-SQL para el 30% legacy representa una deuda técnica que debe ser abordada en el plan de migración y comisionamiento para evitar silos analíticos en la plataforma objetivo.

### 3.2.5. Orquestación y automatización {#3.2.5.-orquestación-y-automatización}

La orquestación de la plataforma actual combina orquestadores cloud modernos con componentes procedimentales y herramientas legacy:

*   **Databricks Workflows y Jobs (`core.workflows`):**
    *   **Orquestación Multietapa de Procesamiento:** Los jobs de Databricks actúan como el motor de orquestación central para el 70% del ecosistema de apuestas ya migrado. Estos workflows (`org_wf_*`, alojados y versionados en el repositorio `core.workflows`) coordinan de forma secuencial y dependiente el paso entre capas Medallion:
        *   *Landing a Bronze:* Ingesta y particionamiento crudo de orígenes transaccionales.
        *   *Bronze a Silver:* Ejecución de pipelines basados en el framework PySpark para limpieza, tipado y desduplicación por fuente (ej. microservicios de BGT, Dynamics, Playtech).
        *   *Silver a Silver Staging y Gold:* Orquestación de transformaciones complejas en `core.master_data` para alimentar las dimensiones corporativas y tablas de hechos finales.
    *   **Ejecución de Procesos de Ingesta a Landing:** Determinados jobs y notebooks de Databricks se encargan directamente de ejecutar la extracción y descarga de ficheros de negocio desde orígenes externos (carpetas compartidas de red, servidores SFTP y Azure Blob Storage) depositándolos en el contenedor *Landing* del Data Lake, funcionando en paralelo o como alternativa a Azure Data Factory (ADF).
    *   **Sustitución Progresiva de Paquetes SSIS:** Los jobs de Databricks (ej. workflows de `BGT Victoria Betting Service`, `BGT Victoria Bonus Service`, `wf_org_codere_id`, etc.) constituyen el sustituto directo de la orquestación legacy que históricamente realizaban los paquetes SSIS de SQL Server.
    *   **Coexistencia y Delimitación de Jobs en el Workspace (`BX-DBD-CORE`):** En el workspace corporativo de Databricks conviven los jobs de Apuestas Deportivas con flujos de trabajo de otros proyectos y geografías de Codere (como el proyecto Olim, o pipelines específicos de Colombia, Panamá y Uruguay). Durante la migración a GCP, es fundamental aislar los workflows asociados a `core.workflows` para migrar exclusivamente el perímetro de apuestas a Cloud Composer / Apache Airflow.
*   **SQL Server Agent y Paquetes SSIS Legacy (30% de la carga analítica):**
    *   Los módulos que no fueron migrados a Databricks (Customer Service / CSS y Siebel / Club Codere España) continúan dependiendo de paquetes SSIS ejecutados de forma programada en SQL Server. Estos flujos alimentan tablas intermedias y cargan directamente el cubo de Analysis Services, requiriendo un plan de comisionamiento y reemplazo en GCP.
*   **Automatización de Despliegues (CI/CD con Azure DevOps):**
    *   Pipelines automatizados de Azure DevOps asociados al proyecto `datacore` para compilar, validar y desplegar definiciones de Databricks Asset Bundles (`databricks.yml`, `pipeline-notebooks.yml`), clusters y notebooks a través de los entornos de Desarrollo, Calidad (QA) y Producción.

*   **Observaciones y Diagnóstico:**
    *   **Fragmentación y Dualidad en la Orquestación:** Existe una clara división operativa entre dos motores de orquestación totalmente desacoplados: Databricks Workflows para el 70% del procesamiento analítico moderno y SQL Server Agent / SSIS para el 30% legacy. Esta falta de un orquestador centralizado impide tener una visión unificada del estado de los procesos y dificulta la sincronización previa a la recarga del Cubo de Producto en Analysis Services / Power BI.
    *   **Solapamiento Funcional en Ingesta (ADF vs. Databricks Jobs):** Aunque formalmente Azure Data Factory está concebido como la herramienta de extracción e ingesta, en la práctica existen jobs y notebooks de Databricks que asumen directamente la conexión y descarga de ficheros externos hacia la capa *Landing*, dispersando la lógica de ingesta entre dos plataformas tecnológicas distintas.
    *   **Dificultad de Delimitación en el Workspace de Databricks (`BX-DBD-CORE`):** En el workspace corporativo actual coexisten pipelines de Apuestas Deportivas con flujos de otras unidades de negocio y geografías (proyecto Olim, Colombia, Panamá, Uruguay). La ausencia de separación a nivel de workspace exige un esfuerzo de filtrado e ingeniería inversa para aislar únicamente los workflows definidos en `core.workflows` aplicables a esta migración.
    *   **Acoplamiento y Costes Fijos de Orquestación:** La orquestación actual depende de clústeres de Databricks configurados mediante Databricks Asset Bundles que permanecen activos o generan sobrecostes por tiempos de arranque y mantenimiento de infraestructura dedicada, en contraste con modelos elásticos o bajo demanda.
    *   **Ausencia de Documentación de Dependencias Cruzadas:** No se dispone de un mapa formal de dependencias y tiempos de finalización entre los jobs de Databricks y los paquetes SSIS legacy, lo que obliga al equipo de migración a inferir los árboles de precedencia a partir del código fuente.
    *   **Recomendación de Convergencia en Cloud Composer (Airflow):** El diagnóstico evidencia la necesidad imperativa de unificar toda la capa de control en GCP bajo un único orquestador empresarial como **Google Cloud Composer (Apache Airflow)**. Esto permitirá estructurar DAGs completos con gestión de dependencias entre ingestas (Cloud Run / Storage), procesamiento (Dataproc) y transformaciones finales (BigQuery), asegurando monitorización centralizada, reintentos automáticos y trazabilidad de extremo a extremo.

### 3.2.5.1. Inventario y Clasificación de Jobs de Databricks por Repositorio {#3.2.5.1.-inventario-y-clasificación-de-jobs-de-databricks-por-repositorio}

El ecosistema analítico de Databricks en Codere no opera con jobs aislados, sino a través de una red estructurada de **Workflows parametrizados** definidos como código (IaC) mediante Databricks Asset Bundles (`databricks.yml`, `pipeline-notebooks.yml`, `clusters.yml`).

#### A. Estándares y Patrones de Ejecución de Jobs

1. **Nomenclatura Canónica:**
   Todos los workflows de ingesta y estandarización siguen la convención estándar:
   $$\mathbf{wf\_[CAPA]\_[ORIGEN]\_[BBDD]\_[TABLA]}$$
   *Donde:*
   * `wf`: Prefijo obligatorio que identifica el workflow.
   * `CAPA`: `raw` (Bronze / Landing) o `stnd` (Silver / Curated).
   * `ORIGEN`: Sistema o fuente emisora (`codereid`, `bgt`, `caba`, `playtech`, `siebel`, `wigos`, etc.).
   * `BBDD`: Base de datos de origen (ej. `cdrid_mscrm`, `bettingservice`, `paymentservice`, `aux_cdrid`, `playtechmx`).
   * `TABLA`: Nombre físico de la tabla o entidad procesada.
   * *Ejemplos reales:* `wf_raw_bgt_victoria_bettingservice_bets`, `wf_stnd_codereid_cdrid_mscrm_accountbase`.

2. **Arquitectura del Workflow Patrón (`wf_main_*`):**
   Los pipelines principales coordinan la ejecución secuencial de dos etapas dependientes:
   * **Fase 1 (`wf_raw_*` - Ingesta Bronze / Raw):**
     * **Task `Monitoring` (Control de Lag AG):** Proceso específico para fuentes Dynamics CRM (CodereID y CABA). Consulta la tabla `[Monitoring].[dbo].[ControlRepLagAG]` en la réplica de base de datos para verificar la salud del grupo de disponibilidad AlwaysOn. **Regla de corte estricta:** Si `EstimatedDataLoss >= 15 minutos` (lag superior a 15 min), el pipeline aborta la ejecución para garantizar que no se procese información desactualizada o inconsistente.
     * **Task `check_mode_raw`:** Consulta la tabla `config.load_checkpoint` (gestionada mediante `core.library`) para comprobar si existe punto de control o si la tabla destino está vacía, conmutando automáticamente entre `Full` e `Incremental`.
     * **Task `incremental_raw_iteration`:** Notebook "padre" que ejecuta la extracción e ingesta, gobernado por los parámetros `DATE_INI`, `DATE_FIN` y `MODE` (`ByDate` para recargas puntuales o `Full` para reescritura completa).
   * **Fase 2 (`wf_stnd_*` - Estandarización Silver / Curated):**
     * **Task `check_mode_stnd`:** Comprobación del estado y esquema en la capa estandarizada.
     * **Task `incremental_stnd_iteration`:** Notebook de estandarización, aplicación de tipado estricto, saneamiento y deduplicación Delta.

3. **Patrón de Carga Masiva por Bloques (`Pipeline By Block`):**
   Para optimizar la ingesta de tablas transaccionales de alta volumetría (como transacciones de juego de casino o tickets de apuestas), se implementa un sub-pipeline concurrente que evita saturar la memoria del clúster:
   * **Task `generate_ranges_dates`:** Genera dinámicamente un arreglo JSON de bloques temporales a partir de las fechas mínima y máxima registradas y el volumen total de filas de la tabla fuente.
   * **Task `For_Each`:** Itera en paralelo ejecutando de forma concurrente el notebook padre para cada bloque temporal.
   * **Task `update_checkpoint_table_stnd`:** Se ejecuta una vez completados todos los bloques con éxito para registrar el nuevo checkpoint. Se realiza fuera del bucle para prevenir condiciones de carrera y bloqueos de concurrencia en Delta Lake.

---

#### B. Clasificación e Inventario Detallado de Jobs por Repositorio

A continuación se detalla el inventario exhaustivo de los jobs y workflows más críticos estructurados por repositorio en tablas estandarizadas, especificando nombre técnico, capa Medallion, frecuencia de ejecución, modo de carga, tablas procesadas y las reglas de negocio técnicas aplicadas:

##### 1. Repositorio `core.rep_dyn_online` (Microsoft Dynamics CRM / CodereID & CABA)
Centraliza la ingesta de las entidades de Dynamics CRM desde réplicas transaccionales para España, México, Colombia, Panamá y Argentina (CABA).

| Workflow / Job Técnico | Capa Medallion | Frecuencia / SLA | Mecanismo de Carga | Entidades / Tablas Clave | Lógica de Negocio y Reglas Técnicas |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `wf_main_codereid_cdrid_mscrm_contactbase` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`load_checkpoint`) | `contactbase` | Maestro de jugadores: demografía, estados de cuenta, límites de depósito, verificación documental y autoexclusiones. |
| `wf_main_codereid_cdrid_mscrm_accountbase` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`load_checkpoint`) | `accountbase` | Cuentas financieras de jugador: saldo, estado regulatorio y parámetros de perfil transaccional. |
| `wf_main_codereid_cdrid_mscrm_cdr_gametransactionbase` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | **Carga por Bloques (By Block)** | `cdr_gametransactionbase` | Transacciones atómicas de juego de casino online. Paralelización concurrente mediante particionamiento dinámico de rangos de fechas (`generate_ranges_dates`). |
| `wf_main_codereid_cdrid_mscrm_cdr_gametransaction1base` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | **Carga por Bloques (By Block)** | `cdr_gametransaction1base` | Partición 1 de transacciones de juego de casino de alto volumen. |
| `wf_main_codereid_cdrid_mscrm_cdr_gametransaction2base` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | **Carga por Bloques (By Block)** | `cdr_gametransaction2base` | Partición 2 de transacciones de juego de casino. |
| `wf_main_codereid_cdrid_mscrm_cdr_gametransaction3base` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | **Carga por Bloques (By Block)** | `cdr_gametransaction3base` | Partición 3 de transacciones de juego de casino. |
| `wf_silver_codereid_cdrid_mscrm_cdr_gamesessionbase` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental | `cdr_gamesessionbase` | Sesiones de casino: duración, balance inicial/final, importes apostados y ganados. |
| `wf_silver_codereid_cdrid_mscrm_cdr_transactionbase` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental | `cdr_transactionbase` | Transacciones monetarias de depósito y retirada por pasarela y método de pago. |
| `wf_silver_codereid_cdrid_mscrm_cdr_bettingactivitybase` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental | `cdr_bettingactivitybase` | Registro transaccional de actividad de apuestas deportivas online. |
| `wf_silver_codereid_cdrid_mscrm_cdr_logintracebase` | Bronze $\rightarrow$ Silver | Horaria | Incremental | `cdr_logintracebase` | Trazabilidad de accesos, IP, canal y sesiones de conexión de usuarios. |
| `wf_silver_codereid_cdrid_mscrm_cdr_userbonusbase` | Bronze $\rightarrow$ Silver | Horaria | Incremental | `cdr_userbonusbase` | Concesión, saldo activo, caducidad y consumo de bonos de usuario. |
| `wf_silver_codereid_cdrid_mscrm_cdr_limitchangesbase` | Bronze $\rightarrow$ Silver | Diaria nocturna | Incremental | `cdr_limitchangesbase` | Registro regulatorio de solicitudes de modificación de límites de juego responsable. |
| `wf_orch_caba_mscrm_main` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental / Por Bloques | `caba_mscrm.*` | Réplica de los flujos de Dynamics para la jurisdicción de Argentina CABA (`dv_lhf_caba_mscrm`) con monitoreo de lag independiente. |
| `wf_orch_codereid_playtechmx` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental | `playtechmx.*` | Tablas bridge y de enlace de cuentas para la operación de México (`dv_lhf_codereid_playtechmx`). |

##### 2. Repositorio `core.rep_bgt` (Apuestas Deportivas Retail — BGT Madrid, Valencia, Victoria, Viena)
Cubre las operaciones presenciales en terminales físicas de apuestas para Madrid, Valencia, Victoria y Viena (~240 jobs en total).

| Workflow / Job Técnico | Capa Medallion | Frecuencia / SLA | Mecanismo de Carga | Entidades / Tablas Clave | Lógica de Negocio y Reglas Técnicas |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `wf_orch_incr_bgt_{site}_bettingservice_tickets` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`Update_Log`) | `BettingService.BetTickets` | Ingesta de tickets de apuesta retail vía `dbo.Update_Log_Notifications` con checkpoint `LastLoadedIncrementId`. |
| `wf_orch_incr_bgt_{site}_bettingservice_bets` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`Update_Log`) | `BettingService.Bets` | Ingesta de apuestas asociadas a tickets con cuotas iniciales y tipos. |
| `wf_orch_incr_bgt_{site}_bettingservice_legs` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`Update_Log`) | `BettingService.BetLegs` | Ingesta de selecciones o patas individuales de apuestas combinadas y simples. |
| `wf_orch_incr_bgt_{site}_bettingservice_results` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`Update_Log`) | `BettingService.BetResults` | Resultados deportivos liquidados para determinación de premios y liquidación. |
| `wf_orch_incr_bgt_{site}_bettingservice_properties` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`Update_Log`) | `BetTicketProperties`, `BetResultProperties` | Metadatos y propiedades extendidas de boletos y selecciones. |
| `wf_orch_incr_bgt_{site}_paymentservice_transactions`| Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`Update_Log`) | `PaymentService.Transactions` | Flujos de caja de terminales SST/TILL, pagos de boletos, depósitos y arqueos. |
| `wf_orch_incr_bgt_{site}_paymentservice_journal` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | Incremental (`Update_Log`) | `PaymentService.JournalEntries`| Asientos contables y movimientos monetarios de terminales físicas. |
| `wf_orch_incr_bgt_{site}_userservice_annotations` | Bronze $\rightarrow$ Silver | Horaria | Incremental (`Update_Log`) | `UserService.UMParameterValues`, `DictionaryEntries` | Extracción de anotaciones y parámetros de nodos de sala (clave `ticketview.ticket.NodeAnnotation`). |
| `wf_orch_incr_bgt_{site}_bonusservice` | Bronze $\rightarrow$ Silver | Horaria | Incremental (`Update_Log`) | `BonusService.Bonuses`, `BonusVouchers` | Gestión de promociones, vouchers, freebets y bonificaciones retail. |
| `wf_silver_bgt_{site}_sports_shop_transactions` | Silver | Horaria | Micro-batch / Deduplicación | `sports_shop_*` | Consolidación de transacciones de tienda y cuadres de caja por terminal físico en salas. |
| `wf_silver_bgt_viena_cube_append` | Bronze $\rightarrow$ Silver | Diaria / Batch | **APPEND continuo** | `CODERE.sp_GetCubeData_V7` | Ingesta de datos de apuestas internacionales de BGT Viena ejecutando Stored Procedure en `OLAP_P_CONSOLIDATED_CODERE` con checkpoint en `etl_lastchange` (sin MERGE). |

##### 3. Repositorio `core.rep_playtech_online` (Playtech Casino Online México y GenBet API)
Gestiona la ingesta de casino online para México (~69 tablas MySQL DER) y la ingesta por API HTTP de apuestas web.

| Workflow / Job Técnico | Capa Medallion | Frecuencia / SLA | Mecanismo de Carga | Entidades / Tablas Clave | Lógica de Negocio y Reglas Técnicas |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `wf_main_playtech_coderemex_walletgameactionfacts` | Bronze $\rightarrow$ Silver | Batch diario | **Carga por Bloques (JDBC)** | `walletgameactionfacts` | Transacciones atómicas de juego de casino (apuesta, ganancia, jackpot). Particionamiento temporal por `der_update_time`. |
| `wf_main_playtech_coderemex_walletactionfacts` | Bronze $\rightarrow$ Silver | Horario | Incremental JDBC | `walletactionfacts` | Movimientos monetarios y cambios de saldo en la billetera online. |
| `wf_main_playtech_coderemex_player_decrypted` | Bronze $\rightarrow$ Silver | Diario | Incremental JDBC (`syncdate`) | `player_decrypted` | **Datos PII:** Identificadores fiscales, pasaportes y DNI descifrados de jugadores. |
| `wf_main_playtech_coderemex_player_personal` | Bronze $\rightarrow$ Silver | Diario | Incremental JDBC (`syncdate`) | `player_personal` | **Datos PII:** Nombres, apellidos, direcciones y datos personales de contacto. |
| `wf_main_playtech_coderemex_playerloginsessions` | Bronze $\rightarrow$ Silver | Horario | Incremental JDBC | `playerloginsessions` | Trazabilidad de sesiones web y app de jugadores (IP, canal, dispositivo). |
| `wf_main_playtech_coderemex_paymentrequests` | Bronze $\rightarrow$ Silver | Horario | Incremental JDBC | `paymentrequests`, `playerpayments` | Solicitudes y órdenes de cobro y depósito de jugadores online. |
| `wf_main_playtech_coderemex_games_catalog` | Bronze $\rightarrow$ Silver | Diario | Full Overwrite / Deduplicado | `games`, `gamelist` | Catálogo maestro de juegos de casino Playtech (slots, ruleta, mesas). |
| `wf_orch_incr_playtech_genbet_api` | Bronze $\rightarrow$ Silver | 15 min (micro-batch) | REST API (HTTP) | Endpoints GenBet | Ingesta de apuestas deportivas web México: `placed_bets`, `settled_bets`, `resettled_bets`, `campaigns`, `bonus_*`. |

##### 4. Repositorios `core.rep_siebel_retail` y `core.rep_wigos` (Gestión de Salas y Máquinas LatAm)
Gobiernan la operativa de salones de juego, máquinas y fidelización presencial en España, Panamá y Argentina.

| Workflow / Job Técnico | Capa Medallion | Frecuencia / SLA | Mecanismo de Carga | Entidades / Tablas Clave | Lógica de Negocio y Reglas Técnicas |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `wf_siebel_retail_s_asset` | Bronze $\rightarrow$ Silver | Diaria nocturna | Incremental LHF (`LAST_UPD`) | `s_asset`, `s_asset_x` | Parque de máquinas y terminales instaladas en salas de juego para ESP, PAN y ARG. |
| `wf_siebel_retail_cx_asset_audit` | Bronze $\rightarrow$ Silver | Diaria nocturna | Incremental LHF (`LAST_UPD`) | `cx_asset_audit`, `s_asset_audit` | Historial de auditoría, modificaciones técnicas y cambios de estado en máquinas. |
| `wf_siebel_retail_s_srv_req` | Bronze $\rightarrow$ Silver | Diaria nocturna | Incremental LHF (`LAST_UPD`) | `s_srv_req` | Solicitudes de servicio técnico, traslados, mantenimientos e incidencias en salas. |
| `wf_siebel_retail_s_org_ext` | Bronze $\rightarrow$ Silver | Diaria nocturna | Incremental LHF (`LAST_UPD`) | `s_org_ext`, `maestroSalas01` | Estructura organizativa de salas de juego, salones, concesionarias y socios. |
| `wf_siebel_retail_s_contact` | Bronze $\rightarrow$ Silver | Diaria nocturna | Incremental LHF (`LAST_UPD`) | `s_contact`, `s_contact_x` | Titulares de salones, comerciales, recaudadores y empleados de salas. |
| `wf_wigos_play_sessions` | Bronze $\rightarrow$ Silver | Horaria | JDBC multi-site dinámico | `play_sessions` | Sesiones de juego en máquinas de salas Wigos (PAN y ARG) con deduplicación por ventana `ROW_NUMBER() = 1`. |
| `wf_wigos_account_terminals` | Bronze $\rightarrow$ Silver | Diaria nocturna | JDBC multi-site dinámico | `account`, `terminals` | Cuentas de jugadores y terminales de sala Wigos con resolución de IPs en runtime desde `silver_wigos.config.sites`. |

##### 5. Ecosistema de Slots / Producto (`dbx_rep_*`, `dbx_staging_products`, `dbx_gold_products`)
Estructura completamente desacoplada por país bajo el framework moderno `dbx_library` (config-driven):

| Workflow / Job Técnico | Capa Medallion | Frecuencia / SLA | Mecanismo de Carga | Entidades / Tablas Clave | Lógica de Negocio y Reglas Técnicas |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `wf_dbx_rep_betslots_icx_contadores` | Bronze $\rightarrow$ Silver | Diaria | Incremental por archivo | `/Volumes/.../contadores_*.parquet` | Ingesta de contadores de máquinas B en España; checkpoint basado en la fecha contenida en el nombre del fichero Parquet. |
| `wf_dbx_rep_betslots_crespo_recaudacion` | Bronze $\rightarrow$ Silver | Diaria | Incremental JDBC | `recaudaciones`, `param_maquinas` | Recaudaciones, contadores y parámetros técnicos de locales de hostelería Crespo. |
| `wf_dbx_staging_products_fct_sesion` | Silver Staging | Diaria | Multi-step Pipeline (6 pasos) | `silver_staging.ibm.fct_sesion` | Pipeline modular de 6 pasos intermedios para calcular sesiones y juego interconectado de máquinas SICCOD. |
| `wf_dbx_staging_products_dim_equipamiento` | Silver Staging | Diaria | Multi-step Pipeline (4 pasos SCD) | `silver_staging.ibm.dim_equipamiento` | Master de máquinas SICCOD con tracking de cambios históricos (SCD) y clasificación en local vs. almacén. |
| `wf_dbx_staging_products_fct_ingreso` | Silver Staging | Diaria | Multi-join / Agregación | `silver_staging.ibm.fct_ingreso` | Fact principal de ingresos y cálculo de liquidación de recaudación y reparto con socios. |
| `wf_dbx_gold_products_esp_full` | Gold Slots | Diaria nocturna | **Full Overwrite** | `gold_products.slots.*` (ESP) | Sobreescritura completa de 13 tablas Gold (`dim_slot_machine_esp`, `dim_partners_esp`, `fact_slot_revenue_esp`, etc.) con fecha de corte histórico al 2022-12-31. |
| `wf_dbx_gold_products_arg_scd2` | Gold Slots | Diaria nocturna | Incremental Upsert (SCD2) | `dim_slot_machine_hist_arg`, `dim_slot_machine_arg` | Historial SCD2 de periodos cerrados de máquinas en Argentina y snapshot actual, resolviendo duplicados de auditoría Siebel. |
| `wf_dbx_gold_products_ita_retardo` | Gold Slots | Diaria nocturna | Incremental con retardo legal | `dim_slot_machine_hist_ita`, `dim_slot_machine_ita` | Gestión de máquinas AWP y VLT en Italia aplicando ventana LAG y filtro regulatorio obligatorio `<= current_date - 3 días`. |
| `wf_dbx_gold_products_ury_sessions` | Gold Slots | Diaria nocturna | Incremental por timestamp | `fact_slot_session_ury` | Sesiones de máquinas en Uruguay derivadas de lecturas Bolt (`slotsbi`) mediante ventana analítica `LEAD(FechaHora)`. |

##### 6. Repositorio `core.master_data` (Staging Avanzado y Capa Gold Corporativa)
Transforma los datos estandarizados en los modelos dimensionales corporativos que alimentan el Cubo de Producto.

| Workflow / Job Técnico | Capa Medallion | Frecuencia / SLA | Mecanismo de Carga | Entidades / Tablas Clave | Lógica de Negocio y Reglas Técnicas |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `bgt_sport_bet_ticket` | Silver Staging | Horaria / Micro-batch | **Pipeline de 11 pasos** | `silver_staging.etl.bgt_sport_bet_ticket` | 11 pasos secuenciales para calcular combinatorias, marcas de freebets, payback, mejora tu premio, selecciones live y nodo reasignado. |
| `aux_node_customercard` | Silver Staging | Diaria nocturna | Multi-join con ventana | `silver_staging.etl.aux_node_customercard` | Cruza nodos BGT, primera vinculación en Dynamics CRM (`min(CreatedOn)`) y deduplicación de Siebel (`ROW_NUMBER() = 1`). |
| `mapping_bgt_genbet_games` | Silver Staging | Diaria nocturna | Incremental con CDC `hashcode` | `silver_staging.bgt.mapping_bgt_genbet_games`| Homologación BGT-Genbet parseando `mkt_%` a `BIGINT` sobre `dimgameresults` de Viena. |
| `wf_orch_gold_products_dim` | Gold Dimensions | Diaria nocturna | **Pipeline Serial Encadenado** | `gold_products.sportbook.dim_*` | Orquestador de dimensiones Gold con precedencia estricta: `systems` $\rightarrow$ `license` $\rightarrow$ `thirdparties` $\rightarrow$ `partnership` $\rightarrow$ `geography` $\rightarrow$ `hall` $\rightarrow$ `terminals` $\rightarrow$ `customercard` $\rightarrow$ `customer` $\rightarrow$ `nodes`. |
| `wf_orch_gold_products_facts` | Gold Facts | Diaria nocturna | Paralelo dependiente | `gold_products.sportbook.fact_*` | Orquestación de hechos: transacciones de tienda por país, tickets de apuesta (5 fases con 4 checkpoints), balances de tarjetas y terminales. |
| `wf_orch_gold_online_dim_customer` | Gold Online | 15 min / Diaria | Incremental MERGE | `enrch_products.online.dim_customer` | Master de clientes online: UNION de 3 fuentes, borrado lógico (`client_status='Eliminado'`), split por cambio de licencia y sentinels `id=0`. |
| `wf_orch_gold_online_casino_sessions` | Gold Online | Horaria / Diaria | Incremental MERGE | `casino_game_sessions_{country}` | Sesiones de juego de casino online con atribución de nodos por jurisdicción histórica. |

##### 7. Repositorio `core.master_data` (Migración Histórica ONE-TIME LHF $\rightarrow$ Delta)
Subproceso no programado en flujos recurrentes, dedicado al traspaso histórico inicial de dimensiones corporativas.

| Workflow / Notebook Técnico | Capa Medallion | Frecuencia / SLA | Mecanismo de Carga | Entidades / Tablas Clave | Lógica de Negocio y Reglas Técnicas |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `orchestrator_migrations` | LHF $\rightarrow$ Gold | Manual / Ad-hoc | **Secuencial One-Time** | 30+ dimensiones corporativas | Orquestador de 30+ notebooks (`migration_XX_*.py`) con gestión de errores, reintentos y skips (`SKIP_NOTEBOOKS`). |
| `migration_01_geography` | LHF $\rightarrow$ Gold | Carga inicial única | `INSERT ... WHERE NOT EXISTS` | `dim_geography` | Migración de geografía desde `dimensiones.geografia` preservando IDs originales. |
| `migration_02_license` | LHF $\rightarrow$ Gold | Carga inicial única | `INSERT ... WHERE NOT EXISTS` | `dim_license` | Migración de licencias desde `dimensiones.partner`. |
| `migration_03_hall` | LHF $\rightarrow$ Gold | Carga inicial única | `INSERT ... WHERE NOT EXISTS` | `dim_hall` | Migración de 50 campos de salas desde `dimensiones.sala`. |
| `migration_06_customer` | LHF $\rightarrow$ Gold | Carga inicial única | `INSERT ... WHERE NOT EXISTS` | `dim_customer` | Carga de ~150 campos históricos de clientes desde `dimensiones.Contacto`. |
| `migration_30_league` | LHF $\rightarrow$ Gold | Carga inicial única | `INSERT ... WHERE NOT EXISTS` | `dim_league` | Migración de ligas desde `dimensiones.ligas` con inserción condicional (sin MERGE por columna IDENTITY). |
| `migration_34_events` | LHF $\rightarrow$ Gold | Carga inicial única | `INSERT ... WHERE NOT EXISTS` | `dim_events` | Migración de eventos deportivos desde `dimensiones.eventos`. |

---

#### C. Resumen Métrico de Complejidad de Jobs

| Dominio Funcional | Repositorios Involucrados | Volumen Estimado de Jobs | Complejidad de Orquestación |
| :--- | :--- | :---: | :--- |
| **Apuestas Retail (BGT)** | `core.rep_bgt`, `core.master_data` | ~240 | Muy Alta (múltiples bases de datos, Update_Log, SP en Viena, 11 pasos de staging). |
| **Casino y Apuestas Online** | `core.rep_dyn_online`, `core.rep_playtech_online` | ~125 | Alta (control de Lag AG de réplicas < 15 min, cargas por bloques, APIs REST). |
| **Gestión de Salas LatAm** | `core.rep_siebel_retail`, `core.rep_wigos` | ~60 | Media-Alta (dependencia de LHF en Siebel e IPs dinámicas en Wigos). |
| **Slots / Producto Presencial** | `dbx_rep_*`, `dbx_staging_products`, `dbx_gold_products` | ~110 | Alta (SCD2 en Arg e Ita, 60 tablas staging en España, retardo regulatorio en Italia). |
| **Dimensiones y Hechos Gold** | `core.master_data`, `core.workflows` | ~45 | Crítica (árboles de precedencia seriales, inmutabilidad de métricas auditadas SOX). |
| **Total Plataforma** | **10 repositorios Git** | **~580+ jobs** | **Debe converger unificadamente en Cloud Composer (Airflow).** |

### 3.2.6. Modelado y Arquitectura de datos {#3.2.6.-modelado-y-arquitectura-de-datos}

En esta sección se presenta el estudio de la organización lógica de la información, la estructura de capas implementada y los patrones de modelado que sustentan la plataforma de datos de Codere:

*   **Patrón de Arquitectura de Datos:**
    *   **Data Lakehouse Multicapa:** Arquitectura moderna implementada sobre **Azure Data Lake Storage Gen2 (ADLS Gen2)** y procesada mediante clústeres de **Azure Databricks** utilizando el formato columnar abierto **Delta Lake / Parquet**.
    *   Combina las capacidades transaccionales ACID, versionado (*time travel*) y gobernanza de un Data Warehouse con la escalabilidad y bajo coste de almacenamiento de objetos de un Data Lake.

*   **Estructura de Capas Implementada (Medallion Extendido):**
    La plataforma organiza los datos en cinco niveles secuenciales de refinamiento técnico y funcional:
    1.  **Capa Landing (Recepción / Staging de Entrada):**
        *   *Ubicación:* Directorios dedicados en ADLS Gen2 (`Landing`).
        *   *Función:* Zona de aterrizaje temporal para ficheros externos de negocio transferidos desde rutas compartidas (SMB/UNC), servidores SFTP externos (ej. Mexos) o contenedores de Azure Blob Storage.
        *   *Características:* Los datos se depositan en su formato original en bruto (CSV, JSON, texto) mediante canalizaciones de Azure Data Factory o jobs/notebooks propios de Databricks, sin aplicar transformaciones ni tipados antes de su ingesta estructurada.
    2.  **Capa Bronce (Bronze / Raw):**
        *   *Ubicación:* Tablas Delta en ADLS Gen2 (`azdisprddatastorage`, catálogos `v_bronze_*`).
        *   *Función:* Réplica cruda, inmutable e histórica de las tablas de los orígenes transaccionales.
        *   *Estructura modular en repositorios:*
            *   `core.rep_bgt`: Replicación de BGT estructurada por regiones geográficas (*Madrid, Valencia, Victoria, Viena*) y bases de datos de microservicios (*Betting Service, Bonus Service, Payment, User/Nodos, General Service de configuración, Pet Legs, Pet Tickets, Properties*).
            *   `core.rep_dyn_online`: Replicación de entidades de Microsoft Dynamics.
            *   `core.rep_playtech_online`: Replicación de tablas transaccionales de Playtech México.
        *   *Estandarización:* Se apoya en el framework corporativo PySpark para la lectura y escritura uniforme con control de esquemas.
    3.  **Capa Plata (Silver / Consolidated — Persistencia Histórica Operacional):**
        *   *Ubicación:* Tablas Delta estructuradas en ADLS Gen2.
        *   *Función:* Limpieza, saneamiento de nulos, tipificación estricta de datos, validación de integridad referencial y desduplicación por clave primaria.
        *   *Rol de Persistencia Histórica frente a Purgado en Origen (Minutas 21/09 y 25/09):* Como destacaron Ana Belén de la Morena y Pablo Martínez Aragón, esta capa actúa como depósito de persistencia de seguridad frente a fuentes transaccionales que no retienen históricos (ej. **Playtech / Yembet / Gembet** con ventana de purga a los **3 días** en su base de datos origen). Almacena el histórico consolidado con trazabilidad ABM (Altas, Bajas y Modificaciones) de modo que el negocio mantenga la visibilidad retrospectiva completa aunque el dato haya expirado y sido borrado de la base de datos operativa.
        *   *Alcance:* En esta capa culminan las canalizaciones de replicación de cada sistema fuente (`core.rep_*`), dejando los datos normalizados y homogéneos para su posterior combinación inter-orígenes.
    4.  **Capa Plata Staging (Silver Staging):**
        *   *Ubicación:* Capa técnica intermedia implementada dentro del repositorio central `core.master_data` (`src/python/`).
        *   *Función y Justificación Arquitectural:* Es un elemento diferenciador clave en la arquitectura de Codere (diseñado para sustituir la antigua capa "curated" de la versión 1.0). Actúa como buffer de cálculo intermedio para:
            *   Gestionar recálculos incrementales y actualizaciones tardías de transacciones.
            *   Regenerar y reconstruir históricos analíticos sin necesidad de reprocesar o recargar la capa Bronce completa desde los orígenes.
            *   Resolver transformaciones pesadas, enriquecimiento de entidades y cruces complejos antes de la persistencia final en la capa Oro.
    5.  **Capa Oro (Gold / Enriched / Dimensional):**
        *   *Ubicación:* Tablas y vistas finales en `core.master_data` (organizadas en módulos por geografía y producto: `esp/`, `mex/`, `pan/`, `arg/`, `ita/`, `ury/`).
        *   *Función:* Capa analítica de consumo final gobernada por lógica de negocio consolidada. Materializa el modelo dimensional corporativo que sustenta el Cubo de Producto y los proyectos downstream (liquidaciones financieras, cuadros de traders, reporting regulatorio SOX).
        *   *Componentes principales:*
            *   **Tablas Dimensionales (`dim_*`):** Dimensiones conformadas corporativas como `dim_client_*`, `dim_bank_hall_*`, `dim_hall_*`, `dim_machine_counter_*`, `dim_slot_machine_*`, `dim_partners_*`, `dim_slot_machine_commercial_*`, `dim_slot_machine_ownership_*`, etc.
            *   **Tablas de Hechos (`fact_*`):** Métricas transaccionales y de actividad como `fact_point_obtention_*`, `fact_point_redemption_*`, `fact_promotion_*`, `fact_terminals_*`, `fact_weekly_status_*`, `machine_counters_*`, apuestas tomadas, apuestas resueltas y movimientos de saldos.
            *   **Vistas Analíticas:** Vistas agregadas que integran hechos y dimensiones aplicando las reglas de corte temporal del bicalendario.

*   **Enfoque de Almacenamiento:**
    *   **Almacenamiento Físico:** Formato columnar abierto **Delta Lake / Parquet** sobre ADLS Gen2 con soporte nativo de metadatos, transacciones ACID y compactación.
    *   **Capa Semántica y Caché Analítica:** Exposición de los datos de la capa Gold hacia un modelo semántico tabular alojado en **Microsoft Analysis Services / Microsoft Fabric (capacidad F64)**, consumido en modo DirectQuery o Live Connection.

*   **Metodología de Modelado (Capa de Consumo):**
    *   **Modelo Dimensional de Kimball (Esquema en Estrella y Copo de Nieve):**
        *   *Tablas de Hechos (`fact_*`):* Granularidad atómica a nivel de transacción, ticket o balance diario de terminal/jugador, conteniendo métricas numéricas acumulables e identificadores foráneos.
        *   *Dimensiones Conformadas (`dim_*`):* Entidades maestras compartidas (jugadores, terminales, salas, socios, licencias, juegos) con jerarquías navegables.
        *   *Modelado de Bicalendario:* Dimensiones temporales duales integradas en el modelo para permitir el análisis y la agregación simultánea por **Calendario Local** (hora local del país) y **Calendario de Negocio** (jornada con desplazamiento de -7 horas para el cierre contable diario).
        *   *Modelado de Reparto de Tickets:* Hechos específicos que implementan la lógica de desglose proporcional (lineal o por cuota) del importe de cada ticket entre sus líneas individuales para la liquidación con proveedores y control de riesgo de traders.
    *   **Modelo Semántico Único Corporativo:** El diseño no fragmenta las tablas en esquemas independientes por filial; se implementa un modelo dimensional único que abarca todas las geografías de Codere, permitiendo la segmentación mediante filtros dimensionales geográficos.

*   **Observaciones y Diagnóstico:**
    *   **Fortaleza Estructural:** La segregación en cinco capas (Landing $\rightarrow$ Bronze $\rightarrow$ Silver $\rightarrow$ Silver Staging $\rightarrow$ Gold) proporciona una alta robustez operativa, permitiendo aislar fallos de ingesta y realizar reprocesos históricos en *Silver Staging* sin impactar en las réplicas crudas de *Bronze*.
    *   **Ruptura del Patrón en Módulos Legacy:** Módulos esenciales para el negocio como Customer Service (CSS) y Club Codere España no se procesan dentro de las capas Medallion de Databricks, sino que son cargados directamente mediante paquetes SSIS hacia bases de datos intermedias en SQL Server y de ahí al cubo, rompiendo la trazabilidad técnica unificada.
    *   **Proyección hacia GCP:** En Google Cloud Platform, esta estructura de capas se replicará directamente sobre **Cloud Storage (Landing y Bronze en Parquet)** y **BigQuery (Silver, Silver Staging y Gold en tablas nativas particionadas y clusterizadas)**, preservando íntegramente la metodología dimensional de Kimball y las definiciones de hechos y dimensiones existentes.

### 3.2.7. Computing y Networks {#3.2.7.-computing-y-networks}

*   **Conectividad Segura y VPN:**
    *   El acceso a Azure Databricks y recursos corporativos requiere conexión activa a la VPN de Codere con perfil gestionado por el Servicio de Atención al Usuario (SAU).
    *   En entornos locales o redes colaboradoras, los endpoints privados pueden requerir resolución específica de nombres o redirección en el archivo `hosts`.

### 3.2.8. Explotación de datos (BI & Reporting en Microsoft Fabric / Excel) {#3.2.8.-explotación-de-datos-(bi-&-reporting-en-microsoft-fabric-/-excel)}

*   **Alcance Funcional del Cubo de Producto:**
    El Cubo de Producto es el modelo semántico centralizado que consolida la capa Gold de Databricks y los módulos legacy, dando cobertura analítica a los siguientes dominios de negocio:

```
+-------------------------------------------------------------------------------------------------------+
|                                      CUBO DE PRODUCTO (CODERE)                                        |
+-------------------------------------------------------------------------------------------------------+
|  1. EJE RETAIL (Salas y Terminales Físicos)                                                           |
|     * Actividad de apuestas en sala por terminal, sala, socio/sociedad y licencia.                   |
|     * Métricas de caja: arqueo en sala, vales de caja (equivalente a efectivo), medios de pago        |
|       (efectivo, billetero, tarjeta Codere no nominativa).                                            |
|                                                                                                       |
|  2. EJE ONLINE (Apuestas Deportivas y Casino)                                                         |
|     * Apuestas deportivas web/app y transacciones de juegos de azar / casino (GGR / Gross Win).      |
|     * Trazabilidad transaccional de dinero: depósitos y retiradas con ciclo de estados.              |
|     * Cuadre diario de saldos: saldo inicial, saldo final y arqueo contable de balance del jugador.   |
|     * Casino Jackpot: transacciones de juego, premios, cancelaciones y contribuciones a jackpot común.|
|                                                                                                       |
|  3. REPARTO DISTRIBUIDO DE TICKETS                                                                    |
|     * Desglose de importes de ticket entre selecciones/líneas (distribución lineal o por pesos de     |
|       cuota/riesgo) para análisis de traders, exposición de mercado y liquidación con proveedores.    |
|                                                                                                       |
|  4. CUSTOMER SERVICE (CSS) Y CENTRALITA TELEFÓNICA                                                    |
|     * Incidencias y casos de soporte de clientes y soporte operativo IT.                              |
|     * Registro de llamadas de centralita telefónica.                                                  |
|     * Métricas de disponibilidad y cálculo de tiempo de caída de servicio en máquinas de salas.       |
|                                                                                                       |
|  5. ALERTAS OPERATIVAS EN TERMINALES                                                                  |
|     * Monitorización de alertados técnicos en máquinas de apuestas físicas integradas con Dynamics.   |
|                                                                                                       |
|  6. CLUB CODERE ESPAÑA (Fidelización)                                                                 |
|     * Escaneo de tickets, cálculo de puntos, asignación de promociones y redención (freebets,         |
|       merchandising, eventos deportivos). Exclusivo de apuestas deportivas retail y online.           |
|                                                                                                       |
|  7. MODELO DE BICALENDARIO INTEGRADO                                                                  |
|     * Calendario Local: Hora local de cada país, corte horario mínimo (24h locales).                  |
|     * Calendario de Negocio: Desplazamiento de -7 horas para cierre contable unificado (07:00 a 06:59).|
+-------------------------------------------------------------------------------------------------------+
|  MODELO SEMÁNTICO CORPORATIVO ÚNICO: Sin particionamiento por país ni owner. 190-200 usuarios de negocio|
+-------------------------------------------------------------------------------------------------------+
```

*   **Inmutabilidad de Métricas Auditadas (SOX):**
    *   Todas las medidas DAX (acumulados Year-to-Date, apuestas tomadas, resueltas, importes de premios, ratios de rentabilidad, etc.) están sujetas a auditoría regulatoria estricta. Sus identificadores y lógica matemática no pueden ser alterados durante la migración a GCP.

*   **Microsoft Fabric F64:**
    *   Codere ha consolidado su entorno de Business Intelligence en **Microsoft Fabric** con una capacidad **F64** (migrada desde una capacidad Power BI Premium P1).
    *   Los informes corporativos operan mediante conexiones DirectQuery / Live Connection al modelo semántico central o en modo importación programada.

*   **Consumo Amplio vía Microsoft Excel y DAX Studio:**
    *   Entre **190 y 200 usuarios de negocio** consumen el modelo tabular diariamente mediante tablas dinámicas de Excel y herramientas de consulta analítica como DAX Studio.

*   **Diseño para la Migración a GCP:**
    *   El almacenamiento y cálculo analítico residirá en **Google BigQuery**, alimentado por **Dataproc** y orquestado con **Cloud Composer (Airflow)**.
    *   Power BI / Fabric mantendrá el modelo semántico conectándose a BigQuery mediante su conector nativo (vía DirectQuery).
    *   **Coste de Network Egress:** Es prioritario dimensionar el tráfico de salida de red desde GCP hacia Azure (Fabric / Power BI) y clientes de usuario para evitar sobrecostes por egress de red en consultas masivas de negocio.

## 3.3. Análisis de flujos de datos {#3.3.-análisis-de-flujos-de-datos}

### 3.3.1. Patrones de ingesta y latencia {#3.3.1.-patrones-de-ingesta-y-latencia}

*   **Tipología de Cargas:** Predominio de patrones **batch y micro-batch** (cargas periódicas cada 15 minutos, cada hora y ejecuciones nocturnas diarias).
*   **Granularidad Temporal:** El nivel mínimo de agregación temporal en el Cubo de Producto es la hora, combinándose en vistas diarias, mensuales y acumulados anuales (YTD).

### 3.3.2. Trazabilidad y ciclo de vida (end-to-end) {#3.3.2.-trazabilidad-y-ciclo-de-vida-(end-to-end)}

1.  **Origen Transaccional:** Generación de eventos en BGT, Dynamics, Playtech, Cosmos DB y ficheros externos.
2.  **Aterrizaje en Landing:** Depósito inicial de ficheros externos en ADLS Gen2.
3.  **Bronze (Replicación):** Ingesta cruda orquestada por ADF / Databricks (`core.rep_*`).
4.  **Silver (Depuración):** Normalización y tipificación estandarizada.
5.  **Silver Staging (Consolidación Técnica):** Tratamiento de recálculos e históricos en `core.master_data`.
6.  **Gold (Modelo Dimensional):** Generación de tablas de hechos y dimensiones analíticas.
7.  **Serving Semántico:** Publicación en el Cubo de Producto para explotación transparente en Power BI Fabric F64 y Excel.

# **4\. Gobierno, seguridad y operaciones** {#4.-gobierno,-seguridad-y-operaciones}

## 4.1. Seguridad y Gestión de identidades (IAM) {#4.1.-seguridad-y-gestión-de-identidades-(iam)}

### 4.1.1. Análisis de roles y permisos {#4.1.1.-análisis-de-roles-y-permisos}

*   **Identidad Centralizada:** Gestión a través de Microsoft Entra ID (Azure AD) mediante grupos de seguridad por área funcional y geográfica.
*   **Segmentación en 3 Capas:**
    *   *Nivel Red:* Políticas y firewalls gestionados por Ciberseguridad.
    *   *Nivel Infraestructura:* Asignación de recursos y permisos cloud gestionados por Infraestructura.
    *   *Nivel Datos:* Acceso a catálogos, esquemas y tablas gestionado por el equipo de Data.
*   **Licenciamiento en Azure DevOps:** Los desarrolladores y evaluadores requieren asignación de licencia tipo *Basic* en Entra ID para acceder al proyecto `datacore` y sus repositorios Git.

### 4.1.2. Gestión de credenciales {#4.1.2.-gestión-de-credenciales}

*   **Acceso a BigQuery desde BI:** Para la arquitectura objetivo, se debe evitar la distribución de credenciales en ficheros JSON de Service Accounts a usuarios finales. El acceso debe resolverse a través de conectores autenticados vía IAM/OAuth o Service Accounts administradas centralizadamente dentro de Microsoft Fabric.

## 4.2. Organización de Recursos Cloud y Repositorios {#4.2.-organización-de-recursos-cloud-y-repositorios}

*   **Ecosistema Azure:** Agrupación de recursos en suscripciones dedicadas con control de accesos RBAC.
*   **Proyecto Git `datacore`:** Estructuración de repositorios por fuente (`core.rep_bgt`, `core.rep_dyn_online`, `core.rep_playtech_online`), datos maestros y capas analíticas (`core.master_data`), y orquestaciones (`core.workflows`).

## 4.3. Gobierno y Calidad del Dato {#4.3.-gobierno-y-calidad-del-dato}

### 4.3.1. Catálogo de Datos y Glosario {#4.3.1.-catálogo-de-datos-y-glosario}

*   **Herramienta Actual:** Microsoft Purview y Unity Catalog en Databricks.
*   **Objetivo GCP:** Evaluación de Google Dataplex y Data Catalog para garantizar gobernanza continua y linaje automático de extremo a extremo.

### 4.3.2. Linaje del dato {#4.3.2.-linaje-del-dato}

*   La trazabilidad se deriva del código implementado en los repositorios de Azure DevOps. La fase de migración exige documentar formalmente el linaje técnico de cada tabla dimensional y de hechos.

### 4.3.3. Calidad y Criterios de Validación Good to Go {#4.3.3.-calidad-y-criterios-de-validación-good-to-go}

Para autorizar el paso a producción de la nueva plataforma en GCP se aplicará una validación integral basada en seis pilares:

1.  **Ejecución Exitosa de Jobs:** Todos los pipelines que finalicen en estado correcto en Azure Databricks deben concluir con éxito en Dataproc/BigQuery.
2.  **Conteo de Registros (Row Count Conciliation):** Validación de volúmenes exactos entre las tablas de Databricks y BigQuery para cada capa (Silver, Silver Staging, Gold).
3.  **Conciliación Cuantitativa de KPIs Clave:** Comparación de métricas de negocio representativas (importes jugados, apuesta máxima en rangos de fechas definidos, premios liquidados, balances) comprobando discrepancia cero entre ambos entornos.
4.  **Validación de Rendimiento (SLAs de Ejecución):** Verificación de que los tiempos de ejecución de los pipelines en Dataproc/BigQuery se mantengan dentro de las ventanas operativas y no introduzcan demoras respecto a Databricks.
5.  **Validación de Costes Operativos y Egress:** Verificación de que los consumos de cómputo y almacenamiento se alineen con el business case y que el coste de salida de red de BigQuery a Fabric/Power BI no sobrepase los límites presupuestarios.
6.  **Validación de Seguridad y Auditoría:** Confirmación de que los esquemas de permisos IAM, cifrado y políticas de retención cumplen plenamente los estándares corporativos y normativos.

### 4.3.4. Seguridad del Dato y Auditoría SOX {#4.3.4.-seguridad-del-dato-y-auditoría-sox}

*   El Cubo de Producto y sus pipelines asociados se encuentran sujetos a auditoría regulatoria SOX. Esto impone un control estricto sobre el proceso de gestión del cambio (promoción controlada entre entornos Dev -> QA -> Prod), trazabilidad de quién despliega qué componentes y congelación de definiciones métricas.

## 4.4. Fundamentos de ingeniería y DevOps {#4.4.-fundamentos-de-ingeniería-y-devops}

### 4.4.1. Organización del Código (Git / Azure DevOps) {#4.4.1.-organización-del-código-(git-/-azure-devops)}

*   Repositorios Git alojados en Azure DevOps bajo el proyecto `datacore`.
*   Uso de Databricks Asset Bundles (`databricks.yml`, `pipeline-notebooks.yml`) para la definición y parametrización de despliegues por entorno.

### 4.4.2. Ciclo de Vida y Despliegue (CI/CD) {#4.4.2.-ciclo-de-vida-y-despliegue-(ci/cd)}

*   Pipelines automatizados de CI/CD para despliegue de código PySpark, configuración de clústeres y orquestaciones.

### 4.4.3. Estándares y Framework de Desarrollo {#4.4.3.-estándares-y-framework-de-desarrollo}

*   Framework corporativo en PySpark que homogeneiza la ingesta y transformación en capas Bronze y Silver.
*   En la fase de diseño técnico se evaluará la extrapolación y adaptación de este framework a Dataproc y BigQuery en GCP.

# **5\. Análisis de costes y Eficiencia** {#5.-análisis-de-costes-y-eficiencia}

El principal catalizador para la migración a GCP es la reducción de costes operativos (FinOps). Actualmente, los clústeres interactivos y de jobs de Azure Databricks generan un gasto fijo continuo elevado.

### Consideraciones Clave de Costes para la Arquitectura Objetivo

*   **Modelo Serverless en GCP:** La transición a BigQuery (almacenamiento desacoplado y cómputo bajo demanda/editions) y Dataproc Serverless permitirá sustituir clústeres siempre activos por ejecución elástica, facturando únicamente por recursos consumidos durante la ventana de procesamiento.
*   **Análisis del Coste de Network Egress (Google Cloud a Azure):**
    *   Dado que el modelo semántico de visualización corporativa permanecerá en Microsoft Fabric F64 en Azure y los usuarios de Excel realizarán consultas analíticas frecuentes, **el tráfico de salida de red desde BigQuery hacia Azure constituye un vector de coste crítico**.
    *   Este coste dependerá directamente de la frecuencia de actualización de informes en Power BI, el volumen de datos devuelto en consultas DirectQuery y el uso de filtros agregados en origen.
    *   Se requiere dimensionar este impacto cuantitativamente y aplicar técnicas de optimización (vistas agregadas en BigQuery, particionamiento y clustering) para mitigar el volumen transferido entre nubes.
*   **Estrategia de Etiquetado FinOps Granular:** Implementación de etiquetas (*labels*) en todos los recursos de GCP (datasets, tablas, buckets, jobs de Dataproc y Cloud Composer) para imputar costes por línea de negocio, país y tipología de pipeline.

# **6\. Hallazgos principales y recomendaciones** {#6.-hallazgos-principales-y-recomendaciones}

## 6.1. Resumen de fortalezas de la arquitectura actual {#6.1.-resumen-de-fortalezas-de-la-arquitectura-actual}

*   **Madurez Parcial en Cloud:** El 70% del procesamiento analítico central ya opera en la nube mediante Azure Databricks bajo arquitectura Medallion.
*   **Estandarización mediante Framework Propio:** La existencia de un framework de desarrollo PySpark facilita la comprensión de las reglas de ingesta y transformación.
*   **Modelo Semántico Centralizado:** El Cubo de Producto proporciona una fuente única de verdad consolidada para toda la organización, evitando silos analíticos por país.
*   **Capacidad de BI Moderna:** Entorno de explotación consolidado en Microsoft Fabric F64 con capacidad de cómputo dedicada para visualización.
*   **Seguridad Estructurada en 3 Capas:** Modelo organizativo claro entre Ciberseguridad (red), Infraestructura (sistemas) y Data (datos y accesos).

## 6.2. Identificación de puntos de dolor {#6.2.-identificación-de-puntos-de-dolor}

*   **Técnicos:**
    *   *Desviación Crítica de Volumetría (10 TB en Propuesta vs. 28 TB Reales Identificados):* En la propuesta inicial del proyecto se contemplaba una volumetría estimada de aproximadamente 10 TB; sin embargo, durante el proceso de discovery y auditoría de datos se ha detectado hasta el momento un volumen real acumulado de 28 TB (casi el triple de lo previsto). Esta discrepancia incrementa notablemente la complejidad y duración del trasvase inicial (backfill), el dimensionamiento de almacenamiento en Cloud Storage / BigQuery y la capacidad de cómputo requerida para los pipelines en GCP.
    *   *Dependencia de Lakehouse Federation y Falta de Equivalencia Directa en BigQuery:* La arquitectura actual en Databricks depende de forma intensiva de Lakehouse Federation (LHF) para consultar directamente tablas en motores relacionales externos (ej. Dynamics CRM, Siebel, SQL Server). En Google BigQuery no existe un mecanismo equivalente directo para federar consultas sobre estas fuentes externas con la misma integración nativa, lo que requeriría rediseñar y adaptar la conectividad y extracción mediante pipelines adicionales. Esta adaptación técnica estructural **queda formalmente fuera del alcance de la Fase 1 (Lift & Shift)** y deberá abordarse en una fase posterior.
    *   *Falta de Documentación Actualizada:* Escasez de diagramas de arquitectura detallados y documentación de flujos de negocio, lo que requiere ingeniería inversa sobre el código de los repositorios.
    *   *Componentes Legacy Aislados:* Módulos clave como Customer Service (CSS) y Club Codere España no están integrados en Databricks y dependen de procesos SSIS legacy que alimentan directamente el cubo.
    *   *Riesgo de Costes por Egress entre Nubes:* Potencial sobrecoste en la factura de GCP si no se optimiza el volumen de datos extraído por Power BI y Excel desde Azure.
    *   *Complejidad en Conectividad y VPN:* Dependencia de perfiles VPN específicos de SAU y posibles resoluciones DNS locales (`hosts`) para acceder a entornos Databricks privados.
*   **Operativos y de Negocio:**
    *   *Sensibilidad Extrema a Modificaciones en Métricas:* El carácter auditado (SOX) del cubo limita cualquier libertad de rediseño de métricas; cualquier discrepancia invalidaría la migración.
    *   *Gran Masa de Usuarios de BI y Excel (190-200 usuarios):* Cualquier cambio que altere la forma en que los usuarios consumen los datos generaría resistencia y problemas de adopción.
*   **Económicos:**
    *   *Elevados Costes Fijos de Infraestructura:* Facturación continua por clústeres siempre activos en Azure Databricks y licencias asociadas.
    *   *Impacto Presupuestario por Incremento de Volumetría:* El dimensionamiento de costes y esfuerzo de la propuesta original se calculó sobre la base de 10 TB, por lo que una volumetría real de 28 TB repercutirá en mayores requerimientos de almacenamiento analítico y cómputo si no se ajustan las políticas de retención y archivado.

## 6.3. Recomendaciones y puntos de mejora {#6.3.-recomendaciones-y-puntos-de-mejora}

A continuación, se presentan las recomendaciones estratégicas y técnicas orientadas a maximizar la eficiencia operativa, la gobernanza y la rentabilidad del ciclo de vida del dato en Codere, aprovechando las mejores prácticas y los beneficios nativos del entorno **Google Cloud Platform (GCP)**:

### 1. Optimización de Procesamiento y Almacenamiento

*   **Desacoplamiento Total de Cómputo y Almacenamiento:**
    *   *Beneficio GCP:* Superar el modelo de clústeres siempre activos en Databricks mediante la separación nativa de almacenamiento y cálculo en GCP.
    *   *Acción:* Utilizar **Google Cloud Storage (GCS)** para las capas *Landing* y *Bronze* en formato columnar comprimido (Parquet), y **Google BigQuery** para las capas *Silver*, *Silver Staging* y *Gold*.
    *   *Cómputo Elástico:* Implementar **Dataproc Serverless for Spark** para la ejecución de las transformaciones de PySpark, eliminando la necesidad de aprovisionar, dimensionar y mantener clústeres de máquinas virtuales activos 24/7, pagando estrictamente por los segundos de cómputo utilizados durante la ventana de ejecución de cada job.
*   **Estrategia de Particionado y Clustering en BigQuery:**
    *   *Particionamiento:* Particionar las grandes tablas de hechos (`fact_*` de apuestas, movimientos monetarios, contadores de máquinas y eventos de terminales) por fecha, alineada con el **Calendario de Negocio** y el **Calendario Local**.
    *   *Clustering:* Aplicar ordenación por agrupamiento (*clustering*) en columnas de alta cardinalidad frecuentemente filtradas en las consultas de negocio y del cubo (ej. `node_id`, `client_id`, `hall_id`, `partner_id`, `country_id`).
    *   *Beneficio:* Reducción drástica del volumen de datos escaneados por consulta en BigQuery, optimizando tiempos de respuesta para Power BI / Excel y reduciendo costes de escaneo.
*   **Gestión del Ciclo de Vida del Dato (Object Lifecycle Management en GCS):**
    *   *Acción:* Implementar políticas automáticas de ciclo de vida en los buckets de Cloud Storage (capas Landing y Bronze cruda) para transicionar ficheros históricos con antigüedad superior a ventanas predeterminadas (ej. 30 o 90 días) hacia clases de almacenamiento frío (**Nearline**, **Coldline** o **Archive**).
    *   *Beneficio:* Reducción de hasta un 70-80% en los costes de retención a largo plazo de ficheros en bruto y dumps de orígenes.

### 2. Modernización de Pipelines y Orquestación Unificada

*   **Convergencia en Google Cloud Composer (Managed Apache Airflow):**
    *   *Diagnóstico actual:* Coexistencia fragmentada de Databricks Workflows (`core.workflows`), Azure Data Factory y paquetes SSIS en SQL Server.
    *   *Recomendación:* Unificar el 100% de la orquestación en **Cloud Composer**.
    *   *Implementación:* Estructurar Directed Acyclic Graphs (DAGs) modulares que gestionen el ciclo end-to-end con dependencias explícitas entre capas Medallion (Landing $\rightarrow$ Bronze $\rightarrow$ Silver $\rightarrow$ Silver Staging $\rightarrow$ Gold), reintentos automáticos configurables (*retries*), control de ventanas horarias/micro-batch y mecanismos de alerta proactiva ante fallos.
    *   *Desacoplamiento de ejecución:* Composer actuará puramente como orquestador de control, disparando cargas mediante operadores nativos (`DataprocCreateBatchOperator`, `BigQueryInsertJobOperator`), sin sobrecargar el entorno de orquestación con cómputo de datos.
*   **Estrategia Lift & Shift con Inmutabilidad Métrica Estricta (SOX):**
    *   *Mandato:* Mantener inalteradas todas las definiciones matemáticas, nomenclaturas y granularidades de las métricas auditadas del Cubo de Producto en la capa Gold.
    *   *Adaptación del Framework PySpark:* Adaptar el framework corporativo en Python de Codere para operar sobre Dataproc y persistir en tablas de BigQuery, garantizando paridad del 100% antes de abordar refactorizaciones posteriores.
*   **Comisionamiento Progresivo de Paquetes SSIS Legacy:**
    *   *Acción:* Migrar la lógica procedimental de los paquetes SSIS de Customer Service (CSS) y Siebel (Club Codere España) hacia pipelines nativos en GCP (SQL en BigQuery o microservicios en Cloud Run / Dataproc).
    *   *Beneficio:* Eliminar servidores intermedios de SQL Server on-premise, erradicar la deuda técnica legacy y consolidar el 100% de los datos que alimentan el Cubo de Producto en una única plataforma gobernada.

### 3. Consumo Analítico, Capa Semántica y Mitigación de Costes de Red (Egress)

*   **Continuidad del Modelo Semántico Tabular (Transparencia para 190–200 Usuarios):**
    *   *Estrategia:* Preservar el modelo semántico en **Microsoft Fabric (capacidad F64)** o Analysis Services conectándose a BigQuery mediante su conector nativo en modo **DirectQuery**.
    *   *Beneficio de Negocio:* Garantizar que los entre 190 y 200 usuarios de negocio sigan consumiendo sus informes de Power BI y tablas dinámicas de Excel sin impacto operativo, sin fricción en sus flujos diarios y sin requerir conocimientos de SQL para consultar BigQuery.
*   **Mitigación Activa del Tráfico de Salida de Red (Network Egress de GCP a Azure):**
    *   *Riesgo Detectado:* El tráfico de salida de datos desde BigQuery hacia Microsoft Fabric / Excel representa un vector de coste recurrente crítico si no se optimiza.
    *   *Recomendaciones Técnicas:*
        *   *Vistas y Tablas Agregadas en BigQuery:* Modelar tablas pre-agregadas en la capa Gold para los patrones de consulta más frecuentes de Power BI y Excel, de modo que las consultas no devuelvan millones de registros transaccionales atómicos sino datos consolidados por geografía, fecha y producto.
        *   *Evaluación de BigQuery BI Engine:* Habilitar la aceleración en memoria de BigQuery BI Engine para almacenar en caché subconjuntos de datos analíticos calientes, reduciendo la latencia de respuesta en cuadros de mando y optimizando las transferencias repetitivas.
*   **Gestión Centralizada y Segura de Credenciales:**
    *   *Acción:* Configurar la autenticación entre Microsoft Fabric y BigQuery mediante identidades federadas corporativas (**Workload Identity Federation / OAuth**) o Service Accounts administradas centralmente en la plataforma de BI.
    *   *Buenas Prácticas:* Prohibir de forma estricta la exportación y distribución de ficheros de claves privadas JSON en ordenadores personales o estaciones de analistas, mitigando riesgos de seguridad y fugas de credenciales.

### 4. Gobierno del Dato, Calidad y FinOps

*   **Gobernanza Unificada con Google Dataplex y Data Catalog:**
    *   *Acción:* Desplegar **Google Dataplex** sobre los lagos y zonas de datos en Cloud Storage y BigQuery.
    *   *Capacidades:*
        *   Descubrimiento y catalogación automática de metadatos en todas las capas Medallion.
        *   Glosario de negocio corporativo para documentar formalmente las entidades clave (nodos, tickets, selecciones, GGR, vales de caja).
        *   Linaje de datos automático (*Data Lineage*) de extremo a extremo, facilitando auditorías de cumplimiento y análisis de impacto ante cambios.
        *   Políticas de seguridad centralizadas con control de accesos a nivel de fila y columna (*Row-Level Security* y *Column-Level Security*) y enmascaramiento dinámico de datos sensibles o PII de jugadores.
*   **Implementación del Protocolo Formal de Validación "Good to Go":**
    *   *Procedimiento:* Supeditar la aprobación de cada hito y del paso a producción al cumplimiento vinculante de los seis criterios acordados entre Codere y Devoteam:
        1. *Estado de Ejecución:* 100% de jobs de carga finalizados en estado exitoso en Databricks y Dataproc/BigQuery.
        2. *Conciliación de Volumetría:* Cuadre exacto en el conteo de registros (*row count*) entre tablas de Databricks y BigQuery para cada capa.
        3. *Conciliación Cuantitativa de KPIs:* Paridad matemática absoluta (discrepancia cero) en métricas clave (apuestas máximas, importes jugados, premios, saldos) sobre ventanas temporales acordadas.
        4. *Validación de Rendimiento (SLAs):* Tiempos de ejecución de pipelines en GCP dentro de las ventanas operativas aprobadas.
        5. *Validación Económica y de Egress:* Verificación de que el gasto de cómputo, almacenamiento y transferencia de red se alinea con el presupuesto del business case.
        6. *Auditoría de Seguridad:* Validación de políticas IAM, cifrado y cumplimiento normativo SOX.
*   **Estrategia FinOps Granular desde el Día 1:**
    *   *Acción:* Definir una taxonomía de etiquetado obligatorio (*labels*) para todos los recursos desplegados en GCP: `project: aadd-migration`, `environment: [dev|qa|prod]`, `country: [esp|mex|pan|arg|col]`, `layer: [landing|bronze|silver|silver-staging|gold]`, `domain: [retail|online|css|marketing]`, `cost-center`.
    *   *Monitorización:* Configurar presupuestos y alertas automáticas en Cloud Billing para detectar anomalías de gasto en tiempo real y habilitar la exportación continua de datos de facturación hacia BigQuery para análisis de ROI.
*   **Estrategia Híbrida de Precios en BigQuery (Editions vs. Bajo Demanda) para Control de Costes:**
    *   *Uso de BigQuery Editions (Capacidad con Slots y Reservas):*
        *   *Casos de Aplicación:* Entornos de **Producción (PRD)** que ejecutan cargas recurrentes de alta frecuencia (micro-batches de BGT, Dynamics CRM y Playtech cada 15 min con operaciones continuas de `MERGE INTO`), y consultas analíticas concurrentes desde el Cubo Semántico / Power BI (DirectQuery) por ~200 usuarios de negocio.
        *   *Beneficio:* Evita el riesgo de sobrecostes impredecibles por escaneos acumulativos reiterados. Permite fijar techos presupuestarios (*autoscaling* acotado de slots) y aislar cargas mediante reservas separadas (ETL vs. BI/Reporting), además de habilitar la facturación por almacenamiento físico comprimido (*Physical Storage Billing*).
    *   *Uso de BigQuery Bajo Demanda (On-Demand / Pago por TB escaneado):*
        *   *Casos de Aplicación:* Entornos de **Desarrollo (DEV / Sandbox)**, cargas batch de baja frecuencia (ingestas nocturnas de Siebel, Wigos o dimensiones estáticas una vez al día), la migración histórica inicial única (*ONE-TIME* de `core.master_data`) y consultas analíticas exploratorias/ad-hoc esporádicas.
        *   *Beneficio:* Máxima rentabilidad y flexibilidad para cargas con largos periodos de inactividad, pagando estrictamente por los bytes escaneados ($6.25/TB) sin incurrir en compromisos ni reservas de slots ociosos.

### 5. Hoja de Ruta y Metodología de Entrega

*   **Alineamiento Estricto con Gobierno de TI (Fases Secuenciales):**
    *   Ejecutar el proyecto respetando la secuencia formal definida por Gobierno de TI (María Dávila / Anastasía):
        1. **Propuesta de Arquitectura GCP:** Diseño técnico detallado de componentes, flujos e infraestructura objetivo.
        2. **Plan de Migración Técnico:** Estrategia de migración paso a paso, priorización de repositorios (`core.rep_*`, `core.master_data`, `core.workflows`) y adaptación del framework.
        3. **Plan de Validación de Datos y Rendimiento:** Aplicación del protocolo Good to Go con reconciliación de datos y pruebas de carga.
        4. **Plan de Comisionamiento de Sistemas Legacy:** Apagado planificado y seguro de clústeres de Databricks, almacenamiento en Azure y paquetes SSIS.
*   **Formalización de la Matriz RACI en Jira:**
    *   Definir en Jira la matriz RACI (Responsible, Accountable, Consulted, Informed) para cada entregable y pase de entorno, estableciendo formalmente qué perfiles de Codere (Data, Infraestructura, Ciberseguridad, Negocio) y Devoteam son responsables de revisar y aprobar cada artefacto.
*   **Evolución Futura hacia Analítica Avanzada e IA (Vertex AI):**
    *   Una vez consolidada y estabilizada la plataforma analítica core de apuestas, planificar sesiones de trabajo y PoCs con el equipo de Advanced Analytics para explorar las capacidades nativas de **Vertex AI** y **Gemini**, habilitando casos de uso de personalización de juego responsable, detección de fraude y agentes inteligentes sobre los datos limpios de la capa Gold en BigQuery.

| About Devoteam  Devoteam is a tech consulting firm specialised in cloud, cybersecurity, data, and sustainability. Tech Native for over 25 years, Devoteam guides businesses through sustainable digital transformation to unlock their full potential. With over 10,000 employees in more than 25 countries across Europe, the Middle East, and Africa, Devoteam is committed to putting technology at the service of people. To realise this vision, we partner with the top cloud platforms in the world, Microsoft Azure, Google Cloud, and AWS. |
| :--- |
