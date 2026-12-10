# 

# 

# 

# Codere

# Proyecto Google

## 

## Diseño

**Hoja de control**

**Control de documentación**

|  |  |
| :---- | :---- |
| **Document Code** | Codere \- Proyecto Google Fase 1 \- Entregable diseño |
| **Preparado por:** | Jose Antonio Pilartes Magalhaes, Miguel Traspuesto, Angel Paz |
| **Fecha** | 05/10/2026 |

**Control de versiones**

| Versión | Autor | Fecha | Comentarios |
| :---- | :---- | :---- | :---- |
| v1.0.0 | Jose Antonio Pilartes, Miguel Traspuesto, Angel Paz | 5 Oct 2026 | Entregable Diseño basado en Discovery v1.0.0 |
|  |  |  |  |
|  |  |  |  |

**Control de revisión y aprobación**

|  | Nombre | Fecha | Firma |
| :---- | :---- | :---- | :---- |
| **Revisado por** | **Enmanuel Lafuente** |  |  |
| **Aprobado por** |  |  |  |

# 

# 

## 

## Índice

[**1\. Introducción y contexto	7**](#1.-introducción-y-contexto)

[1.1. Contexto y antecedentes	7](#1.1.-contexto-y-antecedentes)

[1.2. Propósito del documento	7](#1.2.-propósito-del-documento)

[**2\. Alcance del proyecto	8**](#2.-alcance-del-proyecto)

[2.1. Objetivos estratégicos	8](#2.1.-objetivos-estratégicos)

[2.2. Puntos de dolor que resuelve	8](#2.2.-puntos-de-dolor-que-resuelve)

[2.3. Casos de uso prioritarios	9](#2.3.-casos-de-uso-prioritarios)

[2.4. Requisitos funcionales	10](#2.4.-requisitos-funcionales)

[2.5. Requisitos técnicos (no funcionales)	10](#2.5.-requisitos-técnicos-\(no-funcionales\))

[2.6. Exclusiones, supuestos y limitaciones	12](#2.6.-exclusiones,-supuestos-y-limitaciones)

[2.6.1. Exclusiones	12](#2.6.1.-exclusiones)

[2.6.2. Supuestos	12](#2.6.2.-supuestos)

[2.6.3. Limitaciones técnicas	13](#2.6.3.-limitaciones-técnicas)

[**3\. Diseño de arquitectura a alto nivel	13**](#3.-diseño-de-arquitectura-a-alto-nivel)

[3.1. Principios de arquitectura	13](#3.1.-principios-de-arquitectura)

[3.1.1. Escalabilidad	13](#3.1.1.-escalabilidad)

[3.1.2. Diseño de seguridad	14](#3.1.2.-diseño-de-seguridad)

[3.1.3. Automatización	14](#3.1.3.-automatización)

[3.1.4. Observabilidad	14](#3.1.4.-observabilidad)

[3.2. Diagrama de arquitectura	14](#3.2.-diagrama-de-arquitectura)

[3.3. Descripción de componentes	16](#3.3.-descripción-de-componentes)

[3.3.1. Capa de ingesta y orígenes	16](#3.3.1.-capa-de-ingesta-y-orígenes)

[3.3.2. Capa de procesamiento y lógica de negocio	17](#3.3.2.-capa-de-procesamiento-y-lógica-de-negocio)

[3.3.3. Capa de persistencia y almacenamiento	18](#3.3.3.-capa-de-persistencia-y-almacenamiento)

[3.3.4. Capa de consumo	19](#3.3.4.-capa-de-consumo)

[3.4. Decisiones de diseño	20](#3.4.-decisiones-de-diseño)

[**4\. Diseño técnico detallado y flujos de datos	20**](#4.-diseño-técnico-detallado-y-flujos-de-datos)

[4.1. Stack tecnológico	21](#4.1.-stack-tecnológico)

[4.2. Diseño de data pipelines	21](#4.2.-diseño-de-data-pipelines)

[4.2.1. Estrategia de carga de datos	22](#4.2.1.-estrategia-de-carga-de-datos)

[4.2.2. Estrategia de transformación de datos	22](#4.2.2.-estrategia-de-transformación-de-datos)

[4.2.3. Estrategia de calidad del dato	23](#4.2.3.-estrategia-de-calidad-del-dato)

[4.2.4. Estrategia de orquestación de datos	23](#4.2.4.-estrategia-de-orquestación-de-datos)

[4.3. Arquitectura de Datos	25](#4.3.-arquitectura-de-datos)

[4.3.1 Capa Bronze	25](#4.3.1-capa-bronze)

[4.3.2 Capa Silver y Capa Silver Staging	27](#4.3.2-capa-silver)

[4.3.3 Capa Gold	28](#4.3.3-capa-gold)

[4.3.4 Capa Platinum	29](#4.3.4-capa-platinum)

[4.4. Modelo de datos físico y optimización	30](#4.4.-modelo-de-datos-físico-y-optimización)

[4.4.1. Diagrama de Entidad-Relación (ERD)	30](#4.4.1.-diagrama-de-entidad-relación-\(erd\))

[4.4.2. Estrategia de Historización (SCD)	31](#4.4.2.-estrategia-de-historización-\(scd\))

[4.4.3 Estrategia de particionamiento y clustering	32](#4.4.3-estrategia-de-particionamiento-y-clustering)

[**5\. Seguridad, gobierno y cumplimiento	34**](#5.-seguridad,-gobierno-y-cumplimiento)

[5.1. Organización de recursos y jerarquía	34](#5.1.-organización-de-recursos-y-jerarquía)

[5.2. Gestión de identidades y accesos a datos	35](#5.2.-gestión-de-identidades-y-accesos-a-datos)

[5.2.1 Estrategia de autenticación	36](#5.2.1-estrategia-de-autenticación)

[5.2.2. Matriz de roles y permisos	36](#5.2.2.-matriz-de-roles-y-permisos)

[5.2.3. Gestión de secretos y credenciales	37](#5.2.3.-gestión-de-secretos-y-credenciales)

[5.2.4. Seguridad granular del dato	38](#5.2.4.-seguridad-granular-del-dato)

[5.2.5. Protocolo de acceso de emergencia (glass breaker)	40](#5.2.4.-protocolo-de-acceso-de-emergencia-\(glass-breaker\))

[5.3. Estrategias de cifrado	41](#5.3.-estrategias-de-cifrado)

[5.3.1. Cifrado en tránsito	41](#5.3.1.-cifrado-en-tránsito)

[5.3.2. Cifrado en reposo	41](#5.3.2.-cifrado-en-reposo)

[5.3.3. Gestión de claves de cifrado (KMS)	41](#5.3.3.-gestión-de-claves-de-cifrado-\(kms\))

[5.4. Seguridad de red y perímetro	42](#5.4.-seguridad-de-red-y-perímetro)

[5.4.1. Arquitectura de red	42](#5.4.1.-arquitectura-de-red)

[5.4.2. Conectividad híbrida	43](#5.4.2.-conectividad-híbrida)

[5.4.3. Seguridad de red y controles	43](#5.4.3.-seguridad-de-red-y-controles)

[5.5. Gobierno del dato	44](#5.5.-gobierno-del-dato)

[5.5.1. Descubrimiento y clasificación	44](#5.5.1.-descubrimiento-y-clasificación)

[5.5.2. Gestión de metadatos y catálogo de datos	45](#5.5.2.-gestión-de-metadatos-y-catálogo-de-datos)

[5.5.3. Glosario de negocio	47](#5.5.3.-glosario-de-negocio)

[5.5.4.Linaje de datos y trazabilidad	47](#5.5.4.linaje-de-datos-y-trazabilidad)

[5.5.5. Perfilado estadístico y calidad del dato	48](#5.5.5.-perfilado-estadístico-y-calidad-del-dato)

[5.5.6. Políticas de ciclo de vida	50](#5.5.6.-políticas-de-ciclo-de-vida)

[5.6. Cumplimiento y normativas	51](#5.6.-cumplimiento-y-normativas)

[5.6.1. Residencia y soberanía del dato	51](#5.6.1.-residencia-y-soberanía-del-dato)

[5.6.2. Matriz de cumplimiento normativo	52](#5.6.2.-matriz-de-cumplimiento-normativo)

[5.6.3. Auditoría  y evidencias	53](#5.6.3.-auditoría-y-evidencias)

[**6\. Estrategia operativa (DevOps)	53**](#6.-estrategia-operativa-\(devops\))

[6.1. Estándares y prácticas de ingeniería	54](#6.1.-estándares-y-prácticas-de-ingeniería)

[6.1.1. Convenciones de nomenclatura	54](#6.1.1.-convenciones-de-nomenclatura)

[6.1.1.1 Recursos cloud (infrastructura)	54](#6.1.1.1-recursos-cloud-\(infrastructura\))

[6.1.1.2 Objetos de Datos	54](#6.1.1.2-objetos-de-datos)

[6.2. Infraestructura como código (IaC)	55](#6.2.-infraestructura-como-código-\(iac\))

[6.2.1. Estrategia y herramientas	55](#6.2.1.-estrategia-y-herramientas)

[6.2.2. Gestión del Estado	55](#6.2.2.-gestión-del-estado)

[6.2.3. Modularización y reutilización	56](#6.2.3.-modularización-y-reutilización)

[6.3. Estrategia de CI/CD y gestión de versiones	56](#6.3.-estrategia-de-ci/cd-y-gestión-de-versiones)

[6.3.1. Control de versiones	56](#6.3.1.-control-de-versiones)

[6.3.2. Estrategia de branching (flujo de trabajo)	56](#6.3.2.-estrategia-de-branching-\(flujo-de-trabajo\))

[6.3.3. Pipeline de CI/CD	57](#6.3.3.-pipeline-de-ci/cd)

[6.4. Observabilidad	58](#6.4.-observabilidad)

[6.4.1. Definición de métricas	58](#6.4.1.-definición-de-métricas)

[6.4.1.1 Métricas operativas	58](#6.4.1.1-métricas-operativas)

[6.4.1.2 Métricas de calidad del dato	59](#6.4.1.2-métricas-de-calidad-del-dato)

[6.4.1.2 Métricas de infrastructura	59](#6.4.1.2-métricas-de-infrastructura)

[6.4.2. Estrategia de monitorización y dashboards	60](#6.4.2.-estrategia-de-monitorización-y-dashboards)

[6.4.3. Estrategia de logging y auditoría	60](#6.4.3.-estrategia-de-logging-y-auditoría)

[6.4.4. Matriz de alertas y respuestas	61](#6.4.4.-matriz-de-alertas-y-respuestas)

[**7\. Estrategia de validación y pruebas	62**](#7.-estrategia-de-validación-y-pruebas)

[7.1. Pruebas unitarias	62](#7.1.-pruebas-unitarias)

[7.2. Pruebas de integración	62](#7.2.-pruebas-de-integración)

[7.3. Pruebas de calidad del dato	63](#7.3.-pruebas-de-calidad-del-dato)

[7.4. Pruebas de carga y rendimiento	63](#7.4.-pruebas-de-carga-y-rendimiento)

[7.5. Pruebas de seguridad y acceso	63](#7.5.-pruebas-de-seguridad-y-acceso)

[7.6. Pruebas de aceptación de usuario (UAT)	63](#7.6.-pruebas-de-aceptación-de-usuario-\(uat\))

[**8\. Estrategia FinOps	63**](#8.-estrategia-finops)

[8.1. Estimación de costes	64](#8.1.-estimación-de-costes)

[8.1.1. Estrategia de precios y ediciones (BigQuery Editions)	64](#8.1.1.-estrategia-de-precios-y-ediciones-\(bigquery-editions\))

[8.2. Política de presupuestos y gobernanza financiera	65](#8.2.-política-de-presupuestos-y-gobernanza-financiera)

[8.3. Gestión de límites de consumo y cuotas	67](#8.3.-gestión-de-límites-de-consumo-y-cuotas)

[8.3.1. Límites de coste por usuario y proyecto	67](#8.3.1.-límites-de-coste-por-usuario-y-proyecto)

[8.3.2. Cuotas técnicas del proveedor (capacity planning)	68](#8.3.2.-cuotas-técnicas-del-proveedor-\(capacity-planning\))

[**9\. Conclusiones y próximos pasos	69**](#9.-conclusiones-y-próximos-pasos)

[**About Devoteam	70**](#about-devoteam)

# **1\. Introducción y contexto** {#1.-introducción-y-contexto}

## 1.1. Contexto y antecedentes {#1.1.-contexto-y-antecedentes}

El presente Proyecto Google Fase 1 para Codere se ha estructurado en fases estratégicas consecutivas. Tras la finalización de la **Fase de Discovery**, donde se formalizaron y consolidaron los hallazgos del estado actual (*AS IS*) a través de 5 sesiones de trabajo conjuntas entre los equipos de **Codere** y **Devoteam** (14/09, 16/09, 21/09, 23/09 y 25/09/2026), el proyecto entra en la **Fase de Diseño**, donde se define la arquitectura técnica y funcional futura (*TO-BE*).

Este documento toma como base vinculante el entregable formal de la etapa previa:

* [**Discovery v1.0.0**](Discovery/[Codere]%20Google%20Project%20-%20Discovery%20v1.0.0.md): *Codere - Proyecto Google Fase 1 - Entregable Discovery* (preparado por Jose Antonio Pilartes Magalhaes, Miguel Traspuesto y Angel Paz; revisado por Enmanuel Lafuente), que detalla el inventario de 28 TB en 665 tablas réplicas de Apuestas Deportivas documentadas en el anexo [\[Codere\] Inventario de recursos descubiertos](https://docs.google.com/spreadsheets/u/2/d/16-BIGi9gaLR-KNBNUzCZJ-Erm603-zGlLfLsDhUcivs/edit), procesos actuales, dependencias operacionales y deuda técnica existente.

La coherencia entre dicho análisis y el diseño técnico presentado a continuación es la base que garantiza la viabilidad técnica, la inmutabilidad de métricas auditadas bajo normativa SOX y el éxito de la implementación en Google Cloud Platform (GCP).

## 1.2. Propósito del documento {#1.2.-propósito-del-documento}

El objetivo de este documento es **definir la arquitectura técnica** y el **diseño detallado de la solución de datos** para el Proyecto Google Fase 1\. A partir de los hallazgos validados en la fase de Discovery, este entregable traduce los requisitos de negocio en especificaciones técnicas (TO-BE), estableciendo los patrones, herramientas y modelos necesarios para la construcción de la plataforma.

En este sentido, este documento actúa como **guía prescriptiva** para el equipo de desarrollo y cumple con los siguientes objetivos fundamentales:

* **Validación Contractual**: Servir como base para la aprobación técnica por parte de Codere, asegurando la alineación antes del inicio de la construcción.

* **Definición de Arquitectura Objetivo (*TO-BE*)**: Establecer el diseño detallado de la nueva plataforma, incluyendo componentes, tecnologías, flujos de datos y estándares de ingeniería.

* **Guía de Implementación**: Actuar como plan técnico para que el equipo de ingeniería ejecute el desarrollo sin ambigüedades ni bloqueos.

* **Base Documental**: Servir como documento de referencia durante todo el ciclo de vida del proyecto para garantizar la mantenibilidad futura.

En esencia, este documento abarca el diseño técnico del Proyecto Google Fase 1, cubriendo desde el nivel conceptual hasta el detalle de implementación a alto nivel alineado con las prioridades estratégicas de Codere.

# **2\. Alcance del proyecto**  {#2.-alcance-del-proyecto}

Esta sección establece los límites y expectativas del Proyecto Google Fase 1\. Su propósito es traducir las necesidades de negocio levantadas durante la fase de Discovery en definiciones técnicas claras, asegurando que todos los involucrados compartan una visión unificada sobre qué se va a entregar, por qué es necesario y bajo qué condiciones operará.

## 2.1. Objetivos estratégicos {#2.1.-objetivos-estratégicos}

En alineación directa con la sección 2.1 del entregable de Discovery v1.0.0, la iniciativa de migración de la plataforma de datos de Codere hacia Google Cloud Platform (GCP) se estructura en torno a los siguientes objetivos macro:

**Objetivo de la Fase 1:**

*   **Objetivo 1 — Reducción de costes (FinOps):** Migrar de un modelo de clústeres siempre activos y de alto coste fijo en Azure Databricks a un modelo serverless, elástico y de pago por uso en GCP (**Google BigQuery**, **Google Cloud Composer / Managed Service for Apache Airflow** y **Dataproc Serverless for Spark**), mitigando simultáneamente los costes de salida de red (*network egress*) hacia el entorno de consumo en Azure.

**Objetivos para Fases Posteriores y Continuidad Operativa:**

*   **Objetivo 2 — Modernización y escalabilidad:** Establecer una base técnica homogénea en GCP que facilite futuras ampliaciones hacia otras áreas de negocio y la integración con servicios analíticos avanzados.
*   **Objetivo 3 — Transparencia Operativa para el Negocio:** Preservar la experiencia de usuario de los entre **190 y 200 usuarios** que consumen actualmente la capa analítica mediante **Power BI en Microsoft Fabric (F64)** y **Microsoft Excel**, garantizando que no requieran cambiar sus flujos de trabajo ni realizar consultas SQL directas contra BigQuery.
*   **Inmutabilidad y Cumplimiento Normativo (SOX Compliance):** Preservar íntegramente las fórmulas de cálculo, nomenclaturas, granularidades y definiciones analíticas de todas las métricas de negocio auditadas en el Cubo de Producto y la capa Gold, garantizando discrepancia cero entre la plataforma actual y la plataforma objetivo.
*   **Alineamiento Metodológico con Gobierno de TI:** Asegurar que los entregables y cronogramas respeten estrictamente la secuencia formal exigida por Gobierno de TI de Codere: **Propuesta de Arquitectura GCP $\rightarrow$ Plan de Migración Técnico $\rightarrow$ Plan de Validación (*Good to Go*) $\rightarrow$ Plan de Comisionamiento de Sistemas Legacy**.

## 2.2. Puntos de dolor que resuelve {#2.2.-puntos-de-dolor-que-resuelve}

El presente diseño técnico da respuesta directa a las deficiencias y riesgos críticos diagnosticados en la sección 4.2 del Discovery v1.0.0:

*   **Elevados Costes Fijos de Infraestructura (Databricks Clusters 24/7)**  
    *   **Problema:** Facturación continua e inflexible por clústeres interactivos y de jobs dedicados siempre activos en Azure Databricks y licencias de unidades de cómputo (DBUs) asociadas.  
    *   **Impacto en negocio:** Gasto operativo (OpEx) desproporcionado durante periodos valle o de inactividad nocturna.  
    *   **Solución en Diseño:** Sustitución por Dataproc Serverless for Spark (facturación al segundo exacto de ejecución) y BigQuery Editions Enterprise con reserva acotada de autoscaling (0 a 400 slots).

*   **Desviación Crítica de Volumetría (10 TB en Propuesta vs. 28 TB Reales Identificados en 665 Tablas)**  
    *   **Problema:** Durante la auditoría del Discovery se identificó un volumen real acumulado de 28 TB distribuido en 665 tablas réplicas de Apuestas Deportivas (Playtech México y BGT Madrid como principales orígenes), casi el triple de los 10 TB presupuestados inicialmente.  
    *   **Impacto en negocio:** Riesgo de prolongar significativamente la carga inicial de datos (backfill) y disparar los costes de almacenamiento y cómputo.  
    *   **Solución en Diseño:** Arquitectura de almacenamiento optimizada con Google Cloud Storage (GCS) en formato Parquet comprimido, aplicando políticas automáticas de ciclo de vida (Object Lifecycle Management - OLM) a los 90 días hacia Coldline y a los 365 días hacia Archive, combinada con particionamiento y clustering en BigQuery.

*   **Dependencia de Lakehouse Federation (LHF) y Falta de Equivalencia Directa en BigQuery**  
    *   **Problema:** La plataforma actual en Databricks depende de forma intensiva de Lakehouse Federation para consultar directamente tablas en motores relacionales externos (Microsoft Dynamics CRM, SQL Server). En Google BigQuery no existe un mecanismo equivalente directo para federar consultas con idéntica integración nativa.  
    *   **Impacto en negocio:** Riesgo de bloqueo en la extracción si no se rediseña la conectividad.  
    *   **Solución en Diseño:** Reemplazo funcional mediante canalizaciones de ingesta batch/JDBC optimizadas en Dataproc Serverless con particionado dinámico por bloques, abstrayendo la extracción hacia Cloud Storage y BigQuery.

*   **Déficit de Retención Histórica en Fuentes Transaccionales (Purga a 3 Días en Playtech y Genbet)**  
    *   **Problema:** Motores transaccionales clave para México (Playtech y Genbet sobre bases de datos MySQL) purgan las transacciones automáticamente tras 3 días de su generación.  
    *   **Impacto en negocio:** Pérdida irreparable de datos y fallo en auditorías regulatorias si se produce una interrupción en la ventana de 72 horas.  
    *   **Solución en Diseño:** Consolidación de la capa **Silver** en BigQuery como repositorio de **persistencia histórica operacional con trazabilidad ABM (Altas, Bajas y Modificaciones)**, salvaguardando la historia completa con independencia de las purgas en origen.

*   **Definición Incompleta de Arquitectura y Componentes Legacy Aislados**  
    *   **Problema:** Escasez de diagramas detallados y persistencia de módulos clave como Customer Service (CSS) y Siebel (Club Codere España) ejecutados en paquetes SSIS legacy que alimentan directamente el cubo de Analysis Services.  
    *   **Impacto en negocio:** Fragmentación del conocimiento, dificultad de mantenimiento y silos analíticos.  
    *   **Solución en Diseño:** Mapeo exhaustivo de repositorios de Azure DevOps (`datacore`), ingeniería inversa del framework PySpark y convergencia del 100% de los flujos (incluyendo CSS y Siebel) en DAGs de **Google Cloud Composer (Apache Airflow)**.

*   **Riesgo de Costes por Egress entre Nubes y Gran Masa de Usuarios de BI**  
    *   **Problema:** Entre 190 y 200 usuarios consumen diariamente la capa analítica mediante Power BI y Excel desde Azure, generando tráfico de red saliente (*network egress*) hacia BigQuery.  
    *   **Impacto en negocio:** Potencial sobrecoste mensual en la facturación cloud y resistencia al cambio si se alteran las herramientas de usuario.  
    *   **Solución en Diseño:** Mantenimiento del modelo semántico en Microsoft Fabric F64 conectado a BigQuery vía DirectQuery con **BigQuery BI Engine** y vistas pre-agregadas en Gold, reduciendo el tráfico de salida en más de un 80% y garantizando total transparencia operativa.

## 2.3. Casos de uso prioritarios {#2.3.-casos-de-uso-prioritarios}

De conformidad con la priorización formalizada en la sección 2.2 del entregable de Discovery v1.0.0:

**Foco Principal del Proyecto para la Fase 1:**

| ID | Caso de Uso | Descripción Breve | Consumidor | Prioridad |
| :--- | :--- | :--- | :--- | :--- |
| **UC-01** | **Reporting en Power BI (Microsoft Fabric F64)** | Continuidad absoluta del servicio de reporting corporativo actual, transparente al usuario final. Conexión del modelo semántico alojado en Fabric F64 contra Google BigQuery mediante conector nativo en DirectQuery, garantizando paridad de KPIs y cero fricción. | Múltiples departamentos (190–200 usuarios) | **Alta (Foco Fase 1)** |

**Casos de Uso de Futuras Etapas (FE) — Fuera del Alcance de la Fase 1:**

| ID | Caso de Uso Futuro | Descripción Breve | Alcance / Planificación |
| :--- | :--- | :--- | :--- |
| **FE-01** | **Acceso para Científicos de Datos** | Dar acceso gobernado a los datos al equipo de Analítica Avanzada para entrenar y ejecutar modelos de Machine Learning. | **Fases Futuras (Vertex AI)** — No aplica en Fase 1 |
| **FE-02** | **Gobierno del Dato en GCP** | Implementar un marco de gobierno de datos robusto en GCP utilizando Knowledge Catalog / Google Dataplex. | **Fases Futuras (Dataplex)** — No aplica en Fase 1 |

**Casos de Uso Técnicos y Operativos de Soporte en Fase 1:**

*   **UC-02: Explotación Analítica en Microsoft Excel y DAX Studio [Prioridad Alta]:** Soporte continuo para usuarios financieros, traders y analistas de control de gestión que consultan el modelo tabular mediante tablas dinámicas de Excel y herramientas de diagnóstico DAX Studio, abstrayendo las credenciales técnicas a través del modelo semántico central.
*   **UC-03: Ingesta y Procesamiento Medallion Multicapa [Prioridad Alta]:** Replicar y estabilizar el flujo de transformación estructurado en cinco niveles: Landing (GCS) $\rightarrow$ Bronze (GCS Raw Parquet) $\rightarrow$ Silver (BigQuery - Persistencia Histórica ABM) $\rightarrow$ Silver Staging (BigQuery - Buffer Técnico de Recálculos) $\rightarrow$ Gold (BigQuery - Modelo Dimensional Corporativo Kimball).
*   **UC-04: Gestión del Bicalendario y Cierre Diario de Negocio [Prioridad Crítica]:** Soportar simultáneamente el **Calendario Local** (hora local por país con nivel de agregación mínimo por hora) y el **Calendario de Negocio** (desplazamiento de -7 horas sobre hora local para el cierre diario contable y cuadre entre 07:00 y 06:59 del día siguiente).
*   **UC-05: Reconciliación y Arqueo Diario de Saldos de Jugadores [Prioridad Alta]:** Cuadre matemático diario del balance de billetera (Cosmos DB Wallet): $\text{Saldo Inicial} + (\text{Depósitos} - \text{Retiradas} + \text{Premios} - \text{Apuestas}) = \text{Saldo Final}$, consistente entre el transaccional y el modelo analítico.
*   **UC-06: Protocolo de Validación Good to Go [Prioridad Crítica]:** Ejecución del protocolo vinculante de 6 criterios cuantitativos y cualitativos entre Azure Databricks y GCP antes de autorizar el paso a producción.

## 2.4. Requisitos funcionales {#2.4.-requisitos-funcionales}

Los requisitos funcionales detallan el comportamiento de la solución basándose en la sección 2.3.1 del Discovery v1.0.0:

*   **Conectividad e Ingesta Heterogénea:**
    *   Capacidad para conectar e ingerir datos de fuentes heterogéneas incluyendo bases de datos relacionales on-premise y cloud (SQL Server, MySQL), sistemas transaccionales (Dynamics CRM, BGT), bases NoSQL (Cosmos DB Wallet), ficheros de negocio (ABanca, liquidación de socios) y APIs REST de terceros (GenBet Sportsbook API).
    *   Soporte para los orígenes de Apuestas Deportivas que totalizan **28 TB en 665 tablas**, con foco prioritario en Playtech México y BGT Madrid.
*   **Procesamiento y Lógica de Negocio:**
    *   Migración de la lógica de negocio existente en los pipelines de Azure Databricks apoyándose en el framework corporativo PySpark de Codere hacia **Dataproc Serverless for Spark**.
    *   **Inmutabilidad Estricta de Métricas Auditadas (Compliance SOX):** Garantizar que las métricas y dimensiones del Cubo de Producto y de la capa Gold, auditadas rigurosamente bajo normativa SOX, se mantengan inalteradas en fórmulas matemáticas, identificadores y nombres técnicos (GGR, Gross Win, cantidades jugadas, premios liquidados, saldos, aportaciones a jackpot común).
    *   *Reparto Ponderado de Tickets:* Implementación de la distribución del importe de boletos combinados entre sus distintas líneas o selecciones deportivas (lineal o ponderada por cuota/riesgo) para liquidaciones financieras y análisis de exposición de traders.
*   **Almacenamiento e Historicidad:**
    *   Soporte de historización en la capa Gold mediante técnicas de Slowly Changing Dimensions (**SCD Tipo 2**) para dimensiones críticas (clientes, terminales, salas).
    *   Consolidación de la capa **Silver** como depósito de persistencia histórica operacional con trazabilidad ABM, superando las restricciones de purga de 3 días en motores de apuestas online (Playtech y Genbet).
*   **Consumo y Accesibilidad:**
    *   Disponibilidad y optimización del dato para su consumo principal a través de **Power BI sobre Microsoft Fabric (F64)** en modo DirectQuery, manteniendo la transparencia y compatibilidad con Microsoft Excel y DAX Studio.
    *   Habilitación de bases estructuradas para el acceso futuro de científicos de datos (FE-01) y aplicaciones externas mediante APIs.

## 2.5. Requisitos técnicos (no funcionales) {#2.5.-requisitos-técnicos-(no-funcionales)}

Los requisitos técnicos detallan los estándares de ingeniería cloud basándose en la sección 2.3.2 del Discovery v1.0.0:

*   **Escalabilidad y Rendimiento:**
    *   *Arquitectura Serverless:* Adopción de servicios serverless para optimizar costes y escalar elásticamente según la demanda: **Google BigQuery**, **Managed Service for Apache Airflow (Cloud Composer)** y **Dataproc Serverless for Spark**.
    *   *SLAs Operativos:* Finalización del cierre contable diario nocturno antes de las 06:30 AM (compromiso de negocio: 07:00 AM) y cadencia de ejecución de micro-batches cada 15 minutos en menos de 10 minutos por iteración.
*   **Seguridad y Compliance:**
    *   *Gestión de Identidades:* Replicación y mejora de los controles de seguridad corporativos basados en Microsoft Entra ID (Azure AD) y grupos de seguridad.
    *   *Autenticación Keyless:* Uso de **Workload Identity Federation (WIF)** para accesos externos y prohibición estricta de ficheros de claves JSON estáticas.
    *   *Cifrado de Datos:* Cifrado en tránsito obligatorio (TLS 1.3/1.2) y en reposo (AES-256 por defecto, con soporte de Cloud KMS / CMEK para datos confidenciales y PII).
    *   *Seguridad Granular:* Implementación de Policy Tags en BigQuery con Column-Level Security (CLS) mediante enmascaramiento dinámico (HASH SHA-256 en DNIs) y Row-Level Security (RLS) por jurisdicción.
*   **Ingeniería y DevOps (Mantenibilidad):**
    *   *Infraestructura como Código (IaC):* Aprovisionamiento del 100% de la infraestructura en GCP mediante **Terraform**, con estado centralizado y bloqueado en GCS.
    *   *CI/CD:* Replicación e integración del ciclo de vida de desarrollo con **Azure DevOps** (`datacore`), automatizando linters, tests y promociones controladas (Dev $\rightarrow$ QA $\rightarrow$ Prod).
*   **Operabilidad y Costes (FinOps):**
    *   *Estrategia FinOps desde el Inicio:* Etiquetado obligatorio (*labels*) en todos los recursos de GCP (`environment`, `cost_center: 10420-AADD`, `owner`, `layer`, `domain`, `project: aadd-migration`) para una imputación granular de costes.
    *   *Control de Network Egress:* Mitigación activa del tráfico de salida hacia Azure mediante **BigQuery BI Engine** y tablas pre-agregadas en la capa Gold, reduciendo la tasa de transferencia en más de un 80%.

## 2.6. Exclusiones, supuestos y limitaciones {#2.6.-exclusiones,-supuestos-y-limitaciones}

### 2.6.1. Exclusiones {#2.6.1.-exclusiones}

De conformidad con el alcance formal de la Fase 1 (*Lift & Shift*) establecido en el Discovery v1.0.0, quedan formalmente excluidas del presente proyecto:

*   **Casos de Uso de Futuras Etapas (FE-01 y FE-02):**
    *   *Acceso para Científicos de Datos (FE-01):* Desarrollo y entrenamiento de modelos de Machine Learning con Vertex AI.
    *   *Gobierno del Dato en GCP (FE-02):* Implementación formal de herramientas de catálogo corporativo (**Google Dataplex / Knowledge Catalog**). Ambas iniciativas se abordarán en fases posteriores una vez estabilizada la Fase 1.
*   **Refactorización Profunda de Pipelines a Dataform / dbt:** La Fase 1 ejecuta una traslación directa (*Lift & Shift*) del código PySpark hacia Dataproc Serverless.
*   **Adaptación de Lakehouse Federation (LHF) a BigQuery:** BigQuery no dispone de conector homólogo nativo para federar consultas sobre Dynamics CRM o SQL Server; su reemplazo se realiza mediante canalizaciones de ingesta batch/JDBC con Dataproc.

### 2.6.2. Supuestos {#2.6.2.-supuestos}

*   **Accesibilidad y Conectividad:** Infraestructura y SAU de Codere proporcionarán la conectividad VPN, resolución DNS y credenciales necesarias para acceder a los orígenes de datos transaccionales.
*   **Inmutabilidad de Reglas SOX:** Las definiciones lógicas y matemáticas de las métricas en los repositorios actuales de Azure DevOps (`datacore`) son válidas, están aprobadas por auditoría y no requieren modificaciones.
*   **Disponibilidad de Microsoft Fabric F64:** Codere mantendrá la capacidad dedicada F64 en Azure para alojar el modelo semántico del Cubo de Producto y conectarlo a BigQuery en modo DirectQuery.

### 2.6.3. Limitaciones técnicas {#2.6.3.-limitaciones-técnicas}

*   **Ventana de Retención Crítica en Origen (Playtech y Genbet):** La purga de transacciones a los 3 días en las bases de datos de apuestas online de México impone una restricción operativa estricta para la ingesta.
*   **Volumetría Real Acumulada de 28 TB (665 Tablas):** La volumetría descubierta triplica la estimación original de 10 TB, exigiendo una estricta política de archivado a Coldline en Cloud Storage para controlar costes.
*   **Seguridad y VPN:** Acceso condicionado a túneles VPN gestionados por SAU y restricciones de red que impiden direccionamiento IP público en los recursos de cómputo.

# **3\. Diseño de arquitectura a alto nivel** {#3.-diseño-de-arquitectura-a-alto-nivel}

Este apartado define la **visión estructural** de la solución diseñada describiendo los principios arquitectónicos, el diagrama general de bloques y la justificación de las decisiones arquitectónicas clave proporcionando una **foto a alto nivel** del sistema.

## 3.1. Principios de arquitectura {#3.1.-principios-de-arquitectura}

La solución se diseña siguiendo principios de ingeniería cloud que garantizan sostenibilidad técnica, rentabilidad operativa (FinOps), seguridad estricta y escalabilidad a largo plazo:

### 3.1.1. Escalabilidad {#3.1.1.-escalabilidad}

*   **Desacoplamiento Total de Cómputo y Almacenamiento:** Separación física y lógica entre el almacenamiento de datos (Cloud Storage para capas crudas y BigQuery para analíticas) y los motores de ejecución (Dataproc Serverless for Spark y BigQuery SQL), permitiendo dimensionar y escalar cada capa de forma independiente según la demanda.
*   **Cómputo Elástico Serverless:** Eliminación radical de clústeres permanentes 24/7 en Azure Databricks. La ejecución de pipelines en GCP utiliza clústeres efímeros y serverless que se aprovisionan al inicio del job, escalan dinámicamente sus ejecutores Spark según el volumen de datos a procesar y se destruyen de inmediato al finalizar, facturando al segundo exacto de cómputo.
*   **Escalado Analítico con BigQuery:** Capacidad de autoescalado transparente de recursos de cómputo (slots) para absorber la concurrencia de consultas analíticas procedentes de Microsoft Fabric F64 y Microsoft Excel, garantizando tiempos de respuesta sub-segundo sin degradación del servicio.

### 3.1.2. Diseño de seguridad {#3.1.2.-diseño-de-seguridad}

*   **Principio de Mínimo Privilegio (PoLP) y Modelo Zero Trust:** Asignación granular de permisos IAM por servicio, entorno y capa de datos. Separación estricta entre el Plano de Control (gestión de infraestructura) y el Plano de Datos (lectura/escritura de información).
*   **Autenticación Keyless (Sin Claves Estáticas):** Prohibición formal de exportar y distribuir ficheros JSON de credenciales de Service Accounts. La autenticación externa se canaliza exclusivamente mediante **Workload Identity Federation (WIF)** federado con Microsoft Entra ID (Azure AD), y la interna mediante Workload Identity nativo.
*   **Cifrado Criptográfico Integral:** Cifrado obligatorio en tránsito mediante protocolos seguros TLS 1.3/1.2 y cifrado en reposo por defecto con el estándar AES-256 (incorporando Customer-Managed Encryption Keys - CMEK con Cloud KMS para columnas con datos sensibles y PII).
*   **Aislamiento Perimetral y Red Privada:** Toda la infraestructura analítica reside dentro de una Virtual Private Cloud (VPC) privada sin direccionamiento IP público en los recursos de procesamiento, habilitando **Private Google Access** para la comunicación con las APIs de GCP y túneles VPN/Interconnect para la conectividad híbrida.

### 3.1.3. Automatización {#3.1.3.-automatización}

*   **Infraestructura como Código (IaC):** Despliegue automatizado, versionado y reproducible del 100% de la infraestructura en GCP (buckets, datasets, service accounts, Cloud Composer, redes y firewalls) mediante **Terraform**. Quedan expresamente prohibidos los cambios manuales en la consola de producción.
*   **Integración y Despliegue Continuo (CI/CD):** Pipelines automatizados en **Azure DevOps** (`datacore`) para validación estática (linters), pruebas unitarias y despliegue continuo de código PySpark, DAGs de Airflow y scripts de Terraform a través de los entornos de Desarrollo, Calidad (QA) y Producción.
*   **Orquestación Unificada de Pipelines:** Centralización de todos los flujos de extracción, transformación y recarga en **Google Cloud Composer (Managed Apache Airflow)**, definiendo dependencias explícitas (DAGs), reintentos automáticos con backoff exponencial y monitorización de SLAs.

### 3.1.4. Observabilidad {#3.1.4.-observabilidad}

*   **Logging Estructurado Centralizado:** Emisión de logs en formato JSON hacia **Cloud Logging**, facilitando la trazabilidad de extremo a extremo, auditorías de cumplimiento normativo SOX y diagnósticos forenses rápidos.
*   **Monitorización de Pipelines y Salud del Dato:** Cuadros de mando unificados en **Cloud Monitoring** que supervisan el estado de ejecución de los jobs, latencia de ingesta, tiempos de procesamiento y control de lag en réplicas AlwaysOn ($< 15$ minutos).
*   **Alertado Proactivo Multicanal:** Notificaciones automatizadas escalonadas por severidad (P1 a P3) hacia canales operativos de ingeniería (Slack / Teams / Email) ante anomalías o fallos de SLA, intentando auto-remediación previa siempre que sea viable.

## 3.2. Diagrama de arquitectura {#3.2.-diagrama-de-arquitectura}

A continuación, se presenta el diagrama de arquitectura objetivo (**TO-BE**) para la **Fase 1 (Lift & Shift)**, que define la convergencia unificada de todas las fuentes de datos (incluyendo la absorción de los procesos legacy SSIS), el procesamiento elástico bajo la arquitectura Medallion en GCP y la explotación analítica transparente en Microsoft Fabric F64 / Excel:

```mermaid
flowchart TB
%% ========================================================
%% ESTILOS Y DEFINICIONES DE CLASE
%% ========================================================
    classDef sourceCard fill:#FFFFFF,stroke:#CBD5E1,stroke-width:1.5px,color:#0F172A,font-size:12px;
    classDef sourceLegacy fill:#FFFFFF,stroke:#10B981,stroke-width:2px,color:#065F46,font-size:12px;
    classDef ingestCard fill:#FFFFFF,stroke:#93C5FD,stroke-width:1.5px,color:#1E3A8A,font-size:11px;
    classDef gcsCard fill:#F8FAFC,stroke:#94A3B8,stroke-width:1.5px,color:#1E293B,font-size:11px;
    classDef bqCard fill:#FFFFFF,stroke:#3B82F6,stroke-width:2px,color:#1E40AF,font-size:11px;
    classDef goldCard fill:#FFFBEB,stroke:#F59E0B,stroke-width:2.5px,color:#78350F,font-weight:bold,font-size:11px;
    classDef biCard fill:#FFF7ED,stroke:#F97316,stroke-width:2px,color:#9A3412,font-size:12px;
    classDef fabricCard fill:#FFFFFF,stroke:#2563EB,stroke-width:2px,color:#1E3A8A,font-size:12px;
    classDef userCard fill:#FFFFFF,stroke:#0D9488,stroke-width:2px,color:#115E59,font-size:12px;
    classDef secCard fill:#F8FAFC,stroke:#64748B,stroke-width:1.5px,color:#0F172A,font-size:11px;
    classDef bannerComposer fill:#EFF6FF,stroke:#3B82F6,stroke-width:2px,color:#1E40AF,font-weight:bold,font-size:13px;

%% ========================================================
%% BLOQUE 1: FUENTES DE DATOS CONVERGIDAS
%% ========================================================
    subgraph SOURCES [" 1. FUENTES DE DATOS (CONVERGENCIA UNIFICADA DE APUESTAS Y LEGACY) "]
        direction TB
        
        subgraph S_CORE [" Orígenes Migrados Core "]
            S1["<b>CodereID & CABA</b><br/>Dynamics CRM (ESP, LATAM)<br/><i>Lag AlwaysOn &lt; 15 min</i>"]:::sourceCard
            S2["<b>BGT Sportsbook</b><br/>Madrid, Valencia, Victoria, Viena<br/><i>~240 jobs (Update_Log)</i>"]:::sourceCard
            S3["<b>PlayTech / Yembet</b><br/>Casino Online México (MySQL)<br/><i>Purga en origen a 3 días</i>"]:::sourceCard
            S4["<b>GenBet API</b><br/>Sportsbook Online México<br/><i>REST API HTTP</i>"]:::sourceCard
            S5["<b>Ficheros CSV / Parquet</b><br/>Traders, Contadores Máquinas B<br/><i>Rutas SFTP / SMB Drops</i>"]:::sourceCard
            S6["<b>Wallet Cosmos DB</b><br/>Saldos y Transacciones Online<br/><i>Arqueo diario 24h</i>"]:::sourceCard
        end

        subgraph S_LEGACY [" Fuentes Legacy Integradas (Sustituyen SSIS) "]
            S7["<b>Customer Service (CCS)</b><br/>Incidencias y Caídas Terminales<br/><i>✓ CONVERGIDO EN COMPOSER</i>"]:::sourceLegacy
            S8["<b>Siebel Retail</b><br/>Club Codere España (Fidelización)<br/><i>✓ CONVERGIDO EN COMPOSER</i>"]:::sourceLegacy
        end
    end

%% ========================================================
%% BLOQUE 2: GOOGLE CLOUD PLATFORM (GCP)
%% ========================================================
    subgraph GCP [" 2. GOOGLE CLOUD PLATFORM (GCP) — ARQUITECTURA MEDALLION & CÓMPUTO ELÁSTICO "]
        direction TB

        COMPOSER["⚡ ORQUESTACIÓN CENTRAL: Google Cloud Composer (Managed Apache Airflow)<br/>DAGs Micro-batch (cada 15 min) & Cierre Diario Contable (-7h) · Absorbe el 100% de core.workflows y paquetes SSIS"]:::bannerComposer

        %% Ingesta
        subgraph INGEST [" Capa de Conectividad e Ingesta Gestionada "]
            I1["<b>Dataproc CRM Extractor</b><br/>Reemplazo Lakehouse Fed.<br/><i>Particionado dinámico JDBC</i>"]:::ingestCard
            I2["<b>Dataproc JDBC Connectors</b><br/>BGT & Playtech MySQL<br/><i>Update_Log & Bloques DER</i>"]:::ingestCard
            I3["<b>Cloud Run / Functions</b><br/>GenBet REST API Extractor<br/><i>Payloads JSON a Landing</i>"]:::ingestCard
            I4["<b>GCS Landing Transfer</b><br/>Drops SFTP / SMB<br/><i>Disparador por evento</i>"]:::ingestCard
            I5["<b>BigQuery Data Transfer</b><br/>Wallet Cosmos DB Batch<br/><i>Exportación de saldos</i>"]:::ingestCard
        end

        %% Motor de Cómputo
        subgraph COMPUTE_MEDALLION [" Dataproc Serverless for Spark (Framework PySpark datacore) "]
            direction LR

            subgraph GCS_STORE [" Cloud Storage (GCS) "]
                M_LANDING["<b>1. LANDING (GCS)</b><br/>gs://codere-landing-*<br/>• Drops SFTP y SMB<br/>• CSV, JSON, Parquet crudo<br/>• Almacenamiento efímero"]:::gcsCard
                M_BRONZE["<b>2. BRONZE (GCS Raw)</b><br/>gs://codere-bronze-*<br/>• Réplica cruda inmutable<br/>• Histórico 28 TB consolidado<br/>• <i>Lifecycle OLM: 90d a Coldline</i>"]:::gcsCard
            end

            subgraph BQ_STORE [" Google BigQuery (Almacenamiento Analítico & Cómputo) "]
                M_SILVER["<b>3. SILVER (BigQuery)</b><br/>dataset: silver_*<br/>• <b>Persistencia Histórica ABM</b><br/>• Salvaguarda anti-purga (3d MX)<br/>• Saneamiento & Deduplicado<br/>• Particionado diario por fecha"]:::bqCard
                M_SILVER_STG["<b>4. SILVER STAGING (BigQuery)</b><br/>dataset: silver_staging_*<br/>• <b>Buffer Técnico de Recálculos</b><br/>• Pipeline 11 pasos tickets BGT<br/>• Regeneración de históricos<br/>• Homologación BGT-GenBet CDC"]:::bqCard
                M_GOLD["<b>5. GOLD (BigQuery)</b><br/>dataset: gold_products_*<br/>• <b>INMUTABILIDAD MÉTRICAS SOX</b><br/>• Modelo Kimball: fact_* & dim_*<br/>• Bicalendario (-7h Negocio)<br/>• Reparto ponderado tickets"]:::goldCard
            end
        end

        %% Aceleración BI & Egress
        BI_ENGINE["🚀 BigQuery BI Engine & Vistas Pre-agregadas en Gold<br/>Caché en memoria sub-segundo + Agregaciones horarias · <b>Mitigación Activa de Network Egress hacia Azure (>80% ahorro)</b>"]:::biCard

        %% Seguridad y Gobernanza
        subgraph SEC_GOV [" Seguridad & Gobernanza Transversal "]
            SEC1["<b>Google Secret Manager</b><br/>Cadenas JDBC, API keys y tokens<br/><i>Reemplazo de Azure Key Vault</i>"]:::secCard
            SEC2["<b>Cloud IAM & Workload Identity</b><br/>Federación WIF con Entra ID<br/><i>PROHIBIDO uso de claves JSON</i>"]:::secCard
            SEC3["<b>Google Dataplex</b><br/>Catálogo de datos y linaje end-to-end<br/><i>Trazabilidad y auditoría SOX</i>"]:::secCard
            SEC4["<b>Protocolo Good to Go</b><br/>• 100% jobs verdes BQ/Dataproc<br/>• Conteo de filas exacto (100%)<br/>• Paridad métrica KPIs (cero disp.)<br/>• Cumplimiento de SLAs & Costes"]:::secCard
        end
    end

%% ========================================================
%% BLOQUE 3: CONSUMO EN MICROSOFT AZURE
%% ========================================================
    subgraph AZURE [" 3. MICROSOFT AZURE — EXPLOTACIÓN ANALÍTICA CORPORATIVA & BUSINESS INTELLIGENCE "]
        direction TB

        subgraph FABRIC_ENV [" Microsoft Fabric (Capacidad F64) "]
            FABRIC["<b>Cubo de Producto (Analysis Services / Modelo Semántico)</b><br/>• 5 Ejes: Retail, Online, Customer Service, Alertas y Club Codere<br/>• Medidas DAX inmutables (YTD, GGR, Gross Win, Arqueos, Premios)<br/>• <b>Conector Nativo Google BigQuery (DirectQuery)</b>"]:::fabricCard
        end

        subgraph CLIENTS [" Herramientas de Visualización & Negocio "]
            PBI["<b>Informes Power BI</b><br/>Dashboards Corporativos<br/><i>Live Connection al modelo</i>"]:::fabricCard
            EXCEL["<b>Microsoft Excel & DAX Studio</b><br/>Tablas Dinámicas / Consultas<br/><i>Analyze in Excel (Sin SQL)</i>"]:::fabricCard
            USERS["<b>190 - 200 Usuarios de Negocio</b><br/>Traders, Finanzas, Operaciones<br/><i>Cero impacto en sus flujos</i>"]:::userCard
            ENTRA["<b>Microsoft Entra ID</b><br/>SSO / SCIM Corporativo<br/><i>Federado vía WIF con GCP IAM</i>"]:::secCard
        end
    end

%% ========================================================
%% RELACIONES Y FLUJOS
%% ========================================================
%% De Orígenes a Ingesta
    S1 & S7 --> I1
    S2 & S3 & S8 --> I2
    S4 --> I3
    S5 --> I4
    S6 --> I5

%% De Ingesta a Almacenamiento Medallion
    I4 --> M_LANDING
    M_LANDING --> M_BRONZE
    I1 & I2 & I3 & I5 --> M_BRONZE
    M_BRONZE --> M_SILVER
    M_SILVER --> M_SILVER_STG
    M_SILVER_STG --> M_GOLD

%% De Gold a Aceleración BI
    M_GOLD --> BI_ENGINE

%% Control de Orquestación
    COMPOSER -.-> INGEST
    COMPOSER -.-> COMPUTE_MEDALLION

%% Relaciones de Seguridad
    SEC1 -.-> INGEST
    SEC2 -.-> GCP
    SEC3 -.-> COMPUTE_MEDALLION

%% Cruce Cloud (GCP -> Azure)
    BI_ENGINE ==>|"Conector Nativo BigQuery (DirectQuery) / Egress Optimizado"| FABRIC
    FABRIC --> PBI
    FABRIC --> EXCEL
    PBI & EXCEL --> USERS

%% Federación de Identidad
    ENTRA -.->|"SSO / Workload Identity Federation (WIF)"| SEC2
    ENTRA -.->|"Autenticación Usuario"| FABRIC
```

**Resumen Ejecutivo del Flujo de Datos (End-to-End):**

1.  **Ingesta Heterogénea y Landing:** Los datos transaccionales se extraen desde los orígenes de apuestas (BGT, Dynamics CRM, Playtech MySQL, API GenBet, Cosmos DB Wallet, CCS y Siebel) mediante conectores gestionados por Cloud Composer y Dataproc. Los ficheros externos y drops aterrizan en la zona **Landing** de Google Cloud Storage (GCS) sin transformación previa.
2.  **Capa Bronce (GCS Raw):** Las réplicas crudas de los sistemas de origen se persisten en formato columnar comprimido (Parquet) en Cloud Storage, asegurando inmutabilidad y habilitando la política de ciclo de vida (OLM a los 90 días hacia Coldline) para gestionar eficazmente los **28 TB** de histórico.
3.  **Procesamiento y Normalización en Capa Silver (BigQuery):** Los jobs de **Dataproc Serverless for Spark** (ejecutando el framework PySpark adaptado de Codere) procesan los datos crudos hacia tablas nativas de BigQuery. La capa Silver asume el rol crítico de **persistencia histórica operacional con trazabilidad ABM**, salvaguardando los datos ante orígenes con políticas de purga agresivas (ej. 3 días en Playtech México).
4.  **Buffer Técnico en Capa Silver Staging (BigQuery):** Actúa como zona intermedia de cálculo para resolver transformaciones de alta complejidad sin sobrecargar Bronze ni Silver: ejecuta el pipeline de 11 pasos para boletos de BGT, resuelve homologaciones CDC entre BGT y GenBet, y gestiona recálculos incrementales.
5.  **Capa Gold y Modelo Dimensional (BigQuery):** Materializa las tablas de hechos (`fact_*`) y dimensiones (`dim_*`) del modelo dimensional de Kimball, integrando las reglas del bicalendario (-7 horas de cierre de negocio) y el reparto ponderado de tickets, bajo estricta **inmutabilidad de métricas auditadas bajo normativa SOX**.
6.  **Aceleración BI y Mitigación de Egress:** Se despliega **BigQuery BI Engine** y un set de vistas pre-agregadas en Gold para resolver las consultas analíticas en memoria sub-segundo, mitigando en más de un 80% el volumen de datos salientes transferidos hacia Microsoft Azure.
7.  **Explotación en Microsoft Fabric F64 / Excel:** El modelo semántico corporativo en **Microsoft Fabric (F64)** se conecta a BigQuery mediante DirectQuery a través de su conector nativo. Los **190–200 usuarios de negocio** consumen sus cuadros de mando en Power BI y tablas dinámicas en Excel de forma transparente y sin fricción técnica.

## 3.3. Descripción de componentes {#3.3.-descripción-de-componentes}

### 3.3.1. Capa de ingesta y orígenes {#3.3.1.-capa-de-ingesta-y-orígenes}

Esta capa es responsable de conectarse de forma autenticada y segura a los sistemas operacionales de Codere, transportando la información hacia la plataforma analítica sin degradar el rendimiento transaccional:

*   **Dataproc CRM Extractor (Reemplazo de Lakehouse Federation):** Jobs de Spark en Dataproc Serverless que sustituyen la federación de consultas de Databricks, conectándose mediante JDBC con particionado dinámico por rangos de fecha/ID a las réplicas de Microsoft Dynamics CRM (CodereID y CABA). Incorpora la comprobación previa obligatoria del lag AlwaysOn en `[Monitoring].[dbo].[ControlRepLagAG]` (abortando si el retraso supera los 15 minutos).
*   **Dataproc JDBC Connectors (BGT y Playtech MySQL):** Canalizaciones optimizadas que procesan microservicios de BGT (Madrid, Valencia, Victoria, Viena) apoyándose en la tabla de marcas de cambio `dbo.Update_Log_Notifications` con control incremental por `LastLoadedIncrementId`, y extracción por bloques (`der_update_time`) sobre las 69 tablas de Playtech México.
*   **Cloud Run / Cloud Functions (APIs REST):** Microservicios serverless ligeros en Python que invocan periódicamente los endpoints REST de GenBet API (`placed_bets`, `settled_bets`, `resettled_bets`, campañas), depositando las cargas útiles JSON directamente en Cloud Storage.
*   **GCS Landing Transfer:** Mecanismo basado en Cloud Storage Triggers y Cloud Run para la captura y movimiento de ficheros planos depositados por traders o sistemas de contadores de salas en servidores SFTP o carpetas compartidas de red (SMB/UNC).
*   **BigQuery Data Transfer / Cosmos DB Ingestion:** Exportación periódica programada de transacciones monetarias y saldos en tiempo real de jugadores desde Azure Cosmos DB (Wallet) hacia BigQuery, permitiendo el arqueo diario contable.
*   **Convergencia de Fuentes Legacy (Ex-SSIS):** Integración de los flujos de Customer Service / CCS y Siebel / Club Codere España en Cloud Composer y Dataproc, permitiendo el comisionamiento definitivo de los servidores de integración de SQL Server.

**Inventario y Volumetría Global Descubierta:**  
Las volumetrías detalladas de las tablas de origen se encuentran consolidadas en el anexo oficial [\[Codere\] Inventario de recursos descubiertos](https://docs.google.com/spreadsheets/u/2/d/16-BIGi9gaLR-KNBNUzCZJ-Erm603-zGlLfLsDhUcivs/edit), pestaña *Volumetrías*. Las réplicas de origen de Apuestas Deportivas suman **28 TB en 665 tablas**, siendo **Playtech México y BGT Madrid** los orígenes de mayor volumen.

| Fuente | Entidad / Módulo | Volumetría / Registros | Frecuencia | Método de Ingesta en GCP |
| :--- | :--- | :--- | :--- | :--- |
| **BGT Sportsbook** (Madrid, Valencia, Victoria, Viena) | `BettingService` (`tickets`, `bets`, `legs`), `BonusService`, `Payment`, `UserService`, `GeneralService` | ~240 tablas / Alta volumetría transaccional (~12 TB) | Micro-batch (cada 15 min) y Diario (Viena) | Dataproc Serverless JDBC incremental (`Update_Log_Notifications`) |
| **Microsoft Dynamics CRM** (CodereID y CABA) | `contactbase`, `accountbase`, `cdr_gametransaction*`, `cdr_gamesessionbase`, `cdr_transactionbase` | ~5 TB acumulados | Micro-batch (cada 15 min) con control de lag | Dataproc Serverless JDBC con chequeo AlwaysOn ($<15$ min) y particionado dinámico |
| **Playtech / Yembet** (Casino Online México) | `walletgameactionfacts`, `walletactionfacts`, `player_decrypted`, `player_personal`, `playerloginsessions` | ~69 tablas MySQL (purga a 3 días en origen) | Horario y Diario por bloques | Dataproc Serverless JDBC particionado por bloques temporales (`der_update_time`) |
| **GenBet API** (Sportsbook Web México) | Endpoints REST: `placed_bets`, `settled_bets`, `campaigns`, `bonus` | Cargas útiles JSON incrementales | Micro-batch (cada 15 min) | Cloud Run / Cloud Functions invocando API REST a Landing GCS |
| **Azure Cosmos DB** (Wallet Online) | Transacciones monetarias de billetera, saldos en tiempo real de jugadores | Millones de transacciones diarias | Horario / Cierre Diario 24h | BigQuery Data Transfer / Exportación Serverless |
| **Ficheros de Negocio** (Traders / Hostelería) | Boletos manuales de traders, contadores máquinas B España (`contadores_*.parquet`, Crespo, ABanca) | Miles de archivos periódicos | Diario por fichero | GCS Landing Transfer (Storage Triggers / SFTP) |
| **Customer Service - CCS** (Ex-SSIS Legacy) | Incidencias de soporte, tickets de clientes, llamadas de centralita, caídas de terminales | Base de datos relacional (~500 GB) | Diario nocturno | Dataproc Serverless JDBC orquestado por Composer |
| **Siebel Retail** (Ex-SSIS Legacy) | Club Codere España: parque de máquinas (`s_asset`), auditoría de salas, fidelización y puntos | Base de datos relacional (~1.5 TB) | Diario nocturno | Dataproc Serverless JDBC orquestado por Composer |

### 3.3.2. Capa de procesamiento y lógica de negocio {#3.3.2.-capa-de-procesamiento-y-lógica-de-negocio}

*   **Dataproc Serverless for Spark (Motor Distribuido Principal):**
    *   Ejecuta aproximadamente el **70% de la carga analítica** correspondiente a las transformaciones complejas desde Bronze hacia Silver y Silver Staging *(OBS: De acuerdo con lo reflejado en el Discovery v1.0.0, no ha sido posible validar de manera independiente el porcentaje de distribución de los jobs entre ambas herramientas de procesamiento —70% Databricks vs. 30% SSIS—; dicha información proviene de lo expuesto por Codere en las sesiones de levantamiento)*.
    *   Alberga el framework de desarrollo propio de Codere en Python (PySpark), preservando las rutinas de lectura/escritura optimizada, tipado estricto y saneamiento de datos sin necesidad de reescribir la lógica de negocio a otros lenguajes.
    *   Opera bajo un modelo efímero: no existen clústeres encendidos de forma permanente. Cada tarea de Cloud Composer dispara un lote de Dataproc Serverless con autoescalado elástico de workers.
*   **Google BigQuery SQL Engine (Transformación Analítica y Cómputo Dimensional):**
    *   Ejecuta las transformaciones SQL para la consolidación final de la capa Gold (`gold_products.sportbook.dim_*` y `gold_products.sportbook.fact_*`).
    *   Implementa procedimientos SQL para la resolución del bicalendario (-7 horas), desnormalizaciones de alto rendimiento y el recálculo ponderado de importes de tickets de apuestas deportivas.
*   **Estrategia de Procesamiento Batch y Micro-batch:**
    *   *Micro-batch de Alta Frecuencia (cada 15 minutos):* Aplicado a las tablas transaccionales críticas de BGT, Dynamics CRM y Playtech México para garantizar la frescura del dato analítico requerida por traders y operaciones.
    *   *Batch Horario:* Consolidación de sesiones de juego de casino, movimientos de saldo y agrupaciones intermedias en Silver Staging.
    *   *Batch Diario Nocturno:* Procesos pesados de cierre contable, cuadre de bicalendario (jornada 07:00 a 06:59), reconciliación matemática de saldos de billetera y recarga dimensional completa de la capa Gold.

### 3.3.3. Capa de persistencia y almacenamiento {#3.3.3.-capa-de-persistencia-y-almacenamiento}

La arquitectura implementa el patrón **Medallion Extendido**, adaptado formalmente a los servicios nativos de Google Cloud:

*   **1. Capa Landing (Google Cloud Storage - Efímero):**
    *   *Ubicación:* `gs://codere-landing-[env]/`
    *   *Función:* Zona de aterrizaje temporal para ficheros externos (CSV, JSON, Parquet) depositados vía SFTP o SMB. Los datos se eliminan automáticamente tras su promoción a Bronze (retención máxima: 7 días).
*   **2. Capa Bronze (Google Cloud Storage - Raw inmutable):**
    *   *Ubicación:* `gs://codere-bronze-[env]/` (sustituyendo a los contenedores actuales en Azure Data Lake Storage Gen2: `azdisprddatastorage` y `azdisweeumegastorage`).
    *   *Función:* Almacén inmutable de las réplicas exactas de los orígenes transaccionales en formato columnar abierto **Parquet**. Permite auditar y regenerar la historia analítica completa ante cualquier fallo en capas posteriores.
    *   *Gestión del Ciclo de Vida (OLM para 28 TB):* Regla automática de Object Lifecycle Management que transiciona los ficheros con más de 90 días de antigüedad hacia almacenamiento **Coldline**, y hacia **Archive** a los 365 días, reduciendo los costes de almacenamiento histórico en más de un 75%.
*   **3. Capa Silver (Google BigQuery - Persistencia Histórica Operacional):**
    *   *Ubicación:* Datasets `silver_[fuente]` en BigQuery.
    *   *Rol Estratégico en Codere:* Limpieza, tipificación de datos, deduplicación por clave primaria y **persistencia histórica operacional con trazabilidad ABM (Altas, Bajas y Modificaciones)**. Actúa como salvaguarda indispensable para asegurar la disponibilidad de datos de orígenes transaccionales que purgan rápidamente sus tablas (ej. ventana de 3 días en Playtech y Genbet para México).
*   **4. Capa Silver Staging (Google BigQuery - Buffer Técnico de Recálculos):**
    *   *Ubicación:* Datasets `silver_staging_[dominio]` en BigQuery.
    *   *Función:* Buffer de cálculo técnico diseñado para resolver recálculos incrementales, absorber el pipeline secuencial de 11 pasos de tickets de BGT, homologaciones CDC entre BGT y GenBet, y regenerar históricos analíticos sin tocar la capa Bronze.
*   **5. Capa Gold (Google BigQuery - Modelo Dimensional Corporativo):**
    *   *Ubicación:* Datasets `gold_products_[dominio]` en BigQuery.
    *   *Función:* Capa analítica de consumo final gobernada por el modelo dimensional de Kimball (`dim_*` y `fact_*`). Alberga las definiciones y métricas auditadas bajo **normativa SOX**, asegurando la inmutabilidad métrica y la aplicación estricta del bicalendario.

### 3.3.4. Capa de consumo {#3.3.4.-capa-de-consumo}

La capa de consumo está concebida para brindar una experiencia de usuario totalmente transparente y sin fricciones a la masa crítica de negocio de Codere, evolucionando desde la solución actual (Power BI conectado a Databricks Serverless y Databricks Lakeview Dashboard) hacia la plataforma unificada en GCP:

*   **1. Business Intelligence Corporativo (Power BI sobre Microsoft Fabric F64):**
    *   El modelo semántico centralizado del Cubo de Producto permanece alojado en la capacidad dedicada **Microsoft Fabric F64** en Azure.
    *   Se conecta a Google BigQuery mediante el conector nativo certificado en modo **DirectQuery**, resolviendo las medidas DAX (YTD, GGR, Gross Win, ratios de rentabilidad y arqueos) directamente sobre las tablas Gold.
*   **2. Explotación Analítica en Microsoft Excel y DAX Studio:**
    *   Los entre **190 y 200 usuarios de negocio** (Traders, Finanzas, Control de Gestión) continúan interactuando con el sistema mediante tablas dinámicas de Excel a través de la funcionalidad corporativa *Analyze in Excel*, y mediante DAX Studio para diagnósticos analíticos.
    *   Los usuarios se autentican contra el modelo semántico de Fabric mediante Single Sign-On (SSO) con Microsoft Entra ID; **no requieren credenciales técnicas de BigQuery ni escribir consultas SQL directas**.
*   **3. Aceleración y Mitigación Activa de Network Egress (BigQuery BI Engine):**
    *   Para mitigar el riesgo de costes por tráfico de salida de red (*network egress*) desde BigQuery hacia Azure, se configuran reservas de memoria en **BigQuery BI Engine** para cachear en memoria las tablas y dimensiones más consultadas.
    *   Asimismo, se diseñan vistas y tablas pre-agregadas en la capa Gold para que las consultas de Power BI y Excel resuelvan totales agregados (por hora, día, sala, socio y juego), evitando transferir millones de registros transaccionales atómicos a través de internet y **reduciendo el volumen de salida en más de un 80%**.

## 3.4. Decisiones de diseño {#3.4.-decisiones-de-diseño}

A continuación, se documentan las decisiones de arquitectura técnica fundamentales adoptadas para la Fase 1, detallando las alternativas evaluadas y la justificación técnica y económica de la elección final:

| Decisión Arquitectónica | Opción Elegida (TO-BE) | Alternativa Descartada | Justificación Técnica y de Negocio |
| :--- | :--- | :--- | :--- |
| **Motor de Orquestación Central** | **Google Cloud Composer (Apache Airflow)** | Azure Data Factory / Cloud Workflows / SSIS | Unifica el 100% de la orquestación en una única herramienta gestionada, permitiendo migrar y gobernar los ~580+ jobs de Databricks Asset Bundles (`core.workflows`) y absorber los paquetes legacy SSIS de CCS y Siebel con control nativo de dependencias complejas. |
| **Motor de Procesamiento Spark** | **Dataproc Serverless for Spark** | Clústeres Dataproc en GCE persistentes / Databricks en GCP | Elimina el gasto fijo de clústeres siempre activos 24/7 (FinOps), factura al segundo de cómputo y permite ejecutar directamente el framework corporativo PySpark de Codere sin reescribir la lógica de negocio. |
| **Data Warehouse Analítico** | **Google BigQuery** | Snowflake en GCP / Databricks SQL Warehouses | Solución serverless nativa de GCP con desacoplamiento total de almacenamiento y cómputo, alto rendimiento analítico, integración nativa con Cloud Storage y aceleración en memoria mediante BI Engine. |
| **Ubicación del Modelo Semántico de BI** | **Microsoft Fabric (Capacidad F64)** | Migración de dashboards a Looker / Re-implementación en Power BI Import masivo | Preserva íntegramente las medidas DAX y esquemas auditados bajo normativa SOX, garantizando continuidad operativa absoluta y cero fricción para los 190–200 usuarios de negocio que consumen Power BI y Excel. |
| **Estrategia de Conectividad BI y Egress** | **DirectQuery con BigQuery BI Engine y Tablas Pre-agregadas** | Import masivo continuo / Consultas SQL transaccionales atómicas | Minimiza el tráfico de salida de datos (*network egress*) entre GCP y Azure en más de un 80%, evitando sobrecostes imprevistos en la facturación cloud y optimizando los tiempos de refresco de cuadros de mando. |
| **Autenticación y Gestión de Identidades** | **Workload Identity Federation (WIF) con Microsoft Entra ID** | Claves de Service Account estáticas (archivos JSON) | Cumple con los estándares de Ciberseguridad de Codere (Zero Trust y Keyless), eliminando el riesgo de fuga de credenciales en estaciones de trabajo y centralizando el ciclo de vida de identidades en Entra ID. |
| **Modelo de Precios de BigQuery** | **Híbrido: BigQuery Editions (Enterprise) en PRD y On-Demand en DEV/QA** | On-Demand puro en todos los entornos / Flat-Rate anual rígido | En Producción, Editions Enterprise con reserva acotada de slots (0 a 400) establece un cortafuegos financiero predecible ante consultas recurrentes de BI; en Desarrollo y QA, On-Demand ($6.25/TB) garantiza máxima rentabilidad pagando solo por consultas esporádicas. |

# 

# **4\. Diseño técnico detallado y flujos de datos** {#4.-diseño-técnico-detallado-y-flujos-de-datos}

Esta sección desciende al nivel de implementación detallando la configuración del stack, la lógica de los pipelines, las especificaciones por capa de la arquitectura de datos y las estrategias de optimización física.

El stack tecnológico detallado a continuación garantiza la equivalencia funcional del 100% bajo el enfoque *Lift & Shift*, asegurando la paridad con la plataforma actual de Azure Databricks y la compatibilidad con el modelo de consumo en Microsoft Fabric.

## 4.1. Stack tecnológico {#4.1.-stack-tecnológico}

A continuación se detallan los componentes tecnológicos seleccionados para conformar la solución en Google Cloud Platform:

*   **Capa de Ingesta y Conectividad**  
    *   **Tecnología:** Dataproc Serverless (extractores JDBC y conectores de bases de datos), Cloud Run / Cloud Functions (microservicios para APIs REST), Storage Transfer Service / Eventarc (transferencia de ficheros SFTP/SMB), y BigQuery Data Transfer Service (Cosmos DB Wallet).  
    *   **Justificación:** Sustituye de forma nativa a Azure Data Factory y las consultas de Lakehouse Federation de Databricks, garantizando conectividad segura hacia bases de datos relacionales on-premise/cloud y endpoints REST sin requerir clústeres permanentes.
*   **Capa de Almacenamiento y Data Lakehouse**  
    *   **Tecnología:** Google Cloud Storage (GCS) para las capas Landing y Bronze; Google BigQuery para las capas Silver, Silver Staging y Gold.  
    *   **Justificación:** Cloud Storage proporciona almacenamiento de objetos de bajo coste, alta durabilidad y soporte nativo de políticas de ciclo de vida (OLM) para gestionar los 28 TB de histórico. BigQuery aporta un motor columnar serverless altamente optimizado con soporte de transacciones ACID, particionamiento temporal y clustering.
*   **Capa de Procesamiento y Transformación**  
    *   **Tecnología:** Dataproc Serverless for Spark (ejecutando el framework PySpark de Codere) y BigQuery SQL nativo (procedimientos almacenados y vistas analíticas).  
    *   **Justificación:** Permite trasladar de forma directa (*Lift & Shift*) el 100% de la base de código PySpark alojada en el repositorio `datacore`, preservando la lógica de saneamiento y deduplicación sin incurrir en costes fijos de infraestructura 24/7. BigQuery SQL asume el cómputo final de hechos y dimensiones.
*   **Capa de Consumo y Explotación Analítica**  
    *   **Tecnología:** Microsoft Fabric (Capacidad F64) alojando el modelo semántico del Cubo de Producto (Analysis Services), consumido mediante Power BI, Microsoft Excel y DAX Studio; acelerado con BigQuery BI Engine.  
    *   **Justificación:** Mantiene inalteradas las medidas DAX auditadas bajo normativa SOX y garantiza total transparencia para los 190–200 usuarios de negocio. BI Engine y vistas pre-agregadas mitigan en más de un 80% el coste de network egress.
*   **Orquestación y Automatización de Workflows**  
    *   **Tecnología:** Google Cloud Composer (Apache Airflow 2.x totalmente gestionado).  
    *   **Justificación:** Unifica en un único orquestador empresarial los flujos de Databricks Asset Bundles (`core.workflows`) y los paquetes SSIS legacy de Customer Service y Siebel, gestionando dependencias complejas, reintentos automáticos y monitorización de SLAs.
*   **Gestión de Secretos y Seguridad**  
    *   **Tecnología:** Google Secret Manager y Cloud IAM con Workload Identity Federation (WIF).  
    *   **Justificación:** Custodia centralizada de cadenas de conexión JDBC, API keys y tokens, eliminando credenciales en código y prohibiendo la distribución de archivos de claves JSON.

## 4.2. Diseño de data pipelines {#4.2.-diseño-de-data-pipelines}

### 4.2.1. Estrategia de carga de datos {#4.2.1.-estrategia-de-carga-de-datos}

*   **Tipo de Carga:**  
    *   **Carga Incremental (Delta / CDC):** Basada en marcas de agua temporales (*watermarks*) y puntos de control registrados en tablas de estado (`config.load_checkpoint`). En BGT, la extracción se apoya en `dbo.Update_Log_Notifications` controlando el último identificador cargado (`LastLoadedIncrementId`). En Dynamics CRM, se utiliza el timestamp de modificación de registros (`ModifiedOn`) y en Playtech la columna `der_update_time`.
    *   **Control Obligatorio de Lag de Replicación AlwaysOn (Dynamics CRM):** Antes de ejecutar la extracción de CodereID o CABA, la tarea inicial del pipeline consulta la réplica transaccional en `[Monitoring].[dbo].[ControlRepLagAG]`. Si `EstimatedDataLoss >= 15 minutos`, el pipeline se detiene inmediatamente para evitar procesar datos inconsistentes.
*   **Frecuencia de Ejecución:**  
    *   **Micro-batch cada 15 minutos:** Ingesta de alta frecuencia para entidades transaccionales críticas de apuestas (boletos, líneas y pagos de BGT), CRM online (cuentas y contactos de Dynamics) y apuestas web (GenBet API).
    *   **Batch Horario:** Extracción de transacciones monetarias de billetera (Cosmos DB Wallet), sesiones de juego de casino online de Playtech y trazabilidad de logins.
    *   **Batch Diario Nocturno:** Procesamiento de cierre contable diario, sincronización de orígenes legacy (Customer Service y Siebel Retail) y consolidación del modelo dimensional Gold.
*   **Patrón de Carga Masiva por Bloques (`Pipeline By Block`):**  
    Para tablas transaccionales de extrema volumetría (como transacciones de casino `cdr_gametransaction*` o apuestas masivas), se implementa un sub-pipeline dinámico:
    1.  La tarea `generate_ranges_dates` evalúa las fechas mínima y máxima a procesar y genera un arreglo JSON de bloques temporales homogéneos.
    2.  La tarea `For_Each` ejecuta de forma paralela y concurrente el procesamiento por cada bloque temporal en Dataproc.
    3.  La tarea `update_checkpoint_table` actualiza el checkpoint global de forma atómica una vez que todos los bloques han concluido exitosamente, evitando condiciones de carrera.
*   **Criterio de Reprocesamiento y Cargas Históricas:**  
    Todos los pipelines admiten ejecución en modo `Full` o `ByDate` gobernados por los parámetros de ejecución `DATE_INI`, `DATE_FIN` y `MODE`, permitiendo regenerar ventanas históricas bajo demanda sin modificar el código del pipeline.
*   **Excepciones y Tablas Maestras:**  
    Las dimensiones estáticas y tablas maestras de reducida volumetría (ej. configuración general `UserService.UMParameterValues`, catálogos de juegos de casino o tablas de divisas) se cargan mediante estrategia **Snapshot Completo con Sobreescritura (Truncate & Load)** para simplificar la sincronización.

### 4.2.2. Estrategia de transformación de datos {#4.2.2.-estrategia-de-transformación-de-datos}

Se adopta un paradigma arquitectónico **ELT (Extract, Load, Transform)** estructurado:

*   **Ingesta Directa sin Pérdida (Extract & Load):** Los datos de los orígenes se extraen y depositan inmediatamente en crudo en Cloud Storage (*Landing* y *Bronze* en Parquet), garantizando que la información esté respaldada de forma inmutable y con la mínima latencia.
*   **Transformación y Refinamiento Distribuido (Transform):**
    *   *De Bronze a Silver:* Dataproc Serverless ejecuta las transformaciones del framework PySpark corporativo de Codere (`src/python/`). Se aplican normalizaciones de tipos, eliminación de caracteres especiales, saneamiento de nulos y deduplicación técnica por clave primaria.
    *   *De Silver a Silver Staging:* Se ejecutan los pipelines complejos de consolidación, destacando el **pipeline secuencial de 11 pasos de tickets de BGT** (`silver_staging.etl.bgt_sport_bet_ticket`), donde se computan combinatorias, marcas de freebets, payback, mejora de premios y nodo reasignado.
    *   *De Silver Staging a Gold:* BigQuery ejecuta procedimientos SQL de alto rendimiento para calcular las tablas de hechos y dimensiones de Kimball, aplicando la lógica de reparto ponderado de tickets y las marcas temporales del bicalendario.

### 4.2.3. Estrategia de calidad del dato {#4.2.3.-estrategia-de-calidad-del-dato}

Para evitar la propagación de anomalías hacia el Cubo de Producto y los informes corporativos, se implementa un control de calidad escalonado en tres niveles:

*   **Framework de Validación:** Combinación de validaciones procedimentales en el framework PySpark de Dataproc Serverless con comprobaciones automatizadas y aserciones SQL en BigQuery.
*   **Controles Implementados:**
    *   *Validación Estricta de Esquemas:* Verificación de tipos de datos, nulabilidad de claves primarias y campos obligatorios. **Acción ante fallo:** Detención inmediata del pipeline (*Fail Fast*).
    *   *Control de Lag de Replicación en Réplicas CRM:* Chequeo en `ControlRepLagAG`. Si lag $> 15$ min, aborto de ejecución preventivo.
    *   *Deduplicación por Clave de Negocio:* Uso de ventanas analíticas `ROW_NUMBER() OVER (PARTITION BY id ORDER BY update_time DESC) = 1` para retener la foto más reciente de cada registro.
    *   *Validación de Arqueo de Saldos (Wallet):* Comprobación matemática estricta: $\text{Saldo Inicial} + \Delta\text{Movimientos} = \text{Saldo Final}$. **Acción ante fallo:** Alerta de discrepancia y puesta en cuarentena del registro.
    *   *Integridad Referencial en Dimensiones:* Validación de claves foráneas entre hechos y dimensiones (clientes, salas, terminales, licencias). En caso de registros huérfanos, se reasignan a un registro centinela (`id = 0`, 'No Informado') para evitar la pérdida de métricas transaccionales y se genera una notificación de advertencia.
*   **Manejo de Errores y Dead Letter Queue (DLQ):**  
    Los registros que presentan inconsistencias no bloqueantes se desvían a tablas de cuarentena en BigQuery (`silver_staging.*_dlq`) con metadatos del error para su posterior análisis forense por los ingenieros de datos.
*   **Notificaciones:** Alertas automáticas al canal de operaciones `#data-ops-alerts` detallando el pipeline afectado, código de error y volumen de registros desviados.

### 4.2.4. Estrategia de orquestación de datos {#4.2.4.-estrategia-de-orquestación-de-datos}

La orquestación centralizada de la plataforma se implementa sobre **Google Cloud Composer (Managed Apache Airflow 2.x)**, eliminando la dispersión de flujos y asumiendo el control de los ~580+ jobs inventariados.

*   **Definición como Código (Data Pipelines as Code):** Todos los flujos se implementan como DAGs en Python versionados en Azure DevOps (`datacore/core.workflows`). Cada DAG es testeable localmente y se despliega mediante CI/CD.
*   **Organización y Agrupación de DAGs:**  
    Los flujos se estructuran por dominio de negocio, capa Medallion y frecuencia de ejecución, respetando la convención de nomenclatura estándar:  
    $$\mathbf{dag\_[frecuencia]\_[dominio]\_[capa]\_[entidad]}$$  
    *Ejemplos:* `dag_microbatch_bgt_silver_tickets`, `dag_daily_masterdata_gold_dim`, `dag_daily_finance_closing`.
*   **Gestión de Dependencias:**
    *   *Intra-Pipeline:* Secuencialidad estricta entre tareas (`Extract` $\rightarrow$ `Validate` $\rightarrow$ `Transform` $\rightarrow$ `Promote`). Si una tarea previa falla, las subsiguientes no se ejecutan.
    *   *Inter-Pipeline:* Coordinación desacoplada mediante sensores de tareas externas (`ExternalTaskSensor`) y disparadores de datasets. Los pipelines de hechos de la capa Gold no inician su ejecución hasta que el pipeline de dimensiones corporativas haya concluido exitosamente.
    *   *Precedencia Serial en Dimensiones Gold:* El orquestador impone la jerarquía de carga: `systems` $\rightarrow$ `license` $\rightarrow$ `thirdparties` $\rightarrow$ `partnership` $\rightarrow$ `geography` $\rightarrow$ `hall` $\rightarrow$ `terminals` $\rightarrow$ `customercard` $\rightarrow$ `customer` $\rightarrow$ `nodes`.
*   **Triggers y Disparadores:**
    *   *Temporales (Cron):* Expresiones cron para micro-batches (`*/15 * * * *`) y procesos de cierre diario nocturno (`0 7 * * *` hora local / cierre contable).
    *   *Por Eventos (Storage Triggers):* Sensores de Cloud Storage activados ante la llegada de nuevos ficheros planos de traders o contadores a la capa Landing.
*   **Resiliencia y Reintentos:**
    *   *Fallos Transitorios:* Hasta 3 reintentos automáticos con retroceso exponencial (*exponential backoff* de 2, 4 y 8 minutos) para solventar caídas temporales de red o timeouts JDBC.
    *   *Fallos Deterministas:* Errores de sintaxis, discrepancias de esquema o lag AG $> 15$ min abortan la ejecución inmediatamente (*Fail Fast*) y notifican al equipo de soporte.

## 4.3. Arquitectura de Datos {#4.3.-arquitectura-de-datos}

### 4.3.1 Capa Bronze {#4.3.1-capa-bronze}

La capa **Bronze** es el repositorio de datos crudos e inmutables. Almacena las réplicas fieles de las fuentes operacionales sin transformaciones de negocio, agregando metadatos técnicos de control.

*   **Principios Rectores:**
    *   *Inmutabilidad:* Los ficheros escritos en Bronze nunca se modifican ni se sobreescriben.
    *   *Auditabilidad:* Permite reprocesar la historia completa (replay) ante evoluciones en las reglas de transformación de capas superiores.
    *   *Acceso:* Restringido exclusivamente a procesos batch de ingeniería; inaccesible para usuarios finales de negocio.
*   **Especificaciones de Implementación:**
    *   *Formato de Almacenamiento:* Ficheros columnares **Parquet** con compresión Snappy en Google Cloud Storage (`gs://codere-bronze-[env]/`).
    *   *Estrategia de Particionamiento Físico:* Particionado en Cloud Storage por sistema origen, entidad y fecha de ingestión:  
        `gs://codere-bronze-[env]/[sistema]/[tabla]/ingestion_date=YYYY-MM-DD/`
    *   *Columnas Técnicas de Auditoría:* Cada registro incluye `_ingestion_timestamp` (TIMESTAMP UTC), `_source_file` (STRING) y `_source_system` (STRING).
    *   *Política de Retención y Gestión de Ciclo de Vida (OLM para 28 TB):* Regla automática de ciclo de vida que transiciona los objetos con más de **90 días** de antigüedad a la clase **Coldline**, y a **Archive** a partir de los **365 días**, optimizando el coste de almacenamiento del histórico consolidado.
*   **Contrato de Datos y Evolución de Esquemas:**  
    Cualquier adición de campos en origen se incorpora como columna nullable sin detener el pipeline. Los cambios de tipo de datos incompatibles o eliminaciones de campos disparan una excepción bloqueante en la fase de validación de Bronze.

### 4.3.2 Capa Silver y Capa Silver Staging (Persistencia Operacional y Buffer Técnico de Recálculos) {#4.3.2-capa-silver}

#### 4.3.2.1 Principio Rector: Enfoque Lift & Shift e Inmutabilidad Estructural de las Capas

Como premisa metodológica y compromiso contractual vinculante, **al tratarse de una migración bajo el enfoque estricto de *Lift & Shift*, NO se aplicará ninguna modificación, consolidación ni reestructuración en la jerarquía, separación física o roles de las capas de datos**.

La plataforma preserva íntegramente la estructura existente de **cinco etapas de refinamiento operacional** descubiertas y documentadas en el entregable *Discovery v1.0.0* (secciones 3.1.2 y 3.2.6):

$$\mathbf{Landing \longrightarrow Bronze \longrightarrow Silver \longrightarrow Silver\ Staging \longrightarrow Gold}$$

Esta inmutabilidad arquitectural responde a los siguientes pilares técnicos:
*   **Mitigación Absoluta de Riesgos de Regresión:** Cualquier intento de colapsar *Silver* y *Silver Staging* en una única capa obligaría a reescribir sustancialmente los módulos PySpark del repositorio corporativo `datacore`, invalidando el principio de traslado directo y disparando los riesgos de regresión funcional.
*   **Preservación de Contratos de Interfaz entre Repositorios:** Se mantiene intacta la segregación de responsabilidades del código fuente: los repositorios de replicación de fuentes (`core.rep_bgt`, `core.rep_dyn_online`, `core.rep_playtech_online`) culminan estrictamente en la capa **Silver**, mientras que el repositorio central de integración analítica (`core.master_data`) asume la orquestación avanzada en **Silver Staging** y la conformación dimensional de **Gold**.
*   **Garantía de Auditoría y Trazabilidad SOX:** La segregación en etapas independientes asegura una estricta reproducibilidad paso a paso de cada cálculo intermedio, requisito indispensable para superar las auditorías regulatorias y el protocolo vinculante *Good to Go*.

---

#### 4.3.2.2 Capa Silver (Persistencia Histórica Operacional y Saneamiento por Origen)

La capa **Silver** convierte los datos crudos procedentes de Bronze en activos de información normalizados, tipados y depurados a nivel de sistema fuente individual.

*   **Ubicación Física en GCP:** Datasets nativos de Google BigQuery segregados por fuente operacional (`silver_[fuente]`, e.g., `silver_bgt`, `silver_dynamics`, `silver_playtech`, `silver_genbet`).
*   **Rol Estratégico en Codere (Salvaguarda Histórica frente a Purgas en Origen):**  
    Tal como se formalizó en las sesiones de Discovery (minutas del 21/09 y 25/09 con los equipos de Data y Negocio de Codere), la capa Silver asume el rol crítico de **depósito de persistencia de seguridad histórica operacional**. Diversos motores transaccionales clave carecen de retención histórica o aplican políticas agresivas de depuración en sus bases de datos operacionales; el caso paradigmático documentado es **Playtech / Yembet / Gembet (Casino y Apuestas Online de México)**, cuyas tablas MySQL purgan las transacciones cada **3 días**.  
    *Garantía Operativa:* La capa Silver almacena el histórico acumulado completo con trazabilidad de Altas, Bajas y Modificaciones (**trazabilidad ABM**), asegurando que ante auditorías, litigios o análisis retrospectivos de negocio, la información transaccional permanezca permanentemente disponible e inalterada, aun cuando haya desaparecido por completo de las bases de datos transaccionales de origen.
*   **Alcance de Procesamiento:** En esta capa culminan las canalizaciones de replicación de cada sistema fuente (`core.rep_*`), dejando los datos normalizados y homogéneos para su posterior combinación inter-orígenes.
*   **Especificaciones Técnicas de Transformación:**
    *   *Tipado Estricto y Normalización:* Casteo seguro de strings a tipos primitivos nativos (INT64, NUMERIC, TIMESTAMP, DATE), estandarización de nombres de columnas a `snake_case` y reemplazo de valores nulos en atributos obligatorios por valores centinela ('N/A', -1).
    *   *Deduplicación Técnica:* Filtrado determinista para retener la foto más actualizada de cada registro:  
        $$\texttt{ROW\_NUMBER() OVER (PARTITION BY [pk\_negocio] ORDER BY [fecha\_modificacion] DESC) = 1}$$
*   **Reglas de Negocio Universales en Capa Silver:**

| Tipo de Regla | Descripción y Lógica Técnica Implementada |
| :--- | :--- |
| **Limpieza Técnica** | Eliminación de espacios en blanco (`TRIM`), homogeneización de caracteres especiales y estandarización de timestamps a formato ISO-8601 en tiempo universal coordinado (UTC). |
| **Filtrado Universal de Cuentas de Test** | Exclusión sistemática de cuentas de prueba, terminales de test y transacciones ficticias formalmente identificadas en maestros operacionales (`client_status = 'TEST'`). |
| **Estandarización de Divisas y Geografías** | Mapeo canónico de códigos de país a la norma ISO-3166-1 alfa-3 (ej. ES $\rightarrow$ ESP, MX $\rightarrow$ MEX, AR $\rightarrow$ ARG, COL $\rightarrow$ COL) y normalización de códigos de divisa ISO-4217 (EUR, MXN, USD, ARS). |
| **Persistencia ABM y Metadatos de Auditoría** | Marcado de registros con metadatos técnicos de control (`_is_deleted`, `_valid_from_utc`, `_source_system`, `_ingestion_timestamp`) que aseguran la inmutabilidad de la trazabilidad operativa. |

---

#### 4.3.2.3 Capa Silver Staging (Buffer Técnico, Recálculos y Homologación Inter-Orígenes)

La capa **Silver Staging** es una capa técnica intermedia crítica y diferenciadora dentro de la arquitectura de Codere, implementada originalmente para sustituir a la antigua capa "curated" (v1.0).

*   **Ubicación Física en GCP:** Datasets dedicados de Google BigQuery organizados por dominio y proceso analítico (`silver_staging_[dominio]`, e.g., `silver_staging_etl`, `silver_staging_bgt`, `silver_staging_ibm`).
*   **Justificación Arquitectural y Funcional (Elemento Diferenciador en Codere):**  
    A diferencia de arquitecturas Medallion genéricas de tres niveles, Codere adopta este desdoblamiento para resolver los desafíos de un ecosistema de juego altamente heterogéneo y cambiante:
    1.  **Buffer de Recálculos Incrementales y Eventos Tardíos:** Permite absorber deltas, correcciones de apuestas diferidas, ajustes contables y eventos fuera de orden sin requerir modificaciones sobre las tablas de persistencia histórica de Silver ni recargar la capa Bronze.
    2.  **Regeneración y Reconstrucción Histórica sin Reprocesar Bronze:** Ante modificaciones en la lógica de negocio analítica o redefiniciones de parámetros, permite reconstruir o recalcular históricos completos directamente en BigQuery, eliminando la necesidad de disparar reprocesos masivos y costosos desde el almacenamiento crudo de 28 TB en Google Cloud Storage (Bronze).
    3.  **Resolución de Transformaciones Pesadas y Enriquecimiento Cruzado:** Desacopla las operaciones analíticas de alta intensidad computacional (multi-joins entre diferentes sistemas transaccionales, resolución de combinatorias de apuestas y ventanas analíticas complejas) antes de la persistencia final en las tablas dimensionales y de hechos de la capa Gold.

*   **Pipelines y Activos Críticos de Silver Staging Descubiertos en Discovery:**  
    En la inspección del repositorio central `core.master_data` y flujos de producto se identificaron los siguientes pipelines clave que operan en esta capa:
    *   **Pipeline Modular de 11 Pasos de Boletos de Apuestas (`bgt_sport_bet_ticket`):**  
        *Ubicación:* `silver_staging.etl.bgt_sport_bet_ticket`.  
        *Lógica Funcional:* Ejecuta una secuencia algorítmica estricta de 11 fases sobre las apuestas de BGT Retail y Online para: calcular combinatorias de selecciones múltiples, aplicar marcas de freebets (apuestas gratuitas), calcular el ratio de retorno (*payback*), resolver la bonificación de "Mejora tu premio", identificar selecciones en vivo (*live*) y ejecutar la reasignación técnica de nodos y terminales físicas.
    *   **Cruce Multiorigen y Deduplicación de Tarjetas (`aux_node_customercard`):**  
        *Ubicación:* `silver_staging.etl.aux_node_customercard`.  
        *Lógica Funcional:* Integra de forma cruzada la jerarquía de nodos de BGT, la primera fecha de vinculación del cliente registrada en Microsoft Dynamics CRM (`MIN(CreatedOn)`) y la deduplicación de tarjetas de fidelización de Siebel Retail (`ROW_NUMBER() OVER (...) = 1`), consolidando la entidad puente de cliente.
    *   **Homologación BGT-GenBet mediante CDC (`mapping_bgt_genbet_games`):**  
        *Ubicación:* `silver_staging.bgt.mapping_bgt_genbet_games`.  
        *Lógica Funcional:* Realiza la homologación y traducción entre los mercados deportivos de BGT Viena (`dimgameresults`) y la plataforma web de GenBet, parseando cadenas de texto `mkt_%` hacia identificadores numéricos `BIGINT` y detectando cambios incrementales mediante Change Data Capture (CDC) con marcas de hash (`hashcode`).
    *   **Flujos de Equipamiento, Sesiones e Ingresos (SICCOD / IBM):**  
        *Ubicación:* `silver_staging.ibm.*`.  
        *Lógica Funcional:* Pipelines multi-etapa como `wf_dbx_staging_products_fct_sesion` (pipeline de 6 pasos intermedios para el cómputo de sesiones y juego interconectado de máquinas), `wf_dbx_staging_products_dim_equipamiento` (pipeline de 4 pasos con tracking de cambios históricos SCD para máquinas en sala vs. almacén) y `wf_dbx_staging_products_fct_ingreso` (multi-join y agregación para recaudación y liquidación con socios comerciales).

---

#### 4.3.2.4 Cuadro Comparativo de Responsabilidades: Silver vs. Silver Staging

A continuación, se detalla la especialización y articulación técnica entre ambas capas en la solución migrada:

| Criterio Técnico | Capa Silver (Consolidated) | Capa Silver Staging (Technical Buffer) |
| :--- | :--- | :--- |
| **Rol Primario** | Réplica histórica saneada y consolidada por sistema origen (espejo operacional inmutable). | Buffer de cálculo técnico, recálculos incrementales y ensamblado inter-orígenes. |
| **Alcance Operacional** | Monofuente (cada tabla corresponde a una entidad transaccional de un sistema origen concreto). | Multifuente (combina datos cruzados de BGT, Dynamics, Playtech, Genbet y Siebel). |
| **Ubicación en GCP** | Datasets `silver_[fuente]` en BigQuery. | Datasets `silver_staging_[dominio]` en BigQuery. |
| **Repositorio DevOps** | Repositorios de replicación (`core.rep_bgt`, `core.rep_dyn_online`, `core.rep_playtech_online`). | Repositorio central de integración analítica (`core.master_data`). |
| **Defensa Anti-Purga** | **Máxima:** Preserva el histórico acumulado frente a purgas de 3 días en motores de apuestas (Playtech/Genbet). | N/A (Opera sobre datos ya protegidos y disponibles en Silver). |
| **Tipo de Lógica** | Limpieza, tipado estricto, casteo seguro y deduplicación por clave de negocio. | Lógica algorítmica compleja: pipeline de 11 pasos de tickets, cruces CDC, SCD intermedios y deltas. |
| **Capacidad de Reproceso** | Se recarga únicamente ante fallos de sincronización con Bronze. | Permite regenerar históricos analíticos completos sin releer los 28 TB de Bronze en Cloud Storage. |
| **Consumidores Directos** | Exclusivamente consumida por los pipelines de Silver Staging. | Consume de Silver y alimenta directamente las dimensiones y hechos de la capa Gold. |

*Fortaleza y Resiliencia Estructural:* Esta nítida separación de responsabilidades aísla los fallos de ingesta en Silver y permite que los algoritmos de negocio más complejos de Codere iteren en Silver Staging con total independencia técnica, garantizando la estabilidad operativa del pipeline antes de la materialización en Gold.

### 4.3.3 Capa Gold {#4.3.3-capa-gold}

La capa **Gold** es la fuente única de verdad corporativa. Estructura la información bajo el modelo dimensional de Kimball (tablas de hechos y dimensiones conformadas) para alimentar el Cubo de Producto y los informes regulatorios.

*   **Inmutabilidad Estricta de Métricas Auditadas (Compliance SOX):**  
    Todas las medidas y KPIs alojados en esta capa están formalmente auditados bajo normativa SOX. Queda **terminantemente prohibido alterar los nombres de campos, identificadores técnicos o fórmulas matemáticas** de métricas preexistentes (GGR, Gross Win, cantidades jugadas, premios liquidados, importes de tickets, aportaciones a jackpot común, comisiones de sala y saldos de billetera). La migración en GCP es una réplica matemática idéntica de la lógica actual.
*   **Modelado del Bicalendario (Eje Temporal Local vs. Negocio):**  
    Todas las tablas de hechos integran dos ejes temporales concurrentes:
    *   *Calendario Local:* Registra la fecha/hora local del país donde se ejecutó la transacción, permitiendo el análisis operativo horario.
    *   *Calendario de Negocio:* Aplica un desplazamiento constante de **-7 horas** sobre la hora local (en España, jornada contable de 07:00 AM a 06:59 AM del día siguiente) para gobernar el cierre contable diario, cuadre de caja de salas y arqueo de clientes.
*   **Lógica de Reparto Ponderado de Tickets:**  
    Las tablas de hechos de apuestas implementan la distribución proporcional del importe de cada boleto combinado entre sus distintas líneas o selecciones deportivas (distribución lineal o ponderada por cuota y riesgo), requerida para la liquidación financiera con proveedores de contenidos y control de exposición de traders.
*   **Entidades Principales del Modelo Dimensional:**
    *   *Tablas Dimensionales (`dim_*`):* `dim_customer`, `dim_nodes` (jerarquía de terminales, salas y usuarios), `dim_terminals`, `dim_hall`, `dim_geography`, `dim_license`, `dim_partnership`, `dim_games`, `dim_sports_shop`.
    *   *Tablas de Hechos (`fact_*`):* `fact_bet_tickets`, `fact_bet_legs`, `fact_wallet_transactions`, `fact_point_obtention`, `fact_point_redemption`, `fact_slot_machine_counters`, `fact_customer_service_tickets`.

### 4.3.4 Capa Platinum (Aceleración BI y Mitigación de Egress) {#4.3.4-capa-platinum}

Para resolver de forma proactiva el riesgo de costes derivados de la salida de datos de red (*network egress*) desde BigQuery hacia Microsoft Fabric F64 en Azure, se implementa una capa de aceleración analítica compuesta por:

1.  **Vistas y Tablas Pre-agregadas en Gold:** Tablas consolidadas que pre-calculan las métricas clave agregadas por hora, día, geografía, socio y tipo de juego. Las consultas de Power BI y Excel resuelven los totales agregados directamente contra estas vistas sin tener que escanear ni transferir millones de registros atómicos transaccionales.
2.  **BigQuery BI Engine:** Aceleración en memoria caché sub-segundo para consultas analíticas frecuentes de SQL y DirectQuery, eliminando la latencia de escaneo y optimizando la tasa de egress.

| Vista / Tabla Pre-agregada | Granularidad / Agrupación | Métrica Calculada | Frecuencia de Actualización |
| :--- | :--- | :--- | :--- |
| `agg_daily_sportsbook_revenue` | Día de Negocio, País, Socio, Licencia, Canal | Cantidad jugada, GGR, Premios, Tickets | Horaria y Cierre Diario |
| `agg_hourly_terminal_activity` | Hora Local, Sala, Terminal, Nodo | Importes ingresados, pagos, tickets emitidos | Cada 15 minutos |
| `agg_wallet_daily_reconciliation` | Día de Negocio, Jurisdicción, Tipo Movimiento | Saldo inicial, Depósitos, Retiradas, Saldo final | Cierre Diario nocturno |

## 4.4. Modelo de datos físico y optimización {#4.4.-modelo-de-datos-físico-y-optimización}

### 4.4.1. Diagrama de Entidad-Relación (ERD) {#4.4.1.-diagrama-de-entidad-relación-(erd)}

A continuación, se presenta el diagrama de entidad-relación representativo del modelo dimensional corporativo de la capa Gold en BigQuery:

```mermaid
erDiagram
    DIM_GEOGRAPHY ||--o{ DIM_HALL : "contiene"
    DIM_LICENSE ||--o{ DIM_HALL : "aplica_a"
    DIM_PARTNERSHIP ||--o{ DIM_HALL : "gestiona"
    DIM_HALL ||--o{ DIM_NODES : "aloja"
    DIM_NODES ||--o{ DIM_TERMINALS : "asocia"
    DIM_CUSTOMER ||--o{ FACT_BET_TICKETS : "realiza"
    DIM_NODES ||--o{ FACT_BET_TICKETS : "emite"
    FACT_BET_TICKETS ||--|{ FACT_BET_LEGS : "desglosa_en"
    DIM_GAMES ||--o{ FACT_BET_LEGS : "corresponde_a"
    DIM_CUSTOMER ||--o{ FACT_WALLET_TRANSACTIONS : "opera"
    DIM_CUSTOMER ||--o{ FACT_POINT_OBTENTION : "acumula"

    DIM_GEOGRAPHY {
        int64 geography_id PK
        string country_code
        string region_name
        string province_name
        string city_name
    }

    DIM_HALL {
        int64 hall_id PK
        string hall_code
        string hall_name
        int64 geography_id FK
        int64 license_id FK
        int64 partner_id FK
    }

    DIM_NODES {
        int64 node_id PK
        string node_code
        string node_type
        int64 hall_id FK
        boolean is_active
    }

    DIM_TERMINALS {
        int64 terminal_id PK
        string terminal_serial
        string model_type
        int64 node_id FK
        date installation_date
    }

    DIM_CUSTOMER {
        int64 customer_id PK
        string codere_id_uk
        string customer_status
        string country_code
        boolean is_verified
        timestamp created_on
    }

    FACT_BET_TICKETS {
        int64 ticket_id PK
        int64 customer_id FK
        int64 node_id FK
        date business_date
        timestamp local_timestamp
        numeric bet_amount
        numeric payout_amount
        numeric ggr_amount
        string ticket_status
    }

    FACT_BET_LEGS {
        int64 leg_id PK
        int64 ticket_id FK
        int64 game_id FK
        numeric allocated_stake
        numeric odds_decimal
        string leg_result
    }

    FACT_WALLET_TRANSACTIONS {
        int64 transaction_id PK
        int64 customer_id FK
        timestamp transaction_timestamp
        date business_date
        string transaction_type
        numeric amount
        numeric balance_after
    }

    FACT_POINT_OBTENTION {
        int64 point_transaction_id PK
        int64 customer_id FK
        int64 ticket_id FK
        date operation_date
        numeric points_earned
    }
```

### 4.4.2. Estrategia de Historización (SCD) {#4.4.2.-estrategia-de-historización-(scd)}

Para gestionar la evolución temporal de los datos maestros preservando la fidelidad de los informes históricos:

*   **SCD Tipo 1 (Sobreescritura Directa):** Aplicada a correcciones operacionales o atributos descriptivos secundarios que no requieren análisis retrospectivo (ej. descripciones de juegos, corrección de nombres de salas o parámetros generales).
*   **SCD Tipo 2 (Versionado de Filas con Vigencia Temporal):** Aplicada a entidades maestras críticas donde los cambios deben atribuirse con precisión al momento de la transacción. Incorpora los campos técnicos obligatorios: `sk_id` (Surrogate Key unívoca), `valid_from` (TIMESTAMP inicio de vigencia), `valid_to` (TIMESTAMP fin de vigencia o `9999-12-31 23:59:59`), y `is_current` (BOOLEAN).

**Matriz de Estrategia SCD por Entidad:**

| Entidad / Tabla | Estrategia | Atributos Críticos con Versionado | Justificación de Negocio |
| :--- | :--- | :--- | :--- |
| `dim_customer` | **SCD Tipo 2** | Estado de cuenta, límites de depósito, autoexclusiones, licencia | Auditoría regulatoria estricta de juego responsable en la fecha de cada apuesta. |
| `dim_slot_machine_hist_*` | **SCD Tipo 2** | Ubicación en sala, local vs. almacén, titularidad, contrato | Determinación exacta del reparto de ingresos con socios según el estado de la máquina en cada periodo. |
| `dim_hall` | **SCD Tipo 2** | Sociedad titular, licencia autonómica, socio comercial | Correcta asignación fiscal y societaria de la recaudación histórica. |
| `dim_nodes` | **SCD Tipo 1** | Parámetros de configuración técnica, flags de estado | Actualización homogénea del árbol de terminales sin generar duplicidad dimensional. |
| `dim_games` | **SCD Tipo 1** | Nombre comercial del juego, proveedor de software | Homogeneización del catálogo sin alterar las métricas asociadas. |

### 4.4.3 Estrategia de particionamiento y clustering {#4.4.3-estrategia-de-particionamiento-y-clustering}

En Google BigQuery, la combinación de particionamiento y clustering optimiza radicalmente el rendimiento de las consultas y minimiza el volumen de datos escaneados (reduciendo el coste tanto en consultas internas como en DirectQuery desde Fabric):

*   **Particionamiento Temporal:** Se establece por fecha de negocio (`business_date` con corte -7h) o fecha local (`local_date`), habilitando *partition pruning* estricto en las consultas de BI.
*   **Clustering Multicolumna:** Se ordenan físicamente los bloques de datos según las columnas de alta cardinalidad más filtradas en dashboards (país, sala, nodo, cliente, juego).

**Configuración Física de Particionamiento y Clustering en BigQuery:**

| Entidad / Tabla BigQuery | Campo de Partición | Granularidad | Columnas de Clustering (en orden de prioridad) | Justificación de Rendimiento y Negocio |
| :--- | :--- | :--- | :--- | :--- |
| `fact_bet_tickets` | `business_date` | Diaria | `country_code`, `hall_id`, `node_id`, `ticket_status` | Las consultas analíticas y de cierre financiero siempre filtran por fecha de negocio y segmentan por sala/país. |
| `fact_bet_legs` | `business_date` | Diaria | `ticket_id`, `sport_id`, `league_id` | Acelera los joins masivos entre boletos y selecciones para cálculo de riesgo de traders. |
| `fact_wallet_transactions` | `business_date` | Diaria | `customer_id`, `transaction_type`, `country_code` | Auditoría de saldos y consultas de movimientos monetarios de jugadores. |
| `fact_slot_machine_counters` | `reading_date` | Diaria | `machine_id`, `hall_id`, `partner_id` | Consultas de recaudación diaria y liquidación con operadores de hostelería. |
| `fact_customer_service_tickets` | `ticket_date` | Diaria | `status_id`, `terminal_id`, `hall_id` | Análisis de incidencias y caídas operativas de terminales en salas. |
| `silver_bgt_*_raw_tickets` | `ingestion_date` | Diaria | `LastLoadedIncrementId`, `node_id` | Optimización del micro-batch de ingesta cada 15 min y control de deltas. |

# **5\. Seguridad, gobierno y cumplimiento** {#5.-seguridad,-gobierno-y-cumplimiento}

En esta sección se define el marco integral de seguridad y gobernanza del proyecto. Su objetivo es garantizar que la plataforma de datos sea segura por diseño, cumpla con las regulaciones vigentes y ofrezca mecanismos de control robustos sobre el acceso y uso de la información.

## 5.1. Organización de recursos y jerarquía {#5.1.-organización-de-recursos-y-jerarquía}

La jerarquía de recursos en Google Cloud Platform implementa una segregación estricta por criticidad de entorno y separación de funciones, facilitando la herencia de políticas de organización, el aislamiento de datos productivos y la imputación de costes:

```sh
Organization: codere.com
├── Folder: Production
│   └── Project: codere-aadd-prod (Plataforma Analítica Producción)
├── Folder: Non-Production
│   ├── Project: codere-aadd-dev (Desarrollo y Experimentación)
│   └── Project: codere-aadd-qa (Calidad y Validación Good to Go)
└── Folder: Shared-Core
    ├── Project: codere-shared-infra (Networking, Cloud Interconnect / VPN HA)
    └── Project: codere-shared-security (Logging Centralizado, Cloud KMS)
```

**Estrategia de etiquetado (labels y tags)**

Para garantizar la gobernanza técnica y la trazabilidad financiera (FinOps), se impone un esquema de etiquetado obligatorio aplicado mediante Terraform a todos los recursos desplegados en GCP:

| Clave de Etiqueta | Valores Permitidos | Propósito / Uso | Obligatoriedad |
| :--- | :--- | :--- | :--- |
| `environment` | `dev`, `qa`, `prod` | Identificar el entorno de despliegue y aplicar reglas automáticas de firewall | Obligatorio |
| `cost_center` | `10420-AADD` | Imputación de costes cloud a la unidad de negocio de Apuestas Deportivas | Obligatorio |
| `owner` | `data-team@codere.com` | Identificar al equipo técnico responsable del recurso | Obligatorio |
| `project` | `aadd-migration` | Agrupar todos los recursos del proyecto de migración GCP | Obligatorio |
| `layer` | `landing`, `bronze`, `silver`, `silver-staging`, `gold` | Identificar la capa de datos Medallion a la que pertenece el recurso | Obligatorio |
| `domain` | `retail`, `online`, `css`, `slots`, `shared` | Clasificar el dominio analítico para auditorías y análisis de costes | Obligatorio |

**Reglas de Aplicación:**
*   Todas las claves y valores se escriben en minúsculas utilizando guiones bajos o medios según la restricción del servicio.
*   Políticas de Organización (*Organization Policies*) bloquean automáticamente el aprovisionamiento de recursos que no contengan las etiquetas obligatorias.

## 5.2. Gestión de identidades y accesos a datos {#5.2.-gestión-de-identidades-y-accesos-a-datos}

La plataforma aplica estrictamente el principio de mínimo privilegio (*Least Privilege*) y una política de confianza cero (*Zero Trust*):

### 5.2.1 Estrategia de autenticación {#5.2.1-estrategia-de-autenticación}

*   **Usuarios Humanos:**  
    *   La gestión de usuarios corporativos se centraliza en **Microsoft Entra ID (Azure AD)**. El acceso a la consola de GCP y a las herramientas analíticas se gestiona mediante federación Single Sign-On (SSO) con SAML 2.0 / OIDC.
    *   Se impone la Autenticación Multifactor (MFA) obligatoria administrada por las directivas de acceso condicional corporativas.
*   **Cuentas de Servicio (Service Accounts) 100% Keyless:**  
    *   **Prohibición de Claves JSON:** Queda terminantemente prohibida la creación, descarga o almacenamiento de claves privadas estáticas en ficheros `.json`.
    *   **Workload Identity Interno:** Los servicios ejecutados en GCP (Dataproc Serverless, Cloud Composer, Cloud Run) utilizan Service Accounts vinculadas nativamente a sus identidades de ejecución.
    *   **Workload Identity Federation (WIF) para Consumos Externos:** Las canalizaciones de CI/CD en **Azure DevOps** y los servicios de **Microsoft Fabric F64** en Azure se autentican contra GCP mediante tokens OIDC efímeros intercambiados a través de WIF pools en GCP, garantizando una comunicación entre nubes sin claves estáticas.
    *   *Nomenclatura Estándar:* `sa-aadd-[funcion]-[env]@codere-aadd-[env].iam.gserviceaccount.com`.

### 5.2.2. Matriz de roles y permisos {#5.2.2.-matriz-de-roles-y-permisos}

Se establece una estricta separación entre el **Plano de Control** (gestión de infraestructura) y el **Plano de Datos** (acceso y consulta de información):

| Perfil / Identidad | Entorno | Permisos en Plano de Control | Permisos en Plano de Datos |
| :--- | :--- | :--- | :--- |
| **Data Engineer (Dev)** | `dev` | `roles/dataproc.editor`, `roles/composer.user`, `roles/storage.admin` | `roles/bigquery.admin` sobre datasets `dev_*` |
| **Data Engineer (Prod)** | `prod` | `roles/viewer` (Solo lectura de monitorización) | `DENY` (Sin acceso a datos productivos; acceso solo vía pipeline) |
| **CI/CD Service Account** | Todos | `roles/resourcemanager.projectIamAdmin`, `roles/compute.networkAdmin` | Aprovisionamiento de datasets y esquemas vía Terraform |
| **Pipeline Service Account** (`sa-aadd-pipeline-prod`) | `prod` | `roles/dataproc.worker`, `roles/composer.worker` | `roles/bigquery.dataEditor`, `roles/storage.objectAdmin` |
| **Fabric BI Service Account** (`sa-aadd-fabric-prod`) | `prod` | `roles/bigquery.jobUser` (Ejecutar queries) | `roles/bigquery.dataViewer` exclusivo sobre `gold_products_*` y vistas agregadas |
| **Usuarios Negocio / Traders** | `prod` | Ninguno | Acceso indirecto a través del modelo semántico en Microsoft Fabric F64 |
| **Auditor de Compliance / SOX** | `prod` | `roles/logging.viewer`, `roles/cloudasset.viewer` | `roles/bigquery.dataViewer` (modo lectura de metadatos de auditoría) |

### 5.2.3. Gestión de secretos y credenciales {#5.2.3.-gestión-de-secretos-y-credenciales}

*   **Almacenamiento Centralizado:** Todos los secretos, credenciales JDBC, API tokens y cadenas de conexión se almacenan cifrados en **Google Secret Manager**.
*   **Inyección en Tiempo de Ejecución:** Las Service Accounts autorizadas resuelven los secretos como variables de entorno volátiles en memoria durante la ejecución de los jobs de Dataproc Serverless o Cloud Composer; nunca se registran en logs ni se exponen en el código fuente de los repositorios Git.
*   **Rotación de Credenciales:** Rotación periódica cada 90 días para contraseñas de bases de datos operacionales y rotación manual inmediata ante cualquier sospecha de compromiso.

**Inventario de Secretos Técnicos:**

| Secret ID | Tipo | Descripción / Destino | Consumidor Autorizado |
| :--- | :--- | :--- | :--- |
| `sec-prod-bgt-jdbc-conn` | Cadena JDBC + Credencial | Conexión a réplicas transaccionales de BGT (Madrid, Valencia, Victoria, Viena) | `sa-aadd-pipeline-prod` |
| `sec-prod-dynamics-jdbc-conn` | Cadena JDBC AlwaysOn | Conexión a bases de réplica de Dynamics CRM (CodereID y CABA) | `sa-aadd-pipeline-prod` |
| `sec-prod-playtech-mysql-conn` | Cadena JDBC MySQL | Conexión al motor de base de datos de Playtech México | `sa-aadd-pipeline-prod` |
| `sec-prod-genbet-api-token` | Bearer Token / API Key | Autenticación contra endpoints de GenBet Sportsbook API | `sa-aadd-pipeline-prod` |
| `sec-prod-sftp-ssh-key` | Clave Privada RSA | Clave SSH para descarga de ficheros planos de traders y contadores | `sa-aadd-pipeline-prod` |

### 5.2.4. Seguridad granular del dato {#5.2.4.-seguridad-granular-del-dato}

Para salvaguardar la información sensible y cumplir rigurosamente con la normativa de protección de datos (RGPD / regulaciones locales de juego), se implementa seguridad granular a nivel de columna y fila en BigQuery:

**Taxonomía de Etiquetas de Seguridad (Policy Tags):**

| Tag ID | Nivel de Sensibilidad | Descripción de Contenido | Rol Autorizado para Desenmascarar |
| :--- | :--- | :--- | :--- |
| `pii_personal` | Alta | Identificadores oficiales (DNI, NIE, Pasaporte, CURP) y nombres completos | Oficial de Privacidad / Auditor Compliance |
| `pii_contact` | Media | Correos electrónicos, teléfonos personales y domicilios de jugadores | Data Steward / Operaciones Reguladas |
| `pii_financial` | Restringida | Datos de tarjetas, cuentas bancarias y balances individuales de Wallet | Responsable Financiero / Auditor SOX |
| `gaming_regulatory` | Confidencial | Registros de autoexclusión, ludopatía y cambios de límites de juego | Responsable de Juego Responsable |

**Seguridad a Nivel de Columna (CLS - Column Level Security con Enmascaramiento Dinámico):**

| Tabla / Entidad BigQuery | Columna Sensible | Policy Tag | Estrategia de Enmascaramiento |
| :--- | :--- | :--- | :--- |
| `silver_playtech.player_decrypted` | `national_id_number` | `pii_personal` | **HASH (SHA-256):** Criptográficamente irreversible |
| `silver_playtech.player_personal` | `email_address` | `pii_contact` | **Partial Mask:** `j****s@codere.com` (muestra solo dominio) |
| `silver_playtech.player_personal` | `phone_number` | `pii_contact` | **Full Mask:** `XXXX-XXXX` |
| `silver_dynamics.contactbase` | `cdr_bankaccount` | `pii_financial` | **Nullify:** Se sustituye por `NULL` para usuarios analistas |
| `gold_products.sportbook.dim_customer` | `document_id` | `pii_personal` | **HASH (SHA-256)** |

*Comportamiento IAM:* Los usuarios o servicios con `roles/bigquerydatapolicy.maskedReader` visualizan el dato enmascarado según la regla; únicamente las identidades con `roles/datacatalog.categoryFineGrainedReader` sobre el tag acceden al texto plano.

**Seguridad a Nivel de Fila (RLS - Row Level Security):**  
Se configuran políticas de filtrado dinámico en tablas Gold para segmentar el acceso por jurisdicción geográfica cuando los operadores locales consulten directamente la plataforma:
$$\text{WHERE } \texttt{country\_code} = \text{SESSION\_USER\_COUNTRY()}$$

### 5.2.5. Protocolo de acceso de emergencia (*glass breaker*) {#5.2.4.-protocolo-de-acceso-de-emergencia-(glass-breaker)}

En condiciones ordinarias de operación, ningún ingeniero dispone de acceso directo de lectura a datos productivos sin enmascarar ni permisos de modificación manual. Ante incidencias críticas de severidad P1 que detengan la operación del negocio, se habilita el protocolo *glass breaker*:

*   **Solicitud Justificada:** Apertura de ticket de emergencia en Jira/ServiceNow con descripción del incidente y justificación técnica.
*   **Aprobación Formal:** Requiere aprobación explícita del Data Lead (Juan Carlos Basurto / Pablo Martínez) o Responsable de Ciberseguridad.
*   **Elevación Temporal:** Asignación temporal del rol custom `role-emergency-data-access`, que otorga visibilidad sin enmascarar y capacidad de depuración técnica.
*   **Ventana Acotada:** El permiso expira automáticamente tras un periodo máximo de **4 horas**.
*   **Auditoría Forense Obligatoria:** Cada consulta ejecutada queda registrada en Cloud Audit Logs y requiere la emisión de un informe post-mortem obligatorio justificando las acciones realizadas.

## 5.3. Estrategias de cifrado {#5.3.-estrategias-de-cifrado}

### 5.3.1. Cifrado en tránsito {#5.3.1.-cifrado-en-tránsito}

*   Todo el tráfico de red se cifra obligatoriamente mediante **TLS 1.3 o TLS 1.2**.
*   Conexiones a bases de datos relacionales vía JDBC forzadas con cifrado SSL (`sslmode=require`).
*   Túneles de interconexión hacia on-premise y Azure protegidos con túneles VPN IPsec de alta disponibilidad.

### 5.3.2. Cifrado en reposo {#5.3.2.-cifrado-en-reposo}

*   Todos los datos persistidos en Google Cloud Storage y Google BigQuery se cifran automáticamente en disco utilizando el algoritmo estándar de la industria **AES-256**.

### 5.3.3. Gestión de claves de cifrado (KMS) {#5.3.3.-gestión-de-claves-de-cifrado-(kms)}

*   **Google-Managed Encryption Keys (GMEK):** Claves gestionadas automáticamente por Google utilizadas en las capas operacionales estándar (Landing y Bronze general), garantizando coste cero y simplicidad operativa.
*   **Customer-Managed Encryption Keys (CMEK):** Claves de cifrado creadas y custodiadas en **Cloud KMS** bajo el control de Codere, aplicadas a datasets analíticos que alberguen datos sensibles (PII de jugadores y movimientos financieros de Wallet), permitiendo el borrado lógico instantáneo (*crypto-shredding*) mediante la revocación de la clave.

## 5.4. Seguridad de red y perímetro {#5.4.-seguridad-de-red-y-perímetro}

### 5.4.1. Arquitectura de red {#5.4.1.-arquitectura-de-red}

Toda la infraestructura se despliega en una Virtual Private Cloud (VPC) privada denominada `codere-aadd-prod-vpc` ubicada en la región `europe-west1` (Bélgica):

*   **Direccionamiento IP:** Rango CIDR privado `10.100.0.0/16`.
*   **Subredes Dedicadas:**
    *   `sb-dataproc-prod` (10.100.10.0/24): Subred privada para la ejecución de lotes de Dataproc Serverless.
    *   `sb-composer-prod` (10.100.20.0/24): Subred privada para los nodos y servicios de Cloud Composer.
    *   `sb-psc-prod` (10.100.30.0/24): Puntos de conexión privados (Private Service Connect) para acceso seguro a BigQuery y Cloud Storage.
*   **Sin IPs Públicas:** Ningún recurso de cómputo dispone de dirección IP pública; la comunicación interna con las APIs de Google se canaliza a través de **Private Google Access**, y el tráfico saliente a internet necesario (ej. APIs externas) a través de **Cloud NAT**.

### 5.4.2. Conectividad híbrida {#5.4.2.-conectividad-híbrida}

*   **Túneles VPN HA (IPsec):** Enlace redundante activo/pasivo de alta disponibilidad establecido entre la red de Codere y GCP, permitiendo a los pipelines de Dataproc conectarse de forma segura a las bases de datos transaccionales on-premise de BGT y réplicas de salas.
*   **Interconexión Cloud-to-Cloud con Azure:** Enlace seguro establecido entre la VPC de GCP y la Virtual Network de Azure para canalizar el tráfico entre BigQuery y Microsoft Fabric F64 sin transitar por la internet pública.
*   **Cloud DNS Forwarder:** Configurado para resolver nombres de dominio internos de la red corporativa de Codere desde los entornos de GCP.

### 5.4.3. Seguridad de red y controles {#5.4.3.-seguridad-de-red-y-controles}

*   **Reglas de Firewall:** Política estricta de denegación por defecto (*deny-all* entrante). Solo se habilitan puertos indispensables (puerto 1433 para SQL Server, 3306 para MySQL, 443 para HTTPS) estrictamente acotados a las IPs de los orígenes corporativos.
*   **Acceso Administrativo:** Restringido exclusivamente a usuarios autenticados en la VPN corporativa de Codere con perfil gestionado por SAU.

## 5.5. Gobierno del dato {#5.5.-gobierno-del-dato}

### 5.5.1. Descubrimiento y clasificación {#5.5.1.-descubrimiento-y-clasificación}

*   **Sensitive Data Protection (Cloud DLP):** Ejecución programada de perfiles de escaneo automático sobre datasets de BigQuery para detectar patrones de infotipos críticos (`SPAIN_DNI`, `MEXICO_CURP`, `PASSPORT`, `EMAIL_ADDRESS`, `IBAN_CODE`), notificando al equipo de seguridad ante la presencia de datos sensibles en columnas no securizadas.

### 5.5.2. Gestión de metadatos y catálogo de datos {#5.5.2.-gestión-de-metadatos-y-catálogo-de-datos}

> ⚠️ **Aclaración Metodológica de Alcance (Caso de Uso FE-02 — Fases Futuras):**  
> De conformidad con la sección 2.2 del entregable de Discovery v1.0.0, la implantación formal y parametrización de herramientas de catálogo corporativo (**Google Dataplex / Knowledge Catalog — Caso de Uso FE-02**) ha sido documentada por interés estratégico de Codere para **fases futuras** y **queda formalmente excluida del alcance de ejecución de la Fase 1 (Lift & Shift)**, abordándose una vez estabilizado el servicio inicial en producción.

En esta fase inicial, la gestión de metadatos se asegura mediante documentación estructurada como código en los repositorios de Azure DevOps (`datacore`), manteniendo el inventario de tablas, tipos de datos y descripciones técnicas.

### 5.5.3. Glosario de negocio {#5.5.3.-glosario-de-negocio}

A continuación, se definen los términos fundamentales del dominio de Apuestas Deportivas implementados en el modelo de datos:

| Término de Negocio | Definición Aprobada | Mapeo Físico en Modelo Gold |
| :--- | :--- | :--- |
| **GGR (Gross Gaming Revenue)** | Ingreso bruto derivado del juego: Cantidad apostada menos premios liquidados. | `fact_bet_tickets.ggr_amount` |
| **Gross Win** | Beneficio operativo directo generado por las transacciones de juego. | `fact_bet_tickets.gross_win` |
| **Ticket de Apuesta** | Boleto emitido en terminal o web que agrupa una o más apuestas o selecciones deportivas. | `fact_bet_tickets.ticket_id` |
| **Pata / Leg** | Selección deportiva individual que forma parte de una apuesta simple o combinada. | `fact_bet_legs.leg_id` |
| **Bicalendario de Negocio** | Jornada contable unificada con desplazamiento de -7 horas respecto a la hora local. | `fact_bet_tickets.business_date` |
| **Nodo** | Entidad jerárquica unificada que representa una terminal física, sala de juego o usuario web. | `dim_nodes.node_id` |
| **Vale de Caja** | Documento emitido en caja de sala con valor dinerario equivalente a efectivo. | `fact_sports_shop.voucher_amount` |

### 5.5.4. Linaje de datos y trazabilidad {#5.5.4.linaje-de-datos-y-trazabilidad}

La trazabilidad completa de cada hecho y dimensión se asegura mediante el linaje técnico derivado de las canalizaciones en Azure DevOps (`datacore`). Cada transformación desde Bronze hasta Gold está formalmente codificada en los módulos PySpark y scripts SQL, garantizando reproducibilidad y respaldo para auditorías SOX.

### 5.5.5. Perfilado estadístico y calidad del dato {#5.5.5.-perfilado-estadístico-y-calidad-del-dato}

**Objetivos de Nivel de Servicio (SLA) de Calidad:**

| Dimensión de Calidad | KPI / Métrica | Objetivo Comprometido (SLA) | Acción ante Incumplimiento |
| :--- | :--- | :--- | :--- |
| **Frescura del Dato** | Tiempo desde transacción hasta disponibilidad en Gold | $< 30$ min (micro-batch) / 07:00 AM (diario) | Alerta crítica P1 a equipo de ingeniería |
| **Completitud** | % de filas con claves primarias y foráneas válidas | $100\%$ en PKs / $> 99.8\%$ en atributos de negocio | Detención de pipeline / Desvío a DLQ |
| **Exactitud Matemática** | Paridad de balance de saldos de Wallet | $100\%$ ($\text{Inicial} + \Delta = \text{Final}$) | Cuarentena de cuenta y aviso de auditoría |
| **Consistencia Métrica** | Cuadre de KPIs auditados SOX vs. Databricks | $100\%$ (Discrepancia Cero) | Bloqueo de hito Good to Go |

### 5.5.6. Políticas de ciclo de vida {#5.5.6.-políticas-de-ciclo-de-vida}

Para optimizar los costes derivados de la volumetría real de **28 TB**, se configuran reglas nativas de ciclo de vida:

| Capa / Repositorio | Periodo de Retención en Hot | Acción al Vencimiento | Destino / Clase Final | Justificación |
| :--- | :--- | :--- | :--- | :--- |
| **Landing (GCS)** | 7 días | Borrado físico | Eliminación automática | Ficheros temporales ya procesados hacia Bronze. |
| **Bronze (GCS Raw)** | 90 días | Archivo progresivo | Transición a **Coldline** (90d) y **Archive** (365d) | Permite reprocesar la historia completa a bajo coste de retención. |
| **Silver y Gold (BigQuery)** | 3 a 5 años | Retención activa | Almacenamiento activo en BigQuery particionado | Análisis de tendencias históricas y reporting corporativo continuo. |
| **Tablas Staging Temporales** | 7 días | Expiración automática | `partition_expiration_days = 7` | Evita acumulación de tablas intermedias y sobrecostes de almacenamiento. |

## 5.6. Cumplimiento y normativas {#5.6.-cumplimiento-y-normativas}

### 5.6.1. Residencia y soberanía del dato {#5.6.1.-residencia-y-soberanía-del-dato}

*   **Región Primaria:** `europe-west1` (Bélgica / Unión Europea) para todos los recursos de almacenamiento y cómputo.
*   **Región de Recuperación ante Desastres (DR):** `europe-west3` (Frankfurt / Unión Europea) para copias de seguridad.
*   **Restricción de Recursos:** Política de organización (*Resource Location Restriction*) aplicada a nivel raíz para impedir el despliegue de recursos o transferencia de datos personales fuera del territorio de la Unión Europea.

### 5.6.2. Matriz de cumplimiento normativo {#5.6.2.-matriz-de-cumplimiento-normativo}

| Normativa | Requisito Principal | Control Técnico Compensatorio Implementado |
| :--- | :--- | :--- |
| **Auditoría SOX (Ley Sarbanes-Oxley)** | Integridad estricta y congelación de métricas financieras del Cubo de Producto | Inmutabilidad de fórmulas DAX/Gold, control de cambios formal CI/CD y trazabilidad de despliegues. |
| **RGPD / GDPR (UE 2016/679)** | Protección de datos personales y derecho al olvido | Enmascaramiento dinámico (CLS), HASH de DNIs, cifrado AES-256 / CMEK y scripts de anonimización. |
| **Regulaciones de Juego (DGOJ, SEGOB, LOTBA)** | Trazabilidad de apuestas, depósitos, premios y juego responsable | Persistencia histórica en capa Silver, bicalendario unificado y registro de autoexclusiones. |
| **ISO 27001 / SOC 2** | Seguridad en la gestión de accesos y ciclo de vida de desarrollo | Autenticación keyless (WIF), segregación de funciones, mínimos privilegios y escaneos de código en CI/CD. |

### 5.6.3. Auditoría y evidencias {#5.6.3.-auditoría-y-evidencias}

Para soportar las auditorías periódicas de SOX y Ciberseguridad, se configuran receptores de registros (*log sinks*) agregados que capturan eventos de Cloud Audit Logs y los exportan a un bucket inmutable con bloqueo de retención (*Bucket Lock* / WORM) durante 1 año.

# **6\. Estrategia operativa (DevOps)** {#6.-estrategia-operativa-(devops)}

Esta sección define el marco operativo que garantiza la agilidad, estabilidad y gobernanza técnica en el ciclo de vida de la plataforma de datos. Se adopta una filosofía **DataOps**, aplicando prácticas rigurosas de ingeniería de software (control de versiones, pruebas automáticas, infraestructura como código y observabilidad continua) para asegurar la reproducibilidad y el cumplimiento normativo SOX.

## 6.1. Estándares y prácticas de ingeniería {#6.1.-estándares-y-prácticas-de-ingeniería}

### 6.1.1. Convenciones de nomenclatura {#6.1.1.-convenciones-de-nomenclatura}

Para asegurar consistencia y facilitar la automatización en Terraform y scripts de despliegue, se definen estándares de nombres canónicos:

#### 6.1.1.1 Recursos cloud (infraestructura) {#6.1.1.1-recursos-cloud-(infrastructura)}

*   **Patrón General:** `codere-aadd-[tipo_recurso]-[proposito]-[entorno]`  
*   **Restricciones:** Nombres en minúsculas utilizando guiones medios para recursos de Cloud Storage, Compute y Networking, y guiones bajos para datasets de BigQuery.

**Diccionario de Abreviaturas de Infraestructura:**

| Tipo de Recurso | Abreviatura | Descripción Técnica | Ejemplo Real |
| :--- | :--- | :--- | :--- |
| **Entorno** | `dev`, `qa`, `prod` | Entornos de Desarrollo, Calidad y Producción | `codere-aadd-prod` |
| **Cloud Storage** | `gcs` | Bucket de almacenamiento de objetos | `codere-aadd-gcs-bronze-prod` |
| **Google BigQuery** | `bq` | Dataset analítico estructurado | `codere_aadd_bq_gold_prod` |
| **Dataproc Serverless** | `dproc` | Plantilla de lote de Spark Serverless | `codere-aadd-dproc-batch-prod` |
| **Cloud Composer** | `comp` | Entorno gestionado de Apache Airflow | `codere-aadd-comp-core-prod` |
| **Secret Manager** | `sm` | Secreto gestionado cifrado | `codere-aadd-sm-bgt-jdbc-prod` |
| **Service Account** | `sa` | Cuenta de servicio de ejecución | `sa-aadd-pipeline-prod` |
| **VPC / Subred** | `vpc`, `sb` | Virtual Private Cloud y subred privada | `codere-aadd-vpc-prod`, `sb-dataproc-prod` |

#### 6.1.1.2 Objetos de Datos {#6.1.1.2-objetos-de-datos}

*   **Estándar:** `snake_case` estricto en minúsculas, nombres descriptivos en inglés técnico/español de negocio, evitando palabras reservadas en SQL.
*   **Patrón de Tablas:**  
    *   *Bronze / Landing:* `raw_[fuente]_[tabla]`  
    *   *Silver:* `silver_[fuente]_[entidad]`  
    *   *Silver Staging:* `stg_[dominio]_[entidad]`  
    *   *Gold Dimensions:* `dim_[entidad]` (ej. `dim_customer`, `dim_nodes`, `dim_hall`)  
    *   *Gold Facts:* `fact_[proceso_transaccional]` (ej. `fact_bet_tickets`, `fact_wallet_transactions`)  
    *   *Vistas Aceleradas:* `agg_[granularidad]_[concepto]` (ej. `agg_daily_sportsbook_revenue`)

## 6.2. Infraestructura como código (IaC) {#6.2.-infraestructura-como-código-(iac)}

El 100% de la infraestructura en Google Cloud Platform se gestiona y despliega exclusivamente mediante código declarativo, prohibiendo cualquier modificación manual ("Hotfixes") en las consolas de QA y Producción.

### 6.2.1. Estrategia y herramientas {#6.2.1.-estrategia-y-herramientas}

*   **Herramienta Estándar:** **HashiCorp Terraform** (versión 1.5+) utilizando el proveedor oficial `hashicorp/google` y `hashicorp/google-beta`.
*   **Principio de Inmutabilidad:** Cualquier modificación arquitectónica (aumento de cuotas, configuración de datasets, políticas de red) debe codificarse en los archivos `.tf`, someterse a revisión de código (Pull Request) y desplegarse mediante pipeline automatizado.

### 6.2.2. Gestión del Estado {#6.2.2.-gestión-del-estado}

*   **Backend Remoto Seguro:** El estado de Terraform (`terraform.tfstate`) se almacena en buckets dedicados de Cloud Storage con versionado habilitado y cifrado CMEK: `gs://codere-tfstate-[env]/`.
*   **Bloqueo de Estado Concurrente:** Mecanismo de bloqueo nativo de Cloud Storage (*State Locking*) para impedir ejecuciones concurrentes que puedan corromper el estado de la infraestructura.
*   **Aislamiento por Entorno:** Archivos de estado completamente separados e independientes para Desarrollo, Calidad y Producción.

### 6.2.3. Modularización y reutilización {#6.2.3.-modularización-y-reutilización}

La infraestructura se organiza en módulos reutilizables alojados en el repositorio de Azure DevOps (`datacore/infra`):
*   `modules/storage`: Configuración de buckets GCS con políticas de ciclo de vida (OLM) automáticas.
*   `modules/bigquery`: Creación de datasets, tablas particionadas, clustering y políticas de seguridad (Policy Tags).
*   `modules/composer`: Aprovisionamiento de Cloud Composer 2.x con dimensionamiento elástico.
*   `modules/networking`: Subredes privadas, Cloud NAT, reglas de firewall y Private Google Access.
*   `modules/iam_wif`: Configuración de Workload Identity Federation pools y asignación de roles de mínimo privilegio.

## 6.3. Estrategia de CI/CD y gestión de versiones {#6.3.-estrategia-de-ci/cd-y-gestión-de-versiones}

### 6.3.1. Control de versiones {#6.3.1.-control-de-versiones}

*   **Plataforma Central:** **Azure DevOps Repos** bajo el proyecto corporativo `datacore`.
*   **Estructura de Repositorios Especializados:**
    *   `core.rep_bgt`: Replicación y lógica de BGT hacia Bronze y Silver.
    *   `core.rep_dyn_online`: Ingesta y normalización de Microsoft Dynamics CRM.
    *   `core.rep_playtech_online`: Ingesta y saneamiento de Playtech México.
    *   `core.master_data`: Lógica de Silver Staging y modelos dimensionales Gold (`fact_*`, `dim_*`).
    *   `core.workflows`: Definición de DAGs de Cloud Composer, configuración de despliegue y scripts de orquestación.
    *   `core.infra`: Código de Infraestructura como Código en Terraform.
*   **Estándar de Mensajes:** Adopción de [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) (`feat:`, `fix:`, `chore:`, `refactor:`) para automatizar el versionado semántico.

### 6.3.2. Estrategia de branching (flujo de trabajo) {#6.3.2.-estrategia-de-branching-(flujo-de-trabajo)}

Se adopta el modelo **GitFlow** adaptado a flujos de datos analíticos:

```sh
main (producción - versión desplegada en codere-aadd-prod)
├── develop (integración continua - desplegada en codere-aadd-qa)
│   ├── feature/bgt-viena-cube-pipeline
│   ├── feature/ticket-allocation-logic
│   └── hotfix/lag-alwayson-timeout-fix
└── release/v1.0.0 (congelación para validación Good to Go)
```

*   **Rama `main`:** Representa el estado productivo validado. Protegida contra push directo; requiere Pull Request con aprobación obligatoria de dos revisores (Data Lead y DevOps Lead) y ejecución exitosa de pruebas automatizadas.
*   **Rama `develop`:** Rama de integración para desarrollo activo, desplegada continuamente en el entorno de Calidad (QA).
*   **Ramas `feature/*`:** Ramas temporales para el desarrollo de nuevos pipelines o adaptaciones de código PySpark, originadas desde `develop` y eliminadas tras su fusión.

### 6.3.3. Pipeline de CI/CD {#6.3.3.-pipeline-de-ci/cd}

La automatización de compilación y despliegue se ejecuta en **Azure DevOps Pipelines** (`azure-pipelines.yml`):

| Etapa del Pipeline | Disparador (Trigger) | Acciones Automatizadas | Criterio de Éxito / Objetivo |
| :--- | :--- | :--- | :--- |
| **1. Linting & Pruebas Unitarias (CI)** | Push a cualquier rama / PR | Ejecución de Flake8 / Ruff para código PySpark, `terraform fmt -check`, `terraform validate`, y tests unitarios de lógica de negocio con PyTest. | 100% de pruebas unitarias aprobadas y análisis estático de código sin errores. |
| **2. Despliegue en QA (Delivery)** | Merge a rama `develop` | Ejecución de `terraform plan/apply` en proyecto `codere-aadd-qa`, empaquetado de librerías PySpark a GCS y sincronización de DAGs a Cloud Composer QA. | Validación de integración técnica de extremo a extremo sin afectar producción. |
| **3. Aprobación y Pase a Prod (Release)** | Tag de versión / Merge a `main` | Puerta de aprobación manual mandatoria por el Data Lead (Juan Carlos Basurto / Pablo Martínez), aplicación de Terraform en `codere-aadd-prod` y despliegue atómico a Composer Prod. | Puesta en producción gobernada y trazabilidad completa para cumplimiento SOX. |

## 6.4. Observabilidad {#6.4.-observabilidad}

### 6.4.1. Definición de métricas {#6.4.1.-definición-de-métricas}

#### 6.4.1.1 Métricas operativas {#6.4.1.1-métricas-operativas}

| Métrica Operativa | Definición Técnica | Umbral de Alerta |
| :--- | :--- | :--- |
| **Latencia de Ingesta (Lag)** | Tiempo transcurrido entre el evento en el sistema transaccional y su persistencia en BigQuery Silver. | $> 30$ min en micro-batches / $> 2$ horas en batches diarios |
| **Control de Lag AlwaysOn** | Métrica `EstimatedDataLoss` en réplicas de Dynamics CRM. | $\ge 15$ minutos (Detención automática del pipeline) |
| **Tasa de Error en Pipelines** | Porcentaje de fallos en tareas de DAGs de Cloud Composer en una ventana de 1 hora. | $> 1\%$ de tareas fallidas |
| **Duración del Pipeline** | Tiempo de ejecución total del cierre diario contable nocturno. | Exceder las 06:30 AM hora local (compromiso SLA: 07:00 AM) |
| **Frescura del Cubo Gold** | Tiempo transcurrido desde la última materialización exitosa de las tablas Gold. | $> 24$ horas para tablas diarias |

#### 6.4.1.2 Métricas de calidad del dato {#6.4.1.2-métricas-de-calidad-del-dato}

| Métrica de Calidad | Definición Técnica | Umbral de Alerta |
| :--- | :--- | :--- |
| **Volumen de Registros** | Desviación del conteo de filas ingestadas respecto a la media móvil de los últimos 7 días. | Desviación $> 20\%$ (caída silenciosa de datos) |
| **Tasa de Nulos en Claves** | Porcentaje de valores nulos en claves foráneas de hechos a dimensiones (`customer_id`, `hall_id`). | $> 0.1\%$ de registros no vinculados |
| **Duplicidad de Registros** | Registros que violan la clave primaria lógica en tablas Silver o Gold. | $> 0$ registros duplicados (Crítica) |
| **Exactitud de Arqueo Wallet** | Descuadre en la ecuación de saldo diario: $\text{Inicial} + \Delta\text{Movimientos} = \text{Final}$. | Discrepancia $> 0.00$ € / MXN (Crítica) |

#### 6.4.1.3 Métricas de infraestructura y FinOps {#6.4.1.2-métricas-de-infrastructura}

| Métrica de Infraestructura | Definición Técnica | Umbral de Alerta |
| :--- | :--- | :--- |
| **Consumo de Slots BigQuery** | Número de slots concurrentes utilizados sobre la reserva acotada de autoscaling (400 slots). | $> 80\%$ de saturación de capacidad de slots |
| **Bytes Escaneados por Consulta** | Volumen de datos leídos por queries unitarias de analistas o DirectQuery. | $> 500$ GB en una sola consulta |
| **Volumen de Network Egress** | Datos transferidos de salida desde BigQuery hacia Microsoft Fabric en Azure. | Desviación $> 25\%$ sobre el baseline diario proyectado |
| **Gasto Acumulado Mensual** | Consumo acumulado en Cloud Billing frente al presupuesto mensual asignado. | Alertas progresivas al $50\%$, $80\%$, $90\%$ y $100\%$ |

### 6.4.2. Estrategia de monitorización y dashboards {#6.4.2.-estrategia-de-monitorización-y-dashboards}

*   **Google Cloud Monitoring:** Paneles unificados en tiempo real configurados por perfiles operativos:
    *   *Dashboard de Salud de Pipelines:* Visión global de DAGs de Cloud Composer, estado de batches de Dataproc Serverless, tareas en reintento y tiempos de ejecución.
    *   *Dashboard de Calidad y Reconciliación:* Registro de aserciones de datos, filas desviadas a Dead Letter Queue y cuadres de saldo de billetera.
    *   *Dashboard FinOps y Egress:* Monitorización del tráfico saliente hacia Microsoft Fabric, consumo de slots en BigQuery y desglose de costes diarios por etiqueta (`domain`, `layer`, `cost_center`).
*   **Google Cloud Error Reporting:** Agrupación automática de trazas de excepción (*stack traces*) de Spark y Cloud Composer, permitiendo identificar errores comunes y causas raíz sin inspeccionar logs individuales.

### 6.4.3. Estrategia de logging y auditoría {#6.4.3.-estrategia-de-logging-y-auditoría}

*   **Formato de Logging Estructurado:** Todos los jobs de Dataproc Serverless y tareas de Cloud Composer emiten logs en formato estructurado **JSON**, conteniendo campos estándar: `timestamp`, `severity`, `pipeline_id`, `dag_id`, `layer`, `records_read`, `records_written` y `duration_ms`.
*   **Almacenamiento Escalonado de Logs:**
    *   *Hot Storage (Cloud Logging):* Retención de **30 días** para depuración ágil de incidentes operacionales recientes y análisis de rendimiento.
    *   *Cold Storage (Cloud Storage Log Sink):* Exportación automática continua de logs de auditoría administrativa y eventos de acceso a datos (`cloudaudit.googleapis.com`) hacia un bucket inmutable con bloqueo de retención de **1 año**, en estricto cumplimiento de auditoría SOX.

### 6.4.4. Matriz de alertas y respuestas {#6.4.4.-matriz-de-alertas-y-respuestas}

| Nivel de Severidad | Escenarios Desencadenantes | Canal de Notificación | Destinatarios | SLA de Respuesta |
| :--- | :--- | :--- | :--- | :--- |
| **CRITICAL (P1)** | • Fallo definitivo en pipeline core nocturno.<br/>• Descuadre matemático en arqueo de Wallet.<br/>• Lag AlwaysOn CRM $> 15$ min no resuelto tras 3 reintentos.<br/>• Coste diario proyectado $> 150\%$ del límite. | PagerDuty / Llamada telefónica + Canal Slack `#data-ops-critical` | Ingeniero de Guardia + Data Lead (Juan Carlos / Pablo) | $< 15$ minutos |
| **WARNING (P2)** | • Retraso en ingesta no crítica ($> 1$ hora).<br/>• Registros desviados a Dead Letter Queue ($> 0.5\%$).<br/>• Saturación de slots de BigQuery al $80\%$.<br/>• Incremento anómalo de network egress a Azure. | Canal Slack `#data-ops-alerts` + Correo del equipo | Equipo de Ingeniería de Datos | $< 4$ horas (horario laboral) |
| **INFO (P3)** | • Carga diaria completada exitosamente.<br/>• Conciliación Good to Go validada en verde.<br/>• Rotación periódica de credenciales completada. | Canal Slack `#data-ops-logs` (sin notificación sonora) | Histórico de operaciones | N/A (Solo informativo) |

# **7\. Estrategia de validación y pruebas** {#7.-estrategia-de-validación-y-pruebas}

El propósito de esta sección es definir el marco integral de aseguramiento de la calidad y validación técnica y funcional para la migración a Google Cloud Platform. El enfoque garantiza la equivalencia funcional del 100%, la inmutabilidad de métricas auditadas bajo normativa SOX y la estabilidad del servicio analítico.

La autorización del paso a producción está supeditada al cumplimiento estricto y vinculante del **Protocolo de Validación "Good to Go"**, consensuado entre los equipos de Codere y Devoteam, estructurado en seis pilares fundamentales:

1.  **Estado de Ejecución de Jobs (100% en Verde):**  
    Todos los pipelines ejecutados en Dataproc Serverless y BigQuery bajo la orquestación de Cloud Composer deben concluir en estado exitoso (código de salida 0), replicando la fiabilidad de los workflows de Azure Databricks y paquetes legacy SSIS.
2.  **Conciliación de Volumetría (Row Count Conciliation):**  
    Validación automática del conteo exacto de registros (coincidencia del 100%) entre las tablas de Azure Databricks y Google BigQuery para cada una de las capas Medallion (Silver, Silver Staging y Gold).
3.  **Conciliación Cuantitativa de KPIs Clave (Paridad Métrica SOX):**  
    Comparación matemática exhaustiva de métricas de negocio sobre ventanas temporales representativas (último trimestre cerrado y fines de semana de alta actividad deportiva). Exige discrepancia cero ($0.00$) en:
    *   Cantidades totales jugadas y apuestas tomadas.
    *   Apuesta máxima registrada en rangos de fechas definidos por deporte y competición.
    *   GGR (Gross Gaming Revenue) y Gross Win.
    *   Importes totales de premios liquidados y aportaciones a jackpot común.
    *   Reconciliación y arqueo de saldos de billetera (Wallet): $\text{Saldo Inicial} + \Delta\text{Movimientos} = \text{Saldo Final}$.
4.  **Validación de Rendimiento y SLAs Operativos:**  
    Verificación empírica de que los pipelines en GCP respetan las ventanas operativas y no introducen demoras respecto a Databricks:
    *   El proceso batch de cierre contable diario debe finalizar antes de las 06:30 AM hora local (compromiso de disponibilidad para negocio: 07:00 AM).
    *   Los pipelines micro-batch de BGT, Dynamics y Playtech deben completar su ciclo en menos de 10 minutos para garantizar la cadencia de refresco cada 15 minutos.
5.  **Validación Económica y Mitigación de Network Egress:**  
    Confirmación de que los costes de cómputo en Dataproc Serverless, el archivado OLM de los 28 TB en Cloud Storage (Coldline a los 90 días) y la tasa de egress de BigQuery hacia Microsoft Fabric F64 en Azure se mantienen dentro de los umbrales presupuestarios, verificando que la aceleración con BI Engine y vistas pre-agregadas reduce la salida de datos en más de un 80%.
6.  **Validación de Seguridad, Accesos y Cumplimiento Normativo:**  
    Verificación de directivas IAM de mínimo privilegio, autenticación keyless mediante Workload Identity Federation (WIF), activación del enmascaramiento dinámico (CLS) sobre datos PII y congelación formal de las definiciones y esquemas para auditoría regulatoria SOX.

## 7.1. Pruebas unitarias {#7.1.-pruebas-unitarias}

*   **Alcance:** Validación aislada de las funciones de transformación de datos desarrolladas en el framework PySpark de Codere, aserciones SQL en BigQuery y módulos de infraestructura en Terraform.
*   **Herramientas:** PyTest para lógica Python/Spark, SQLFluff para calidad de código SQL, y `terraform test` para validar configuraciones de infraestructura.
*   **Criterio de Aceptación:** Cobertura de código superior al 85% en módulos de transformación y 100% de tests unitarios aprobados en el pipeline de CI/CD antes de permitir el merge a `develop`.

## 7.2. Pruebas de integración {#7.2.-pruebas-de-integración}

*   **Alcance:** Validación del flujo de datos continuo de extremo a extremo conectando la ingesta desde réplicas transaccionales, persistencia en Cloud Storage (Landing/Bronze), procesamiento distribuido en Dataproc Serverless y materialización final en datasets de BigQuery (Silver, Silver Staging y Gold).
*   **Metodología:** Ejecución de DAGs completos en Cloud Composer en el entorno de QA (`codere-aadd-qa`) simulando el ciclo diario de cargas micro-batch y el cierre contable nocturno.
*   **Criterio de Aceptación:** Ejecución exitosa sin bloqueos de concurrencia, gestión correcta de dependencias y tiempos de ejecución dentro de los límites de SLA.

## 7.3. Pruebas de calidad del dato {#7.3.-pruebas-de-calidad-del-dato}

*   **Alcance:** Verificación determinista de las reglas de calidad del dato antes de la promoción entre capas Medallion.
*   **Batería de Pruebas:**
    *   *Unicidad:* Ausencia de duplicados por clave primaria en tablas Silver y Gold.
    *   *Completitud:* Claves foráneas y atributos obligatorios sin valores nulos no controlados.
    *   *Validez:* Campos numéricos y fechas dentro de rangos lógicos esperados.
    *   *Integridad Referencial:* Cruce de hechos con dimensiones maestros (clientes, salas, nodos, licencias).
*   **Criterio de Aceptación:** Cero anomalías críticas en tablas Gold y desvío controlado de registros inconsistentes hacia tablas Dead Letter Queue (`*_dlq`).

## 7.4. Pruebas de carga y rendimiento {#7.4.-pruebas-de-carga-y-rendimiento}

*   **Alcance:** Validación del comportamiento de la arquitectura bajo condiciones de estrés, alta concurrencia transaccional y consultas masivas de BI.
*   **Escenarios de Prueba:**
    *   *Prueba de Concurrencia DirectQuery:* Simulación de consultas concurrentes simultáneas desde Microsoft Fabric F64 y Microsoft Excel sobre BigQuery, evaluando el comportamiento de la reserva de 400 slots de BigQuery Editions y la caché de BigQuery BI Engine.
    *   *Prueba de Carga Masiva (Backfill):* Ejecución del patrón `Pipeline By Block` procesando tablas históricas de casino y boletos de apuestas para certificar el autoescalado elástico de Dataproc Serverless.
*   **Criterio de Aceptación:** Tiempos de respuesta inferiores a 2 segundos en consultas estándar de dashboards y ausencia de cuellos de botella en la asignación de slots.

## 7.5. Pruebas de seguridad y acceso {#7.5.-pruebas-de-seguridad-y-acceso}

*   **Alcance:** Certificación de los controles criptográficos, perimetrales y de gestión de identidades.
*   **Batería de Pruebas:**
    *   *Verificación de Enmascaramiento Dinámico (CLS):* Comprobación de que usuarios no autorizados visualizan datos ofuscados (HASH SHA-256 en DNIs, Partial Mask en emails) y que solo los roles autorizados acceden al texto plano.
    *   *Autenticación Keyless:* Verificación de que la conexión entre Azure DevOps / Microsoft Fabric y GCP opera exclusivamente mediante tokens OIDC federados vía WIF, confirmando la inexistencia de claves JSON estáticas.
    *   *Simulación Glass Breaker:* Ensayo del protocolo de acceso de emergencia para evaluar la activación justificada, la expiración automática a las 4 horas y la exhaustividad del registro en Cloud Audit Logs.
*   **Criterio de Aceptación:** 100% de controles de seguridad conformes con los estándares de Ciberseguridad de Codere.

## 7.6. Pruebas de aceptación de usuario (UAT) {#7.6.-pruebas-de-aceptación-de-usuario-(uat)}

*   **Alcance:** Validación funcional final realizada por los usuarios clave de negocio (Traders, Finanzas, Operaciones y Control de Gestión).
*   **Metodología:** Los usuarios consumen sus informes habituales de Power BI en Microsoft Fabric F64 y tablas dinámicas en Microsoft Excel conectados a BigQuery, comparando los resultados contra la plataforma actual de Azure Databricks sobre las mismas fechas de corte.
*   **Criterio de Aceptación:** Conformidad formal y firma de aceptación de los usuarios de negocio, confirmando total transparencia operativa, paridad métrica absoluta y ausencia de impacto en sus flujos diarios.

# **8\. Estrategia FinOps** {#8.-estrategia-finops}

Esta sección detalla la estrategia para garantizar la sostenibilidad económica, predictibilidad presupuestaria y optimización de costes en Google Cloud Platform, maximizando el retorno de inversión (ROI) de la migración.

## 8.1. Estimación de costes {#8.1.-estimación-de-costes}

A continuación, se detalla la estimación del coste mensual esperado de la solución en el entorno de Producción, considerando la volumetría real identificada de **28 TB**, el cómputo elástico serverless y la mitigación de egress:

| Servicio GCP | Métrica de Facturación | Consumo Mensual Estimado | Coste Estimado (€/mes) |
| :--- | :--- | :--- | :--- |
| **Google Cloud Storage (GCS)** | Almacenamiento de objetos (~28 TB brutos con política OLM: 90d a Coldline y 365d a Archive) + operaciones API | ~4 TB Standard / ~16 TB Coldline / ~8 TB Archive | ~180 € |
| **Dataproc Serverless for Spark** | DCU-hora (vCPU + Memoria) consumidas estrictamente durante las ventanas de ejecución | Micro-batches cada 15 min + Cierre diario nocturno (~1.800 DCU-h/mes) | ~650 € |
| **Google BigQuery (Editions Enterprise)** | Capacidad reservada con autoscaling acotado (0 a 400 slots) + Almacenamiento físico comprimido | Slots/hora bajo demanda de BI + ~10 TB almacenamiento analítico físico | ~1.400 € |
| **Google Cloud Composer 2.x** | Entorno gestionado (vCPU, memoria y almacenamiento de Airflow) | Instancia tamaño Small/Medium (24x7) | ~320 € |
| **Network Egress (GCP a Azure)** | Tráfico saliente de BigQuery hacia Microsoft Fabric F64 / Excel (optimizado con BI Engine y vistas pre-agregadas) | ~1.5 TB/mes de salida inter-cloud | ~140 € |
| **Seguridad y Monitorización** | Secret Manager, Cloud KMS, Cloud Logging estructurado y Cloud Monitoring | Operaciones de lectura y retención de logs de auditoría | ~60 € |
| **Total Estimado Producción** | **Coste Operativo Mensual de la Plataforma Analítica en GCP** | **Arquitectura Elástica Serverless** | **~2.750 €/mes** |

*Comparativa Financiera:* La solución en GCP (~2.750 €/mes) representa una **reducción estimada superior al 60%** frente a los costes fijos de Azure Databricks (clústeres interactivos y de jobs permanentes 24/7 y licencias DBU asociadas, cuyo gasto superaba los 7.500 €/mes).

### 8.1.1. Estrategia de precios y ediciones (BigQuery Editions) {#8.1.1.-estrategia-de-precios-y-ediciones-(bigquery-editions)}

Para optimizar la relación coste/rendimiento y asegurar previsibilidad presupuestaria, se adopta una estrategia híbrida de precios:

*   **Uso de BigQuery Editions (Enterprise) en Producción:**  
    *   *Justificación:* El consumo analítico mediante DirectQuery desde Microsoft Fabric F64 y consultas masivas de Excel por ~200 usuarios genera un volumen impredecible de consultas concurrentes. Bajo el modelo on-demand tradicional ($6.25/TB escaneado), una consulta analítica recurrente ineficiente podría disparar la factura de forma descontrolada.
    *   *Mecanismo:* La edición **Enterprise** permite contratar capacidad mediante slots por hora con **reserva de autoescalado acotado**:
        *   *Baseline Slots (Mínimo):* **0 Slots** (coste cero si no hay actividad analítica).
        *   *Techo de Autoescalado (Max Autoscaling Slots):* **400 Slots**.
    *   *Cortafuegos Financiero:* Si la demanda analítica supera temporalmente los 400 slots, las consultas se encolan brevemente garantizando que el coste horario nunca sobrepase el límite económico establecido. Además, habilita la facturación por almacenamiento físico comprimido (*Physical Storage Billing*), reduciendo el coste de persistencia de tablas Gold y Silver.
*   **Uso de BigQuery Bajo Demanda (On-Demand) en Desarrollo y QA:**  
    *   *Justificación:* En entornos de no-producción, la frecuencia de consulta es esporádica e interactiva. El modelo on-demand ($6.25 por TB escaneado) resulta sustancialmente más rentable, facturando estrictamente por los bytes procesados durante las pruebas sin comprometer reservas fijas.
    *   *Carga Histórica One-Time:* Se utilizará el modelo On-Demand para la migración inicial de dimensiones corporativas en `core.master_data`.

## 8.2. Política de presupuestos y gobernanza financiera {#8.2.-política-de-presupuestos-y-gobernanza-financiera}

*   **Límites Presupuestarios por Proyecto en Cloud Billing:**

| Proyecto GCP | Presupuesto Mensual Asignado | Umbrales de Alerta | Acción al Superar el 100% |
| :--- | :--- | :--- | :--- |
| `codere-aadd-prod` | **3.000 €** | 50%, 80%, 90%, 100% | Notificación urgente a management; no detener servicios productivos |
| `codere-aadd-qa` | **500 €** | 50%, 80%, 100% | Alerta al equipo de ingeniería; revisión de pruebas de carga |
| `codere-aadd-dev` | **300 €** | 50%, 80%, 100% | Detención automática de pipelines no esenciales |

*   **Protocolo de Actuación ante Desviaciones de Coste:**
    *   *Nivel 1 (Aviso al 50-80%):* Revisión pasiva por el Tech Lead en el dashboard FinOps para validar que el consumo acumulado se corresponde con los días transcurridos del mes.
    *   *Nivel 2 (Aviso al 90%):* Auditoría inmediata de las consultas más costosas mediante `INFORMATION_SCHEMA.JOBS_BY_PROJECT` para identificar patrones de consulta ineficientes o fallos en el autoescalado.
    *   *Nivel 3 (Superación del 100%):* Convocatoria inmediata del comité de seguimiento técnico (Juan Carlos Basurto, Ana Belén de la Morena y Data Lead de Devoteam) para autorizar ampliación de cuota o aplicar medidas de mitigación (optimización de particiones o reducción de retención temporal).
*   **Dashboard Financiero en BigQuery:**  
    Exportación continua de datos de facturación hacia BigQuery y conexión con un cuadro de mando analítico para monitorizar:
    *   Coste diario desglosado por servicio (`BigQuery`, `Dataproc`, `Cloud Storage`, `Composer`).
    *   Coste imputado por etiqueta (`domain: retail`, `domain: online`, `domain: css`, `layer: gold`).
    *   Volumen y coste diario de transferencia de red saliente (*network egress*) hacia Azure.

## 8.3. Gestión de límites de consumo y cuotas {#8.3.-gestión-de-límites-de-consumo-y-cuotas}

### 8.3.1. Límites de coste por usuario y proyecto {#8.3.1.-límites-de-coste-por-usuario-y-proyecto}

Para evitar costes imprevistos derivados de errores humanos (ej. consultas `SELECT *` sin filtros de partición sobre tablas transaccionales de miles de millones de filas):

| Mecanismo de Control | Ámbito de Aplicación | Límite Configurado | Justificación Técnica |
| :--- | :--- | :--- | :--- |
| **Límite de Bytes por Consulta** | Consultas ad-hoc interactivas | **500 GB máximo por query** | Bloquea inmediatamente consultas que escaneen tablas masivas sin utilizar el filtro de `business_date`. |
| **Cuota Diaria por Usuario** | Cuentas de analistas individuales | **1 TB / día** | Evita que un analista individual sobrecargue el presupuesto diario de escaneo. |
| **Cuota de Service Accounts** | Pipelines automáticos de ETL | Sin límite de bytes (gestionado por reserva de slots) | Los pipelines críticos no deben bloquearse; su consumo está acotado por la reserva de capacidad de slots. |
| **Expiración de Particiones en Staging** | Tablas intermedias de cálculo | **7 días de TTL** | Las tablas temporales de recálculo se auto-eliminan tras 7 días para no acumular costes de almacenamiento. |

### 8.3.2. Cuotas técnicas del proveedor (capacity planning) {#8.3.2.-cuotas-técnicas-del-proveedor-(capacity-planning)}

Antes del despliegue en Producción, se planificará la solicitud de aumento en las siguientes cuotas de GCP:

| Servicio GCP | Cuota / Métrica | Uso Máximo Estimado | Estado / Aumento Requerido |
| :--- | :--- | :--- | :--- |
| **Dataproc Serverless** | DCUs concurrentes por región | 120 DCUs en picos de cierre | Solicitar aumento preventivo a **200 DCUs** |
| **BigQuery API** | Consultas concurrentes en ejecución | 35 consultas concurrentes | Dentro del límite estándar de 100 (No requiere aumento) |
| **BigQuery Editions** | Slots asignados a reservas | 400 slots de autoscaling | Aprobado en dimensionamiento de arquitectura |
| **Cloud Composer** | CPUs y memoria para workers | Entorno Small gestionado | Dentro de cuotas estándar de GCP |

# **9\. Conclusiones y próximos pasos** {#9.-conclusiones-y-próximos-pasos}

El presente documento de **Diseño de Arquitectura Técnica (TO-BE)** formaliza una solución robusta, elástica y económicamente sostenible para la migración de la plataforma de datos de Apuestas Deportivas de **Codere** a **Google Cloud Platform (GCP)**.

La arquitectura diseñada cumple rigurosamente con los mandatos estratégicos de la compañía:
1.  **Equivalencia Funcional Estricta (*Lift & Shift*):** Traslado fiel del 100% de la lógica de procesamiento en PySpark hacia Dataproc Serverless y BigQuery, preservando intactas las definiciones y granularidades de los datos.
2.  **Inmutabilidad Métrica bajo Normativa SOX:** Congelación absoluta de fórmulas, nomenclaturas y esquemas del Cubo de Producto y la capa Gold, garantizando que los estados financieros y reportes auditados mantengan una paridad matemática exacta.
3.  **Transparencia Absoluta para Negocio:** Continuidad operativa total para los entre 190 y 200 usuarios que consumen la plataforma mediante Power BI en Microsoft Fabric F64 y Microsoft Excel, sin alterar sus herramientas habituales ni requerir conocimientos de SQL.
4.  **Eficiencia Financiera (FinOps):** Reducción de más del 60% en los costes de cómputo al eliminar clústeres siempre activos en Databricks, optimización del almacenamiento histórico de 28 TB con políticas OLM en Cloud Storage y control estricto del tráfico de red (*network egress*) mediante BigQuery BI Engine y vistas pre-agregadas.
5.  **Unificación Operativa:** Convergencia de los ~580+ jobs de Databricks y la absorción de los paquetes legacy SSIS (Customer Service y Siebel Club Codere) bajo un único orquestador gestionado en Google Cloud Composer.

**Hoja de Ruta Metodológica y Próximos Pasos Inmediatos:**

En estricto alineamiento con el marco formal de entrega exigido por Gobierno de TI de Codere (María Dávila / Anastasía), la ejecución del proyecto avanza a través de las siguientes fases secuenciales:

```
+-------------------------------------------------------------------------------------------------------+
|                       HOJA DE RUTA SECUENCIAL DE ENTREGA — GOBIERNO DE TI CODERE                       |
+-------------------------------------------------------------------------------------------------------+
|  [HITO 1: APROBADO]                                                                                   |
|  1. Propuesta de Arquitectura Técnica GCP (Fase 1 Lift & Shift)                                       |
|     * Aprobación formal y firma del presente documento de diseño técnico TO-BE.                       |
|                                                                                                       |
|  [HITO 2: SIGUIENTE PASO INMEDIATO]                                                                   |
|  2. Plan de Migración Técnico                                                                         |
|     * Planificación detallada y cronograma de trasvase por repositorios (core.rep_bgt,                |
|       core.rep_dyn_online, core.rep_playtech_online, core.master_data, core.workflows).               |
|     * Adaptación del framework corporativo PySpark para Dataproc Serverless.                         |
|     * Construcción de DAGs modulares en Google Cloud Composer y aprovisionamiento con Terraform.      |
|     * Estrategia de carga inicial masiva (backfill histórico de 28 TB).                              |
|                                                                                                       |
|  [HITO 3: VALIDACIÓN FORMAL]                                                                          |
|  3. Plan de Validación de Datos y Rendimiento (Protocolo Good to Go)                                  |
|     * Ejecución del protocolo vinculante de los 6 criterios cuantitativos y cualitativos.             |
|     * Pruebas de conciliación de registros (100% row count) y discrepancia cero en KPIs SOX.          |
|     * Certificación de SLAs de cierre contable nocturno y pruebas UAT con usuarios de negocio.         |
|                                                                                                       |
|  [HITO 4: CIERRE OPERATIVO]                                                                           |
|  4. Plan de Comisionamiento de Sistemas Legacy                                                        |
|     * Periodo de ejecución en paralelo supervisado entre Azure y GCP.                                 |
|     * Conmutación definitiva de punteros en Microsoft Fabric F64 hacia BigQuery.                      |
|     * Apagado planificado y seguro de clústeres de Azure Databricks, almacenamiento ADLS Gen2 y       |
|       desmantelamiento de paquetes SSIS en SQL Server.                                                |
|                                                                                                       |
|  [VISIÓN ESTRATÉGICA POST-FASE 1: CASOS DE USO FE-01 Y FE-02]                                        |
|  5. Evolución Hacia Fases Futuras (Casos FE-01 y FE-02 del Discovery v1.0.0)                         |
|     * Despliegue y parametrización de herramientas de catálogo corporativo (Google Dataplex, FE-02). |
|     * Modernización y refactorización integral de pipelines a SQL/Dataform.                           |
|     * Habilitación de acceso y modelos de Machine Learning para Científicos de Datos (FE-01) con     |
|       el equipo de Advanced Analytics en Vertex AI.                                                   |
+-------------------------------------------------------------------------------------------------------+
```

| About Devoteam  Devoteam is a tech consulting firm specialised in cloud, cybersecurity, data, and sustainability. Tech Native for over 25 years, Devoteam guides businesses through sustainable digital transformation to unlock their full potential. With over 10,000 employees in more than 25 countries across Europe, the Middle East, and Africa, Devoteam is committed to putting technology at the service of people. To realise this vision, we partner with the top cloud platforms in the world, Microsoft Azure, Google Cloud, and AWS.  |
| :---- |

[image1]: <data:image/png;base64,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>

[image2]: <data:image/png;base64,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>

[image3]: <data:image/png;base64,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>