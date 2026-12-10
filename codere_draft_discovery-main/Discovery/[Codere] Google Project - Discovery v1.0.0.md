# 

# 

# Codere  

# Proyecto Google

## 

## Discovery

**Hoja de control**

**Control de documentación**

|  |  |
| :---- | :---- |
| **Codigo documento** | Codere \- Proyecto Google Fase 1 \- Entregable Discovery |
| **Preparado por:** | Jose Antonio Pilartes Magalhaes |
| **Fecha** | 01/10/2026 |

**Control de versiones**

| Versión | Autor | Fecha | Comentarios |
| :---- | :---- | :---- | :---- |
| v0.1 | José António Pilartes,Miguel Traspuesto, Angel Paz | 1 Oct 2026 | Borrador entregable Discovery |
|  |  |  |  |
|  |  |  |  |

**Control de revisión y aprobación**

|  | Nombre | Fecha | Firma |
| :---- | :---- | :---- | :---- |
| **Revisado por** | **Enmanuel Lafuente**  |  |  |
| **Aprobado por** |  |  |  |

# 

## 

## 

## Índice

[**1\. Introducción y contexto	6**](#1.-introducción-y-contexto)

[1.1. Propósito del documento	6](#1.1.-propósito-del-documento)

[1.2 Contexto de Negocio	6](#1.2-contexto-de-negocio)

[1.3 Metodología y stakeholders involucrados	7](#1.3-metodología-y-stakeholders-involucrados)

[**2\.  Definición de objetivos y requisitos	9**](#2.-definición-de-objetivos-y-requisitos)

[2.1 Objetivos Estratégicos de Negocio	9](#2.1-objetivos-estratégicos-de-negocio)

[2.2. Casos de uso prioritarios	10](#2.2.-casos-de-uso-prioritarios)

[2.3. Requisitos del Sistema	10](#2.3.-requisitos-del-sistema)

[2.3.1. Requisitos funcionales	10](#2.3.1.-requisitos-funcionales)

[2.3.2. Requisitos técnicos (no funcionales)	12](#2.3.2.-requisitos-técnicos-\(no-funcionales\))

[**3\. Análisis de la arquitectura y plataforma actual (AS-IS)	13**](#3.-análisis-de-la-arquitectura-y-plataforma-actual-\(as-is\))

[3.1. Visión general de la arquitectura	13](#3.1.-visión-general-de-la-arquitectura)

[3.2. Stack tecnológico	15](#3.2.-stack-tecnológico)

[3.2.1. Fuentes de datos	15](#3.2.1.-fuentes-de-datos)

[3.2.2. Almacenamiento de datos	17](#3.2.2.-almacenamiento-de-datos)

[3.2.3. Ingesta de datos	17](#3.2.3.-ingesta-de-datos)

[3.2.4. Procesamiento y transformación	18](#3.2.4.-procesamiento-y-transformación)

[3.2.5. Orquestación y automatización	20](#3.2.5.-orquestación-y-automatización)

[3.2.5.1. Inventario y Clasificación de los Workflows de Databricks por repositorio	21](#3.2.5.1.-inventario-y-clasificación-de-los-workflows-de-databricks-por-repositorio)

[3.2.6. Modelado y Arquitectura de datos	25](#3.2.6.-modelado-y-arquitectura-de-datos)

[3.2.8. Explotación de datos (BI)	28](#3.2.8.-explotación-de-datos-\(bi\))

[3.3. Análisis de flujos de datos	29](#3.3.-análisis-de-flujos-de-datos)

[3.3.1. Patrones de ingesta y latencia	29](#3.3.1.-patrones-de-ingesta-y-latencia)

[3.3.2. Trazabilidad y ciclo de vida (end-to-end)	29](#3.3.2.-trazabilidad-y-ciclo-de-vida-\(end-to-end\))

[**4\. Hallazgos principales y recomendaciones	30**](#4.-hallazgos-principales-y-recomendaciones)

[4.1. Resumen de fortalezas de la arquitectura actual	30](#4.1.-resumen-de-fortalezas-de-la-arquitectura-actual)

[4.2. Identificación de puntos de dolor	30](#4.2.-identificación-de-puntos-de-dolor)

[4.3. Recomendaciones y puntos de mejora	32](#4.3.-recomendaciones-y-puntos-de-mejora)

[**About Devoteam	34**](#about-devoteam)

# **1\. Introducción y contexto** {#1.-introducción-y-contexto}

## 1.1. Propósito del documento {#1.1.-propósito-del-documento}

El objetivo de este documento es **formalizar y consolidar los hallazgos** obtenidos durante la fase de Discovery del proyecto **Migración de Databricks a GCP** **(GCP AADD Migration)**. Su finalidad es presentar un análisis integral del estado actual (AS IS) de la infraestructura de datos, la arquitectura y procesos operativos de **Codere** que permita anticipar desafíos técnicos y eliminar suposiciones. 

Este entregable actúa como **herramienta de diagnóstico** orientada a:

* **Garantizar la alineación estratégica**: Unificar la visión y expectativas de todos los stakeholders (técnicos y de negocio) validando el alcance inicial frente a las necesidades reales detectadas, gestionando posibles desviaciones.

* **Formalizar y priorizar objetivos:** Identificar los objetivos y casos de uso estratégicos, transformándolos en requisitos priorizados según la urgencia y el valor indicados por el cliente.

* **Mapear el ecosistema actual:** Proporcionar visibilidad sobre las fuentes de datos, flujos de información y sistemas existentes, en el contexto de los procesos de negocio que soportan.

* **Diagnosticar puntos de dolor y brechas**: Identificar de forma explícita las ineficiencias técnicas, silos de información o limitaciones de la infraestructura actual que están impactando en la agilidad o la toma de decisiones de negocio.

* **Detectar oportunidades de mejora**: Proponer líneas de acción estratégicas y recomendaciones de alto nivel basadas en la evidencia encontrada, que servirán como punto de partida para la fase de diseño y la creación de un roadmap de implementación.

En esencia, este documento es fundamental para garantizar que la solución final no solo sea técnicamente viable y escalable, sino que aporte un valor tangible y medible al negocio, respondiendo eficazmente a los desafíos y oportunidades identificadas.

## 1.2 Contexto de Negocio  {#1.2-contexto-de-negocio}

**Codere**, en su área de Apuestas Deportivas, gestiona un ecosistema de datos complejo y distribuido. Actualmente, su plataforma se basa en tecnologías de Microsoft, tanto on-premise como en la nube (Azure).

El principal desafío operativo es la necesidad de modernizar su plataforma de datos y optimizar los costes asociados, lo que ha llevado a la decisión estratégica de migrar su infraestructura a Google Cloud Platform (GCP). Los objetivos de alto nivel incluyen no solo una migración tecnológica, sino también la habilitación de nuevas capacidades analíticas y de Inteligencia Artificial (IA) / Machine Learning (ML).

La necesidad de contactar con Devoteam surge del requerimiento de un socio tecnológico con experiencia en migraciones a GCP para guiar a Codere a través de este proceso de transformación, asegurando una transición eficiente, rentable y que potencie sus capacidades de negocio.

## 1.3 Metodología y stakeholders involucrados {#1.3-metodología-y-stakeholders-involucrados}

La metodología empleada durante la fase de Discovery se ha centrado en la recopilación sistemática de información y la colaboración estrecha con el equipo de Codere. El proceso se ha basado en sesiones de trabajo iterativas para profundizar en el conocimiento de la plataforma actual.

El análisis se ha estructurado en torno a los siguientes **ejes de trabajo**:

* **Levantamiento de requisitos**: Identificación de objetivos de negocio, requisitos funcionales y priorización de casos de uso.

* **Auditoría de Datos**: Revisión de las fuentes existentes, analizando su volumetría, frecuencia de actualización, calidad y políticas de gobierno/acceso.

* **Análisis de Arquitectura**: Evaluación del stack tecnológico actual, flujos de datos y almacenamiento para identificar ineficiencias y puntos de dolor.

1.3.1 Sesiones de Trabajo

A continuación, se detallan las sesiones conjuntas de trabajo realizadas para la recopilación y validación de la información:

| Fecha | Objetivo de la sesión | Asistentes | Referencia |
| ----- | ----- | ----- | ----- |
| 14/09/2026 | Levantamiento de Información (Negocio) | Miguel Traspuesto,  Jose Antonio PILARTES,  Angel Paz, Juan Carlos Basurto Davila, Pablo Martínez Aragón, Ana Belén de la Morena Álvarez  | [Link minuta](https://docs.google.com/document/d/1tg6dQMDbU7WfIdscaKmx5lO1KZSRZ855TR7gl8DddXE/edit?tab=t.0) |
| 16/09/2026 | Levantamiento Información (Negocio y Data) | Miguel Traspuesto,  Jose Antonio PILARTES,  Angel Paz, Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez  | [Link minuta](https://docs.google.com/document/d/1tg6dQMDbU7WfIdscaKmx5lO1KZSRZ855TR7gl8DddXE/edit?tab=t.rf64mvbnjxl4) |
| 21/09/2026 | Levantamiento Información (Data) | Miguel Traspuesto,  Jose Antonio PILARTES,  Angel Paz, Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez | [Link minuta](https://docs.google.com/document/d/1tg6dQMDbU7WfIdscaKmx5lO1KZSRZ855TR7gl8DddXE/edit?tab=t.omfbx44rnuwq) |
| 23/09/2026 | Levantamiento Información (Data) | Miguel Traspuesto,  Jose Antonio PILARTES,  Angel Paz, Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez | [Link minuta](https://docs.google.com/document/d/1tg6dQMDbU7WfIdscaKmx5lO1KZSRZ855TR7gl8DddXE/edit?tab=t.qpre7qqzeez) |
| 25/09/2026 | Levantamiento Información (Data) | Miguel Traspuesto,  Jose Antonio PILARTES,  Angel Paz, Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez | [Link minuta](https://docs.google.com/document/d/1tg6dQMDbU7WfIdscaKmx5lO1KZSRZ855TR7gl8DddXE/edit?tab=t.bd7qxzv20rnz) |

1.3.1 Stakeholders involucrados

En el desarrollo del presente documento y durante la ejecución de la fase de *Discovery*, que ha tenido una duración de 11 días, han participado los siguientes perfiles tanto de Devoteam y Codere:

| Empresa | Nombre | Rol / Cargo | Contacto |
| ----- | ----- | ----- | ----- |
| Devoteam | Urbano Llamas | Jefe de Proyecto | urbano.llamas@devoteam.com |
| Devoteam | Miguel Traspuesto | Data Engineer | miguel.traspuesto.ext@devoteam.com |
| Devoteam | Jose Antonio Pilartes | Data Engineer | joseantonio.pilartes@devoteam.com |
| Devoteam | Angel Paz | Data Engineer | angel.paz@devoteam.com |
| Codere | Juan Carlos Basurto Davila | Jefe de Proyecto  | mailto:juan.basurto@codere.com |
| Codere | Pablo Martinez Aragón | Responsable Arquitectura | pablo.pmartinez@codere.com |
| Codere | Ana Belén de la Morena Álvarez | Responsable Plataforma | ana.delamorena@codere.com |

Tras el cierre de la fase de Discovery, se procederá a la entrega y revisión de este documento de hallazgos, el cual requerirá la aprobación formal por parte de ambos equipos.

# **2\.  Definición de objetivos y requisitos** {#2.-definición-de-objetivos-y-requisitos}

En esta sección se detallan las necesidades identificadas durante las sesiones de Discovery, traduciendo la estrategia de negocio de Codere en casos de uso concretos y requisitos técnicos que guiarán la arquitectura de datos.

## 2.1 Objetivos Estratégicos de Negocio {#2.1-objetivos-estratégicos-de-negocio}

En esta sección, se enumeran los objetivos macro de negocio que este proyecto de datos debe habilitar o acelerar:

**Objetivo de la fase 1:**

* **Objetivo 1 \- Reducción de costes**: Migrar de un modelo de clústeres siempre activos (Databricks) a un modelo serverless y de pago por uso (BigQuery,  Managed Service for Apache Airflow y Dataproc). 

**Objetivo fases posteriores:**

* **Objetivo 2 \- Modernización y escalabilidad**: Establecer una base técnica homogénea en GCP que facilite futuras ampliaciones hacia otras áreas de negocio y la integración con servicios analíticos avanzados.

* **Objetivo 3 \- Transparencia Operativa para el Negocio**: Preservar la experiencia de usuario de los entre 190 y 200 usuarios que consumen actualmente la capa analítica mediante Power BI y Microsoft Excel, garantizando que no requieran cambiar sus flujos de trabajo ni realizar consultas SQL directas contra BigQuery.

## 2.2. Casos de uso prioritarios {#2.2.-casos-de-uso-prioritarios}

Se han identificado y priorizado los siguientes casos de uso iniciales, los cuales servirán de guía para validar la arquitectura propuesta:

| ID | Caso de uso | Descripción breve  | Consumidor | Prioridad |
| ----- | ----- | ----- | ----- | ----- |
| UC-01 | Reporting en Power BI | Continuidad del servicio de reporting actual, transparente al usuario final. | Múltiples departamentos | Alta |

**OBS**: Este caso de uso representa el **foco principal del proyecto para la Fase 1**. Los demás casos de uso abordados durante los *workshops* se sintetizan en la siguiente tabla; si bien son de interés para Codere en futuras etapas (FE), quedan **fuera del alcance de la presente fase**.

| ID | Caso de uso | Descripción breve  |
| ----- | ----- | ----- |
| FE-01 | Acceso para Científicos de Datos | Dar acceso a los datos al equipo de Analítica Avanzada para entrenar y ejecutar modelos de ML. |
| FE-02 | Gobierno del dato en GCP | Implementar un gobierno del dato robusto en GCP, usando Knowledge Catalog |

## 2.3. Requisitos del Sistema {#2.3.-requisitos-del-sistema}

Los objetivos estratégicos y casos de uso descritos en las secciones precedentes se traducen en los siguientes requisitos funcionales y técnicos (no funcionales) que guiarán la definición del alcance y el diseño de la solución final, asegurando que la arquitectura propuesta por Devoteam resuelva los problemas claves y/o habilite nuevas funcionalidades para Codere.

###  2.3.1. Requisitos funcionales  {#2.3.1.-requisitos-funcionales}

Los **requisitos funcionales** representan el *“qué”* del proyecto, definiendo el comportamiento y las capacidades que la plataforma debe ofrecer a los usuarios finales y a la organización. Se centran por tanto, en las necesidades del negocio, describiendo las funcionalidades necesarias para garantizar el gobierno, la accesibilidad y la confianza en la información, independientemente de la tecnología que se utilice por debajo.

A continuación, se detallan los **requisitos funcionales** identificados:

* **Conectividad e Ingesta**:  
  * Capacidad para conectar e ingerir datos de fuentes heterogéneas, incluyendo bases de datos on-premise (SQL Server, MySQL) y sistemas transaccionales (Dynamics, BGT), así como APIs de terceros.

* **Procesamiento y Lógica de Negocio**:  
  * Migración de la lógica de negocio existente en los pipelines de Azure Databricks (framework PySpark).  
  * Garantizar que los KPIs de negocio, auditados por SOX, se mantengan sin cambios en la nueva plataforma.

* **Almacenamiento e Historicidad**:  
  * La plataforma debe soportar la historización de datos, aunque los detalles específicos (ej. SCD Tipo 2\) no se han definido.

* **Consumo y Accesibilidad**:  
  * Los datos deben estar disponibles y optimizados para el consumo principal a través de Power BI.  
  * Proporcionar acceso a los datos para los científicos de datos y para aplicaciones de terceros a través de APIs.  
    

### 2.3.2. Requisitos técnicos (no funcionales) {#2.3.2.-requisitos-técnicos-(no-funcionales)}

Los **requisitos técnicos** representan el “cómo” del proyecto, definiendo el marco tecnológico, la arquitectura y los estándares de ingeniería necesarios para soportar las funcionalidades de negocio. Se centran en la infraestructura y la calidad del software, definiendo cómo se deben construir, asegurar y optimizar las soluciones en el entorno de la nube (GCP) para garantizar el rendimiento, escalabilidad y mantenimiento a futuro.

A continuación, se detallan los **requisitos técnicos (no funcionales)** identificados:

* **Escalabilidad y Rendimiento**:

  * La arquitectura debe ser serverless para optimizar costes y escalar según la demanda (ej. BigQuery, Managed Service for Apache Airflow y Dataproc Serveless).

* **Seguridad y Compliance**:

  * Replicar y mejorar los controles de seguridad actuales, basados en Azure Active Directory (Entra ID) y grupos de seguridad.

* **Ingeniería y DevOps (Mantenibilidad**):

  * El proceso de CI/CD, actualmente en Azure DevOps, deberá ser replicado o integrado con las herramientas de GCP.

* **Operabilidad y Costes**:

  * Implementar una estrategia de FinOps desde el inicio, utilizando el etiquetado de recursos de GCP para un control de costes granular.

# 

# 

# **3\. Análisis de la arquitectura y plataforma actual (AS-IS)**  {#3.-análisis-de-la-arquitectura-y-plataforma-actual-(as-is)}

En esta sección se describe el estado actual de la infraestructura tecnológica y los flujos de datos de Codere. El objetivo es comprender las fortalezas, debilidades y dependencias existentes para informar el diseño de la futura arquitectura.

## 3.1. Visión general de la arquitectura {#3.1.-visión-general-de-la-arquitectura}

La arquitectura actual de Apuestas Deportivas, tal como se muestra en el diagrama de arquitectura de datos, se define como un ecosistema analítico moderno implementado en Microsoft Azure bajo un enfoque de Data Lakehouse basada en (Medallion Architecture), que integra fuentes de datos híbridas (on-premise y multi-cloud). 

*![][image1]*

**Descripción de la topología**

El flujo secuencial de los pipelines analíticos sigue una progresión lógica de refinamiento de la información en etapas, diseñadas para transformar los datos operativos de origen en insights de negocio listos para el consumo final:

**Landing (Recepción de Ficheros)**:

* Ubicada conceptualmente como el punto de aterrizaje previo dentro de Azure Data Lake Storage Gen2.  
  * Aloja ficheros de negocio y datos externos transferidos desde servidores SFTP, rutas de red compartidas o Azure Storage Accounts externas antes de iniciar su procesamiento.  
  * El movimiento y volcado de estos ficheros hacia la capa Landing es ejecutado directamente mediante Azure Data Factory o a través de jobs y notebooks específicos de Azure Databricks.

**Bronze**:

* Contiene réplicas directas y fidedignas de las tablas de los orígenes transaccionales, estructuradas por fuente y tipología.  
  * La ingesta se orquesta mediante Azure Data Factory (ADF) y notebooks de Azure Databricks apoyados en el framework estándar de la compañía.

**Silver**:

* Los datos se limpian, tipifican, validan y estructuran bajo esquemas normalizados.  
  * Esta capa actúa como depósito de persistencia de seguridad frente a fuentes transaccionales que no retienen históricos (ej. Playtech y Genbet con ventana de purga a los 3 días en su base de datos origen). Almacena el histórico consolidado con trazabilidad ABM (Altas, Bajas y Modificaciones) de modo que el negocio mantenga la visibilidad retrospectiva completa.

  * Las transformaciones de replicación de cada sistema transaccional (BGT, Dynamics, Playtech) culminan en esta capa.

**Silver Staging**:

* Capa técnica intermedia crítica dentro del repositorio central **core.master\_data**.  
  * Diseñada para gestionar inconsistencias temporales, regeneración de históricos, recálculos incrementales y preparación de modelos agregados sin requerir reprocesar la capa Bronce completa.

**Gold**:

* Materializa el modelo dimensional corporativo (tablas de hechos fact\_\*, dimensiones dim\_\* y vistas analíticas de producto).  
  * Reside en **core.master\_data** y actúa como la capa de persistencia analítica final que alimenta cuadro de mandos de Power BI, exportaciones en formato excel de casos de uso específicos de usuarios, consumo por aplicaciones de terceros.

**Exposición y Consumo Semántico**:

* Power BI: Modelo semántico unificado que expone métricas y dimensiones a herramientas de visualización ( Power BI) y clientes de hoja de cálculo (Excel) o herramientas de análisis (DAX Studio).

**OBS**: Esta estructura, aunque inspirada en el modelo Medallion, se ha adaptado para proporcionar la flexibilidad necesaria para gestionar la complejidad y la naturaleza cambiante de las fuentes de datos de Codere, introduciendo la capa "Silver Staging" como un elemento diferenciador para la resiliencia del pipeline. 

## 3.2. Stack tecnológico {#3.2.-stack-tecnológico}

A continuación, se detalla el análisis cualitativo de cada dominio funcional de la plataforma, evaluando las herramientas desplegadas y su configuración. Para consultar el listado exhaustivo de todos los activos descubiertos y sus metadatos técnicos, refiérase al anexo [\[Codere\] Inventario de recursos descubiertos](https://docs.google.com/spreadsheets/u/2/d/16-BIGi9gaLR-KNBNUzCZJ-Erm603-zGlLfLsDhUcivs/edit).

### 3.2.1. Fuentes de datos {#3.2.1.-fuentes-de-datos}

La plataforma integra un ecosistema de fuentes de datos diverso y distribuido, principalmente compuesto por bases de datos relacionales, sistemas NoSQL y APIs transaccionales: 

* **Tipología de fuentes**:

  * **BGT**: Considerado el origen primario de datos de apuestas. Proporciona información de:

    * Retail: Salas físicas en España, México, Panamá y Colombia.

    * Online: Operaciones de España, Colombia, Panamá y Argentina.

    * Nota: Sus entidades principales se modelan bajo el concepto unificado de "nodo" (terminal, sala, usuario).

  * **Codere ID / Codere ID CABA / Playtech**: Plataformas que gestionan la información transaccional de usuarios, incluyendo límites, sesiones, login, depósitos y retiros online. Su cobertura es la siguiente:

    * Codere ID: Abarca todos los países excepto México y Argentina.

    * Codere ID CABA: Específico para la operación de Argentina.

    * Playtech: Específico para la operación de México.

  * **Genbet**: API / Web Service que maneja las apuestas del canal online para México.

    * Nota: Persiste la información en una base de datos MySQL con una ventana de retención muy limitada (3 días), lo que obliga a consolidar los históricos en una base de datos SQL Server intermedia.

  * **Customer Service (CSS)**: Sistema de soporte y atención al cliente. Registra incidencias, tickets de soporte y llamadas telefónicas de centralita (clientes y soporte IT a salas), así como métricas de caídas de servicio de terminales en salas. Actualmente no migrado a Databricks; alimenta el cubo de Analysis Services directamente. 

  * **Siebel (Club Codere España)**: Programa de fidelización de clientes para España. Su información se cruza con la actividad de apuestas. Al igual que Customer Service, este módulo no está migrado a Databricks y reside en el cubo legacy.

  * **Cosmos DB (Wallet)**: Almacena el dato crudo y con la máxima granularidad de los saldos y la transaccionalidad de los clientes online.

    * Nota: Se consulta mediante una función de Synapse Serverless y cuenta con un espejo (mirroring) en Microsoft Fabric.

  * **Ficheros de Negocio y SFTP**:

    * Los usuarios finales de negocio depositan ficheros manuales en carpetas compartidas.

    * Otros conjuntos de datos específicos se cargan mediante archivos, tales como ficheros de ABanca y ficheros CSV para la contabilidad y liquidación de socios.

* **Volumetría histórica y deltas diarias:** Las volumetrías de las tablas origen están en [\[Codere\] Inventario de recursos descubiertos](https://docs.google.com/spreadsheets/u/2/d/16-BIGi9gaLR-KNBNUzCZJ-Erm603-zGlLfLsDhUcivs/edit), pestaña Volumetrías. Las réplicas de origen de Apuestas Deportivas suman unos 28 TB en 665 tablas, con Playtech México y BGT Madrid como las fuentes de mayor volumen.

### 3.2.2. Almacenamiento de datos {#3.2.2.-almacenamiento-de-datos}

En esta sección se evalúan las soluciones de persistencia y bases de datos donde reside la información:

* **Almacenamiento principal (Data Lake**):

  * Azure Data Lake Storage Gen2: Utilizado como el repositorio central de datos, materializado en dos cuentas de almacenamiento (**azdisprddatastorage** y **azdisweeumegastorage**) organizado en contenedores correspondientes a las capas Medallion: Landing, Bronze, Silver, Silver Staging y Gold.

* **Almacenamiento Analítico Específico**:

  * Azure Synapse Analytical Storage: Almacén de columnas optimizado y sincronizado automáticamente desde Azure Cosmos DB.

* **Almacenamiento de Logs y Monitorización**:

  * Azure Log Analytics: Monitorización y almacenamiento de trazas de ejecución de pipelines. 

### 3.2.3. Ingesta de datos {#3.2.3.-ingesta-de-datos}

En esta sección se realiza el análisis de los mecanismos y herramientas utilizados para mover los datos desde los sistemas origen hacia la plataforma ELT.

* **Herramientas de Ingesta:**

  * **Azure Data Factory (ADF)**: Herramienta central de orquestación y copia de datos utilizada para extraer periódicamente la información desde fuentes transaccionales estructuradas (on-premise y cloud) y volcarla hacia el Data Lake (ADLS Gen2).

  * **Jobs y Notebooks de Azure Databricks**: Mecanismo de ingesta en diversos flujos de integración, se emplean jobs y notebooks propios de Databricks para conectarse a los repositorios origen, descargar los ficheros y depositarlos en la capa Landing.

  * **SQL Server Integration Services (SSIS)**: Herramienta de integración legacy utilizada para orquestar la ingesta y transformación periódica de sistemas que no fueron migrados a Databricks (Customer Service / CSS y Siebel / Club Codere España) hacia bases de datos intermedias y el cubo de Analysis Services.

  * **Azure Synapse Serverless (Funciones de Consulta / Ingesta)**: Empleado para consultar directamente el dato crudo transaccional y los saldos de clientes almacenados en Azure Cosmos DB (Wallet) hacia las capas analíticas.

* **Mecanismos de Conectividad:**

  * **Conectores JDBC**: Conexiones directas a motores de bases de datos relacionales (ej. microservicios de BGT).

  * **Lakehouse Federation (Databricks)**: Mecanismo de federación integrado en Databricks para consultar directamente tablas en orígenes relacionales externos sin necesidad de realizar una extracción masiva previa.

  * **Protocolo SFTP (Secure File Transfer Protocol)**: Conexiones seguras y programadas para la transferencia de ficheros planos desde servidores externos.

  * **APIs REST y Web Services**: Consumo de endpoints HTTPS para la integración con servicios web transaccionales (ej. Wallet / saldos de jugadores, APIs de apuestas de Playtech y Genbet).

### 3.2.4. Procesamiento y transformación {#3.2.4.-procesamiento-y-transformación}

En esta sección se realiza la evaluación de las herramientas y la lógica aplicada para limpiar, normalizar y enriquecer los datos.

* **Frameworks y Herramientas:**

  * **Azure Databricks:** Motor central de procesamiento distribuido que  ejecuta aproximadamente el **70%** de la carga analítica de Apuestas Deportivas. En Databricks opera el framework de desarrollo propio de **Codere**, que estandariza las operaciones de transformación a través de las capas Bronze, Silver, Silver Staging y Gold.

  * **SSIS (SQL Server Integration Services)** : Herramienta de integración legacy utilizada para el **30%** restante de la carga analítica, encargada del procesamiento y carga de los módulos de Customer Service (CSS) y Siebel (Club Codere España) hacia bases de datos intermedias y el cubo de Analysis Services.  
    **OBS:** No ha sido posible validar de manera independiente el porcentaje de distribución de los jobs entre ambas herramientas de procesamiento (70% Databricks \- 30 SSIS); dicha información proviene de lo expuesto por Codere en las sesiones de levantamiento. 

* **Lenguajes:**

  * **Python (PySpark)**: Es el lenguaje predominante de la plataforma moderna. Todo el código de transformación y lógica de negocio en Azure Databricks está implementado en Python sobre las APIs de PySpark (DataFrames y Spark SQL). 

  * **SQL (Spark SQL / Transact-SQL)**: Utilizado de forma extensiva en transformaciones relacionales, scripts de soporte (src/sql/ en core.rep\_bgt), vistas analíticas y procedimientos almacenados en SQL Server para la preparación de datos y tablas de la capa Gold.

  * **DAX (Data Analysis Expressions**): Lenguaje analítico empleado en el Cubo de Producto para la formulación de todas las medidas calculadas, agregaciones temporales (YTD), ratios de rentabilidad y métricas de negocio auditadas.

* **Paradigmas**

  * Paradigma Medallion Extendido con Capa Intermedia Técnica (Silver): Silver representa un paradigma diferenciador en Codere: actúa como buffer técnico para gestionar cambios temporales, recálculos incrementales y regeneración de históricos sin requerir recargas completas desde Bronze.

  * Estandarización y Modularidad mediante Framework Propio: El framework corporativo encapsula clases reutilizables la lógica común de lectura y escritura optimizada sobre Delta Lake, deduplicación de registros, control de esquemas y monitorización de logs hacia Unity Catalog y Grafana.

  * **Procesamiento Batch y Micro-batch**: Toda la arquitectura analítica opera bajo el paradigma de lotes (Batch y Micro-batch); no existen pipelines de procesamiento continuo en streaming.

* **Observaciones y Diagnóstico:**

  * El fuerte acoplamiento del framework de desarrollo actual a PySpark requiere que en GCP la estrategia de migración inicial se adopte Dataproc Serverless para mantener la paridad del código, sin necesidad de desarrollar un framework alternativo en GCP y acelerar el lift & shift.

### 3.2.5. Orquestación y automatización {#3.2.5.-orquestación-y-automatización}

En esta sección se realiza el análisis de la capa de control que orquesta, monitoriza y gestiona las dependencias entre tareas. La orquestación de la plataforma actual combina orquestadores cloud modernos con componentes procedimentales y herramientas legacy 

* **Herramientas de Orquestación:**

  * **Azure Databricks Workflows**: Orquesta la ejecución de sus propios pipelines y notebooks.

* **Automatización de CI/CD:**  
  * **Azure DevOps**: Utilizado para la integración y despliegue continuo del código de los pipelines de Databricks.

* **Observaciones y Diagnóstico:**

  * **Fragmentación y Dualidad en la Orquestación**: Existe una clara división operativa entre dos motores de orquestación totalmente desacoplados: Databricks Workflows para el 70% del procesamiento analítico moderno y SQL Server / SSIS para el 30% legacy **(información proporcionada por Codere**). Esta falta de un orquestador centralizado impide tener una visión unificada del estado de los procesos y dificulta la sincronización previa a la recarga del Power BI.

  * **Solapamiento Funcional en Ingesta**: Aunque formalmente Azure Data Factory está concebido como la herramienta de extracción e ingesta, en la práctica existen jobs y notebooks de Databricks que asumen directamente la conexión y descarga de ficheros externos hacia la capa Landing, dispersando la lógica de ingesta entre dos plataformas tecnológicas distintas.

  * **Acoplamiento y Costes Fijos de Orquestación**: La orquestación actual depende de clústeres de Databricks configurados mediante Databricks Asset Bundles que permanecen activos o generan sobrecostes por tiempos de arranque y mantenimiento de infraestructura dedicada, en comparación con modelos serverless o bajo demanda.

  * **Ausencia de Documentación de Dependencias Cruzadas**: No se dispone de un mapa formal de dependencias y tiempos de finalización entre los jobs de Databricks y los paquetes SSIS legacy, lo que obliga al equipo de Devoteam inferir los árboles de precedencia a partir del código fuente.

  * **Recomendación de Convergencia en Managed Service for Apache Airflow**: El diagnóstico evidencia la necesidad imperativa de unificar toda la capa de control en GCP bajo un único orquestador como Google Cloud Composer (Apache Airflow). Esto permitirá estructurar DAGs completos con gestión de dependencias entre ingestas (Cloud Run / Storage), procesamiento (Dataproc) y transformaciones finales (BigQuery), asegurando monitorización centralizada, reintentos automáticos y trazabilidad de extremo a extremo.

#### 3.2.5.1. Inventario y Clasificación de los Workflows de Databricks por repositorio {#3.2.5.1.-inventario-y-clasificación-de-los-workflows-de-databricks-por-repositorio}

El ecosistema analítico de Databricks en Codere no opera con jobs aislados, sino a través de una red estructurada de Workflows parametrizados definidos como (IaC) mediante Databricks Asset Bundles (databricks.yml, pipeline-notebooks.yml, clusters.yml). 

**Estándares y Patrones de Ejecución de Jobs**

* Nomenclatura: Todos los workflows siguen la convención estándar  **wf\_\[CAPA\]\_\[ORIGEN\]\_\[BBDD\]\_\[TABLA\],** (wf\_bronze\_bgt\_victoria\_bettingservice\_bets) donde:

  * wf: Prefijo obligatorio que identifica el workflow.

  * CAPA:  (bronze, silver, main y orch).

  * ORIGEN:  Fuente emisora (codereid, bgt, caba, playtech, siebel y wigos).

  * BBDD: Base de datos de origen (cdrid\_mscrm, bettingservice, paymentservice, aux\_cdrid, playtechmx, etc).

  * TABLA: Nombre físico de la tabla o entidad procesada.

* Los Workflows con la nomenclatura (wf\_main\_\*): Son considerados pipelines principales coordinan la ejecución de las tareas para las capas bronze y silver.

**Clasificación e Inventario de Workflows**

A continuación se detalla el inventario exhaustivo de los jobs y workflows más críticos estructurados por repositorio en tablas estandarizadas, especificando nombre técnico, capa Medallion, frecuencia de ejecución, y la tipología de carga: 

* Repositorio **core.rep\_dyn\_online**

| Workflow | Capas | Tipo de Carga | Frecuencia |
| ----- | ----- | ----- | ----- |
| wf\_main\_codereid\_cdrid\_mscrm\_contactbase  | Bronze \- Silver | Incremental | 15 min  |
| wf\_main\_codereid\_cdrid\_mscrm\_accountbase  | Bronze \- Silver | Incremental | 15 min |
| wf\_main\_codereid\_cdrid\_mscrm\_cdr\_gametransactionbase  | Bronze \- Silver | Carga por Bloque | 15 min |
| wf\_main\_codereid\_cdrid\_mscrm\_cdr\_gametransaction1base  | Bronze \- Silver | Carga por Bloque | 15 min |
| wf\_main\_codereid\_cdrid\_mscrm\_cdr\_gametransaction2base  | Bronze \- Silver | Carga por Bloque | 15 min |
| wf\_silver\_codereid\_cdrid\_mscrm\_cdr\_gamesessionbase  | Bronze \- Silver | Incremental | 15 min |
| wf\_silver\_codereid\_cdrid\_mscrm\_cdr\_transactionbase  | Bronze \- Silver | Incremental | 15 min |
| wf\_silver\_codereid\_cdrid\_mscrm\_cdr\_bettingactivitybase  | Bronze \- Silver | Incremental | 15 min |
| wf\_silver\_codereid\_cdrid\_mscrm\_cdr\_logintracebase  | Bronze \- Silver | Incremental | Horaria |
| wf\_silver\_codereid\_cdrid\_mscrm\_cdr\_userbonusbase  | Bronze \- Silver | Incremental | Horaria |
| wf\_silver\_codereid\_cdrid\_mscrm\_cdr\_limitchangesbase  | Bronze \- Silver | Incremental | Diaria |
| wf\_orch\_caba\_mscrm\_main  | Bronze \- Silver | Incremental | 15 min |
| wf\_orch\_codereid\_playtechmx  | Bronze \- Silver | Incremental | 15 min |

* Repositorio **core.rep\_bgt** (Apuestas Deportivas Retail \- BGT donde **{location}** puede ser Madrid, Valencia, Victoria y Viena)

| Workflow | Capas | Tipo de Carga | Frecuencia |
| ----- | ----- | ----- | ----- |
| wf\_orch\_incr\_bgt\_{location}\_bettingservice\_tickets  | Bronze \- Silver | Incremental | 15 min |
| wf\_orch\_incr\_bgt\_{location}\_bettingservice\_bets  | Bronze \- Silver | Incremental | 15 min |
| wf\_orch\_incr\_bgt\_location}\_bettingservice\_legs   | Bronze \- Silver | Incremental | 15 min |
| wf\_orch\_incr\_bgt\_{location}\_bettingservice\_results  | Bronze \- Silver | Incremental | 15 min |
| wf\_orch\_incr\_bgt\_{location}\_bettingservice\_properties  | Bronze \- Silver | Incremental | 15 min |
| wf\_orch\_incr\_bgt\_{location}\_paymentservice\_transactions  | Bronze \- Silver | Incremental | 15 min |
| wf\_orch\_incr\_bgt\_{location}\_paymentservice\_journal  | Bronze \- Silver | Incremental | 15 min |
| wf\_orch\_incr\_bgt\_{location}\_userservice\_annotations  | Bronze \- Silver | Incremental | Horaria |
| wf\_orch\_incr\_bgt\_{location}\_bonusservice  | Bronze \- Silver | Incremental | Horaria |
| wf\_silver\_bgt\_{location}\_sports\_shop\_transactions  | Silver | Incremental | Horaria |
| wf\_silver\_bgt\_viena\_cube\_append  | Bronze \- Silver | Incremental | Diaria |

* Repositorio **core.rep\_playtech\_online** (Playtech Casino Online México y GenBet API)

| Workflow | Capas | Tipo de Carga | Frecuencia |
| ----- | ----- | ----- | ----- |
| wf\_main\_playtech\_coderemex\_walletgameactionfacts  | Bronze \- Silver | Carga por Bloques | Diaria |
| wf\_main\_playtech\_coderemex\_walletactionfacts  | Bronze \- Silver | Incremental | Horaria |
| wf\_main\_playtech\_coderemex\_player\_decrypted  | Bronze \- Silver | Incremental | Diaria |
| wf\_main\_playtech\_coderemex\_player\_personal  | Bronze \- Silver | Incremental | Diaria |
| wf\_main\_playtech\_coderemex\_playerloginsessions  | Bronze \- Silver | Incremental | Horaria |
| wf\_main\_playtech\_coderemex\_paymentrequests  | Bronze \- Silver | Incremental | Horaria |
| wf\_main\_playtech\_coderemex\_games\_catalog  | Bronze \- Silver | Full/Overwrite | Diaria |
| wf\_orch\_incr\_playtech\_genbet\_api   | Bronze \- Silver | REST API (HTTP) | 15 min |

#### 

* Repositorios **core.rep\_siebel\_retail**

| Workflow | Capas | Tipo de Carga | Frecuencia |
| ----- | ----- | ----- | ----- |
| wf\_siebel\_retail\_s\_asset  | Bronze \- Silver | Incremental | Diaria |
| wf\_siebel\_retail\_cx\_asset\_audit  | Bronze \- Silver | Incremental | Diaria |
| wf\_siebel\_retail\_s\_srv\_req  | Bronze \- Silver | Incremental | Diaria |
| wf\_siebel\_retail\_s\_org\_ext  | Bronze \- Silver | Incremental | Diaria |
| wf\_siebel\_retail\_s\_contact  | Bronze \- Silver | Incremental | Diaria |

* Repositorio **core.master\_data** (Staging avanzado y capa Gold)

| Workflow | Capas | Tipo de Carga | Frecuencia |
| ----- | ----- | ----- | ----- |
| bgt\_sport\_bet\_ticket  | Silver Staging | N/A | Diaria |
| aux\_node\_customercard  | Silver Staging | N/A | Diaria |
| mapping\_bgt\_genbet\_games  | Silver Staging | Incremental | Diaria |
| wf\_orch\_gold\_products\_dim  | Gold | N/A | Diaria |
| wf\_orch\_gold\_products\_facts  | Gold | N/A | Diaria |
| wf\_orch\_gold\_online\_dim\_customer  | Gold | Incremental | Diaria |
| wf\_orch\_gold\_online\_casino\_sessions  | Gold | Incremental | Diaria |

#### 

### 3.2.6. Modelado y Arquitectura de datos {#3.2.6.-modelado-y-arquitectura-de-datos}

En esta sección se presenta un estudio de la organización lógica de la información, metodologías de modelado y patrones de arquitectura de datos implementados.

* **Patrón de Arquitectura de Datos**:

  * **Data Lakehouse Multicapa**: Arquitectura moderna implementada sobre Azure Data Lake Storage Gen2 (ADLS Gen2) y procesada mediante clústeres de Azure Databricks utilizando el formato columnar abierto Delta Lake / Parquet.

* **Estructura de Capas Implementada (Medallion Extendido)**: La plataforma organiza los datos en cinco niveles secuenciales de refinamiento técnico y funcional:

  * Capa Landing:

    * Ubicación: Directorios dedicados en ADLS Gen2 (Landing).

    * Función: Zona de aterrizaje temporal para ficheros externos de negocio transferidos desde rutas compartidas, servidores SFTP externos o contenedores de Azure Blob Storage.

    * Características: Los datos se depositan en su formato original en bruto (CSV, JSON, texto) mediante canalizaciones de Azure Data Factory o jobs/notebooks propios de Databricks, sin aplicar transformaciones ni tipados antes de su ingesta estructurada.

  * Capa Bronze:

    * **Ubicación**: Tablas Delta en ADLS Gen2.

    * **Función**: Réplica cruda, inmutable e histórica de las tablas de los orígenes transaccionales.

    * Estructura modular en repositorios:

      * **core.rep\_bgt**: Replicación de BGT estructurada por regiones geográficas (Madrid, Valencia, Victoria, Viena) y bases de datos de microservicios (Betting Service, Bonus Service, Payment, User/Nodos, General Service de configuración, Pet Legs, Pet Tickets, Properties).

      * **core.rep\_dyn\_online**: Replicación de entidades de Microsoft Dynamics.

      * **core.rep\_playtech\_online**: Replicación de tablas transaccionales de Playtech México.

    * **Estandarización**: Se apoya en el framework corporativo PySpark para la lectura y escritura uniforme con control de esquemas.

  * Capa Silver:

    * **Ubicación**: Tablas Delta estructuradas en ADLS Gen2.

    * **Función**: Limpieza, saneamiento de nulos, tipificación estricta de datos, validación de integridad referencial y deduplicación por clave primaria.

    * **Alcance**: En esta capa culminan las canalizaciones de replicación de cada sistema fuente (core.rep\_\*), dejando los datos normalizados y homogéneos para su posterior combinación inter-orígenes.

  * Capa Silver Staging:

    * **Ubicación**: Capa técnica intermedia presente en todos los repositorios .

    * **Función y Justificación Arquitectura**l: Es un elemento diferenciador clave en la arquitectura de Codere (diseñado para sustituir la antigua capa "curated" de la versión 1.0). Actúa como buffer de cálculo intermedio para:

      * Gestionar cálculos incrementales y actualizaciones tardías de transacciones.

      * Regenerar y reconstruir históricos analíticos sin necesidad de reprocesar o recargar la capa Bronce completa desde los orígenes.

      * Resolver transformaciones pesadas, enriquecimiento de entidades y cruces complejos antes de la persistencia final en la capa Gold.

  * Capa Gold:

    * **Ubicación**: Tablas y vistas finales en **core.master\_data** (organizadas en módulos por geografía y producto: esp/, mex/, pan/, arg/, ita/, ury/).

    * **Función**: Capa analítica de consumo final gobernada por lógica de negocio consolidada. Materializa el modelo dimensional corporativo que sustenta el Cubo de Producto y los proyectos downstream (liquidaciones financieras, reporting regulatorio SOX, etc).

    * **Componentes principales**:

      * Tablas Dimensionales (dim\_\*): Dimensiones conformadas corporativas como dim\_client\_\*, dim\_bank\_hall\_\*, dim\_hall\_\*, dim\_machine\_counter\_\*, dim\_slot\_machine\_\*, dim\_partners\_\*, dim\_slot\_machine\_commercial\_\*, dim\_slot\_machine\_ownership\_\*, etc.

      * Tablas de Hechos (fact\_\*): Métricas transaccionales y de actividad como fact\_point\_obtention\_\*, fact\_point\_redemption\_\*, fact\_promotion\_\*, fact\_terminals\_\*, fact\_weekly\_status\_\*, machine\_counters\_\*, apuestas tomadas, apuestas resueltas y movimientos de saldos.

      * Vistas Analíticas: Vistas agregadas que integran hechos y dimensiones aplicando las reglas de corte temporal..

* Enfoque de Almacenamiento:

  * Almacenamiento Físico: Formato columnar abierto Delta Lake / Parquet sobre ADLS Gen2 con soporte nativo de metadatos, y transacciones ACID.

  * Capa Semántica y Caché Analítica: Exposición de los datos de la capa Gold hacia un modelo semántico tabular alojado en Microsoft Analysis Services / Microsoft Fabric, consumido en modo DirectQuery o Live Connection.

* **Observaciones y Diagnóstico**:

  * **Fortaleza Estructural**: La segregación en cinco capas proporciona una alta robustez operativa, permitiendo aislar fallos de ingesta y realizar reprocesos históricos en Silver Staging sin impactar en las réplicas crudas de Bronze.

  * **Ruptura del Patrón en Módulos Legacy**: Módulos esenciales para el negocio como Customer Service (CSS) y Club Codere España no se procesan dentro de las capas Medallion de Databricks, sino que son cargados directamente mediante paquetes SSIS hacia bases de datos intermedias en SQL Server y de ahí al cubo, rompiendo la trazabilidad técnica unificada.

  * **Proyección hacia GCP**: En Google Cloud Platform, esta estructura de capas se replicará directamente sobre Cloud Storage (Landing y Bronze en Parquet) y BigQuery (Silver, Silver Staging y Gold en tablas nativas particionadas y clusterizadas), preservando íntegramente la metodología dimensional de Kimball y las definiciones de hechos y dimensiones existentes.

### 3.2.8. Explotación de datos (BI) {#3.2.8.-explotación-de-datos-(bi)}

En esta sección se detallan las herramientas de consumo final, visualización y ciencia de datos utilizadas por los usuarios de negocio.

* **Herramientas de BI y Reporting:**  
  * **Power BI**: Es la herramienta principal de visualización y reporting, conectándose a Databricks Serverless. 

  * **Databricks Lakeview Dashboard**: Se utiliza para la creación de dashboards nativos 

## 3.3. Análisis de flujos de datos {#3.3.-análisis-de-flujos-de-datos}

En este apartado se evalúa la dinámica de movimiento de la información a través de la plataforma. Se analiza la naturaleza de los flujos en relación a la frecuencia de actualización de los datos y su latencia así como la trazabilidad del dato desde su origen hasta su consumo final.

### 3.3.1. Patrones de ingesta y latencia {#3.3.1.-patrones-de-ingesta-y-latencia}

En esta sección se realiza el análisis de los mecanismos de entrada de datos y los tiempos de disponibilidad (SLA) actuales.

* **Tipología de Flujos**:  
  * La arquitectura está dominada por patrones de ingesta batch y micro-batch. Esto se evidencia por el uso de Azure Data Factory para orquestar transferencias programadas, la ingesta de ficheros desde SFTP y carpetas compartidas, y las conexiones JDBC que realizan extracciones periódicas.

* **Frecuencia y Latencia:**  
  * La tecnología empleada sugiere que la latencia se gestiona en ventanas de tiempo, en algunos procesos es por un intervalo de horas y en otros diarios en lugar de en tiempo real.

### 3.3.2. Trazabilidad y ciclo de vida (end-to-end) {#3.3.2.-trazabilidad-y-ciclo-de-vida-(end-to-end)}

En esta sección se describe de forma técnica la secuencia de etapas y transformaciones que atraviesa la información a través de las distintas capas de la arquitectura.

* **Secuencia de procesamiento estándar**:

  * **Origen Transaccional**: Generación de eventos en BGT, Dynamics, Playtech, Cosmos DB y ficheros externos.

  * **Aterrizaje en Landing**: Depósito inicial de ficheros externos en ADLS Gen2.

  * **Bronze**: Ingesta cruda orquestada por ADF / Databricks (core.rep\_\*).

  * **Silver**: Normalización y tipificación estandarizada, funciona además como capa de persistencia para fuentes con limitaciones temporales de retención de datos.

  * **Silver Staging**: Tratamiento de recálculos e históricos en core.master\_data.

  * **Gold**: Generación de tablas de hechos y dimensiones analíticas.

  * **Consumo**: Publicación directa a Power BI y ficheros Excel.

### 

# **4\. Hallazgos principales y recomendaciones** {#4.-hallazgos-principales-y-recomendaciones}

A continuación se resumen las principales fortalezas y deficiencias detectadas en la arquitectura actual así como aquellas oportunidades clave de optimización.  El objetivo es proporcionar una visión de alto nivel sobre la madurez del ecosistema de datos actual.

## 4.1. Resumen de fortalezas de la arquitectura actual {#4.1.-resumen-de-fortalezas-de-la-arquitectura-actual}

* **Madurez Parcial en Cloud**: El 70% del procesamiento analítico central ya opera en la nube mediante Azure Databricks bajo arquitectura Medallion.

* **Estandarización mediante Framework Propio**: La existencia de un framework de desarrollo PySpark facilita la comprensión de las reglas de ingesta y transformación.

* **Modelo Semántico Centralizado**: El Cubo de Producto proporciona una fuente única de verdad consolidada para toda la organización, evitando silos analíticos por país.

  

## 4.2. Identificación de puntos de dolor {#4.2.-identificación-de-puntos-de-dolor}

* **Técnicos**:

  * Desviación Crítica de Volumetría (10 TB en Propuesta y 28 TB Reales Identificados): En la propuesta inicial del proyecto se contemplaba una volumetría estimada de aproximadamente 10 TB; sin embargo, durante el proceso de discovery y auditoría de datos se ha detectado hasta el momento un volumen real acumulado de 28 TB (casi el triple de lo previsto).Esta discrepancia prolonga significativamente la carga inicial de datos (backfill) y dispara los costes operativos, al exigir un mayor almacenamiento en BigQuery y más capacidad de cómputo para los pipelines de GCP. 

  * Dependencia de Lakehouse Federation y Falta de Equivalencia Directa en BigQuery: La arquitectura actual en Databricks depende de forma intensiva de Lakehouse Federation (LHF) para consultar directamente tablas en motores relacionales externos ( Dynamics CRM, SQL Server). En BigQuery no existe un mecanismo equivalente directo para federar consultas sobre estas fuentes externas con la misma integración nativa, lo que requeriría rediseñar y adaptar la conectividad y extracción mediante pipelines adicionales.

    * ***Siguiente paso para el cierre del Discovery:** Se requiere una sesión de trabajo con el equipo técnico del cliente para mapear detalladamente esta casuística. El análisis definitivo de este punto es indispensable para cerrar la etapa de Discovery y evaluar su posible impacto en la planificación global del proyecto.*

  * Definición Incompleta de Arquitectura y Negocio: Falta de acceso a la documentación de flujos de negocio y disponibilidad de diagramas de arquitectura con poco detalle, lo que requiere realizar ingeniería inversa sobre el código de los repositorios. 

  * Componentes Legacy Aislados: Módulos clave como Customer Service (CSS) y Club Codere España no están integrados en Databricks y dependen de procesos SSIS legacy que alimentan directamente el cubo.

  * Riesgo de Costes por Egress entre Nubes: Potencial sobrecoste en la factura de GCP si no se optimiza el volumen de datos extraído por Power BI y Excel desde Azure.

* **Operativos y de Negocio**:

  * Sensibilidad Extrema a Modificaciones en Métricas: El carácter auditado (SOX) del cubo limita cualquier libertad de rediseño de métricas; cualquier discrepancia invalidaría la migración.

  * Gran Masa de Usuarios de BI y Excel (190-200 usuarios): Cualquier cambio que altere la forma en que los usuarios consumen los datos generaría resistencia y problemas de adopción.

* **Económicos**:

  * Elevados Costes Fijos de Infraestructura: Facturación elevada por clústeres siempre activos en Azure Databricks y licencias asociadas.

## 4.3. Recomendaciones y puntos de mejora {#4.3.-recomendaciones-y-puntos-de-mejora}

A continuación,  presentamos un análisis orientado a la eficiencia del ciclo de vida del dato. El objetivo es proponer acciones de redimensionamiento, refactorización de código y mejora en la gobernanza.

* **Optimización de Procesamiento y Almacenamiento**

  * **Desacoplamiento Total de Cómputo y Almacenamiento:**

    * **Beneficio GCP**: Sustituir el modelo de clústeres siempre activos en Databricks por la separación nativa y bajo demanda de almacenamiento y cálculo en GCP.

    * **Acción**: Utilizar Google Cloud Storage (GCS) para las capas Landing y Bronze en formato columnar comprimido (Parquet), y Google BigQuery para las capas Silver, Silver Staging y Gold.

    * **Cómputo Bajo Demanda**: Implementar Dataproc Serverless for Spark para la ejecución de las transformaciones de PySpark, eliminando la necesidad de aprovisionar, dimensionar y mantener clústeres de máquinas virtuales activos 24/7, pagando estrictamente por los segundos de cómputo utilizados durante la ventana de ejecución de cada job.

  * **Estrategia Híbrida de Precios en BigQuery (Editions y Bajo demanda):**

  Uso de BigQuery Editions:

    * **Casos de Aplicación**: Entornos de Producción (PRD) que ejecutan cargas recurrentes de alta frecuencia (micro-batches de BGT, Dynamics CRM y Playtech cada 15 min con operaciones continuas de MERGE INTO), y consultas analíticas concurrentes desde Power BI por \~200 usuarios de negocio.  
    * **Beneficio**: Evita el riesgo de sobrecostes impredecibles por escaneos acumulativos reiterados. Permite fijar techos presupuestarios (autoscaling acotado de slots) y aislar cargas mediante reservas separadas.

  Uso de BigQuery Bajo demanda:

    * **Casos de Aplicación**: Entornos de Desarrollo (DEV / Sandbox), cargas batch de baja frecuencia (ingestas nocturnas de Siebel o dimensiones estáticas una vez al día) y en consultas analíticas exploratorias/ad-hoc esporádicas.

    * **Beneficio**: Máxima rentabilidad y flexibilidad para cargas con largos periodos de inactividad, pagando estrictamente por los bytes escaneados.

  * **Optimización**

    * **Particionamiento**: Particionar las grandes tablas de hechos (fact\_\* de apuestas, movimientos monetarios, contadores de máquinas y eventos de terminales) por fecha, alineada con el Calendario de Negocio y el Calendario Local.

    * **Clustering**: Aplicar ordenación por agrupamiento (clustering) en columnas de alta cardinalidad frecuentemente filtradas en las consultas de negocio y del cubo (ej. node\_id, client\_id, hall\_id, partner\_id, country\_id).

    * **Beneficio**: Reducción drástica del volumen de datos escaneados por consulta en BigQuery, optimizando tiempos de respuesta para Power BI / Excel y reduciendo costes de escaneo.

## 

| About Devoteam  Devoteam is a tech consulting firm specialised in cloud, cybersecurity, data, and sustainability. Tech Native for over 25 years, Devoteam guides businesses through sustainable digital transformation to unlock their full potential. With over 10,000 employees in more than 25 countries across Europe, the Middle East, and Africa, Devoteam is committed to putting technology at the service of people. To realise this vision, we partner with the top cloud platforms in the world, Microsoft Azure, Google Cloud, and AWS. |
| :---- |

[image1]: <data:image/png;base64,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>