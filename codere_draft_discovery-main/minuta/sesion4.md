# **Minuta**

# **Contexto general**

**Proyecto:** Migración de Plataforma de Datos a GCP (GCP AADD Migration)  
&nbsp;**Cliente / Organización:** Codere  
&nbsp;**Fecha de la entrevista:** 23 de Septiembre, 2026  
&nbsp;**Entrevistador/a:** Jose Antonio PILARTES, Miguel Traspuesto, Ángel (Devoteam)  
&nbsp;**Usuario entrevistado (SPOC):** Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez  
&nbsp;**Cargo / Rol:** Data Platform Manager, Lead Data Architect, PMO / Gobierno de Datos  
&nbsp;**Departamento / Área:** Plataforma de Datos / Apuestas Deportivas / Arquitectura Corporativa

**Objetivo de la entrevista:**  
Revisar en detalle la arquitectura actual de la plataforma de datos en Azure y la estructura de repositorios de código en Azure DevOps (proyecto `datacore`); clarificar la organización de capas del modelo Medallion (Bronze/Replicación por fuente, Silver Staging técnica y Gold de producto); solventar los bloqueos de conectividad VPN y licencias en Azure DevOps; delimitar el perímetro funcional de las fuentes de ingesta (APIs de Wallet/saldos, Casino, BGT multirregión, Cosmos DB y ficheros de negocio mediante ADF/Landing); y consensuar la estrategia y criterios de validación técnica y de negocio (*Good to Go*) para la futura plataforma en Google Cloud Platform (GCP), evaluando el impacto de rendimiento y costes de *egress* en la integración con Power BI sobre Microsoft Fabric F64.

# **Situación actual del área**

* ## Descripción general del área o proceso:

La sesión se centró en la inspección guiada de la arquitectura de datos desplegada en Azure, cuyo núcleo de procesamiento reside en Azure Databricks (`dbx-dwh-core`). El equipo de Codere presentó la estructura de repositorios en Azure DevOps dentro del proyecto `datacore`, explicando la segregación de responsabilidades por capas:
- **Capa Bronze y Silver (Replicación por fuente):** Repositorios desacoplados por tipología de origen (`core.rep_bgt`, `core.rep_dyn_online`, `core.rep_playtech_online`, etc.). Se detalló la partición regional de BGT (Madrid, Valencia, Victoria y Viena) y los microservicios replicados: `Betting Service` (apuestas), `Bonus Service` (bonificaciones de jugadores), `Payment` (transacciones monetarias), `User` (definición de nodos/terminales) y `General Service` (configuración del sistema).
- **Capa Silver Staging y Gold (Master Data):** Centralizada en el repositorio `core.master_data`. En `src/python` se ubican los módulos de `Silver Staging` (transformaciones técnicas intermedias, normalización de marcas de tiempo y resolución de históricos) y `Gold Products` (tablas dimensionales, tablas de hechos y vistas de negocio finales que dan soporte al cubo de apuestas). Los despliegues de Databricks Asset Bundles se configuran mediante `databricks.yml` y `pipeline-notebooks.yml`.
- **Ingesta de Ficheros de Negocio y Landing:** Se clarificó el mecanismo para procesar archivos planos generados por áreas de negocio o proveedores (rutas compartidas, SFTP o Azure Blob Storage). Se utiliza Azure Data Factory (ADF) o notebooks específicos para depositarlos en una subcapa `landing` dentro del Data Lake (integrada en Bronze), sirviendo de antesala para su procesado y promoción a Silver.
- **Orígenes adicionales en el alcance:** Se ratificó la inclusión de la API de Wallet (funciones de Azure para captura de saldos iniciales y finales de clientes online), transacciones de casino y Cosmos DB (mediante Synapse Serverless y réplica en Microsoft Fabric).
- **Consumo analítico y BI:** Power BI opera como servicio corporativo sobre una capacidad Microsoft Fabric F64 (migrada desde una capacidad dedicada P1), combinando modelos importados y conexiones directas contra el cubo de producto.

&nbsp;

* ## Flujos y herramientas actuales:

- **Repositorios y CI/CD:** Azure DevOps (proyecto `datacore`), estructurado en repositorios de replicación (`core.rep_*`), lógica unificada (`core.master_data`) y orquestación de flujos (`core.workflows`).
- **Procesamiento y Databricks:** Workspace `dbx-dwh-core` con catálogos Medallion (`V_Bronze`, `Silver`, `Silver_Staging`, `Gold`). Orquestación interna mediante pipelines de workflows Databricks (`WF_org_*`).
- **Bases de datos transaccionales y APIs:** BGT (SQL Server multirregión), Microsoft Dynamics Online, API de Playtech, Cosmos DB (vía Synapse Serverless / Fabric mirroring), APIs de Wallet (Azure Functions).
- **Ingesta de ficheros:** Azure Data Factory (ADF) y Azure Databricks Notebooks con aterrizaje en contenedores de Data Lake (`landing`/Bronze).
- **BI y Consumo:** Power BI Service bajo Microsoft Fabric F64, consumiendo el modelo semántico del cubo analítico de producto.

* ## Problemas o puntos de dolor (“pain points”):

| Pain Point | Frecuencia | Impacto | Observaciones |
| ----- | ----- | ----- | ----- |
| Bloqueo de acceso a Azure Databricks por VPN | Constante | Crítico | Los consultores de Devoteam no pueden abrir la consola de Databricks (`dbx-dwh-core`) debido a restricciones o desconfiguración del perfil de VPN corporativa. Requiere intervención urgente del SAU. |
| Gestión de licencias en Azure DevOps | Recurrente | Alto | Pese a estar dentro de la organización de Entra ID, los miembros de Devoteam carecían de licencias Basic para clonar y explorar los repositorios de Git del proyecto `datacore`. |
| Dispersión y solapamiento de proyectos en Databricks | Constante | Medio | En el workspace y catálogos de Databricks coexisten pipelines ajenos al alcance de apuestas deportivas (ej. proyecto Olim para Colombia, Panamá, Uruguay), lo que exige filtrar cuidadosamente los workflows aplicables. |
| Riesgo de sobrecostes por tráfico de salida (*Egress*) | Continuo | Alto | La explotación de BigQuery desde Power BI en Microsoft Fabric (Azure) implicará tráfico de red entre clouds. Si no se diseñan adecuadamente las consultas o modelos de importación, el coste de egress puede superar las previsiones. |
| Coexistencia con procesos legacy SSIS (30%) | Continuo | Medio | El 30% del procesamiento analítico aún se ejecuta en paquetes SSIS fuera de Databricks, alimentando directamente procesos downstream (regulación, liquidaciones financieras) desde la capa Gold. |

&nbsp;

# **Objetivos y necesidades del usuario**

* ## Objetivos a corto, medio y largo plazo:

| Horizonte | Objetivo | Relevancia | Observaciones |
| ----- | ----- | ----- | ----- |
| Corto (0-3 meses) | Restablecer conectividad VPN mediante el SAU y garantizar acceso completo al código y workspace de Databricks. | Crítica | Blocker técnico operativo para el equipo de consultoría. |
| Corto (0-3 meses) | Realizar la sesión monográfica funcional sobre los bloques del cubo de apuestas y su estructura de datos. | Crítica | Priorizada para el viernes 25 de septiembre en sustitución de la sesión de analítica avanzada. |
| Corto (0-3 meses) | Validar entregables, cronograma y formalizar la matriz RACI entre Codere y Devoteam alineada con Jira. | Alta | Necesario para asegurar el cumplimiento de hitos ante Gobierno de TI. |
| Medio (3-6 meses) | Presentar la propuesta de arquitectura conceptual To-Be en GCP (Cloud Composer, Dataproc, BigQuery, Cloud Storage). | Crítica | Hito central tras la finalización del Discovery técnico. |
| Medio (3-6 meses) | Definir el plan de validación dual (*Good to Go*) basado en paridad de jobs, volumetría y conciliación de KPIs. | Crítica | Requisito indispensable para certificar la nueva plataforma ante auditoría. |
| Largo (\>6 meses) | Desplegar el plan de comisionamiento y migración progresiva del cubo analítico hacia la arquitectura de Google Cloud. | Alta | Habilitar el apagado ordenado de la infraestructura de Azure. |

&nbsp;

* ## KPIs clave del área (actuales o deseados):

| KPI | Fórmula / Definición | Fuente de datos | Estado actual&nbsp; |
| ----- | ----- | ----- | ----- |
| Paridad de Jobs en verde | 100% de pipelines finalizados con estado exitoso en BigQuery/Dataproc respecto a Databricks. | Logs de ejecución (Azure / GCP) | En definición |
| Cuadre volumétrico de registros | Conteo de filas 1:1 entre tablas homólogas en capa Gold/BigQuery (sin discrepancias de inserción). | Tablas Gold y Vistas | En definición |
| Conciliación de KPIs representativos | Desviación 0% en métricas clave de negocio (ej. apuesta máxima de fútbol por temporada) para rangos de fechas fijos. | Cubo de Producto / BigQuery | En definición |
| Métricas de rendimiento y SLAs | Tiempos de ejecución de pipelines sin degradación temporal respecto a la plataforma actual. | Monitorización de plataforma | No disponible |
| Control de costes y FinOps | Monitorización de costes de computación, almacenamiento y egress traffic hacia Power BI (Fabric F64). | Facturación Azure y GCP | En definición |

&nbsp;

* ## Métricas o informes críticos para la toma de decisiones:

- **Cubo de Producto (Apuestas Deportivas):** Eje central del modelo de negocio que consolida apuestas retail, apuestas online, juegos de azar, saldos y atención a clientes.
- **Top 4-5 Informes de Power BI:** Codere seleccionará una muestra representativa de 4 a 5 cuadros de mando corporativos para cambiar su puntero de Databricks a BigQuery y validar impacto de rendimiento y visualización.
- **Workflows de Databricks (`WF_org_*`):** Orquestaciones críticas que replican la lógica de los paquetes SSIS tradicionales y aseguran el paso de datos entre capas Medallion.

&nbsp;

# **Blockers**

- **Inaccesibilidad a Azure Databricks por VPN:** El perfil de conexión de la VPN de Codere impide abrir el workspace `dbx-dwh-core` a los integrantes de Devoteam, bloqueando la visualización directa de catálogos y jobs en ejecución.
- **Riesgo presupuestario por Egress entre nubes:** La necesidad de alimentar informes en Power BI alojados en Microsoft Fabric F64 (Azure) desde BigQuery (GCP) genera incertidumbre sobre el impacto en costes de transferencia externa de datos.
- **Falta de consolidación de la Matriz RACI y Entregables:** Pendiente de revisión formal por parte de Ana Belén de la Morena para alinear los compromisos contractuales con las expectativas de Gobierno de TI.

&nbsp;

# **Priorización de objetivos**

* ## Ranking de prioridades según el entrevistado:

Valora de 1 a 5 la importancia (1 \= baja, 5 \= crítica)

&nbsp;

| Objetivo | Importancia | Plazo deseado | Dependencias / Comentarios |
| ----- | ----- | ----- | ----- |
| Desbloqueo de accesos a Databricks y repositorios | 5 (Crítica) | Inmediato | Gestión de ticket en SAU y asignación de licencias Basic en Azure DevOps. |
| Revisión técnica del código de repositorios (`datacore`) | 5 (Crítica) | Corto plazo | Permite entender las transformaciones sin depender exclusivamente de Databricks. |
| Definición del marco de validación (*Good to Go*) | 5 (Crítica) | Corto plazo | Acordar los criterios de paridad de datos, conteo, KPIs y performance. |
| Sesión de revisión funcional del Cubo de Apuestas | 5 (Crítica) | Inmediato (Viernes 25-09) | Reemplaza la sesión de analítica avanzada para priorizar el entendimiento de negocio. |
| Propuesta de arquitectura To-Be en GCP y cronograma | 4 (Alta) | Medio plazo | Presentación formal tras el análisis del framework y el código fuente. |

&nbsp;

* ## *Principales beneficios esperados:*

- **Estandarización y homogeneización:** Mantener la arquitectura Medallion (Bronze, Silver, Silver Staging, Gold) en GCP, respetando la estructura modular implementada en Databricks.
- **Marco de validación objetivo:** Establecer criterios cuantitativos incontestables (conteo de filas, paridad de jobs, KPIs auditados) para demostrar a los comités de dirección que la plataforma en GCP es 100% equivalente.
- **Eficiencia económica:** Asegurar que la migración a GCP no solo modernice la plataforma sino que reduzca los costes operativos de clústeres siempre activos, vigilando los consumos de red hacia herramientas externas.

&nbsp;

* ## Factores de éxito percibidos:

- **Aislamiento del código core:** Enfocar el esfuerzo técnico exclusivamente en los repositorios de apuestas deportivas, ignorando componentes periféricos o proyectos independientes (como Olim o SurveyMonkey).
- **Alineación con Gobierno de TI:** Ajustar los calendarios de entrega y validación en Jira para asegurar el cumplimiento de expectativas de la dirección de Codere.
- **Transparencia en el consumo analítico:** Garantizar que los usuarios de Power BI no experimenten degradación ni alteraciones en sus informes tras el cambio de origen a Google Cloud.

&nbsp;

# **Conclusiones de la entrevista**

* ## Resumen del entrevistador:

La sesión permitió esclarecer la topología del código fuente en Azure DevOps y la separación funcional entre los repositorios de replicación (`core.rep_*`) y el repositorio unificado de transformaciones y datos maestros (`core.master_data`). Aunque la falta de acceso a Databricks por incidencias de VPN supuso un contratiempo, se acordó que el análisis del código descargado es el camino crítico principal para avanzar en el Discovery. Miguel Traspuesto y Ana Belén consensuaron una estrategia de validación técnica escalonada (*Good to Go*) en tres niveles: Jobs en verde, volumetría de filas idéntica y conciliación exacta de KPIs clave por rango temporal, sumando controles de rendimiento y costes de *egress* de datos hacia Power BI (Fabric F64). Ante la prioridad de negocio, se acordó posponer la sesión de analítica avanzada con Daniel Casu para dedicar la reunión del viernes 25 de septiembre a la revisión funcional exhaustiva del cubo de apuestas.

&nbsp;

* ## Próximos pasos acordados:

1.  **Incidencia de VPN en SAU:** Juan Carlos Basurto gestionará un ticket con el servicio de atención al usuario (SAU) y Comunicaciones, incluyendo en copia a Miguel Traspuesto, Jose Antonio Pilartes y Ángel, para solucionar el perfil de red y habilitar el acceso a Databricks.
2.  **Asignación de Licencias en Azure DevOps:** Pablo Martínez Aragón gestionará la asignación de licencias Basic en Azure DevOps para que el equipo de Devoteam pueda clonar todos los repositorios del proyecto `datacore`.
3.  **Análisis de Repositorios de Código:** El equipo de Devoteam descargará e inspeccionará los repositorios `core.rep_bgt`, `core.rep_dyn_online`, `core.rep_playtech_online` y `core.master_data` para mapear las transformaciones de Bronze a Gold.
4.  **Sesión de Alcance Funcional del Cubo:** Confirmada para el viernes 25 de septiembre (11:00 h) con Pablo Martínez Aragón para desgranar los bloques funcionales, dimensiones y métricas del cubo de producto.
5.  **Definición de muestra de Power BI:** Codere seleccionará internamente los 4 o 5 informes de Power BI más representativos para incluirlos en el protocolo de pruebas de redirección de conexión a BigQuery.
6.  **Cronograma y RACI:** Devoteam y Codere actualizarán el cronograma conjunto para la presentación de la propuesta de arquitectura GCP y la formalización de la matriz RACI.

&nbsp;

* ## Observaciones adicionales:

Juan Carlos Basurto compartirá la grabación de la sesión en el canal de Teams. Se destaca la necesidad de involucrar a Urbano Llamas (Devoteam) en las siguientes sesiones estratégicas de arquitectura y planificación de hitos.

# &nbsp;**Anexos**

* Presentación de arquitectura de datos actualizada compartida por Juan Carlos Basurto.
* Estructura de repositorios del proyecto `datacore` en Azure DevOps.
* Transcripción completa de la sesión del 23 de Septiembre, 2026.
