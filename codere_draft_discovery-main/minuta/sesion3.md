# **Minuta**

# **Contexto general**

**Proyecto:** Migración de Plataforma de Datos a GCP (GCP AADD Migration)  
&nbsp;**Cliente / Organización:** Codere  
&nbsp;**Fecha de la entrevista:** 21 de Septiembre, 2026  
&nbsp;**Entrevistador/a:** Miguel Traspuesto, Urbano Llamas (Devoteam)  
&nbsp;**Usuario entrevistado (SPOC):** Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez, Anderson Ramírez Celis  
&nbsp;**Cargo / Rol:** Data, Arquitectura, Negocio, Plataforma de datos  
&nbsp;**Departamento / Área:** Ingeniería de datos / Apuestas Deportivas

**Objetivo de la entrevista:**  
Realizar un análisis profundo (Deep Dive) sobre el ecosistema de datos de Apuestas Deportivas de Codere. Esto incluye revisar el estado de los accesos a los entornos de Azure DevOps y Azure Databricks, profundizar en la arquitectura técnica y funcional del framework de desarrollo PySpark de Codere, detallar las fuentes y orígenes de datos (como BGT, Codere ID, Siebel, Gembet, Playtech y Cosmos DB), y evaluar las posibles piezas tecnológicas para la arquitectura objetivo en Google Cloud Platform (GCP) como Cloud Composer, BigQuery y Cloud Storage, con el fin de trazar un plan ordenado para el decomisionamiento progresivo del cubo analítico central actual.

# **Situación actual del área**

* ## Descripción general del área o proceso:

La sesión se centró en detallar la arquitectura técnica y de orígenes de datos de Apuestas Deportivas. Se confirmó la creación y asignación del grupo de Entra ID para proveer acceso de lectura al equipo de Devoteam a Azure DevOps y Azure Databricks. Se profundizó en las especificaciones del framework de desarrollo interno basado en PySpark/Python de Codere, el cual gestiona la estandarización, persistencia, monitorización y calidad en las capas de datos de Databricks. Asimismo, se describió en detalle el mapa de orígenes de datos (incluyendo bases de datos relacionales, Cosmos DB y APIs transaccionales) que terminan alimentando al cubo analítico centralizado actual en Analysis Services.

&nbsp;

* ## Flujos y herramientas actuales:

- **Bases de datos y Orígenes transaccionales:**
  - **BGT (Best Gaming Technology):** Origen primario de apuestas. Proporciona datos de retail (salas físicas en España, México, Panamá, Colombia) y online (España, Colombia, Panamá, Argentina). Sus entidades principales se modelan bajo el concepto unificado de "nodo" (terminal, sala, usuario).
  - **Codere ID / Codere ID CABA / Playtech:** Plataformas que gestionan la información de usuarios, límites, sesiones, login, depósitos y retiros online. Codere ID abarca todos los países excepto México (gestionado por Playtech) y Argentina (gestionado por Codere ID CABA).
  - **Yembet (Gembet):** API / Web Service que maneja las apuestas del canal online para México. Almacena la información en una base de datos MySQL/MariaDB que tiene una ventana de retención limitada de 3 días antes de borrarse.
  - **Customer Service (Gestión de Clientes):** Sistema que da soporte a clientes de retail y online, además de gestionar los datos maestros del eje retail (relación de salas y terminales).
  - **Siebel (Club Codere España):** Programa de fidelización de clientes para España. Cruza con la actividad de apuestas.
  - **Cosmos DB (Wallet):** Almacena el crudo de los saldos y transaccionalidad fina de los clientes online. Se consulta mediante una función de Synapse Serverless y cuenta con un espejo (mirroring) en Microsoft Fabric.
- **Orquestación y ETL actual:** Paquetes de Integration Services (SSIS) en SQL Server y pipelines en Azure Databricks orquestados por el propio Databricks.
- **Capas de datos en Azure Databricks:**
  - **Bronce:** Datos en bruto ingeridos de los orígenes.
  - **Silver:** Datos unificados y depurados con controles del framework.
  - **Silver Staging:** Capa de transformación intermedia para solventar actualizaciones, cambios temporales y regeneración de históricos.
  - **Gold:** Capa unificada que alimenta al cubo analítico.
- **Modelo analítico y BI:** Un cubo centralizado en MS Analysis Services de gran complejidad que no solo cubre Apuestas Deportivas, sino que consolida Siebel y Customer Service. Sirve de fuente única para los reportes de Power BI consumidos por múltiples departamentos de la compañía.
- **Monitorización:** Logs unificados por el framework persistidos en Unity Catalog y consumidos a través de Grafana para auditoría y visualización del estado de cargas.

* ## Problemas o puntos de dolor (“pain points”):

| Pain Point | Frecuencia | Impacto | Observaciones |
| ----- | ----- | ----- | ----- |
| Dependencia de módulos adicionales en el cubo legacy | Constante | Crítico | El cubo de Analysis Services tiene acoplada la información de Siebel y Customer Service (no migradas a Databricks). Esto impide un apagado simple del cubo sin abordar estas áreas adicionales. |
| Limitación en la retención del origen Playtech/Yembet | Recurrente | Alto | La fuente original de Playtech tiene una ventana de solo 3 días de datos históricos. Se requiere usar un workaround cargando los datos desde SQL Server. |
| Complejidad técnica para adaptar el framework PySpark a GCP | Único | Alto | El framework de desarrollo actual de Codere está optimizado y acoplado a la infraestructura de Databricks/Delta Lake. Su adaptación para persistir en BigQuery requiere rediseñar la persistencia y lectura. |
| Incompatibilidad de Python/PySpark con Dataform | Único | Medio | El planteamiento inicial de optimización en la fase 2 usando Dataform no es compatible con el framework basado en Python, ya que Dataform solo procesa SQLX (SQL + JS). |

&nbsp;

# **Objetivos y necesidades del usuario**

* ## Objetivos a corto, medio y largo plazo:

| Horizonte | Objetivo | Relevancia | Observaciones |
| ----- | ----- | ----- | ----- |
| Corto (0-3 meses) | Realizar el "house tour" técnico por los entornos de Azure, Databricks y Azure DevOps para que Devoteam comprenda la estructura actual de carpetas y repositorios. | Crítica | Blocker principal para iniciar el análisis en profundidad del código. |
| Corto (0-3 meses) | Agendar y realizar reuniones monográficas sobre el framework de PySpark (diseño de capas), calidad del dato (estrategia de conciliación) y casos de uso de IA/ML con Daniel Casu. | Alta | Clave para asentar los estándares de desarrollo y explorar capacidades avanzadas en GCP. |
| Medio (3-6 meses) | Evaluar y seleccionar la arquitectura técnica objetivo en GCP (Cloud Composer como orquestador, Cloud Storage para backup de bronce y BigQuery para la capa final analítica). | Crítica | Fundamental para definir el diseño conceptual de la plataforma objetivo (`To-Be`). |
| Medio (3-6 meses) | Analizar y evaluar la inclusión de Siebel y Customer Service en el alcance de la migración para habilitar el decomisionamiento total del cubo de Analysis Services. | Alta | Evita la duplicidad de plataformas a largo plazo y la dispersión de la arquitectura analítica. |
| Largo (\>6 meses) | Definir un plan detallado de decomisionamiento progresivo del cubo de Analysis Services, asegurando que la migración del modelo semántico sea transparente para el reporting en Power BI. | Alta | Meta estratégica para consolidar a Google Cloud Platform como la única plataforma de datos corporativa. |

&nbsp;

* ## KPIs clave del área (actuales o deseados):

| KPI | Fórmula / Definición | Fuente de datos | Estado actual&nbsp; |
| ----- | ----- | ----- | ----- |
| KPIs de liquidación financiera | Fórmulas auditadas por normativa SOX para los flujos de ingresos y retiradas transaccionales. | Capa Gold (Analysis Services) | Disponible |
| Datos de fidelización de Club Codere | Actividad de clientes fidelizados, transacciones de puntos y promociones. | Siebel (Club Codere España) | No disponible en Databricks |
| KPIs de actividad y soporte de clientes | Métricas operativas de volumen de incidencias y datos maestros de salas/terminales. | Customer Service / Maestros de Retail | No disponible en Databricks |

&nbsp;

* ## Métricas o informes críticos para la toma de decisiones:

- **Cubo Analítico de Apuestas Deportivas:** El modelo semántico de Analysis Services es la pieza crítica de negocio que consolida apuestas, liquidación financiera, customer service y fidelización.
- **Reporting en Power BI:** Los cuadros de mando finales que usan los directores de negocio y analistas operativos de la compañía. Su disponibilidad ininterrumpida y consistencia de datos es de carácter crítico.
- **Logs de Grafana:** Utilizados por el equipo técnico para monitorizar la duración de las cargas, volumen de datos procesados e incidencias en la ingesta.

&nbsp;

# **Blockers**

- **Acoplamiento de módulos en el cubo único:** Siebel y Customer Service siguen operando en el mundo tradicional de SSIS, lo que representa un blocker para el apagado inmediato de Analysis Services si no se migran conjuntamente a GCP.
- **Falta de retención de históricos en origen online:** La rápida expiración de datos transaccionales en Playtech limita la capacidad de heredar históricos desde el origen primario directamente, obligando a heredar del histórico consolidado en SQL Server.
- **Restricción de tecnología en orquestación y transformación:** La necesidad de mantener el framework basado en PySpark limita el uso de herramientas nativas de GCP como Dataform para la optimización de código, orientando la arquitectura hacia Apache Airflow (Cloud Composer) y procesamiento Spark (Dataproc/Serverless).

&nbsp;

# **Priorización de objetivos**

* ## Ranking de prioridades según el entrevistado:

Valora de 1 a 5 la importancia (1 \= baja, 5 \= crítica)

&nbsp;

| Objetivo | Importancia | Plazo deseado | Dependencias / Comentarios |
| ----- | ----- | ----- | ----- |
| Realización del House Tour técnico y revisión de repositorios de código | 5 (Crítica) | Corto plazo | Esencial para que el equipo de Devoteam comience el análisis técnico formal. |
| Evaluación del framework de desarrollo de PySpark y su adaptación a GCP | 5 (Crítica) | Corto plazo | Determinará cómo se estructurarán las ingestas, la monitorización en Grafana y la persistencia en BigQuery. |
| Definición del diseño conceptual To-Be de arquitectura de datos (Composer, BigQuery, Storage) | 5 (Crítica) | Corto plazo | Debe considerar una comparación y matriz DAFO entre DBT y Dataform. |
| Plan de comisionamiento de Siebel y Customer Service | 4 (Alta) | Medio plazo | Decisión estratégica corporativa para evitar duplicidades tecnológicas permanentes. |

&nbsp;

* ## *Principales beneficios esperados:*

- **Gobernanza centralizada y estandarización:** El framework adaptado a GCP permitirá mantener la misma filosofía de desarrollo que en Databricks, reduciendo costos de mantenimiento operativo e igualando la curva de aprendizaje de los equipos técnicos.
- **Eficiencia en el consumo de recursos (FinOps):** Uso de Cloud Storage para persistir históricos crudos y fríos (capa bronce), y BigQuery para la explotación analítica caliente, optimizando los costos de almacenamiento y procesamiento en comparación con clústeres siempre activos.
- **Evolución del framework y flexibilidad tecnológica:** Al usar Cloud Composer (Airflow), Codere no se ata exclusivamente a Dataproc o procesamiento Spark, pudiendo ejecutar ingestas ligeras de APIs transaccionales mediante Cloud Run (Docker con Python puro), lo cual resulta más económico y óptimo.

&nbsp;

* ## Factores de éxito percibidos:

- **Decomisionamiento total:** Diseñar una estrategia de migración incremental que permita apagar definitivamente la infraestructura local y de Analysis Services de Microsoft de forma controlada.
- **Calidad y conciliación de datos garantizada:** Automatización de reglas de conciliación utilizando el framework para auditar que la información en GCP coincida perfectamente con el origen actual en Databricks.
- **Evolución ágil del framework:** Aprovechar la capacidad técnica remanente de Codere (hasta fin de año) para implementar mejoras sugeridas por Devoteam que ayuden a simplificar la migración a Google Cloud.

&nbsp;

# **Conclusiones de la entrevista**

* ## Resumen del entrevistador:

La sesión técnica consolidó la foto conceptual del proyecto, repasando en profundidad todos los orígenes de Apuestas Deportivas (BGT, Codere ID, Siebel, Playtech, Yembet, Cosmos DB) y destacando el papel central de su framework de desarrollo en PySpark. Se identificó que el cubo legacy incluye componentes que están fuera del alcance inicial de Databricks (Siebel y Customer Service), abriendo el debate de si deben migrarse en esta fase para un decomisionamiento real del sistema de Microsoft. Para el diseño To-Be de GCP, se evaluaron piezas prometedoras como Cloud Composer para la orquestación multitecnológica, Cloud Run para la ingesta eficiente de APIs y Cloud Storage para reducir costos de BigQuery en datos históricos fríos. Se definieron importantes sesiones de trabajo monográficas a corto plazo para profundizar en el framework, en la calidad/conciliación del dato y en los casos de uso avanzados de IA/ML con Daniel Casu.

&nbsp;

* ## Próximos pasos acordados:

1.  **House Tour de Azure:** Juan Carlos y Pablo realizarán a la brevedad una sesión interactiva guiada para Devoteam, mostrando cómo están configurados los entornos de Azure Databricks, los jobs activos, los datos en el Data Lake y la estructura de repositorios en DevOps.
2.  **Sesión de Presentación del Framework:** Ana Belén coordinará una sesión para que el equipo que diseñó e implementó el framework PySpark de Codere se lo presente formalmente a Devoteam para evaluar su adaptación técnica en GCP.
3.  **Sesión monográfica de Calidad del Dato:** Agendar una reunión específica enfocada en la calidad y las reglas de conciliación automáticas para validar la coincidencia de datos entre Databricks y Google Cloud.
4.  **Sesión de Analítica Avanzada (IA/ML):** Ana Belén coordinará una reunión de trabajo con Daniel Casu, responsable de IA en Codere, para mapear las pruebas con Machine Learning, agentes generativos (LangGraph, Foundry) y necesidades futuras en Vertex AI/Gemini.
5.  **Análisis Interno de Alcance (Siebel/Customer Service):** Devoteam analizará internamente y planteará una estimación/plan para evaluar si es factible absorber Siebel y Customer Service de cara a habilitar el apagado final del cubo de Analysis Services.
6.  **Sesión de seguimiento funcional de Apuestas:** Juan Carlos agendará una sesión de continuación para profundizar a nivel de lógica de negocio (definición detallada de qué es una apuesta, ingresos, retiros, etc.).

&nbsp;

* ## Observaciones adicionales:

Se destaca que todos los participantes de Devoteam ya han sido agregados con éxito al grupo de seguridad en Entra ID de Codere, lo que les concede acceso formal de lectura a los repositorios de Azure DevOps y al workspace de Databricks.

# &nbsp;**Anexos**

- Registro detallado de orígenes compartidos por Pablo Martínez en Teams (Excel de orígenes).
- Repositorios relevantes identificados en DevOps (Red BGT, Red Dynamics, Playtech, etc.).
- Transcripción de la sesión del 21 de Septiembre, 2026.
