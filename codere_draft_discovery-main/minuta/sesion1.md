# **Minuta**

# **Contexto general**

**Proyecto:** Migración de Plataforma de Datos a GCP (GCP AADD Migration)  
&nbsp;**Cliente / Organización:** Codere  
&nbsp;**Fecha de la entrevista:** 16 de Septiembre, 2026  
&nbsp;**Entrevistador/a:** Miguel Traspuesto, Jose Antonio PILARTES (Devoteam)  
&nbsp;**Usuario entrevistado (SPOC):** Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez  
&nbsp;**Cargo / Rol:** Data, Arquitectura, Negocio  
&nbsp;**Departamento / Área:** Plataforma de Datos / Apuestas Deportivas

**Objetivo de la entrevista:**  
Levantamiento de información sobre la plataforma de datos actual de Apuestas Deportivas para definir el alcance, la arquitectura y la planificación de la migración a Google Cloud Platform. El objetivo es entender los sistemas actuales, los procesos, los puntos de dolor y los objetivos estratégicos para diseñar una solución robusta en GCP.

# **Situación actual del área**

* ## Descripción general del área o proceso:

El área de datos de Apuestas Deportivas gestiona un ecosistema de datos complejo, actualmente basado en tecnologías Microsoft. La plataforma ingesta datos de múltiples orígenes (on-premise y cloud), los transforma y los sirve para análisis y reporting. Una parte significativa (aproximadamente un 70%) de los pipelines de transformación ya ha sido migrada a Azure Databricks. El objetivo principal del proyecto es migrar toda esta arquitectura a GCP, buscando optimizar costes, mejorar las capacidades analíticas y modernizar la plataforma.

&nbsp;

* ## Flujos y herramientas actuales:

- **Bases de datos:** SQL Server, Oracle.
- **ETL/Transformación:** Paquetes SSIS (para el 30% no migrado), Azure Databricks (para el 70% migrado) con un framework de desarrollo propio basado en PySpark.
- **BI y Reporting:** Power BI, con un modelo semántico (cubo) central.
- **Gestión de código y despliegues:** Azure DevOps.
- **Gobierno de datos:** Microsoft Purview.
- **Fuentes de datos:** Mixtas, incluyendo sistemas transaccionales on-premise (BGT, Dynamics) y APIs de terceros.

* ## Problemas o puntos de dolor (“pain points”):

*\#\#Enumerar los problemas más relevantes, su frecuencia e impacto\#\#*

| Pain Point | Frecuencia | Impacto | Observaciones |
| ----- | ----- | ----- | ----- |
| Falta de documentación de la plataforma | Constante | Alto | Dificulta la gestión, el mantenimiento y la migración. Es necesario levantar la información desde cero en muchos casos. |
| Costes elevados de la plataforma actual | Continuo | Alto | El coste de mantener los clústeres de Databricks encendidos es un factor clave que impulsa la migración a una solución serverless como BigQuery. |
| Complejidad en la conectividad de red | Recurrente | Medio | La conexión con fuentes de datos on-premise requiere configuraciones de red complejas (endpoints, gateways, VPNs), lo que puede ralentizar los proyectos. |
| Código y versiones desactualizadas | Ocasional | Medio | El equipo de Devoteam recibió una versión del código de Databricks de hace varios meses, que se considera desactualizada. |

&nbsp;

# **Objetivos y necesidades del usuario**

* ## Objetivos a corto, medio y largo plazo:

| Horizonte | Objetivo | Relevancia | Observaciones |
| ----- | ----- | ----- | ----- |
| Corto (0-3 meses) | Definir el alcance y la arquitectura de la nueva plataforma en GCP. Otorgar accesos al equipo de Devoteam. | Crítica | Es el objetivo principal de la fase de discovery actual. |
| Medio (3-6 meses) | Migrar los pipelines de Databricks a Dataproc o una solución GCP equivalente (*Lift & Shift*). | Crítica | Primera fase de implementación del proyecto de migración. |
| Largo (\>6 meses) | Migrar toda la arquitectura de datos a GCP, incluyendo el cubo analítico, y habilitar nuevos casos de uso. | Crítica | Objetivo final del programa de transformación. |
| Largo (\>6 meses) | Implementar capacidades avanzadas de IA/ML con Vertex AI y Gemini. | Alta | Interés estratégico en explotar las capacidades de IA de Google. |

&nbsp;

* ## KPIs clave del área (actuales o deseados):

*\#\#Indicar los indicadores más relevantes que el área utiliza o querría utilizar para medir su rendimiento.\#\#*

| KPI | Fórmula / Definición | Fuente de datos | Estado actual&nbsp; |
| ----- | ----- | ----- | ----- |
| KPIs de negocio y financieros | Las fórmulas están definidas en el modelo semántico de Power BI. Son auditados por SOX y deben mantenerse sin cambios. | Cubo analítico (Power BI) | Disponible |
| Múltiples KPIs operativos | Pablo Martinez Aragón se comprometió a exportar y compartir la definición de los KPIs desde el modelo analítico. | Cubo analítico (Power BI) | Disponible |

&nbsp;

* ## Métricas o informes críticos para la toma de decisiones:

- **Informes de Power BI:** Son el principal producto de consumo para múltiples departamentos. La continuidad del servicio y la transparencia para el usuario final son críticas.
- **Cubo de Producto:** Es el modelo semántico central que nutre la mayoría de los informes. Su migración es un pilar del proyecto.

&nbsp;

# **Blockers**

- **Dependencia de la documentación:** La falta de documentación actual requiere un esfuerzo significativo de "discovery" y levantamiento de información, lo que podría retrasar la planificación.
- **Accesos a sistemas:** El equipo de Devoteam necesita obtener usuarios y permisos de acceso a los sistemas de Codere (Azure DevOps, Databricks, Teams) para poder analizar el código y la infraestructura actual.
- **Disponibilidad del personal clave:** El personal con el conocimiento técnico y de negocio (especialmente Pablo Martinez Aragón) tiene una agenda muy ocupada, lo que podría dificultar la programación de las sesiones de levantamiento.

&nbsp;

# **Priorización de objetivos**

* ## Ranking de prioridades según el entrevistado:

Valora de 1 a 5 la importancia (1 \= baja, 5 \= crítica)

&nbsp;

| Objetivo | Importancia | Plazo deseado | Dependencias / Comentarios |
| ----- | ----- | ----- | ----- |
| Consumo de datos para reporting en Power BI | 5 (Crítica) | Corto plazo | Debe ser transparente para el usuario final. Requiere la migración del modelo semántico. |
| Consumo de datos por parte de Científicos de Datos | 4 (Alta) | Medio plazo | El equipo de Analítica Avanzada necesita acceso a los datos para entrenar y ejecutar sus modelos de ML. |
| Consumo de datos por parte de aplicaciones de terceros | 4 (Alta) | Medio plazo | Habilitar el acceso a los datos a través de APIs (push/pull) para otros sistemas transaccionales. |
| Implementación de un gobierno del dato robusto en GCP | 5 (Crítica) | Medio plazo | Evaluar y adoptar herramientas como Google Data Catalog/Dataplex para reemplazar Purview. |

&nbsp;

* ## *Principales beneficios esperados:*

- **Reducción de costes:** Migrar de un modelo de clústeres siempre activos (Databricks) a un modelo serverless y de pago por uso (BigQuery, Dataproc) para optimizar los costes de la plataforma (FinOps).
- **Modernización y escalabilidad:** Aprovechar la plena capacidad y potencia de la plataforma de Google para futuros casos de uso.
- **Centralización y estandarización:** Unificar la arquitectura de datos en una sola plataforma, mejorando la mantenibilidad y reduciendo la complejidad.
- **Habilitación de capacidades de IA/ML:** Facilitar al equipo de Analítica Avanzada el uso de herramientas de vanguardia como Vertex AI y Gemini para desarrollar nuevos modelos y agentes.

&nbsp;

* ## Factores de éxito percibidos:

- **Documentación completa:** El éxito del proyecto depende de un levantamiento de información exhaustivo y preciso de la plataforma actual.
- **Colaboración estrecha:** Es fundamental una comunicación fluida y constante entre los equipos de Codere (Data, Infra, Seguridad) y Devoteam.
- **Cumplimiento normativo (SOX):** La nueva solución debe garantizar que los KPIs y los flujos de datos auditados se mantengan con la misma integridad que en el sistema actual.

&nbsp;

# **Conclusiones de la entrevista**

* ## Resumen del entrevistador:

La sesión ha sido muy productiva para entender el estado actual de la plataforma de datos de Apuestas Deportivas y los objetivos de la migración a GCP. Se ha identificado que la plataforma actual es un híbrido de tecnologías Microsoft (SQL Server, SSIS, Databricks, Power BI) con una documentación limitada, lo que hace que la fase de discovery sea crítica. Los principales impulsores de la migración son la reducción de costes y la modernización tecnológica. Los casos de uso prioritarios son el reporting en Power BI y el soporte al equipo de analítica avanzada. Se ha acordado un plan de acción para los próximos pasos, enfocado en obtener accesos, recopilar documentación clave y programar sesiones de seguimiento.

&nbsp;

* ## Próximos pasos acordados:

1.  **Gestión de accesos:** Agilizar la creación de usuarios de Codere para el equipo de Devoteam y darles acceso a Teams, Azure DevOps y Azure Databricks (modo lectura).
2.  **Compartir documentación de Orígenes:** Pablo Martinez Aragón compartirá el Excel que detalla los orígenes de datos (servidores, bases de datos, etc.).
3.  **Compartir documentación de KPIs:** Pablo Martinez Aragón exportará y compartirá las definiciones y fórmulas de los KPIs desde el modelo semántico de Power BI.
4.  **Agendar sesiones de seguimiento:**
    - Reunión con el equipo de Analítica Avanzada (Dani Casu) para entender sus casos de uso de IA/ML.
    - Sesión de presentación del framework de desarrollo sobre Databricks.
    - Reunión para continuar con las preguntas del documento de levantamiento.
5.  **Plan de proyecto:** Devoteam preparará y compartirá una matriz de entregables y un borrador de la matriz RACI.

&nbsp;

* ## Observaciones adicionales:

Se ha creado un grupo en Microsoft Teams (`GCP AADD Migración - Apuestas Deportivas`) para centralizar la comunicación y la documentación del proyecto.
Se ha enfatizado la importancia de la estrategia FinOps y la necesidad de definir un estándar de etiquetado en GCP para el control de costes.

# &nbsp;**Anexos**

* Documentos compartidos en el canal de Teams del proyecto.
* Transcripción completa de la reunión.
