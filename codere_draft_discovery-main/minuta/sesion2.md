# **Minuta**

# **Contexto general**

**Proyecto:** Migración de Plataforma de Datos a GCP (GCP AADD Migration)  
&nbsp;**Cliente / Organización:** Codere  
&nbsp;**Fecha de la entrevista:** 16 de Septiembre, 2026  
&nbsp;**Entrevistador/a:** Miguel Traspuesto (Devoteam)  
&nbsp;**Usuario entrevistado (SPOC):** Juan Carlos Basurto Davila, Pablo Martinez Aragón, Ana Belén de la Morena Álvarez  
&nbsp;**Cargo / Rol:** Data, Arquitectura, Negocio, Plataforma de datos  
&nbsp;**Departamento / Área:** Ingeniería de datos / Apuestas Deportivas

**Objetivo de la entrevista:**  
Profundizar en los aspectos técnicos de la plataforma de datos actual de Codere, incluyendo arquitectura, historización de datos, latencia, seguridad, infraestructura, y capacidades de Machine Learning, para refinar el plan de migración a GCP.

# **Situación actual del área**

* ## Descripción general del área o proceso:

La sesión profundizó en la arquitectura de datos existente. Se confirmó que el 70% de los pipelines de Apuestas Deportivas están en Azure Databricks, con un código que se considera desactualizado. El 30% restante sigue en SSIS. La estrategia inicial es realizar un "lift & shift" de los trabajos de Databricks a Dataproc, aunque Devoteam evaluará alternativas más eficientes en coste y rendimiento según el volumen y la complejidad. Se destacó la existencia de un framework de desarrollo propio sobre PySpark en Databricks, cuya migración a GCP es un punto de interés para mantener la estandarización.

&nbsp;

* ## Flujos y herramientas actuales:

- **Orquestación y ETL:** Azure Databricks (con framework PySpark propio), Paquetes SSIS, Azure DevOps para CI/CD.
- **Bases de datos y Orígenes:** SQL Server, Oracle, APIs de terceros, Dynamics. Las fuentes son una mezcla de on-premise y cloud.
- **BI, Analítica y ML:** Power BI (herramienta principal de consumo), Azure Databricks y Azure Machine Learning para modelos de ML. El equipo de Analítica Avanzada también utiliza herramientas como `foundry` y `langgraph` para el desarrollo de agentes de IA.
- **Seguridad y Gobernanza:** Azure Active Directory (Entra ID) para la gestión de identidades y accesos mediante grupos de seguridad, Microsoft Purview para el gobierno de datos. El acceso a los datos y recursos está segmentado en tres niveles: red (ciberseguridad), infraestructura (equipo de Infra) y datos (equipo de Data).

* ## Problemas o puntos de dolor (“pain points”):

*\#\#Enumerar los problemas más relevantes, su frecuencia e impacto\#\#*

| Pain Point | Frecuencia | Impacto | Observaciones |
| ----- | ----- | ----- | ----- |
| Ausencia casi total de documentación técnica | Constante | Crítico | No existen diagramas de arquitectura (ERDs) ni documentación de flujos. El análisis dependerá casi al 100% de la ingeniería inversa del código. |
| Gestión de costes y granularidad | Continuo | Alto | El modelo de costes de Databricks es alto. Hay interés en la granularidad que ofrece GCP (etiquetado por recurso/usuario) para implementar una estrategia FinOps y comparar el ROI. |
| Heterogeneidad de la latencia de datos | Constante | Medio | Existen múltiples frecuencias de actualización (3 veces al día, cada hora, cada 15 min), lo que añade complejidad a la orquestación y al cierre del día de negocio. |
| Migración del framework de desarrollo | Único | Alto | El framework actual está optimizado para Databricks. Su adaptación a GCP requerirá esfuerzo y un equipo dedicado a su mantenimiento. |

&nbsp;

# **Objetivos y necesidades del usuario**

* ## Objetivos a corto, medio y largo plazo:

| Horizonte | Objetivo | Relevancia | Observaciones |
| ----- | ----- | ----- | ----- |
| Corto (0-3 meses) | Proporcionar a Devoteam acceso a los repositorios de Azure DevOps y al framework de desarrollo para su evaluación. | Crítica | Blocker principal para que el equipo de Devoteam pueda empezar a analizar el código. |
| Corto (0-3 meses) | Realizar sesiones monográficas sobre el framework de desarrollo y los casos de uso de IA/ML. | Alta | Necesario para definir la arquitectura `To-Be` y planificar pruebas de concepto (PoCs). |
| Medio (3-6 meses) | Definir e implementar una estrategia de etiquetado (FinOps) y de seguridad en GCP que replique y mejore los controles actuales. | Crítica | Fundamental para el control de costes y el cumplimiento normativo. |
| Largo (\>6 meses) | Realizar una PoC de las capacidades de IA de Google (Vertex AI, Gemini) para el equipo de Analítica Avanzada. | Alta | Objetivo estratégico para evaluar la migración de los modelos y agentes de ML existentes. |

&nbsp;

* ## KPIs clave del área (actuales o deseados):

*\#\#Indicar los indicadores más relevantes que el área utiliza o querría utilizar para medir su rendimiento.\#\#*

| KPI | Fórmula / Definición | Fuente de datos | Estado actual&nbsp; |
| ----- | ----- | ----- | ----- |
| KPIs de negocio (auditados por SOX) | Se mantienen las definiciones y fórmulas existentes en Power BI para asegurar el cumplimiento normativo. | Modelo semántico en Power BI | Disponible |
| KPIs de operación de la plataforma | No definidos explícitamente, pero se busca optimizar el coste/beneficio de las ejecuciones de los pipelines. | Plataforma de datos (Azure/GCP) | No disponible |

&nbsp;

* ## Métricas o informes críticos para la toma de decisiones:

- **Top 5 informes de Power BI:** Se necesita identificar los informes más críticos para priorizar su migración.
- **Modelo analítico ("cubo de producto"):** Es la pieza central. Su estructura de datos, KPIs y fórmulas serán exportados por Pablo para guiar la migración.
- **Informes de costes (FinOps):** Es crítico poder tener una visión granular de los costes por proyecto, recurso y usuario en la nueva plataforma GCP.

&nbsp;

# **Blockers**

- **Falta de documentación de arquitectura:** Obliga a un proceso de descubrimiento más lento y basado en el análisis de código.
- **Acceso a los sistemas:** El equipo de Devoteam sigue sin tener acceso completo a los repositorios de código y a las herramientas, lo que impide el inicio del análisis técnico.
- **Adaptación del framework de desarrollo:** El framework actual, optimizado para Databricks, no funcionará "out-of-the-box" en GCP y necesitará ser adaptado, especialmente en las funciones de persistencia de datos.

&nbsp;

# **Priorización de objetivos**

* ## Ranking de prioridades según el entrevistado:

Valora de 1 a 5 la importancia (1 \= baja, 5 \= crítica)

&nbsp;

| Objetivo | Importancia | Plazo deseado | Dependencias / Comentarios |
| ----- | ----- | ----- | ----- |
| Evaluación del framework de desarrollo | 5 (Crítica) | Corto plazo | Es clave para definir la estrategia de migración y estandarización del código en GCP. |
| Definición de la estrategia de FinOps y etiquetado | 5 (Crítica) | Corto plazo | Debe acordarse con el equipo de Infraestructura para aplicarse desde el inicio de la creación de recursos en GCP. |
| Análisis de casos de uso de IA/ML | 4 (Alta) | Corto plazo | Organizar reunión con el equipo de Analítica Avanzada para entender los requerimientos y planificar una PoC. |
| Definición de roles y permisos en GCP | 4 (Alta) | Medio plazo | Crear una matriz de roles y permisos que replique la estructura actual de seguridad y gobierno. |

&nbsp;

* ## *Principales beneficios esperados:*

- **Estandarización y mantenibilidad:** La migración y evolución del framework de desarrollo a GCP permitiría estandarizar los nuevos desarrollos, reducir la curva de aprendizaje y disminuir los costes de mantenimiento.
- **Control de costes detallado (FinOps):** Implementar un sistema de etiquetado en GCP que permita un seguimiento granular de los costes, facilitando la justificación del business case y la optimización continua.
- **Potenciación de la Analítica Avanzada:** Dar al equipo de IA acceso a las herramientas de vanguardia de Google para mejorar sus modelos y explorar nuevas capacidades, como los agentes conversacionales con Gemini.

&nbsp;

* ## Factores de éxito percibidos:

- **Reutilización del conocimiento:** Poder adaptar el framework de desarrollo existente a GCP es visto como un factor clave para acelerar la migración y mantener los estándares.
- **Gobernanza desde el diseño:** Incorporar la seguridad, el gobierno del dato y la estrategia FinOps desde el principio en el diseño de la nueva arquitectura en GCP.
- **Planificación detallada:** Tener una matriz de entregables clara y una planificación de reuniones por objetivos para asegurar el avance del proyecto.

&nbsp;

# **Conclusiones de la entrevista**

* ## Resumen del entrevistador:

Esta sesión técnica ha permitido profundizar en aspectos clave como la gestión de históricos, la latencia de los datos, la seguridad y, muy importante, la existencia de un framework de desarrollo propio en Databricks. La falta de documentación de arquitectura es un reto confirmado, por lo que el análisis del código será fundamental. Se han identificado tres temas que requieren sesiones monográficas: el framework, los casos de uso de IA y la finalización de las preguntas de discovery. La estrategia de FinOps y el etiquetado en GCP son de máxima prioridad para Codere, así como la evaluación de cómo el framework actual puede ser adaptado a la nueva plataforma.

&nbsp;

* ## Próximos pasos acordados:

1.  **Sesión sobre el Framework de Desarrollo:** Ana Belén organizará una reunión para la próxima semana donde el equipo técnico de Codere presentará el framework de PySpark a Devoteam.
2.  **Sesión sobre Casos de Uso de IA/ML:** Se organizará una reunión monográfica con Dani Casu y su equipo de Analítica Avanzada para que presenten sus modelos y algoritmos actuales y sus aspiraciones en GCP.
3.  **Finalizar Discovery Técnico:** Se agendará una tercera sesión para completar las preguntas técnicas restantes del documento de levantamiento.
4.  **Entrega de Documentación de Orígenes:** Pablo Martinez Aragón se compromete a subir al Teams el Excel con el detalle de las tablas, columnas y tipos de datos de los sistemas de origen.
5.  **Lista de Entregables y RACI:** Ana Belén reitera la necesidad de que Devoteam proporcione la matriz de entregables del proyecto para poder definir la matriz RACI y planificar la validación interna (DoR/DoD).
6.  **Próxima Reunión General:** Se agenda una reunión para el viernes a las 11:00 para seguir avanzando y planificar la semana siguiente.

&nbsp;

* ## Observaciones adicionales:

La sincronización entre el Jira de Codere y el de Devoteam es un punto importante a gestionar para el seguimiento del proyecto.

# &nbsp;**Anexos**

- Documentación de orígenes de datos (a ser compartida por Pablo en Teams).
- Presentación del framework de desarrollo (a ser presentada en próxima sesión).