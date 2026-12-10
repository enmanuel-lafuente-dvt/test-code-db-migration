# **Minuta**

# **Contexto general**

**Proyecto:** Migración de Plataforma de Datos a GCP (GCP AADD Migration)  
&nbsp;**Cliente / Organización:** Codere  
&nbsp;**Fecha de la entrevista:** 25 de Septiembre, 2026  
&nbsp;**Entrevistador/a:** Jose Antonio PILARTES, Miguel Traspuesto, Ángel (Devoteam)  
&nbsp;**Usuario entrevistado (SPOC):** Juan Carlos Basurto Davila, Pablo Martinez Aragón  
&nbsp;**Cargo / Rol:** Data Platform Manager, Lead Data Architect / Modelado Semántico  
&nbsp;**Departamento / Área:** Plataforma de Datos / Apuestas Deportivas / Business Intelligence

**Objetivo de la entrevista:**  
Realizar un levantamiento funcional y técnico exhaustivo del Cubo de Apuestas ("Cubo de Producto"), desglosando sus diferentes bloques de negocio (Apuestas Deportivas Retail y Online, Casino y Juegos de Azar, Customer Services y llamadas de Centralita, Alertas y telemetría de Terminales en salas, Fidelización de Club Codere y Arqueo de Saldos/Wallet); profundizar en las reglas de negocio críticas como el modelado de tickets, cuotas y reparto distribuido del importe entre selecciones; comprender la lógica temporal de doble calendario (hora local física vs. jornada de negocio con desfase de -7 horas); clarificar las exigencias normativas y de auditoría regulatoria (SOX) que imponen fidelidad estricta y paridad 1:1 en nombres y fórmulas de métricas; y evaluar la arquitectura de consumo analítico downstream para ~190-200 usuarios de negocio (Power BI, DAX Studio, Excel) ante la futura migración a BigQuery en GCP.

# **Situación actual del área**

* ## Descripción general del área o proceso:

El "Cubo de Producto" (o Cubo de Apuestas) constituye el núcleo analítico y semántico corporativo de Codere, consolidando toda la actividad comercial, transaccional y operativa en un único modelo tabular. Actualmente este modelo es explotado por una comunidad de entre 190 y 200 usuarios de diversas áreas (dirección de negocio, operaciones de retail y online, finanzas, customer care y soporte de IT) mediante Power BI, Microsoft Excel y DAX Studio.

Durante la sesión, Pablo Martínez Aragón expuso en detalle los bloques funcionales que componen el modelo:
- **1. Apuestas Deportivas (Retail y Online):**
  - Métricas comunes para ambos canales sin distinción por tipo de licencia: importes jugados (*Turnover* / GGR), importes tomados, cancelaciones, apuestas en vivo (*Live*) y apuestas previas al evento (*Pre-match*), combinaciones y número de líneas.
  - Modelado jerárquico del ticket: Cabecera (`Ticket Header`), patas o selecciones (`Bet Legs`), propiedades (`Bet Properties`) y atributos del ticket (`Ticket Attributes`).
  - *Lógica de reparto distribuido de tickets:* Para el análisis detallado de selecciones de mercado y la liquidación financiera con proveedores de cuotas (ej. BGT), el importe total apostado en el ticket se reparte proporcionalmente entre sus diferentes selecciones en función del **peso por cuota** (*odds weight*). Dicho reparto ya se encuentra calculado y persistido en capas intermedias. Se distingue claramente entre las transacciones de apertura y de resolución del ticket.
- **2. Eje Retail (Salas físicas y terminales):**
  - Métricas de caja, recaudación y arqueo financiero en salas y terminales.
  - Jerarquía organizativa de retail: Sistema -> Licencia -> Agrupación Socios/Sociedades -> Sala -> Terminal -> Tarjeta (nominativa o no nominativa) / Efectivo (billetero o monedas) / Tarjeta bancaria.
  - Gestión de tickets de juego y vales de caja (*cash vouchers*), que se generan en sala y pueden ser consumidos en cualquier terminal dentro de la misma licencia.
- **3. Eje Online y Casino / Juegos de Azar:**
  - Métricas de juegos de azar (ruleta, slots, juegos de casino): transacciones de jugada, premios entregados, cancelaciones, beneficio bruto (*Gross Win*), retenciones y aportación a *Jackpots* acumulados progresivos.
  - Movimientos de fondos (*cash movements*): depósitos y retiradas con trazabilidad completa de flujos de estados por pasarelas de pago y medios digitales.
  - Arqueo de saldo de cliente (*Wallet balance*): registro de saldo inicial al inicio de la jornada de negocio, movimientos transaccionales y saldo final por jugador, exigiendo cuadre contable exacto diario.
- **4. Customer Services (CSS) y Operativa:**
  - Registro de casos e incidencias reportadas tanto por usuarios finales como por equipos de soporte de IT mediante Microsoft Dynamics.
  - Métricas de llamadas gestionadas por la centralita telefónica.
  - Monitorización de telemetría y alertado operativo de terminales físicos en salas.
  - Cálculo de disponibilidad y proyecciones de tiempo de caída de sistemas.
- **5. Fidelización - Club Codere España:**
  - Escaneo de tickets de apuestas deportivas (exclusivo de apuestas, no casino) de forma manual o automática para acumulación de puntos de fidelidad.
  - Redención y canje de puntos por promociones, freebets, artículos de merchandising o entradas para eventos patrocinados (ej. Real Madrid).
  - *Nota:* Módulo presente en el cubo de Analysis Services que quedó excluido del alcance de la migración previa a Databricks.

&nbsp;

* ## Lógica de Doble Calendario Temporal:

El modelo no desciende a nivel de segundos ni minutos; el corte temporal mínimo es a nivel de **hora** (año, mes, día, hora). Se gestionan dos dimensiones temporales paralelas en las tablas de hechos:
1. **Eje Temporal Local / UTC:** Hora física real en la que se registra la transacción en el sistema fuente.
2. **Jornada de Negocio (*Business Date*):** Se aplica una traslación fija restando 7 horas (`Hora Local - 7h`) en todos los países. Esto garantiza que las transacciones realizadas durante la madrugada (ej. salas abiertas operando a las 02:00, 04:00 o 06:00 am) se imputen contablemente a la jornada de negocio del día anterior. Esta doble columna permite al usuario segmentar según la visión operativa o la visión contable/financiera de negocio.

&nbsp;

* ## Flujos y herramientas actuales:

- **Modelo Semántico:** Cubo tabular alojado en Analysis Services / Power BI Service (Fabric F64).
- **Herramientas de consumo:**
  - **Power BI:** Cuadros de mando corporativos en modo importado y DirectQuery.
  - **Microsoft Excel:** Tablas dinámicas y consultas conectadas directamente al modelo tabular mediante OLE DB.
  - **DAX Studio:** Herramienta utilizada por analistas avanzados de negocio para ejecutar consultas directas en lenguaje DAX contra el cubo.
- **Orígenes de datos del cubo:** Tablas de la capa Gold de Databricks (apuestas, casino, saldos) y cargas directas desde paquetes SSIS tradicionales (Siebel y Customer Service).

* ## Problemas o puntos de dolor (“pain points”):

| Pain Point | Frecuencia | Impacto | Observaciones |
| ----- | ----- | ----- | ----- |
| Rigidez normativa y auditoría SOX | Constante | Crítico | Las métricas, dimensiones, relaciones y nombres del cubo están estrictamente auditados por SOX. Está prohibido alterar fórmulas, cálculos o nombres de campos en la migración a GCP; debe ser una réplica exacta ("foto fiel"). |
| Heterogeneidad y dependencia de herramientas cliente | Continuo | Crítico | 190 a 200 usuarios dependen de una entrada única semántica. No es viable plantear conexiones SQL directas ni descargas de CSVs desde BigQuery para usuarios de negocio; exigen mantener la interfaz tabular. |
| Incompatibilidad de conectores nativos para DAX Studio y Excel | Único | Alto | DAX Studio y Excel conectan contra modelos tabulares (XMLA). BigQuery no interpreta DAX de forma nativa, lo que obliga a mantener un modelo semántico intermedio (ej. Power BI DirectQuery a BigQuery). |
| Riesgos de seguridad en autenticación downstream | Recurrente | Alto | El uso de claves privadas JSON de Service Accounts en herramientas cliente (Power BI Desktop, Excel, DAX Studio) es inseguro. Debe garantizarse autenticación basada en identidades de usuario (IAM). |
| Bloqueo de acceso a Databricks persistente | Constante | Medio | Persisten problemas con la VPN para entrar a Databricks. Se evalúa como solución provisional la configuración manual del archivo `hosts` local. |

&nbsp;

# **Objetivos y necesidades del usuario**

* ## Objetivos a corto, medio y largo plazo:

| Horizonte | Objetivo | Relevancia | Observaciones |
| ----- | ----- | ----- | ----- |
| Corto (0-3 meses) | Analizar la estructura exportada del cubo analítico compartida por Pablo y el código de `core.master_data`. | Crítica | Base para asegurar la paridad matemática y semántica de las tablas Gold en BigQuery. |
| Corto (0-3 meses) | Solventar el acceso a Databricks mediante el workaround del archivo `hosts` coordinado con Tristán. | Media | Facilita la comprobación visual de los jobs y catálogos en Databricks. |
| Medio (3-6 meses) | Diseñar la arquitectura de consumo analítico en GCP sustentada en BigQuery, manteniendo Power BI (DirectQuery) como capa semántica. | Crítica | Permite a los 200 usuarios de negocio seguir operando en Power BI, Excel y DAX Studio sin disrupciones. |
| Medio (3-6 meses) | Implementar en GCP (Dataproc/BigQuery) la lógica de distribución de cuotas de tickets y el doble calendario (-7h). | Crítica | Núcleo de las transformaciones de negocio para alcanzar la certificación SOX. |
| Largo (\>6 meses) | Decomisionar de forma ordenada el cubo de Analysis Services y los paquetes SSIS legacy. | Alta | Consolidar a Google Cloud Platform como la única fuente de verdad analítica. |

&nbsp;

* ## KPIs clave del área (actuales o deseados):

| KPI | Fórmula / Definición | Fuente de datos | Estado actual&nbsp; |
| ----- | ----- | ----- | ----- |
| Turnover / Cantidad Jugada (Apuestas) | Suma de importes apostados netos por ticket y línea distribuida según cuota. Auditado por SOX. | Capa Gold / Cubo Tabular | Disponible |
| Margen Bruto / Gross Win (Casino) | Importe jugado menos premios entregados y aportaciones al Jackpot. | Capa Gold / Cubo Tabular | Disponible |
| Cuadre de Saldos de Clientes (Wallet) | Saldo Inicial + Depósitos - Retiradas + Premios - Jugadas = Saldo Final (por jornada de negocio). | Capa Gold / Cubo Tabular | Disponible |
| Disponibilidad y Alertas de Terminales | Tasa de disponibilidad operativa y tiempo proyectado de caída de terminales de sala. | Microsoft Dynamics / CSS | Disponible en Cubo |

&nbsp;

* ## Métricas o informes críticos para la toma de decisiones:

- **Cubo de Producto Tabular:** Fuente única de verdad consumida por casi 200 usuarios corporativos para el seguimiento diario del negocio.
- **Informes de Power BI en Microsoft Fabric:** Cuadros de mando ejecutivos y operacionales que deben seguir funcionando sin alteraciones visuales ni funcionales tras la migración.
- **Consultas avanzadas en DAX Studio y Excel:** Utilizadas por los analistas financieros y de control de gestión para extraer agregaciones dinámicas del modelo tabular.

&nbsp;

# **Blockers**

- **Mandato de auditoría SOX:** Cualquier modificación en la definición, cálculo o denominación de una métrica invalidaría la certificación de auditoría, bloqueando la aceptación del proyecto.
- **Imposibilidad de acceso SQL directo para negocio:** Los usuarios de negocio no consumirán BigQuery mediante consultas SQL ni extracción de ficheros planos; es mandatario conservar la capa semántica tabular unificada.
- **Problema de resolución de nombres con Databricks:** La VPN corporativa continúa bloqueando el acceso al workspace de Databricks, requiriendo un parche local en el archivo `hosts`.

&nbsp;

# **Priorización de objetivos**

* ## Ranking de prioridades según el entrevistado:

Valora de 1 a 5 la importancia (1 \= baja, 5 \= crítica)

&nbsp;

| Objetivo | Importancia | Plazo deseado | Dependencias / Comentarios |
| ----- | ----- | ----- | ----- |
| Fidelidad absoluta del modelo semántico y métricas SOX | 5 (Crítica) | Corto/Medio plazo | Regla mandataria: Paridad matemática y de nomenclatura 1:1 (*Lift & Shift*). |
| Definición de la arquitectura de consumo analítico (Power BI a BigQuery) | 5 (Crítica) | Corto plazo | Garantizar que Power BI, Excel y DAX Studio sigan operando mediante DirectQuery / XMLA. |
| Replicación de la distribución de tickets y doble calendario (-7h) | 5 (Crítica) | Medio plazo | Lógica central en las transformaciones hacia la capa Gold en BigQuery. |
| Configuración de seguridad IAM en GCP para consumo de datos | 4 (Alta) | Medio plazo | Asignación de roles de usuario (`BigQuery Job User`, `Data Viewer`) evitando ficheros JSON. |
| Desbloqueo de accesos a Databricks (Workaround `hosts`) | 3 (Media) | Inmediato | Soporte con Tristán y SAU para pruebas visuales en paralelo. |

&nbsp;

* ## *Principales beneficios esperados:*

- **Transparencia total para negocio:** La migración a GCP no alterará los hábitos de trabajo ni los informes de los 190-200 usuarios que actualmente explotan el cubo analítico.
- **Cumplimiento y continuidad regulatoria:** La preservación idéntica de las métricas garantiza el visto bueno inmediato de las auditorías internas y externas (SOX).
- **Modernización del backend:** Sustitución de clústeres siempre encendidos y servidores Analysis Services por una combinación eficiente de Cloud Composer, Dataproc y BigQuery, reduciendo costes de infraestructura.

&nbsp;

* ## Factores de éxito percibidos:

- **Adopción de modelo DirectQuery en Power BI:** Mantener el modelo semántico en Power BI apuntando a BigQuery de manera optimizada, preservando el acceso para DAX Studio y Excel vía endpoints XMLA.
- **Cero discrepancias en conciliación de datos:** Que la conciliación de fechas de negocio (-7h) y los repartos de cuotas arrojen exactamente los mismos resultados numéricos en BigQuery que en el cubo actual.
- **Autenticación robusta y gobernada:** Utilizar credenciales de usuario federadas mediante IAM en Google Cloud para gobernar el acceso granular a las tablas de BigQuery.

&nbsp;

# **Conclusiones de la entrevista**

* ## Resumen del entrevistador:

La sesión representó el cierre del levantamiento funcional sobre el Cubo de Producto. Se detallaron minuciosamente los cinco bloques temáticos que lo integran (Apuestas Retail/Online, Eje Retail y jerarquía de salas, Casino/Juegos de Azar y Wallet, Customer Services y llamadas, y Fidelización Club Codere). Pablo Martínez Aragón enfatizó dos mandatos innegociables: la rigidez de auditoría SOX (que exige una réplica idéntica 1:1 sin cambios de nombres ni fórmulas) y la necesidad imperiosa de mantener una capa semántica tabular unificada para los 190-200 usuarios de negocio que consumen vía Power BI, Excel y DAX Studio. Miguel Traspuesto explicó las opciones de integración con BigQuery, destacando la autenticación mediante credenciales de usuario IAM y el uso de conectores DirectQuery para asegurar una transición transparente. Finalmente, se acordó resolver el acceso a Databricks mediante un workaround en el archivo `hosts` y habilitar un canal en Teams para atender dudas de código antes de la sesión técnica del próximo miércoles.

&nbsp;

* ## Próximos pasos acordados:

1.  **Workaround de archivo `hosts` para Databricks:** Pablo Martínez Aragón trasladará a Tristán la configuración de redirección en el archivo `hosts` para que los consultores de Devoteam puedan acceder al workspace de Azure Databricks.
2.  **Descarga y distribución de grabaciones:** Juan Carlos Basurto compartirá los permisos y enlaces en Teams para descargar las grabaciones de las sesiones del miércoles 23 y viernes 25 de septiembre.
3.  **Análisis técnico del código y estructura del cubo:** El equipo de Devoteam analizará en profundidad el archivo de estructura del cubo analítico proporcionado por Pablo y los repositorios de código actualizados subidos al grupo.
4.  **Canal de dudas asíncronas en Teams:** Devoteam volcará dudas técnicas y funcionales específicas directamente en el chat de Teams para que el equipo de Codere pueda ir respondiendo ágilmente.
5.  **Sesión de seguimiento técnico:** Agendada para el miércoles 30 de septiembre de 13:00 a 14:00 h para revisar dudas consolidadas de código y transformaciones.
6.  **Coordinación de Infraestructura y Redes:** El equipo de Infraestructura de Devoteam (con Juan Carlos García) iniciará los contactos con Codere para planificar el descubrimiento de networking y la conectividad VPN requerida para la fase de migración.

&nbsp;

* ## Observaciones adicionales:

Pablo Martínez Aragón reiteró que la estructura del cubo ya fue compartida para su análisis directo en local sin requerir dependencias complejas. La sesión del miércoles 30 se mantendrá reservada como hito de control técnico.

# &nbsp;**Anexos**

* Estructura y metadata del Cubo de Producto compartida por Pablo Martínez Aragón.
* Grabaciones de las sesiones del 23 y 25 de septiembre de 2026.
* Transcripción completa de la sesión del 25 de Septiembre, 2026.
