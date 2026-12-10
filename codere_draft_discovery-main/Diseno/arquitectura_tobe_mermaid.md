# Diagrama de Arquitectura TO-BE — Google Cloud Platform (Fase 1 Lift & Shift)

Este diagrama representa la arquitectura objetivo para la migración de la plataforma analítica de **Codere Apuestas Deportivas** desde Azure Databricks hacia **Google Cloud Platform (GCP)**, manteniendo el consumo de Business Intelligence en **Microsoft Fabric (F64)** en Azure.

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

---

### Resumen de Claves Técnicas del Diagrama

1. **Convergencia Unificada:** Las fuentes que estaban en *"Pendiente migrar"* en el AS-IS (**Customer Service - CCS** y **Siebel - Club Codere ES**) quedan integradas como fuentes activas orquestadas por **Cloud Composer**, permitiendo el comisionamiento definitivo de los servidores SSIS.
2. **Reemplazo de Lakehouse Federation:** Se sustituye la dependencia de LHF en Databricks mediante pipelines JDBC de **Dataproc Serverless** con particionado dinámico hacia BigQuery.
3. **Desdoblamiento Medallion en GCS y BigQuery:**
   - **GCS (Landing y Bronze):** Datos en Parquet crudo con políticas de ciclo de vida (*OLM 90 días a Coldline*) para mitigar el coste de la desviación de volumetría (**28 TB** reales identificados).
   - **BigQuery (Silver, Silver Staging, Gold):**
     - **Silver:** Persistencia histórica operativa con trazabilidad ABM para suplir la retención limitada de orígenes (p. ej., purga a los 3 días de Playtech México).
     - **Silver Staging:** Buffer técnico para el pipeline de 11 pasos de tickets de BGT y recálculos históricos.
     - **Gold:** Modelo dimensional Kimball que respeta de forma inmutable las definiciones y métricas auditadas bajo **normativa SOX**.
4. **Control FinOps de Network Egress:** Inclusión de **BigQuery BI Engine** y vistas pre-agregadas en la capa Gold para reducir más de un 80% el volumen de datos que sale de GCP hacia **Microsoft Fabric (F64)** en Azure.
5. **Transparencia Absoluta de Negocio:** Los **190–200 usuarios** siguen consumiendo sus informes de Power BI y tablas dinámicas de Excel sin cambios de flujos ni necesidad de escribir SQL directo contra BigQuery.
