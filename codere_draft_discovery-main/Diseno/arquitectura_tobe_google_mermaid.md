# Diagrama TO-BE — Migración a Google Cloud Platform (GCP)

Este diagrama es el reflejo directo y homólogo del diagrama actual **AS-IS** (`arquitectura_azure.png`), sustituyendo los componentes de Azure por los servicios correspondientes de **Google Cloud Platform (GCP)** acordados en el Discovery para la **Fase 1 (Lift & Shift)**.

```mermaid
flowchart TB
%% ========================================================
%% ESTILOS VISUALES HOMÓLOGOS AL AS-IS
%% ========================================================
    classDef originBox fill:#FFFBEB,stroke:#FDE68A,stroke-width:1.5px,color:#0F172A;
    classDef pendingBox fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:4,4,color:#475569;
    classDef cardOrigin fill:#FFFFFF,stroke:#E2E8F0,stroke-width:1.2px,color:#0F172A,font-size:11px;
    classDef cardIngest fill:#FFFFFF,stroke:#E2E8F0,stroke-width:1.2px,color:#0F172A,font-size:11px;
    classDef cardMedallion fill:#FFFFFF,stroke:#CBD5E1,stroke-width:1.2px,color:#0F172A,font-size:11px;
    classDef cardGold fill:#FFFDF5,stroke:#F59E0B,stroke-width:1.8px,color:#92400E,font-size:11px;
    classDef cardSec fill:#FFFFFF,stroke:#E2E8F0,stroke-width:1.2px,color:#0F172A,font-size:11px;
    classDef cardBI fill:#FFFFFF,stroke:#E2E8F0,stroke-width:1.2px,color:#0F172A,font-size:11px;
    classDef gcpContainer fill:#F1F5F9,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A;
    classDef engineContainer fill:#F8FAFC,stroke:#3B82F6,stroke-width:1.5px,stroke-dasharray:4,4,color:#1E40AF;

%% ========================================================
%% FILA SUPERIOR: ORÍGENES DE DATOS
%% ========================================================
    subgraph TOP_BAR [" "]
        direction LR

        subgraph ORIGINS ["Orígenes migrados a Google Cloud (GCP)"]
            direction TB
            subgraph ORIGINS_ROW1 [" "]
                direction LR
                O1["<b>CodereID</b><br/>Online salvo MX y AR"]:::cardOrigin
                O2["<b>CodereID CABA</b><br/>Online Argentina"]:::cardOrigin
                O3["<b>GameTransactions</b><br/>Transacciones casino"]:::cardOrigin
                O4["<b>PlayTech (MySQL)</b><br/>Online México (3d purga)"]:::cardOrigin
            end
            subgraph ORIGINS_ROW2 [" "]
                direction LR
                O5["<b>BGT</b><br/>Apuestas y retail"]:::cardOrigin
                O6["<b>GenBet API</b><br/>Sportsbook México"]:::cardOrigin
                O7["<b>Ficheros CSV</b><br/>Traders, contadores"]:::cardOrigin
                O8["<b>Wallet Cosmos DB</b><br/>Saldos de clientes"]:::cardOrigin
            end
        end

        subgraph PENDING ["Convergencia Fuentes Legacy (Ex-SSIS)"]
            direction TB
            P1["<b>CCS</b><br/>Dynamics Retail (Soporte/Caídas)"]:::cardOrigin
            P2["<b>Siebel</b><br/>Club Codere ES (Fidelización)"]:::cardOrigin
            P3["<b>Wallet</b><br/>Ingesta completa (Arqueos)"]:::cardOrigin
        end
    end

%% ========================================================
%% CONTENEDOR PRINCIPAL: GOOGLE CLOUD PLATFORM
%% ========================================================
    subgraph GCP ["Google Cloud Platform (GCP)"]
        direction TB

        %% Fila de Conectores de Ingesta (Reemplazo 1:1 de los conectores Azure)
        subgraph INGEST_ROW [" "]
            direction LR
            I_CRM["<b>Extracción JDBC / CRM</b><br/>(Reemplazo LHF - Dataproc)"]:::cardIngest
            I_JDBC["<b>JDBC</b><br/>Secretos Secret Manager"]:::cardIngest
            I_API["<b>APIs</b><br/>Python HTTP / Cloud Functions"]:::cardIngest
            I_LAND["<b>Landing</b><br/>Cloud Storage (GCS Buckets)"]:::cardIngest
            I_SYN["<b>BigQuery Batch Transfer</b><br/>Función Serverless / Cosmos Export"]:::cardIngest
        end

        %% Contenedor del Motor de Procesamiento (Reemplaza a Databricks · Unity Catalog · Workflows)
        subgraph ENGINE ["Google Cloud Composer (Airflow) · Dataproc Serverless · BigQuery"]
            direction LR
            M_BRONZE["<b>Bronze</b><br/>bronze<br/>Cloud Storage (GCS)"]:::cardMedallion
            M_SILVER["<b>Silver</b><br/>silver<br/>Google BigQuery"]:::cardMedallion
            M_SILVER_STG["<b>Silver stg</b><br/>silver_stg<br/>Google BigQuery"]:::cardMedallion
            M_GOLD["<b>Gold</b><br/>gold<br/>Google BigQuery (SOX)"]:::cardGold

            M_BRONZE --> M_SILVER
            M_SILVER --> M_SILVER_STG
            M_SILVER_STG --> M_GOLD
        end

        %% Explotación y Consumo (Power BI / Excel)
        subgraph CONSUMPTION [" "]
            direction LR
            BI_REP["<b>Informes</b><br/>Power BI (Fabric F64 / DirectQuery)"]:::cardBI
            BI_USERS["<b>Usuarios</b><br/>Negocio (190-200 usuarios)"]:::cardBI
            BI_REP --> BI_USERS
        end

        %% Seguridad e Identidad (Columna derecha)
        subgraph SECURITY ["Seguridad"]
            direction TB
            SEC_VAULT["<b>Secretos</b><br/>Secret Manager"]:::cardSec
            SEC_ID["<b>Identidad</b><br/>Cloud IAM (WIF / Entra ID)"]:::cardSec
        end
    end

%% ========================================================
%% FLECHAS Y CONEXIONES (HOMÓLOGAS AL AS-IS)
%% ========================================================
    %% Orígenes hacia conectores de ingesta
    O1 & O2 & O3 & O4 & P1 --> I_CRM
    O5 & P2 --> I_JDBC
    O6 --> I_API
    O7 --> I_LAND
    O8 & P3 --> I_SYN

    %% Conectores de ingesta hacia la capa Bronze
    I_CRM & I_JDBC & I_API & I_LAND & I_SYN --> M_BRONZE

    %% Gold hacia Informes Power BI
    M_GOLD -->|"Conector Nativo BigQuery (DirectQuery)\nControl de Egress"| BI_REP

    %% Seguridad hacia plataforma y usuarios
    SEC_VAULT -.-> ENGINE
    SEC_ID -.->|"SSO / SCIM"| BI_REP
```
