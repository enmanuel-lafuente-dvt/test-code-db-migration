# Producto — Analítica de Máquinas de Juego (Slots)

Cubre operaciones de máquinas de juego (slots) en 5 países: **España, Argentina, Italia, Panamá, Uruguay**.
Cada país tiene su propio sistema fuente, sus propias capas bronze/silver y sus propias tablas gold — no existe un pipeline compartido entre países.

**Framework:** usa `dbx_library` (moderno, config-driven). Modo de escritura, checkpoint y catálogo destino se inyectan desde metadatos externos de tarea, no desde widgets hardcodeados.

---

## Proyectos involucrados

| Proyecto Databricks | Rol |
|---|---|
| `dbx_rep_betslots_systems` | Bronze/Silver de fuentes de España (ICX, Crespo) |
| `dbx_rep_bolt` | Bronze/Silver de Uruguay (Bolt system) |
| `dbx_rep_pazbibdita` | Bronze/Silver de Italia (Pazbibdita platform) |
| `dbx_staging_products` | Capa staging de España (~60 tablas intermedias desde SICCOD + enrichment) |
| `dbx_gold_products` | Gold final por país (esp, arg, ita, pan, ury) |

---

## Sistemas fuente por país

| País | Sistema fuente | Tipo de conexión | Notas |
|---|---|---|---|
| **España** | SICCOD (IBM slot management) | JDBC SQL Server | Principal fuente de master data |
| **España** | Dynamics CRM | JDBC / LHF | Coordenadas GPS, tipo de local, enriquecimiento de partner |
| **España** | ICX System (contadores) | **Ficheros Parquet** en Databricks Volumes (`/Volumes/dv_landing_area/esp/icx_system/contadores_inc/`) | Dump diario; checkpoint por fecha del nombre de fichero |
| **España** | Crespo (recaudación) | Ficheros / JDBC | Parámetros de máquina, recaudaciones |
| **España** | BIMTO | Ficheros | Mapeo de tipos de máquina |
| **Argentina** | Siebel ARG | JDBC (`S_ASSET`, `CX_ASSET_AUDIT`, `S_SRV_REQ`, `S_PROD_INT`, `S_ORG_EXT`) | Máquinas + historial de auditoría |
| **Italia** | Pazbibdita (plataforma italiana) | JDBC (schemas: `biitadwh`, `biitaawpdm`, `biitavltdm`, `mds`) | AWP (slots) + VLT (terminales de lotería) |
| **Uruguay** | Bolt system | JDBC / Ficheros (`slotsbi` schema) | Lecturas de sesión, salas, fabricantes, temáticas |
| **Panamá** | Siebel (similar a ARG) | JDBC | Mismo patrón dbx_library que Argentina |

---

## Pipeline por país

### España (más completo)

```
Fuentes externas
 ├── SICCOD (IBM) ──────────────────→ silver_ibm.siccod.*
 ├── Dynamics CRM ──────────────────→ silver_dynamics.esp_cdr.*
 ├── ICX System (Parquet) ──────────→ /Volumes/landing_area/esp/icx_system/
 └── Crespo ────────────────────────→ files/JDBC

                │
                ▼
BRONZE  (dbx_rep_betslots_systems → bronze_betslots_systems)
 ├── icx_system.contadores                ← Parquet files, MERGE por (PartitionKey, RowKey)
 └── esp.crespo.recaudaciones

                │
                ▼
SILVER  (dbx_rep_betslots_systems → silver_betslots_systems)
 ├── esp.icx_system.contadores_betslots_silver
 └── esp.crespo.{param_maquinas, param_tipos_contadores, recaudaciones, param_locales}

                │
                ▼
STAGING (dbx_staging_products → silver_staging.ibm)   ~60 tablas
 ├── dim_equipamiento        ← master de máquinas (SICCOD)
 ├── dim_punto_de_venta      ← master de locales/partners (SICCOD + enriquecimiento CRM)
 ├── dim_ubicacion           ← historial de ubicación de máquina
 ├── dim_hueco               ← posición/licenciatario por local
 ├── dim_delegacion          ← región comercial
 ├── dim_interlocutor        ← titulares de facturación, recaudadores, comerciales
 ├── negociacion_* (7 tablas)← contratos de reparto de ingresos
 ├── fct_ingreso             ← fact principal de ingresos/recaudación
 ├── fct_sesion (6 pasos)    ← pipeline de fact de sesión de máquina
 ├── dim_equipamiento (4 pasos) ← master con tracking SCD
 ├── estados_maquina         ← historial de estado de máquina
 ├── canje_de_maquina        ← intercambios de máquina
 └── ... ~40 tablas de referencia/catálogo adicionales

                │
                ▼
GOLD    (dbx_gold_products/esp → gold_products.slots)
 ├── dim_slot_machine_esp
 ├── dim_partners_esp
 ├── dim_slot_agreement_esp
 ├── dim_slot_position_esp
 ├── fact_slot_revenue_esp
 ├── fact_collection_esp
 ├── fact_session_esp
 ├── fact_taxes_esp
 ├── fact_swaps_esp
 ├── fact_slot_component_esp
 ├── fact_interconnection_esp
 ├── fact_expiration_esp
 └── fact_inactivity_esp
```

### Argentina

```
Siebel ARG (S_ASSET + CX_ASSET_AUDIT)
        │
        ▼
silver_siebel.psieaparg
        │
        ▼
gold_products.slots (sin capa staging)
 ├── dim_slot_machine_hist_arg  ← SCD2 completo (periodos cerrados)
 └── dim_slot_machine_arg       ← Snapshot actual (1 fila por máquina)
```

### Italia

```
Pazbibdita (plataforma italiana)
 ├── biitadwh    (lecturas AWP/VLT, ubicaciones, modelos)
 ├── biitaawpdm  (estados comerciales/físicos)
 ├── biitavltdm  (sistemas de juego VLT)
 └── mds         (master data: modelos AWP, configuraciones)
        │
        ▼
silver_pazbibdita.*
        │
        ▼
gold_products.slots
 ├── dim_slot_machine_hist_ita  ← SCD2 periodos cerrados
 └── dim_slot_machine_ita       ← Snapshot actual
```

### Uruguay

```
Bolt system (slotsbi schema)
 ├── indicescalculadosonlinehora  ← lecturas horarias por máquina
 ├── salas, fabricantes, tematicas
        │
        ▼
silver_bolt.slotsbi.*
        │
        ▼
gold_products.slots.fact_slot_session_ury
```

---

## Tablas gold por país

### España — `gold_products.slots`

#### `dim_slot_machine_esp` — Master de máquinas
Carga: **Full overwrite**

| Campo | Descripción |
|---|---|
| `slot_id` | ID de máquina (SICCOD) |
| `slot_name` | Nombre de modelo |
| `manufacturer` | Fabricante |
| `is_full` | Config Light (BLIGHT) o Full |
| `denomination` | Precio por partida |
| `theoretical_hold` | 100 − % reparto ingresos del modelo |
| `start_date` / `end_date` | Fechas de instalación / retirada |
| `status` | Activo / Inactivo |
| `society` | Sociedad documental |
| `substate` | `Local` (en local) o `Almacen` (en almacén) |
| `licensee` | ID de hueco dentro del local |
| `serial_number` | Número de serie |
| `seat_count` | Nº de plazas de jugador |
| `sap_machine_code` | Código de material SAP |
| `slot_model` | Subgrupo jerárquico de producto Siebel |

Lógica: UNION de máquinas-en-local y máquinas-en-almacén. Solo tipo B. Fecha de corte histórico: 2022-12-31.

---

#### `dim_partners_esp` — Master de locales/partners
Carga: **Full overwrite**

| Campo | Descripción |
|---|---|
| `partner_id` | ID de local (SICCOD) |
| `partner_name` / `partner_type` | Nombre y tipo (bar, hotel, etc.) |
| `billing_holder_name` | Titular de facturación actual |
| `city`, `province`, `autonomous_community` | Jerarquía geográfica |
| `latitude`, `longitude` | GPS (enriquecido desde Dynamics CRM) |
| `gross_average` | Media rodante 12 meses (EUR/día) |
| `segment` | Bucket de tier basado en gross_average |
| `slot_owner` | Delegación comercial |
| `collector` / `sales_rep` / `operations_manager` | Personal asignado al local |
| `licensee_count` | Nº de huecos activos en el local |

Lógica: 6 lookups aplicados (tipo_local CRM, centrocoste, delegacion, red_propia, siebel, titular_facturacion). Post-carga: MERGE con CRM para enriquecer GPS + dirección. Canales: HOSTELERIA, HOTELES, OTROS.

---

#### `dim_slot_agreement_esp` — Contratos de reparto de ingresos
Carga: **Full overwrite**. Registros de contrato por local/hueco con fechas de validez y `revenue_share_pct`. Nota: fechas bogus (años 2200, 5017, 7201) corregidas con aritmética INTERVAL.

#### `dim_slot_position_esp` — Posiciones de máquina (huecos)
Carga: **Full overwrite**. `licensee` (ID de hueco), `partner_id`, número de posición, fechas de autorización.

#### Facts de España (todas **Full overwrite**, corte histórico 2022-12-31)

| Tabla | Qué mide |
|---|---|
| `fact_slot_revenue_esp` | Reparto de ingresos por máquina y local (`revenue_share_pcte`, `start_date`, `end_date`) |
| `fact_collection_esp` | Efectivo recaudado por máquina y periodo |
| `fact_session_esp` | Actividad de sesión de interconexión por máquina |
| `fact_taxes_esp` | Costes/impuestos por local |
| `fact_swaps_esp` | Intercambios de máquina entre locales |
| `fact_slot_component_esp` | Cambios de kit/componente por máquina |
| `fact_interconnection_esp` | Eventos de interconexión regulatoria |
| `fact_expiration_esp` | Vencimientos de máquina/contrato |
| `fact_inactivity_esp` | Periodos de inactividad de local/máquina |

---

### Argentina — `gold_products.slots`

Carga: **Incremental upsert**, checkpoint en `EXP_CLOSE_DT` desde `S_SRV_REQ`.

| Tabla | Descripción |
|---|---|
| `dim_slot_machine_hist_arg` | Historial SCD2 completo (todos los periodos cerrados) |
| `dim_slot_machine_arg` | Snapshot actual (1 fila por máquina) |

Campos clave: `id_slot`, `hall_id`/`hall_name`, `manufacturer`, `theme`, `game_type`, `denomination`, `theoretical_hold`, `progressive`, `machine_cabinet`, `manufacture_year`, `status` (ACTIVO / EN_DEPOSITO / BAJA / INACTIVO), `movement_type` (CONEXION / DESCONEXION / MOD / BAJA / PROGRESIVO), `bank_id`, `commercial_line`.

Lógica notable: lógica de deduplicación para 741 pares duplicados conocidos de auditoría Siebel. Reconciliación detecta máquinas donde el último config de auditoría difiere del registro actual en `S_ASSET` y ajusta `start_date`.

---

### Italia — `gold_products.slots`

Carga: **Incremental**, filtro `<= current_date − 3 días` (retardo regulatorio AAMS).

| Tabla | Descripción |
|---|---|
| `dim_slot_machine_hist_ita` | Historial SCD2 periodos cerrados |
| `dim_slot_machine_ita` | Snapshot actual |

Cubre **3 tipos de máquina**: AWP CN (propias Codere), AWP AC (otras concesionarias), VLT (terminales de lotería).

Campos clave: `id_slot`, `slot_type` (AWP/VLT), `slot_name`, `theme`, `is_multigame`, `num_cycle_games`, `manufacturer`, `max_prize`, `bet_type`, `denomination`, `theoretical_hold`, `hall_id`, `delegation`, `concessionaire`, `start_date`, `end_date`.

Lógica: detección de cambio de config via ventana LAG sobre (manager_tax_code, location_aams_code, model_code).

---

### Uruguay — `gold_products.slots`

Carga: **Incremental**, checkpoint en `start_datetime`, desde 2023-01-01.

| Tabla | Descripción |
|---|---|
| `fact_slot_session_ury` | Sesiones de juego por máquina |

Campos clave: `id_slot`, `hall_id` (7 salas hardcodeadas), `hall_name`, `manufacturer`, `theme`, `denomination`, `theoretical_hold`, `start_datetime`, `end_datetime`, `coin_in`, `coin_out`, `jackpot`, `win` (coin_in − coin_out − jackpot), `num_spin`, `original_currency` (DOLARES / PESOS).

Lógica: sesiones derivadas via `LEAD(FechaHora) OVER (PARTITION BY nro_serie ORDER BY FechaHora)`.

---

## Patrones de lógica de negocio relevantes para la migración

| Patrón | Dónde se usa |
|---|---|
| **SCD2 historia + snapshot actual** | ARG (`dim_slot_machine_hist_arg` + `dim_slot_machine_arg`), ITA |
| **Ventana LAG para detección de cambio de config** | ITA: detecta cuando cambia manager/ubicación/modelo entre lecturas diarias |
| **Ventana LEAD para end_time de sesión** | URY: `LEAD(FechaHora) OVER (PARTITION BY nro_serie)` |
| **Corrección de fechas bogus** | ESP `fact_slot_revenue_esp`: años 2200/5017/7201/2924 corregidos con aritmética INTERVAL |
| **MERGE post-carga multi-sistema** | ESP `dim_punto_de_venta`: base SICCOD, enriquecida con GPS + dirección desde Dynamics CRM |
| **Checkpoint por nombre de fichero** | ESP ICX: checkpoint en fecha del fichero (`contadores_YYYYMMDD.parquet`) |
| **Fact con moneda original** | URY: campo `original_currency` (DOLARES / PESOS) |
| **Retardo regulatorio** | ITA: todos los reads filtrados a `<= current_date − 3` |

---

## Nota sobre la carpeta DVtoQA (España)

Existen 13 jobs en España que simplemente copian las tablas `gold_products.slots.*` con nombres legacy para compatibilidad con reporting en QA:

| Tabla gold | Nombre legacy QA |
|---|---|
| `fact_slot_revenue_esp` | `ingresos_revenue_share_slot_esp` |
| `fact_collection_esp` | `recaudacion_esp` |
| `fact_session_esp` | `sesions_interconexion_esp` |
| `fact_taxes_esp` | `costes_por_local_esp` |
| `fact_swaps_esp` | `canje_maquina` |
| `fact_slot_component_esp` | `kit_componente` |
| `fact_interconnection_esp` | `interconexion_esp` |
| `fact_expiration_esp` | `vencimientos` |
| `fact_inactivity_esp` | `inactividad_locales_esp` |
| `dim_partners_esp` | `locales_esp` |
| `dim_slot_machine_esp` | `detalle_slots_esp` |
| `dim_slot_agreement_esp` | `contratos_revenue_share_slot_esp` |
| `dim_slot_position_esp` | `huecos_local` |

> Estos jobs son simples copias (overwrite) con renombre de columnas. **No es necesario migrarlos a GCP** — los nombres canónicos gold deben ser los definitivos.
