# Online — Analítica de Casino y Apuestas Online

Cubre la actividad online de jugadores en **España, México, Colombia, Panamá, Argentina**.
Fuentes principales: Playtech DER (casino), Dynamics CRM — Codere ID (global) y Dynamics CRM — CABA (Argentina).

**Frameworks:** coexisten dos patrones en el codebase:
- `dbx_library` (moderno, config-driven) — usado en ingesta de Dynamics vía LHF
- `utils/functions_delta` (legacy) — usado en toda la capa de enrichment de `core.master_data`

---

## Proyectos involucrados

| Proyecto Databricks | Rol |
|---|---|
| `core.rep_playtech_online` | Bronze/Silver — ingesta de Playtech DER (MySQL) y GenBet API (~69 tablas) |
| `core.rep_dyn_online` | Bronze/Silver — ingesta de Dynamics CRM via LHF (~55 tablas × 2 instancias) |
| `core.master_data` (carpeta `enrch/` y `gold_products/online`) | Gold — dimensiones y hechos finales del producto Online |

---

## Sistemas fuente

| Sistema | Conexión | Países | Secret key |
|---|---|---|---|
| **Playtech DER** (casino online) | JDBC MySQL | México | `sql-connectionString-playtech-mx-der-mysql` |
| **GenBet API** | HTTP API | México | `genbet-url`, `genbet-url-pass`, `genbet-url-usr` |
| **Dynamics CRM — Codere ID (CDRID)** | SQL Server via LHF | ESP, MEX, COL, PAN, ARG | LHF catalog (`stnd_dynamics.codereid_cdrid_mscrm.*`) |
| **Dynamics CRM — CABA** | SQL Server via LHF | Argentina/Buenos Aires | LHF catalog (`stnd_dynamics.caba_mscrm.*`) |
| **Dynamics CRM — PlaytechMX** | SQL Server via LHF | México (tablas bridge Playtech) | LHF catalog |

**Códigos de fuente** (`source_code`) usados como discriminador en todos los hechos:
- `2` = Codere ID (CDRID / Dynamics global)
- `5` = CABA (Argentina)
- `6` = Playtech MX

---

## Pipeline — visión general

```
Fuentes externas
 ├── Playtech DER (MySQL/JDBC) ─────────────→ bronze_playtech.der.*          (~69 tablas)
 │   └── GenBet API (HTTP) ─────────────────→ bronze_playtech.der.*
 │                                                    │
 │                                                    ▼
 │                                          silver_playtech.coderemex.*       (~69 tablas)
 │                                          stnd_playtech.coderemex.*
 │
 ├── Dynamics CRM — CDRID (LHF) ──────────→ stnd_dynamics.codereid_cdrid_mscrm.*  (~55 tablas)
 ├── Dynamics CRM — CABA (LHF) ───────────→ stnd_dynamics.caba_mscrm.*            (~55 tablas)
 └── Dynamics CRM — PlaytechMX ───────────→ stnd_dynamics.codereid_cdrid_mscrm.playtechmx.*
                                                    │
                                                    ▼
                                    pre_enrch_codata.aadd.*    ← customer_codere_id,
                                    pre_enrch_codata.stg.*        customer_caba, customer_playtech,
                                                                   temp_fact_* (tablas staging intermedias)
                                                    │
                                                    ▼
                                    enrch_products.online.*    ← TABLAS GOLD FINALES
```

---

## Playtech Bronze/Silver — inventario de tablas (~69 tablas)

Patrón: JDBC read desde MySQL `bronze_playtech.der.*` → MERGE a `silver_playtech.coderemex.*` por clave natural.

| Tabla | Campo incremental | Uso de negocio |
|---|---|---|
| `player_account` | `syncdate` | Master de cuentas de jugador |
| `walletgameactionfacts` | `der_update_time` | Transacciones de juego (tabla grande, carga por bloques) |
| `walletactionfacts` | `der_update_time` | Transacciones financieras de wallet |
| `wallethourlystats` | `der_update_time` | Stats horarios de wallet |
| `bonushourlystats` | `der_update_time` | Stats horarios de bonus |
| `basebfhourlystats` | `der_update_time` | Stats horarios de fondo de bonus base |
| `playerloginsessions` | `der_update_time` | Sesiones de login |
| `paymentrequests` | `der_update_time` | Solicitudes de pago |
| `playerpayments` | `der_update_time` | Registros de pago |
| `bonusactions` | `der_update_time` | Concesión y consumo de bonus |
| `games` / `gamelist` | `der_update_time` | Catálogo de juegos |
| `player_decrypted` | `syncdate` | **PII** — identificadores descifrados del jugador |
| `player_personal` | `syncdate` | **PII** — datos personales |
| `playeraccounts` | `der_update_time` | Detalles de cuenta |
| `devices` / `devicecontexts` | `der_update_time` | Datos de dispositivo/canal |
| `casinos` / `sites` | estático | Catálogo de casinos/sitios |
| `currencies` / `currencyrates` | estático | Referencia de divisa |
| `regions` / `provinces` / `countries` | estático | Referencia geográfica |
| `paymentmethods` / `merchants` | estático | Referencia de métodos de pago |

---

## Dynamics CRM Bronze/Silver — inventario de tablas (~55 tablas × 2 instancias)

Ingesta via LHF hacia `stnd_dynamics.{schema}.*`. Tablas clave utilizadas por la capa de enrichment:

| Tabla | Uso |
|---|---|
| `contactbase` | Master de jugadores/clientes |
| `accountbase` | Detalles de cuenta |
| `customeraddressbase` | Dirección/localización |
| `cdr_gamesessionbase` | Sesiones de casino |
| `cdr_gametransactionbase` / `1base` / `2base` / `3base` | Transacciones de juego (repartidas en 3 tablas por volumen) |
| `cdr_bettingactivitybase` | Actividad de apuestas deportivas |
| `cdr_transactionbase` | Transacciones financieras (depósitos, retiradas) |
| `cdr_playerpromotionbase` | Promociones de jugador |
| `cdr_issuedpromobase` / `cdr_deliveredvoucherbase` | Promos emitidas y vales |
| `cdr_userbonusbase` | Bonus de usuario |
| `cdr_logintracebase` | Traza de login |
| `iav_partnerbase` / `iav_sistemabase` | Jerarquía partner/sistema (resuelve país desde nodo) |
| `cdr_gamebase` | Catálogo de juegos (lado Dynamics) |
| `cdr_gameproviderbase` | Catálogo de proveedores de juego |
| `cdr_limitchangesbase` / `cdr_limitchangerequestbase` | Límites de juego responsable |
| `cdr_playermanagerbase` / `cdr_vipmanagerbase` | Asignaciones de manager |
| `stringmapbase` | Lookup de valores codificados (ej. `cdr_gametype` → label) |

---

## Tablas gold finales — `enrch_products.online`

### `dim_customer` — Master de jugadores
Carga: **Incremental MERGE** por `(source_code, contact_id)`. Borrado lógico: jugadores ausentes reciben `client_status = 'Eliminado'`.
Fuentes: CDRID + CABA + Playtech → `pre_enrch_codata.aadd.customer_*` → unificado.

| Campo | Descripción |
|---|---|
| `id_customer` | Clave surrogate (BIGINT, auto-increment) |
| `contact_id` | GUID del contacto en CRM |
| `source_code` | 2=CDRID, 5=CABA, 6=Playtech |
| `first_name`, `lastname`, `lastname2` | Nombre |
| `email`, `phone_mobile` | Contacto |
| `birthdate`, `gender`, `nationality` | Datos demográficos |
| `nif_nie`, `document_type` | Identificación documental |
| `status`, `account_status`, `client_status`, `regulator_player_status` | Múltiples ejes de estado |
| `registration_date`, `last_login_utc_date`, `auto_exclusion_utc_date` | Fechas clave del ciclo de vida |
| `city`, `province`, `residence_country` | Geografía |
| `id_license`, `id_manager`, `id_hall` | FKs a dims de sportbook |
| `daily_deposit_limit`, `monthly_deposit_limit`, `weekly_deposit_limit`, `lost_limit`, `session_time_limit` | Límites de juego responsable |
| `vip_status`, `vip_level`, `vip_manager` | Clasificación VIP |
| `mexos_advertiser`, `mexos_btag`, `mexos_id1..9` | Atribución de marketing México OS |
| `segment`, `scoring_cpr`, `risk_level` | Riesgo y segmentación |
| `deletion_date` | Timestamp de borrado lógico |

Lógica: UNION de 3 fuentes (todos los campos casteados a STRING por compatibilidad de esquema), luego LEFT JOIN a `dim_managers_online`, `dim_license`, `dim_hall`. Registro DESCONOCIDO insertado en `id_customer = 0`.

---

### `dim_casino_games` — Catálogo de juegos de casino
Carga: **Incremental MERGE** por `(source_code, external_id, subprovider_name)`.
Fuentes: Playtech (`games`/`gamelist`) + CABA (`cdr_gamebase`) + CDRID (`cdr_gamebase`) — UNION ALL.

| Campo | Descripción |
|---|---|
| `id_game` | Clave surrogate |
| `game` | Título del juego |
| `game_type` | Inferido: Slots, Ruleta, BlackJack, Bingo, Mesas, Jackpot, etc. |
| `family_name` | Agrupación de familia de juego |
| `game_type_cdon` | Clasificación alternativa (Azar, Ruleta, Mesas, etc.) |
| `id_game_provider` / `src_gameprovider_id` | FK a `dim_casino_gameproviders` |
| `subprovider_name` | Sub-proveedor inferido del nombre (Habanero, Pragmatic, NetEnt, etc.) |
| `rtp` | Return to player % |
| `min_bet`, `lines_number`, `reels_number`, `rows_number` | Mecánicas de juego |
| `is_live_game`, `is_new_game`, `jackpot` | Flags de características |
| `status` / `cod_status` | Activo/Inactivo |
| `source_code` | Origen del registro |

Lógica: para Playtech, el tipo de juego se infiere por patrones LIKE sobre el nombre (`%Slots%`, `%Roulette%`, etc.); para fuentes Dynamics, desde códigos numéricos `cdr_gametype`.

---

### `casino_game_sessions_{country}` — Sesiones de casino por país
Carga: **Incremental MERGE** por `(game_session_dyn_id, src_system_id)`. Checkpoint: `session_start_date_utc`. Widget: `COUNTRY`, `SCHEMA`.
Fuentes: CDRID + CABA `cdr_gamesessionbase`, filtrado por país via jerarquía de nodos.

| Campo | Descripción |
|---|---|
| `game_session_dyn_id` | GUID de sesión en CRM |
| `provider_session_id` | ID de sesión Playtech |
| `contact_dyn_id` | GUID de contacto CRM |
| `game_dyn_id` | GUID del juego |
| `session_start_date_utc` / `session_end_date_utc` | Ventana de sesión |
| `session_duration_minutes` | `ROUND((end − start) / 60, 2)` |
| `balance_initial` / `balance_current` | Saldo al inicio y fin |
| `amount_bet` / `amount_win` | Métricas de apuesta |
| `advice_frequency` | Frecuencia de aviso de juego responsable |
| `duration_max_limit` | Límite regulatorio de tiempo de sesión |
| `id_node`, `id_customer`, `id_license`, `id_hall`, `id_geography` | FKs de dims enriquecidas |

**Lógica clave — cambio de licencia:** para CDRID, si `cdr_licensechangedate IS NOT NULL` y `session.fecha < changedate`, usa `cdr_oldplayernodeid` (país anterior); si no, usa `cdr_playernodeid`. Asigna correctamente el historial del jugador al país correcto cuando cambió de jurisdicción.

---

### `fact_online_casino_game_transactions_{country}` — Transacciones de juego
Carga: **Incremental MERGE** por `(transaction_id, source_code)`. Widget: `COUNTRY` (ALL/ESP/MEX/COL/PAN/ARG).
Fuentes: tablas staging por país (`pre_enrch_codata.stg.temp_fact_online_casino_game_transaction_*`) en UNION.

Mapeo fuente → país:
- ESP → España + Codere ID ESP
- MEX → Playtech MX + Codere ID MEX
- COL → Colombia + Codere ID COL
- PAN → Panamá + Codere ID PAN
- ARG → CABA únicamente

---

### `fact_deposits_transactions` — Transacciones de depósito
Carga: **Incremental MERGE** por `(source_code, id_deposit_dyn)`. Checkpoint: `modification_date_utc`. Carga completa desde 2021-01-01.
Fuentes: CABA aux + CDRID aux + Playtech MX aux → `UNION BY NAME`.

Estrategia de checkpoint: `START_DATE` = máximo del checkpoint anterior entre las 3 tablas aux; `END_DATE` = máximo actual entre las 3.

---

### `fact_withdraws_transactions` — Transacciones de retirada
Mismo patrón que depósitos. Incluye un 4º paso (`postprocess_campos_calculados`) que añade campos calculados al union final.

---

### Otras tablas gold online

| Tabla | Fuente | Descripción |
|---|---|---|
| `fact_casino_bonus_transactions_{country}` | Dynamics `cdr_userbonusbase` | Actividad de bonus por país |
| `fact_login_activity_{country}` | Dynamics `cdr_logintracebase` | Eventos de login por país |
| `fact_customer_balances_online` | Wallet Playtech + CDR | Saldos de wallet online (multi-paso: ranges → union → final) |
| `fact_customer_balances_online_bgt` | Wallet BGT-specific | Saldos canal BGT |
| `dim_casino_gameproviders` | `cdr_gameproviderbase` | Catálogo de proveedores |
| `dim_sports` | CRM sports catalogue | Catálogo de deportes (online) |
| `dim_bet_feed` | CRM | Fuentes de apuesta/canal |
| `dim_deposit_method` | CRM | Métodos de depósito |
| `dim_withdraw_method` | CRM | Métodos de retirada |
| `dim_payment_provider` | CRM | Proveedores de pago |
| `dim_managers_online` | CRM `cdr_playermanagerbase` | Account managers online |
| `dim_customer_mexos` | Dynamics MEX OS | Clientes específicos de México OS |

---

## Dependencias

```
stnd_playtech.coderemex.games/gamelist
stnd_dynamics.*.cdr_gamebase
    └──→ dim_casino_games

stnd_dynamics.*.cdr_gameproviderbase
    └──→ dim_casino_gameproviders  (input a dim_casino_games)

pre_enrch_codata.aadd.customer_codere_id
pre_enrch_codata.aadd.customer_caba
pre_enrch_codata.aadd.customer_playtech
    └──→ dim_customer

stnd_dynamics.*.cdr_gamesessionbase + contactbase + partnerbase
    └──→ casino_game_sessions_{country}

pre_enrch_codata.stg.temp_fact_online_casino_game_transaction_*
    └──→ fact_online_casino_game_transactions_{country}

pre_enrch_codata.stg.temp_fact_deposits_caba/cdrid/playtech
    └──→ fact_deposits_transactions

pre_enrch_codata.stg.temp_fact_withdraws_*
    └──→ fact_withdraws_transactions
```

---

## Patrones de lógica de negocio relevantes para la migración

| Patrón | Detalle |
|---|---|
| **Cambio de licencia (license change split)** | Sesiones/transacciones CDRID: si `session.fecha < cdr_licensechangedate` → usa nodo antiguo; si no, usa nodo actual. Asigna el historial del jugador al país correcto cuando cambió de jurisdicción |
| **Filtro de país por nodo** | CDRID es global (todos los países en una BD); se filtra uniendo a `active_nodes_bgt` + `root_active_nodes_bgt` + `nodes_root_countries_calendar` para aislar registros por país |
| **UNION de 3 fuentes** | Todos los hechos: CABA + CDRID + Playtech MX unidos con `unionByName(allowMissingColumns=True)`, discriminados por `source_code` |
| **Registro DESCONOCIDO sentinel** | `id_customer = 0`, `id_game = 0` etc. insertados tras la primera carga para referencias FK no resolubles |
| **Borrado lógico en `dim_customer`** | Jugadores presentes en gold pero ausentes de todas las fuentes reciben `deletion_date = NOW()`, `client_status = 'Eliminado'` |
| **Inferencia de tipo de juego** | Playtech no tiene campo de tipo de juego estructurado — se infiere desde el nombre del juego con patrones CASE WHEN LIKE anidados |
| **Capa pre-enrichment** | `pre_enrch_codata.aadd.*` y `pre_enrch_codata.stg.*` actúan como workspace entre silver y gold; las tablas intermedias no son productos finales |
| **Checkpoint cruzado de fuentes** | Depósitos/retiradas: checkpoint = máximo de `modification_date_utc` entre las 3 tablas aux |

---

## Observaciones para la migración

- **La lógica de nodo/país es la más compleja** del pipeline — requiere 3 tablas de lookup (`active_nodes_bgt`, `root_active_nodes_bgt`, `nodes_root_countries_calendar`) perfectamente sincronizadas. Deben replicarse íntegramente en BigQuery.
- **El cambio de licencia** es una regla de negocio no obvia que debe preservarse exactamente — un jugador que cambió de país debe tener su historial correctamente partido por fecha.
- **Tablas PII** en Playtech: `player_decrypted` y `player_personal` requieren tratamiento especial en GCP (cifrado a nivel de columna o separación en dataset restringido).
- **CDRID es global**: una sola instancia de Dynamics CRM contiene datos de todos los países. El filtrado por país se hace en tiempo de procesamiento, no en origen.
