# Retail — Analítica de Apuestas Deportivas en Tienda

Cubre las operaciones de **apuestas deportivas en tienda** (retail/presencial) de Codere para los mercados de España (Madrid, Valencia, Victoria) y terminales internacionales (Viena).
También incorpora datos de **gestión de salas y máquinas de juego** (Siebel + Wigos) para Panamá y Argentina.

Es el producto más complejo de la plataforma: ~240 jobs de ingesta solo para BGT, más staging de 30+ tablas intermedias y gold con 20+ tablas de dimensiones y facts.

**Frameworks:** `utils/functions_delta` (BGT bronze/silver + core.master_data) y `dbx_library` (Siebel retail, Wigos).

---

## Proyectos involucrados

| Proyecto Databricks | Rol |
|---|---|
| `core.rep_bgt` | Bronze + Silver de las 4 licencias BGT (Madrid, Valencia, Victoria, Viena) |
| `core.rep_siebel_retail` | Bronze de 15 tablas Siebel para 3 países (PAN, ESP, ARG) via LHF |
| `core.rep_wigos` | Bronze + Silver de Wigos para 2 países (PAN, ARG) |
| `core.master_data` | Silver staging, enrichment y gold sportbook de todas las fuentes anteriores |

---

## Sistemas fuente

| Sistema | Países | Tipo de conexión | Notas |
|---|---|---|---|
| **BGT Madrid** (5 DBs) | ESP | SQL Server JDBC | BettingService, PaymentService, BonusService, UserService, BonusVouchers |
| **BGT Valencia** (5 DBs) | ESP | SQL Server JDBC | Mismos DBs que Madrid |
| **BGT Victoria** (5 DBs) | ESP | SQL Server JDBC | Mismos DBs que Madrid/Valencia |
| **BGT Viena** | COL / otros | SQL Server vía Stored Procedure | SP `CODERE.sp_GetCubeData_V7` en DB `OLAP_P_CONSOLIDATED_CODERE` |
| **Siebel Retail** | PAN, ESP, ARG | **LHF** (Lakehouse Federation) | 15 tablas; catálogos LHF separados por país |
| **Wigos** | PAN, ARG | SQL Server JDBC per-site | IPs dinámicas leídas de tabla `sites`; fallback a `servidor_espejo` |

### Secretos de conexión (todos en Azure Key Vault via `dbx-core-sc`)

```
BGT Madrid:    sql-connectionString-bgt-madrid-BettingService
               sql-connectionString-bgt-madrid-PaymentService
               sql-connectionString-bgt-madrid-BonusService
               sql-connectionString-bgt-madrid-UserService
               sql-connectionString-bgt-madrid-BonusVouchers
BGT Valencia:  sql-connectionString-bgt-valencia-{ServiceName}    (mismo patrón)
BGT Victoria:  sql-connectionString-bgt-victoria-{ServiceName}    (mismo patrón)
BGT Viena:     sql-connectionString-bgt-viena-codere
Wigos PAN:     sql-connectionString-wigos-pan-sala-db             (+ usuario/password separados)
Wigos ARG:     sql-connectionString-wigos-arg-sala-db
```

> **Migración a GCP:** todos estos secretos deben migrar a GCP Secret Manager. Ninguna credencial está hardcodeada en el código.

---

## Pipeline completo

```
Fuentes externas
  ├── BGT Madrid   (SQL Server — 5 DBs) ──┐
  ├── BGT Valencia (SQL Server — 5 DBs) ──┤  Update_Log incremental
  ├── BGT Victoria (SQL Server — 5 DBs) ──┤  Block-based full load
  ├── BGT Viena    (SQL Server — SP) ──────┘
  ├── Siebel PAN / ESP / ARG  (LHF) ───────────  LAST_UPD checkpoint
  └── Wigos PAN / ARG (SQL Server per-site) ────  MAX(ps_started) checkpoint

              │
              ▼
BRONZE  (core.rep_bgt / core.rep_siebel_retail / core.rep_wigos)
  bronze_bgt_{madrid|valencia|victoria}.{site}_{service}.*
  bronze_bgt_viena.codere.facttradereportdata          ← APPEND (no MERGE)
  bronze_siebel.{framework_pan|psieapesp|psieaparg}.*
  bronze_wigos.wgdb_{pan|arg}.{account|play_sessions|terminals}

              │
              ▼
SILVER  (core.rep_bgt / core.rep_wigos)
  silver_bgt_{madrid|valencia|victoria}.{site}_{service}.*
  silver_bgt_viena.codere.*
  silver_wigos.wgdb_{pan|arg}.*

              │
              ▼
SILVER STAGING  (core.master_data → silver_staging.bgt)
  ├── active_nodes_bgt               ← jerarquía de nodos BGT (child → root)
  ├── root_active_nodes_bgt          ← nodos raíz: flag is_node_online / is_node_sportbook
  ├── nodes_root_countries_calendar  ← mapeo nodo-raíz → país + calendario
  ├── bgt_sport_bet_ticket_{madrid|valencia|victoria}    ← 11 pasos de transformación
  ├── bgt_sport_bet_tickets_paid_{madrid|valencia|victoria}
  ├── bgt_sport_bet_tickets_resolved_{madrid|valencia|victoria}
  ├── bgt_sport_bet_tickets_expired_{madrid|valencia|victoria}
  ├── bgt_sports_bet_leg_tickets_{madrid|valencia|victoria}
  ├── bgt_sports_bet_leg_transactions_{madrid|valencia|victoria}
  ├── bgt_sports_bet_transactions_{madrid|valencia|victoria}   ← multi-step
  ├── bgt_sports_shop_{madrid|valencia|victoria}               ← multi-step
  └── mapping_bgt_genbet_{games|leagues|locations|sports|events|results}

              │
              ▼
ENRICHMENT  (core.master_data → enrch_products.sportbook + corporate)
  ├── dim_nodes         ← registro central de nodos; splits por tipo de nodo
  ├── dim_hall          ← salas (enrch_products.corporate.dim_hall)
  ├── dim_terminals     ← terminales físicos
  ├── dim_customercard  ← tarjetas de fidelización
  ├── dim_promotion     ← promociones activas
  ├── dim_ris_users     ← usuarios RIS
  └── dim_license, dim_partnership, dim_thirdparties, dim_geography, dim_systems

              │
              ▼
GOLD  (core.master_data → enrch_products.sportbook / gold_products.sportbook)
  Facts:
  ├── fact_sports_shop_transactions_{country}   ← transacciones de caja por país
  ├── fact_sports_bet_tickets_{country}         ← tickets de apuesta (estado completo)
  ├── fact_sports_bet_transactions              ← transacciones de apuesta
  ├── fact_sports_bet_leg_transactions          ← patas individuales de apuesta
  ├── fact_sports_shop_hall_transactions        ← transacciones a nivel de sala
  ├── fact_sports_shop_ticket_transactions      ← transacciones de ticket en tienda
  ├── fact_deposit_draws                        ← movimientos de depósito/reintegro
  ├── fact_withdraw_taxs                        ← retenciones fiscales
  ├── fact_customercard_balances (+ranges)      ← saldos de tarjeta cliente
  └── fact_terminal_balances (+ranges)          ← saldos de terminal
  Dims adicionales gold:
  ├── dim_country, dim_events, dim_events_results, dim_games, dim_league
  ├── dim_sports, dim_sports_event, dim_group_country, dim_group_market
  ├── dim_group_market_event, dim_results, dim_systems, dim_thirdparties
  └── (statics) dim_arc_bet, dim_bet_classification, dim_bet_status,
      dim_bet_type_leg, dim_improve_bet_prize, dim_parlay_bet, dim_payback_bet,
      dim_range_amount_placed_bet, dim_type_of_bet, dim_type_leg
```

---

## Patrones de ingesta

### BGT Madrid / Valencia / Victoria — Incremental (Update_Log)

Cada tabla lee `dbo.Update_Log_Notifications` + `dbo.Update_Log` para obtener los IDs de registros modificados desde el último checkpoint:

```python
# Pseudocódigo del patrón
last_increment_id = config.load_checkpoint(key="bt_BetTicketsId")
changed_ids = spark.sql("""
    SELECT n.NotifRecordId FROM dbo.Update_Log_Notifications n
    JOIN dbo.Update_Log l ON n.NotifLogId = l.LogId
    WHERE l.IncrementId > {last_increment_id}
""")
df = spark.sql(f"SELECT * FROM dbo.BetTickets WHERE bt_BetTicketsId IN (...)")
```

Checkpoint: `LastLoadedIncrementId` en tabla `config.load_checkpoint`.

### BGT Madrid / Valencia / Victoria — Full (Block-based)

Para tables grandes, la carga full se divide en rangos de IDs via `generate_id_ranges.py`:

```python
id_ranges = generate_id_ranges(min_id, max_id, block_size)
for (start, end) in id_ranges:
    df = spark.sql(f"SELECT * FROM dbo.BetTickets WHERE bt_BetTicketsId BETWEEN {start} AND {end}")
    write_to_bronze(df, mode="append")
```

### BGT Viena — Stored Procedure (APPEND)

Viena usa un SP en lugar de lectura directa de tablas. Escribe en modo APPEND (no MERGE):

```python
# Incremental: widget ETL_LASTCHANGE
df = spark.sql("EXEC CODERE.sp_GetCubeData_V7 @DateFrom=..., @ETL_LastChange=...")
df.write.format("delta").mode("append").save(target)
# Checkpoint: campo etl_lastchange
```

> **Impacto en migración:** en GCP no existirá el SP original. Será necesario o bien replicar la lógica del SP en SQL/PySpark, o bien acceder a las tablas base que el SP consultaba.

### Siebel Retail — LHF (Lakehouse Federation)

Las 15 tablas Siebel se leen via LHF sin pasar datos por bronze primero:

```python
# Ejemplo para España
source = f"pr_lhf_siebel_esp.psieapesp.s_asset"
df = spark.sql(f"SELECT * FROM {source} WHERE LAST_UPD > '{checkpoint}'")
df.write.format("delta").mode("merge").save(target)
```

Catálogos LHF por país:
- PAN: `dv_lhf_siebel_pan_psieappan`
- ESP: `pr_lhf_siebel_esp`
- ARG: `pr_lhf_siebel_arg`

Target por país: `bronze_siebel.{framework_pan|psieapesp|psieaparg}.{tabla}`

> **Impacto en migración:** LHF es una característica Databricks que expone Siebel como catálogo virtual. En GCP no existe. Alternativas: JDBC directo desde Dataproc, o replicar Siebel a Cloud SQL/BigQuery previamente.

### Wigos — Per-site JDBC con IPs dinámicas

```python
# IPs leídas de tabla de configuración, no hardcodeadas
sites = spark.sql("SELECT * FROM silver_wigos.config.sites WHERE Habilitado=1")
for site in sites:
    conn = jdbc(host=site.ip_servidor, fallback=site.servidor_espejo, ...)
    df = spark.sql(f"SELECT * FROM play_sessions WHERE ps_started > '{checkpoint}'")
    # Dedup: ROW_NUMBER() OVER (PARTITION BY pk ORDER BY ps_timestamp DESC)
    df.write.format("delta").mode("merge")
```

Checkpoint: `MAX(ps_started)` por site.

---

## Silver Staging — BGT Bet Tickets (11 pasos)

El notebook `bgt_sport_bet_ticket.py` ejecuta 11 pasos intermedios (tablas auxiliares en `silver_staging.etl`):

| Paso | Tabla auxiliar | Qué calcula |
|---|---|---|
| 1 | `first_step` | JOIN BetTickets + Bets + active_nodes_bgt; campos básicos del ticket |
| 2 | `initial_table` | Añade info de bonus/voucher generado (btboi) |
| 3 | `bank_legs` | Cuenta bank legs distintos por ticket |
| 4 | `num_lineas` | Número de líneas combinatorias por tipo de pata (13004/13008/13032 vs 12998-13128 vs 13256) |
| 5 | `is_payback` | Flag: el ticket tiene resultado payback (br_IsPaybackResult=true) |
| 6 | `is_free_bet` | Flag + BonusId + VoucherCode para freebets (BonusType IN 1,2,7,11) |
| 7 | `fecha_resolucion` | Fecha de resolución UTC/local/jornadaNegocio desde PaymentService.Transactions |
| 8 | `mejora_tu_premio` | Flag: ticket involucra la promo "Mejora tu premio" (BonusType=6) |
| 9 | `sports_ticket` | ID de deporte principal; NumberSports (si >1, deporte = -2) |
| 10 | `selecciones_ticket` | Nº de selecciones live / not-live / total; clasificación (1=presencial, 2=live, 3=mixto) |
| 11 | `pago_ticket` | Fecha y nodo de pago del ticket (BetTicketTransactions con pago > 0) |
|  | `nodo_reasignado` | Nodo de cobro real (t_NodesNr2 vs t_NodesNr1 de PaymentService.Transactions) |
|  | `multiplicador` | Cuota inicial y de resolución (via betresults, lógica diferente según be_X/Y/NumberOfWays) |
|  | `final` | JOIN de todos los pasos → tabla staging lista para enrch |

---

## Tablas Gold principales

### `fact_sports_shop_transactions_{country}` — Transacciones de caja

**Granularidad:** hora × nodo × producto × subproducto × nodo reasignado × cdrid × siebel_id  
**Carga:** Incremental MERGE; checkpoint en `MAX(transactions_creation_date)`.  
**Países:** ESP (Madrid + Victoria + Valencia UNION), PAN, COL, MEX.

**Métricas (todas en EUR, centavos /100):**

| Métrica | Descripción |
|---|---|
| `cashin_sst` / `cashout_sst` | Efectivo entrada/salida SST |
| `cashpayout_valueticketcard` | Pago ticket por tarjeta |
| `cashpayout_customercard` | Pago cuenta cliente |
| `io_vouchers` / `io_vouchers_debit` / `io_vouchers_credit` | Vouchers (Panamá) |
| `topup_customercard_terminal` / `_till` | Recarga tarjeta cliente en terminal/caja |
| `payout_valuecashticket` | Premio efectivo en ticket |
| `issuevoucher` | Emisión de voucher |
| `discharge_cash` / `load_cash` | Descarga/carga de efectivo |
| `terminal2shopsafe` / `shopsafe2terminal` | Movimientos caja → safe |
| `cashpayout_voucher` / `expired_valuetickets` | Pagos y expiración de vouchers |
| `balance2cash` / `cash2balance` | Movimientos balance ↔ efectivo |
| `balance2cash_oline` / `cash2balance_online` | Balance online ↔ efectivo |
| `balance2cashcard` / `expired_customercard` | Balance tarjeta y expiración |
| `rebook_customercard2online_balancecontainer` | Rejuego tarjeta → balance online |
| `balance_terminal2customercard` | Balance terminal → tarjeta |
| `redemption` | Canje |
| `cash_deposits` | Depósitos en efectivo |
| `cashin_customercard` / `cashout_customercard` | Caja cuenta cliente |
| `jackpot` | Jackpots |
| `balance2thirdparty_clearing_customercard` | Compensación terceros tarjeta |
| `customercard_balance2online_balancecontainer` | Balance tarjeta → container online |

**Dimensiones de tiempo:**
- `transactions_creation_date` (UTC, truncado a hora)
- `transactions_local_business_creation_date` (local de negocio)
- `transactions_local_creation_date` (local natural)
- `transactions_local_creation_date_hour` (entero YYYYMMDDHHH)

**Lógica notable:**
- Split por `taxes_withdraw IS NULL / NOT NULL`: las filas con retención fiscal aplican lógica de `bgt_ref_nodes_id` para reasignar nodo en Victoria/Valencia.
- Filtro de país vía `active_nodes_bgt → nodes_root_countries_calendar` (no hay campo `cod_country` en la tabla fuente).
- Para ESP: UNION de los 3 sitios (Madrid + Victoria + Valencia); para otros países: solo Madrid.

---

### `fact_sports_bet_tickets_{country}` — Tickets de apuesta

**Granularidad:** 1 fila por ticket de apuesta (`bet_ticket_id + src_system_id`).  
**Carga:** 5 fases — INSERT nuevos + UPDATE pagados/resueltos/expirados (4 checkpoints independientes).  
**Fuentes:** bgt_sport_bet_ticket_{madrid|valencia|victoria} + playtech (solo si SCHEMA=online).

**Campos principales del ticket:**

| Campo | Descripción |
|---|---|
| `bet_ticket_id` | ID único del ticket |
| `src_system_id` | Sistema BGT (1-3 Madrid, 4-6 Valencia, 7-12 Victoria, 13 Playtech) |
| `bgt_nodes_id` | Nodo donde se colocó la apuesta |
| `bet_ticket_stake` | Importe apostado (EUR) |
| `bet_ticket_won_amount` | Importe ganado |
| `bet_ticket_storno_amount` | Importe anulado |
| `initial_odd` / `settlement_odd` | Cuota inicial y de resolución |
| `is_freebet` | Flag apuesta gratuita |
| `is_payback` | Flag apuesta con devolución |
| `has_improve_bet_prize` | Flag "Mejora tu premio" |
| `id_bet_clasification` | Tipo: 1=presencial, 2=live, 3=mixto |
| `bet_ticket_number_sports` | Nº deportes en el ticket |
| `bet_ticket_number_live` / `_not_live` | Selecciones live vs no-live |
| `bet_ticket_number_selections` / `_lines` | Total selecciones y líneas combinatorias |
| `bet_ticket_creation_date` | Fecha creación (UTC) |
| `bet_ticket_paidout_creation_date` | Fecha pago |
| `bet_ticket_settled_creation_date` | Fecha resolución |
| `bet_ticket_expirated_date` | Fecha expiración |
| `bonus_id` / `voucher_code` | Bonus/voucher asociado |
| `id_node` | FK a dim_nodes |
| `bet_ticket_status` | Estado del ticket (3001=anulado, etc.) |

---

### `dim_nodes` — Registro central de nodos BGT

**Granularidad:** 1 fila por nodo BGT (`nodes_id + system_id`).  
**Carga:** Full overwrite + MERGE para terminales ficticios de sala.  
**Fuentes:** active_nodes_bgt (BGT) UNION playtech_actives_nodes_mx.

**Tipos de nodo y su enriquecimiento:**

| Tipo de nodo | Código | Enriquecimiento |
|---|---|---|
| `Online` | 10111 + is_node_online=1 | dim_customer (id_customer, id_hall), dim_customercard |
| `OnlineUsers` | Playtech | dim_customer, dim_customercard, dim_hall |
| `CustomerCards` | 10111 + is_node_online=0 | dim_customercard (id_customercard), dim_customer por card_number |
| `BalanceContainer` / `CCBalanceContainer` | — | dim_hall (por node_root_bgt_id) |
| `Rebook` | — | dim_hall (hall_type='Sala-Rejuego') |
| `SST` | 10112 | dim_terminals (id_terminal) |
| `TILL` | 10115 | dim_terminals |
| `TAC` | 10114 | dim_terminals |
| `TPP` | 10118 | dim_terminals |
| Resto | otros | dim_terminals |

**Campos FK en dim_nodes:**

| Campo | FK destino |
|---|---|
| `id_node` | PK (IDENTITY BIGINT) |
| `id_license` | dim_license.id_license |
| `id_customer` | dim_customer.id_customer (Online) |
| `id_customercard` | dim_customercard.id_customercard |
| `id_hall` | dim_hall.id_hall |
| `id_terminal` | dim_terminals.id_terminal |
| `id_partnership` | dim_partnership.id_partnership (via dim_hall) |
| `id_geography` | dim_geography.id_geography (via dim_hall) |
| `id_thirdparties` | dim_thirdparties.id_thirdparties (via dim_partnership) |

Anotaciones por nodo (`cod_annotations`, `annotations_description`) desde `umparameterdefinitions` / `umparametervalues` / `dictionaryentries` de cada sitio (Madrid/Valencia/Victoria) — columna `p_Key = 'ticketview.ticket.NodeAnnotation'` con formato `CAT{cat|desc}`.

---

## Siebel Retail — tablas ingestadas

15 tablas leídas vía LHF para los 3 países (PAN, ESP, ARG):

| Tabla Siebel | Descripción |
|---|---|
| `cx_asset_audit` | Historial de cambios en máquinas |
| `maestroSalas01` | Maestro de salas |
| `s_addr_per` | Direcciones de personas/orgs |
| `s_asset` | Máquinas/activos instalados |
| `s_asset_audit` | Auditoría de activos |
| `s_asset_x` | Extensión de activos |
| `s_contact` | Contactos (titulares, empleados) |
| `s_contact_x` | Extensión de contactos |
| `s_lst_of_val` | Listas de valores (catálogos) |
| `s_org_ext` | Organizaciones externas (socios, salas) |
| `s_org_ext_x` | Extensión de organizaciones |
| `s_prod_int` | Productos internos (modelos de máquina) |
| `s_prod_int_x` | Extensión de productos |
| `s_srv_req` | Solicitudes de servicio (movimientos, incidencias) |
| `s_user` | Usuarios de Siebel |

**PK default:** `ROW_ID` | **Checkpoint default:** `LAST_UPD` (timestamp)

---

## Wigos — tablas ingestadas

3 tablas activas para PAN y ARG:

| Tabla Wigos | Descripción |
|---|---|
| `account` | Cuentas de jugador |
| `play_sessions` | Sesiones de juego por máquina/sala |
| `terminals` | Terminales de juego |

**Lógica de deduplicación:** `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY ps_timestamp DESC) = 1` — retiene el registro más reciente si hay duplicados por site.

---

## Dimensiones y Facts gold completas

### Dimensiones (enrch_products.sportbook + gold_products.sportbook)

| Tabla | Descripción |
|---|---|
| `dim_nodes` | Nodos BGT con FKs a todas las dims |
| `dim_hall` | Salas (corporate schema) |
| `dim_terminals` | Terminales físicos de tienda |
| `dim_customercard` | Tarjetas de fidelización |
| `dim_promotion` | Promociones activas |
| `dim_ris_users` | Usuarios de sistema RIS |
| `dim_license` | Licencias (partners/concesionarios) |
| `dim_partnership` | Sociedades |
| `dim_thirdparties` | Socios terceros |
| `dim_geography` | Geografía |
| `dim_systems` | Sistemas fuente |
| `dim_country` | Países |
| `dim_events` | Eventos deportivos |
| `dim_events_results` | Resultados de eventos |
| `dim_games` | Juegos |
| `dim_league` | Ligas |
| `dim_sports` | Deportes |
| `dim_sports_event` | Eventos de deporte |
| `dim_group_country` | Grupos de países |
| `dim_group_market` | Grupos de mercado |
| `dim_group_market_event` | Eventos de grupos de mercado |
| `dim_results` | Resultados de apuesta |

**Dimensiones estáticas** (catálogos de tipo de apuesta):

| Tabla | Descripción |
|---|---|
| `dim_arc_bet` | Tipos de apuesta arco |
| `dim_bet_classification` | Clasificación de apuesta (live/presencial/mixto) |
| `dim_bet_status` | Estados de apuesta |
| `dim_bet_type_leg` | Tipos de pata de apuesta |
| `dim_improve_bet_prize` | "Mejora tu premio" |
| `dim_parlay_bet` | Apuestas en sistema/parlay |
| `dim_payback_bet` | Apuestas con devolución |
| `dim_range_amount_placed_bet` | Rangos de importe apostado |
| `dim_type_of_bet` | Tipos de apuesta |
| `dim_type_leg` | Tipos de pata |

### Facts gold

| Tabla | Granularidad | Métricas clave |
|---|---|---|
| `fact_sports_shop_transactions_{country}` | Hora × nodo × producto | ~45 métricas de caja (cash, vouchers, balance, jackpots) |
| `fact_sports_bet_tickets_{country}` | 1 fila por ticket | stake, won_amount, cuotas, freebets, estado del ticket |
| `fact_sports_bet_transactions` | 1 fila por transacción de apuesta | importe, tipo transacción |
| `fact_sports_bet_leg_transactions` | 1 fila por pata | cuota, resultado, deporte |
| `fact_sports_shop_hall_transactions` | Sala × día | totales de caja a nivel sala |
| `fact_sports_shop_ticket_transactions` | Ticket × transacción de tienda | movimientos de ticket en caja |
| `fact_deposit_draws` | Movimiento de depósito | importe, nodo, fecha |
| `fact_withdraw_taxs` | Retención fiscal | base imponible, retención, nodo |
| `fact_customercard_balances` | Tarjeta × día | saldo de tarjeta cliente |
| `fact_customercard_balances_ranges` | Tarjeta × rango | distribución de saldos |
| `fact_terminal_balances` | Terminal × día | saldo de terminal |
| `fact_terminal_balances_ranges` | Terminal × rango | distribución de saldos de terminal |

---

## Patrones de lógica de negocio relevantes para la migración

| Patrón | Dónde se usa | Impacto en GCP |
|---|---|---|
| **Update_Log incremental** | BGT Madrid/Valencia/Victoria | Patrón JDBC replicable; requiere acceso a `dbo.Update_Log` y `Update_Log_Notifications` |
| **Block-based full load** | BGT Madrid/Valencia/Victoria tablas grandes | Lógica Python portable; `generate_id_ranges.py` → equivalente en Dataproc |
| **Stored Procedure** | BGT Viena (`sp_GetCubeData_V7`) | El SP no existe en GCP; hay que replicar su lógica o acceder a las tablas base |
| **APPEND (no MERGE)** | BGT Viena `facttradereportdata` | Diferente de los otros sites; el checkpoint usa `etl_lastchange` en vez de `Update_Log` |
| **LHF (Lakehouse Federation)** | Siebel Retail PAN/ESP/ARG | No existe en GCP; sustituir por JDBC directo desde Dataproc o replicación previa |
| **IPs dinámicas por site** | Wigos | Las IPs se leen de tabla de config; en GCP necesitan Cloud SQL o secrets mapping |
| **Filtro país via jerarquía de nodos** | Todos los facts sportbook | `bgt_nodes_id → active_nodes_bgt → root_active_nodes_bgt → nodes_root_countries_calendar` — lógica SQL portable |
| **Split online/sportbook** | `fact_sports_bet_tickets` via `is_node_online` | Mismo notebook escribe tanto en schema `online` como en `sportbook` según parámetro |
| **11-step staging pipeline** | `bgt_sport_bet_ticket` | Tablas aux en schema `etl`; equivalente en BigQuery serían tablas temporales o CTEs materializadas |
| **4 checkpoints independientes** | `fact_sports_bet_tickets` | creation, paidout, settled, expired — cada uno con su propio checkpoint; importante preservar todos en GCP |
| **Anotaciones de nodo desde UserService** | `dim_nodes` | Lee `umparameterdefinitions`/`dictionaryentries` de Madrid/Valencia/Victoria para enriquecer nodos |

---

## Estimación de jobs y volumen

| Componente | Jobs estimados |
|---|---|
| BGT bronze (3 sitios × ~16 tablas × 2 modos) | ~96 |
| BGT silver (3 sitios × ~16 tablas) | ~48 |
| BGT Viena bronze+silver | ~30 |
| Siebel bronze (3 países × 15 tablas) | ~45 |
| Wigos bronze+silver (2 países × 3 tablas) | ~12 |
| Silver staging (core.master_data) | ~30 |
| Enrichment dims | ~12 |
| Gold facts | ~20+ |
| **Total estimado Retail** | **~300+ jobs** |
