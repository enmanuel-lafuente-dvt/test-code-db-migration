# Mapeo de Dimensiones: LHF → Databricks (ACTUALIZADO)

> Generado desde `orchestrator_migrations.py` (30 tablas migradas).
> Cada seccion cruza el `COLUMN_MAPPING` real del script de migracion contra el schema del incremental en `src/python/gold_products/dim/`.

## Leyenda

| Simbolo | Significado |
|---|---|
| ✅ | Campo presente en ambos (migracion + incremental) |
| ➕ | EXTRA: campo en migracion pero NO en incremental |
| ➖ | FALTANTE: campo en incremental pero NO en migracion |
| ⚠️ | Tipo de dato diferente entre migracion e incremental |

---

## Indice de Tablas

| # | Origen LHF | Destino Migracion | Schema | Incremental |
|---|-----------|-------------------|--------|-------------|
| 1 | `dimensiones.geografia` | `dim_geography` | sportbook | `dim_geography.py` |
| 2 | `dimensiones.partner` | `dim_license` | sportbook | `dim_license.py` |
| 3 | `dimensiones.sala` | `dim_hall` | sportbook | `dim_hall.py` |
| 4 | `dimensiones.sistema` | `dim_systems` | sportbook | `dim_systems.py` |
| 5 | `dimensiones.terminal` | `dim_terminals` | sportbook | `dim_terminals.py` |
| 6 | `dimensiones.Contacto` | `dim_customer` | online | `dim_customer.py` + `dim_customer_dates.py` |
| 7 | `dimensiones.gestoronline` | `dim_managers_online` | online | `dim_managers_online.py` |
| 8 | `dimensiones.juegosslots` | `dim_casino_games` | online | `dim_casino_games.py` |
| 9 | `dimensiones.MedioDeposito` | `dim_deposit_method` | online | `dim_deposit_method.py` |
| 10 | `dimensiones.Producto` | `dim_bet_feed` | online | `dim_bet_feed.py` |
| 11 | `dimensiones.ProveedorDinero` | `dim_payment_provider` | online | `dim_payment_provider.py` |
| 12 | `dimensiones.ProveedorSlots` | `dim_casino_game_providers` | online | `dim_casino_gameproviders.py` |
| 13 | `dimensiones.sociedad` | `dim_partnership` | sportbook | `dim_partnership.py` |
| 14 | `dimensiones.socio` | `dim_thirdparties` | sportbook | `dim_thirdparties.py` |
| 15 | `dimensiones.nodos` | `dim_nodes` | sportbook | `dim_nodes.py` |
| 16 | `dimensiones.estadocobrodeposito` | `dim_transaction_status` | statics | `dim_transaction_status.py` |
| 17 | `dimensiones.dispositivoonline` | `dim_online_device` | statics | `dim_online_device.py` |
| 18 | `dimensiones.promocion` | `dim_promotion` | sportbook | `dim_promotion.py` |
| 19 | `dimensiones.tarjeta` | `dim_customercard` | sportbook | `dim_customercard.py` |
| 20 | `stg.segmentostraderssalas` | `segment_traders_hall` | sportbook | *(sin incremental)* |
| 21 | `dimensiones.games` | `dim_games` | sportbook | `dim_games.py` |
| 22 | `dimensiones.grupomercado` | `dim_group_market` | sportbook | `dim_group_market.py` |
| 23 | `dimensiones.resultados` | `dim_results` | sportbook | `dim_results.py` |
| 24 | `dimensiones.ligas` | `dim_league` | sportbook | `dim_league.py` |
| 25 | `dimensiones.deportes` | `dim_sports` | sportbook | `dim_sports.py` |
| 26 | `dimensiones.deportes_eventos` | `dim_sports_event` | sportbook | `dim_sports_event.py` |
| 27 | `dimensiones.eventos_resultados` | `dim_events_results` | sportbook | `dim_events_results.py` |
| 28 | `dimensiones.eventos` | `dim_events` | sportbook | `dim_events.py` |
| 29 | `dimensiones.paises` | `dim_country` | sportbook | `dim_country.py` |
| 30 | `dimensiones.grupospais` | `dim_group_country` | sportbook | `dim_group_country.py` |

---

## 1. `dimensiones.geografia` → `dim_geography` (sportbook)

**Migration:** `migration_01_geography.py` | **Incremental:** `dim_geography.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ComunidadAutonoma` | `region` | ✅ | |
| `Ciudad` | `city` | ✅ | |
| `IdCiudad` | `src_city_id` | ✅ | |
| `Pais` | `country` | ✅ | |
| `IdPais` | `src_country_id` | ✅ | |
| `HASH_CODE_TYPE1` | `hash_code_type1` | ➕ | El incremental no usa este campo (usa `hashcode` de common library) |
| `IdGeografia` | `id_geography` | ✅ | PK |
| `IsDeleted` | `is_deleted` | ✅ | |
| `IdProvincia` | `src_province_id` | ✅ | |
| `Provincia` | `province` | ✅ | |
| `IdRegion` | `src_region_id` | ✅ | |

**➕ EXTRA (1):** `hash_code_type1` — el incremental no lo usa, se sustituye por `hashcode` de common library.

**➖ FALTANTE (1):** `cod_country` — el incremental lo genera desde `iav_iso3` de Dynamics, la migracion no lo incluye.

---

## 2. `dimensiones.partner` → `dim_license` (sportbook)

**Migration:** `migration_02_license.py` | **Incremental:** `dim_license.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `PaisCodISO2` | `cod_country_iso_2` | ✅ | |
| `MonedaCodISO` | `cod_currency_iso` | ✅ | |
| `CodEstado` | `cod_status` | ✅ | |
| `Pais` | `country` | ✅ | |
| `HASH_CODE_TYPE1` | `hash_code_type1` | ➕ | Incremental no lo usa (sustituido por `hashcode`) |
| `IdPartner` | `id_license` | ✅ | PK |
| `IdSistema` | `id_system` | ✅ | |
| `FechaUtcCarga` | `fecha_utc_carga` | ➕ | Incremental no lo usa |
| `IsOnline` | `is_online` | ✅ | |
| `PartnerDynId` | `src_license_id` | ✅ | |
| `PartnerNombre` | `license` | ✅ | |
| `PartnerNodoId` | `license_node_id` | ✅ | |
| `PaisCodISON` | `num_country_iso` | ✅ | |
| `MonedaCodISON` | `num_currency_iso` | ✅ | |
| `CodSociedadSAP` | `partnership_sap_code` | ✅ | |
| `SociedadSAPNombre` | `partnership_sap` | ✅ | |
| `Estado` | `status` | ✅ | |
| `Sistema` | `system` | ✅ | |

**➕ EXTRA (2):** `hash_code_type1`, `fecha_utc_carga` — el incremental no los usa.

**➖ FALTANTE (2):** `cod_country`, `time_zone` — el incremental los genera desde Dynamics, la migracion no los incluye.

---

## 3. `dimensiones.sala` → `dim_hall` (sportbook)

**Migration:** `migration_03_hall.py` | **Incremental:** `dim_hall.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `IdSala` | `id_hall` | ✅ | PK |
| `IdSistema` | `id_system` | ✅ | ⚠️ Mig: `BIGINT`, Inc: `INT` |
| `Sistema` | `system` | ✅ | |
| `SalaDynId` | `src_hall_id` | ✅ | |
| `SociedadDynId` | `src_partnership_id` | ✅ | |
| `PartnerDynId` | `src_license_id` | ✅ | |
| `CiudadDynId` | `src_city_id` | ✅ | |
| `SalaNombre` | `hall` | ✅ | |
| `SalaNodoId` | `hall_node_id` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `CodEstado` | `cod_status` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `Estado` | `status` | ✅ | |
| `ContactoPrincipalId` | `src_primary_contact_id` | ✅ | |
| `ContactoPrincipal` | `primary_contact` | ✅ | |
| `Email` | `email` | ✅ | |
| `TelefonoPrincipal` | `phone_number` | ✅ | |
| `Observacion` | `notes` | ✅ | |
| `FechaApertura` | `opening_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FechaCierre` | `closing_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `CIF` | `tax_id` | ✅ | |
| `TelefonoMovil` | `phone_mobile` | ✅ | |
| `NumeroADSL` | `adsl_number` | ✅ | |
| `SociedadSAP` | `partnership_sap` | ✅ | |
| `TelefonoTrabajo` | `phone_work` | ✅ | |
| `TelefonoAdicional1` | `phone_additional_1` | ✅ | |
| `TelefonoAdicional2` | `phone_additional_2` | ✅ | |
| `TipoSala` | `hall_type` | ✅ | |
| `TipoVia` | `street_type` | ✅ | |
| `CodVerificada` | `verified_code` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `Verificada` | `verified_name` | ✅ | |
| `IdSociedad` | `id_partnership` | ✅ | ⚠️ Mig: `BIGINT`, Inc: `INT` |
| `IdGeografia` | `id_geography` | ✅ | ⚠️ Mig: `BIGINT`, Inc: `INT` |
| `IdPartner` | `id_license` | ✅ | ⚠️ Mig: `BIGINT`, Inc: `INT` |
| `Latitud` | `latitude` | ✅ | ⚠️ Mig: `STRING`, Inc: `FLOAT` |
| `Longitud` | `longitude` | ✅ | ⚠️ Mig: `STRING`, Inc: `FLOAT` |
| `Direccion` | `address` | ✅ | |
| `CodigoPostal` | `postal_code` | ✅ | |
| `NumAutorizacionLocal` | `local_authorization_number` | ✅ | |
| `NumeroCuenta` | `account_number` | ✅ | |
| `FechaEliminado` | `delete_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `IdIntegracionTerceros` | `id_thirdparty_integration` | ✅ | |
| `Segmento` | `segment` | ✅ | |
| `MojoServerId` | `mojo_server_id` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `MojoLocationId` | `mojo_location_id` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `SubTipoSala` | `hall_subtype` | ✅ | |
| `CodigoSap` | `sap_code` | ✅ | |
| `CentroCosteSap` | `sap_cost_center` | ✅ | |
| `IdIntegracionTercerosOnline` | `id_thirdparty_integration_online` | ✅ | |
| `CodigoSapOnline` | `sap_online_code` | ✅ | |
| `OmnichannelFlag` | `is_omnichannel` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `VenueCode` | `venue_code` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |

**✅ MATCH PERFECTO (50/50 campos):** Todos los campos de la migracion existen en el incremental.

**⚠️ Diferencias de tipo:** 14 campos tienen tipo distinto (STRING vs INT/BOOLEAN/FLOAT/TIMESTAMP). La migracion usa `STRING` para la mayoria; el incremental usa tipos nativos.

---

## 4. `dimensiones.sistema` → `dim_systems` (sportbook)

**Migration:** `migration_04_systems.py` | **Incremental:** `dim_systems.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `CodSistema` | `cod_system` | ✅ | |
| `HASH_CODE_TYPE1` | `hash_code_type1` | ➕ | Incremental no lo usa (sustituido por `hashcode`) |
| `IdSistema` | `id_system` | ✅ | PK en migracion; Inc usa `id` como surrogate |
| `FechaUtcCarga` | `fecha_utc_carga` | ➕ | Incremental no lo usa |
| `SistemaDynId` | `src_system_id` | ✅ | |
| `Sistema` | `system` | ✅ | |

**➕ EXTRA (2):** `hash_code_type1`, `fecha_utc_carga` — el incremental no los usa.

**➖ FALTANTE (0):** Ninguno. El incremental tiene un `id` surrogate adicional pero es auto-generado.

---

## 5. `dimensiones.terminal` → `dim_terminals` (sportbook)

**Migration:** `migration_05_terminals.py` | **Incremental:** `dim_terminals.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `CodModeloMaquina` | `cod_machine_model` | ✅ | |
| `CodEstado` | `cod_status` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `CodModeloTerminal` | `cod_terminal_model` | ✅ | |
| `FechaCreacion` | `creation_date` | ✅ | |
| `FechaBaja` | `deactivation_date` | ✅ | |
| `FechaEliminado` | `delete_date` | ✅ | |
| `SalaDynId` | `hall_dynid` | ✅ | |
| `HASH_CODE_TYPE1` | `hash_code_type1` | ➕ | Incremental no lo usa |
| `IdSala` | `id_hall` | ✅ | |
| `IdPartner` | `id_license` | ✅ | |
| `IdSistema` | `id_system` | ✅ | |
| `IdTerminal` | `id_terminal` | ✅ | PK |
| `GrupoKaseya` | `kaseya_group` | ✅ | |
| `KaseyaId` | `kaseya_id` | ✅ | |
| `NombreKaseya` | `kaseya_name` | ✅ | |
| `PartnerDynId` | `license_dynid` | ✅ | |
| `PartnerNodoId` | `license_node_id` | ✅ | |
| `NodoTipo` | `node_type` | ✅ | |
| `FechaEnLinea` | `online_date` | ✅ | |
| `NumSerie` | `serial_number` | ✅ | |
| `Estado` | `status_name` | ✅ | |
| `Sistema` | `system_name` | ✅ | |
| `TerminalDynId` | `terminal_dynid` | ✅ | |
| `ModeloTerminal` | `terminal_model_name` | ✅ | |
| `TerminalNombre` | `terminal_name` | ✅ | |
| `TerminalNodoId` | `terminal_node_id` | ✅ | |
| `TipoTerminal` | `terminal_type` | ✅ | |
| `FechaUtcCarga` | `fecha_utc_carga` | ➕ | Incremental no lo usa |

**➕ EXTRA (2):** `hash_code_type1`, `fecha_utc_carga`.

**➖ FALTANTE (1):** `cod_node_type` — el incremental lo tiene (`INT`), la migracion no lo incluye.

---

## 6. `dimensiones.Contacto` → `dim_customer` (online)

**Migration:** `migration_06_customer.py` | **Incremental:** `dim_customer.py` + `dim_customer_dates.py`

> ⚠️ ~150 campos migrados, ~130 en incremental. Solo diferencias clave:

**➕ EXTRA (~40 campos legacy):** `hash_code_type1`, `fecha_utc_carga`, fechas duplicadas en STRING, metricas Traders legacy, campos de rendimiento (`yield`, `total_apostado`, etc.).

**➖ FALTANTE (~12 campos):** `client_status`, `hall_dyn_css_id`, `hall_name`, `hall_system_id`, `bonus_amount`, `vip_status_2`, `registered_from_value`, FKs a otras dims (`id_manager_online`, `src_license_id`, `id_license_hall`, `id_space_hall`, `id_thirdparty_integration`).
---

## 7. `dimensiones.gestoronline` → `dim_managers_online` (online)

**Migration:** `migration_09_managers_online.py` | **Incremental:** `dim_managers_online.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `GestorId` | `manager_online_id` | ✅ | PK |
| `GestorDynId` | `src_manager_online_id` | ✅ | |
| `GestorNombre` | `manager_online_name` | ✅ | |
| `Email` | `email` | ✅ | |
| `NIF-NIE` | `document_number` | ✅ | |
| `NumeroTelefono` | `phone_number` | ✅ | |
| `PrimerApellido` | `lastname` | ✅ | |
| `SegundoApellido` | `second_lastname` | ✅ | |
| `CodEstado` | `status_cd` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `Estado` | `status_name` | ✅ | |
| `FechaUtcAlta` | `creation_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FechaAlta` | `creation_local_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FechaAltaKey` | `creation_local_date_key` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `FechaUtcBaja` | `leave_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FechaBaja` | `leave_local_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FechaBajaKey` | `leave_local_date_key` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `SourceCode` | `source_code` | ✅ | |

**➕ EXTRA (0):** Ninguno.

**➖ FALTANTE (1):** `external_id` — el incremental lo genera desde Dynamics, la migracion no lo incluye.

---

## 8. `dimensiones.juegosslots` → `dim_casino_games` (online)

**Migration:** `migration_10_casino_games.py` | **Incremental:** `dim_casino_games.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `IdJuego` | `id_game` | ✅ | PK |
| `JuegoDynId` | `src_game_id` | ✅ | |
| `NombreJuego` | `game` | ✅ | |
| `IdProveedorJuegos` | `id_game_provider` | ✅ | ⚠️ Mig: `BIGINT`, Inc: `INT` |
| `ProveedorJuegosDynId` | `src_gameprovider_id` | ✅ | |
| `CodTipoJuego` | `cod_game_type` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `TipoJuego` | `game_type` | ✅ | |
| `CodEstado` | `cod_status` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `Estado` | `status` | ✅ | |
| `FechaUtcCarga` | `fecha_utc_carga` | ➕ | Incremental no lo usa |
| `Familia` | `family_name` | ✅ | |
| `FechaEliminado` | `delete_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `TipoJuegoCDON` | `game_type_cdon` | ✅ | |
| `GameHelpUrl` | `game_help_url` | ✅ | |
| `IdPaymentTable` | `id_payment_table` | ✅ | ⚠️ Mig: `BIGINT`, Inc: `STRING` |
| `Rtp` | `rtp` | ✅ | ⚠️ Mig: `STRING`, Inc: `DOUBLE` |
| `SourceCode` | `source_code` | ✅ | |
| `ExternalId` | `external_id` | ✅ | |
| `SubProveedor` | `subprovider_name` | ✅ | |
| `SciTipo` | `sci_type` | ✅ | |
| `SciSubTipo` | `sci_subtype` | ✅ | |
| `ApuestaMin` | `min_bet` | ✅ | ⚠️ Mig: `STRING`, Inc: `DECIMAL` |
| `NumLineas` | `lines_number` | ✅ | |
| `NumCarretes` | `reels_number` | ✅ | |
| `NumFilas` | `rows_number` | ✅ | |
| `OmniChannel` | `omni_channel` | ✅ | |
| `ProveedorReal` | `real_provider_name` | ✅ | |
| `Volatibilidad` | `volatility` | ✅ | |
| `Notas` | `notes` | ✅ | |
| `CaracteristicasEspeciales` | `special_features` | ✅ | |
| `Temas` | `themes` | ✅ | |
| `CodigoCategoria` | `cod_category` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `Categoria` | `category` | ✅ | |
| `Juegoenvivo` | `is_live_game` | ✅ | |
| `FlagNuevoJuego` | `is_new_game` | ✅ | |
| `Jackpot` | `jackpot` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `FechaVencimiento` | `expiration_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |

**➕ EXTRA (1):** `fecha_utc_carga`.

**➖ FALTANTE (0):** Ninguno.

---

## 9. `dimensiones.MedioDeposito` → `dim_deposit_method` (online)

**Migration:** `migration_12_deposit_method.py` | **Incremental:** `dim_deposit_method.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `IdMedioDeposito` | `id_deposit_method` | ✅ | PK |
| `MedioDepositoDynId` | `src_deposit_method_id` | ✅ | |
| `MedioDepositoValue` | `cd_deposit_method` | ✅ | |
| `MedioDepositoDesc` | `deposit_method` | ✅ | |
| `SourceCode` | `source_code` | ✅ | |

**✅ MATCH PERFECTO (5/5).**

---

## 10. `dimensiones.Producto` → `dim_bet_feed` (online)

**Migration:** `migration_13_bet_feed.py` | **Incremental:** `dim_bet_feed.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `CodProducto` | `cod_product` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `CodSubproducto` | `cod_subproduct` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `IdProducto` | `id_product` | ✅ | PK |
| `DescProducto` | `product` | ✅ | |
| `DescSubproducto` | `subproduct` | ✅ | |
| `HASH_CODE_TYPE1` | `hash_code_type1` | ➕ | Incremental no lo usa |

**➕ EXTRA (1):** `hash_code_type1`.

**➖ FALTANTE (1):** `subproduct_group` — el incremental lo tiene (`STRING`), la migracion no lo incluye.

---

## 11. `dimensiones.ProveedorDinero` → `dim_payment_provider` (online)

**Migration:** `migration_14_payment_provider.py` | **Incremental:** `dim_payment_provider.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `IdProveedorDinero` | `id_payment_provider` | ✅ | PK |
| `ProveedorDineroDynId` | `src_payment_provider_id` | ✅ | |
| `ProveedorDineroDesc` | `cod_payment_provider` | ✅ | |
| `ProveedorDineroValue` | `payment_provider` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `FechaUtcCarga` | `fecha_utc_carga` | ➕ | Incremental no lo usa |
| `HASH_CODE_TYPE1` | `hash_code_type1` | ➕ | Incremental no lo usa |

**➕ EXTRA (2):** `fecha_utc_carga`, `hash_code_type1`.

**➖ FALTANTE (1):** `source_code` — el incremental lo tiene (`INT`), la migracion no lo incluye.

---

## 12. `dimensiones.ProveedorSlots` → `dim_casino_game_providers` (online)

**Migration:** `migration_15_casino_game_providers.py` | **Incremental:** `dim_casino_gameproviders.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `CodEstado` | `cod_status` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `ProveedorJuegosDynId` | `src_game_provider_id` | ✅ | |
| `NombreProveedor` | `game_provider` | ✅ | |
| `IdProveedorJuegos` | `id_game_provider` | ✅ | PK |
| `SourceCode` | `source_code` | ✅ | |
| `Estado` | `status` | ✅ | |
| `FechaUtcCarga` | `fecha_utc_carga` | ➕ | Incremental no lo usa |

**➕ EXTRA (1):** `fecha_utc_carga`.

**➖ FALTANTE (0):** Ninguno.

---

## 13. `dimensiones.sociedad` → `dim_partnership` (sportbook)

**Migration:** `migration_16_partnership.py` | **Incremental:** `dim_partnership.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `NumeroCuenta` | `account_number` | ✅ | |
| `CodEstado` | `cod_status` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `FechaEliminado` | `delete_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FechaUtcCarga` | `fecha_utc_carga` | ➕ | Incremental no lo usa |
| `IdPartner` | `id_license` | ✅ | |
| `IdSociedad` | `id_partnership` | ✅ | PK |
| `IdSistema` | `id_system` | ✅ | |
| `IdSocio` | `id_thirdparties` | ✅ | |
| `HASH_CODE_TYPE1` | `hash_code_type1` | ➕ | Incremental no lo usa |
| `PartnerDynId` | `src_license_id` | ✅ | |
| `SociedadDynId` | `src_partnership_id` | ✅ | |
| `SociedadNombre` | `partnership` | ✅ | |
| `Estado` | `status` | ✅ | |
| `Sistema` | `system` | ✅ | |
| `SocioDynId` | `src_thirdparties_id` | ✅ | |

**➕ EXTRA (2):** `fecha_utc_carga`, `hash_code_type1`.

**➖ FALTANTE (0):** Ninguno.

---

## 14. `dimensiones.socio` → `dim_thirdparties` (sportbook)

**Migration:** `migration_17_thirdparties.py` | **Incremental:** `dim_thirdparties.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `CodEstado` | `cod_status` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `FechaEliminado` | `delete_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `HASH_CODE_TYPE1` | `hash_code_type1` | ➕ | Incremental no lo usa |
| `IdSocio` | `id_thirdparties` | ✅ | PK |
| `FechaUtcCarga` | `fecha_utc_carga` | ➕ | Incremental no lo usa |
| `Estado` | `status` | ✅ | |
| `SocioDescripcion` | `thirdparties_desc` | ✅ | |
| `SocioDynId` | `src_thirdparties_id` | ✅ | |
| `SocioNombre` | `thirdparties` | ✅ | |

**➕ EXTRA (2):** `hash_code_type1`, `fecha_utc_carga`.

**➖ FALTANTE (0):** Ninguno.

---

## 15. `dimensiones.nodos` → `dim_nodes` (sportbook)

**Migration:** `migration_18_nodes.py` | **Incremental:** `dim_nodes.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `IdSistema` | `system_id` | ✅ | |
| `sistema` | `system` | ✅ | |
| `PartnerId` | `license_id` | ✅ | |
| `PartnerName` | `license` | ✅ | |
| `NodoId` | `nodes_id` | ✅ | PK |
| `NodoNombre` | `node` | ✅ | |
| `Tipo` | `type` | ✅ | |
| `CodTipo` | `cod_node_type` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `NodoTipo` | `node_type` | ✅ | |
| `FechaCreacion` | `creation_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `IdPartner` | `id_license` | ✅ | |
| `IdContacto` | `id_customer` | ✅ | |
| `GenBetId` | `genbet_id` | ✅ | |
| `IdTarjeta` | `id_customercard` | ✅ | |
| `IdSala` | `id_hall` | ✅ | |
| `IdTerminal` | `id_terminal` | ✅ | |
| `IdSociedad` | `id_partnership` | ✅ | |
| `IdGeografia` | `id_geography` | ✅ | |
| `IdSocio` | `id_thirdparties` | ✅ | |
| `FechaCreacionAnotacion` | `creation_annotations_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FechaActualizacionAnotacion` | `update_annotations_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `CodAnotacion` | `cod_annotations` | ✅ | |
| `DescripcionAnotacion` | `annotations_description` | ✅ | |

**✅ MATCH PERFECTO (23/23 campos).**

---

## 16. `dimensiones.estadocobrodeposito` → `dim_transaction_status` (statics)

**Migration:** `migration_19_transaction_status.py` | **Incremental:** `dim_transaction_status.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `IdEstado` | `id_transaction_status` | ✅ | PK |
| `IdStatus` | `cod_transaction_status` | ✅ | |
| `EstadoCobroDeposito` | `transaction_status` | ✅ | |
| `EstadoPlaytech` | `cod_playtech_status` | ✅ | |

**✅ MATCH PERFECTO (4/4).**

---

## 17. `dimensiones.dispositivoonline` → `dim_online_device` (statics)

**Migration:** `migration_20_online_device.py` | **Incremental:** `dim_online_device.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `IdDispositivoOnline` | `id_online_device` | ✅ | PK |
| `DispositivoOnline` | `online_device` | ✅ | |

**✅ MATCH PERFECTO (2/2).**

---

## 18. `dimensiones.ContactosMexos` → `dim_customer_mexos` (online)

**Migration:** `migration_07_customer_mexos.py` | **Incremental:** ❌ No existe

14 campos: `mexos_advertiser`, `mexos_aquisition_source`, `mexos_btag`, `mexos_customer_id`, `mexos_id_1`-`mexos_id_9`, `src_customer_id` (PK).

---

## 19. `dimensiones.MedioCobro` → `dim_withdraw_method` (online)

**Migration:** `migration_11_withdraw_method.py` | **Incremental:** `dim_withdraw_method.py`

**✅ MATCH PERFECTO (5/5):** `id_withdraw_method`, `src_withdraw_method_id`, `cod_withdraw_method`, `withdraw_method`, `source_code`.

---

## 20. `dimensiones.usuarioris` → `dim_ris_users` (sportbook)

**Migration:** `migration_21_ris_users.py` | **Incremental:** `dim_ris_users.py`

**✅ MATCH PERFECTO (19/19).** Todos los campos coinciden.

---

## 21. `dimensiones.promocion` → `dim_promotion` (sportbook)

**Migration:** `migration_22_promotion.py` | **Incremental:** `dim_promotion.py`

**➕ EXTRA (4):** `promocion_subkey`, `hash_code_type1`, `audit_insert_date`, `audit_update_date`.

**➖ FALTANTE (0):** Ninguno. ⚠️ `bonus_type` → Inc lo llama `bonus_type_id`.

---

## 22. `[Anotaciones GenBet]` → `annotations_genbet` (sportbook)

**Migration:** `migration_23_annotations_genbet.py` | **Incremental:** ❌ No existe

11 campos: `genbet_id` (PK), `creation_annotations_date`, `update_annotations_date`, `cod_annotations`, `annotations_description`, `cust_casino_id`, `username`, `casino_code`, `casino_name`, `customer_system_id`, `customer_node_id`.

---

## 23. `dimensiones.tarjeta` → `dim_customercard` (sportbook)

**Migration:** `migration_24_customercard.py` | **Incremental:** `dim_customercard.py`

**➕ EXTRA (~23):** `id_provider`, `hash_code_type1`, `utc_load_date`, ~20 campos Traders/fechas legacy.

**➖ FALTANTE (4):** `country_number`, `region_number`, `src_license_id`, `id_hall_terminal`.

---

## 24. `nodo_tarjeta` → `aux_node_customercard` (sportbook)

**Migration:** `migration_25_aux_node_customercard.py` | **Incremental:** ❌ No existe

16 campos: `id_system`, `cod_node_root`, `cod_node_parent`, `customercard_node_id` (PK), `system_name`, `node_root_id`, `node_type`, `customercard_number`, `num_document`, `siebel_customer_number`, `registration_num_document_date`, `link_local_date`, `creation_node_date`, `hall_terminal_node_id`, `hall_system_id`, `hall_transactiontype`.

---

## 25. `stg.segmentostraderssalas` → `segment_traders_hall` (sportbook)

**Migration:** `migration_26_segment_traders_hall.py` | **Incremental:** ❌ No existe

13 campos: `cod_country_iso`, `country`, `system_id`, `license_node_id`, `license_name`, `hall_node_id` (PK), + 7 campos `traders_segment_*`.

---

## 26. `dimensiones.games` → `dim_games` (sportbook)

**Migration:** `migration_27_games.py` | **Incremental:** `dim_games.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_GAME` | `id_game` | ✅ | PK |
| `ID_GRUPO_MERCADO` | `id_group_market` | ✅ | |
| `COD_TIPO_GAME` | `cod_type_game` | ✅ | ⚠️ Mig: `STRING`, Inc: `INT` |
| `COD_GAME_BGT` | `cod_game_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_GAME_GENBET` | `cod_game_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `TXT_NOMBRE_GAME` | `txt_name_game` | ✅ | |
| `B_BGT` | `b_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `B_GENBET` | `b_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `FEC_AUDIT_INSERT` | `dwh_insert_date` | ➕ | Incremental no lo usa |
| `FEC_AUDIT_UPDATE` | `dwh_update_date` | ➕ | Incremental no lo usa |
| `ROW_HASH` | `hashcode` | ✅ | |

**➕ EXTRA (2):** `dwh_insert_date`, `dwh_update_date`.

**➖ FALTANTE (0):** Ninguno.

---

## 27. `dimensiones.grupomercado` → `dim_group_market` (sportbook)

**Migration:** `migration_28_group_market.py` | **Incremental:** `dim_group_market.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_GRUPO_MERCADO` | `id_group_market` | ✅ | PK |
| `TXT_NOMBRE_GRUPO_MERCADO` | `group_market` | ✅ | |
| `TXT_NOMBRE_GRUPO_MERCADO_CORTO` | `short_name` | ✅ | |
| `FEC_AUDIT_INSERT` | `dwh_insert_date` | ➕ | Incremental no lo usa |
| `FEC_AUDIT_UPDATE` | `dwh_update_date` | ➕ | Incremental no lo usa |
| `ROW_HASH` | `hashcode` | ✅ | |

**➕ EXTRA (2):** `dwh_insert_date`, `dwh_update_date`.

**➖ FALTANTE (0):** Ninguno.

---

## 28. `dimensiones.resultados` → `dim_results` (sportbook)

**Migration:** `migration_29_results.py` | **Incremental:** `dim_results.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_RESULTADO` | `id_result` | ✅ | PK |
| `ID_GAME` | `id_game` | ✅ | |
| `COD_RESULTADO_BGT` | `cod_result_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_RESULTADO_GENBET` | `cod_result_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `TXT_PRONOSTICO` | `txt_forecast` | ✅ | |
| `B_BGT` | `b_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `B_GENBET` | `b_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `FEC_AUDIT_INSERT` | `insert_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FEC_AUDIT_UPDATE` | `update_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `ROW_HASH` | `hashcode` | ✅ | |

**➕ EXTRA (0):** Ninguno.

**➖ FALTANTE (0):** Ninguno.

---

## 29. `dimensiones.ligas` → `dim_league` (sportbook)

**Migration:** `migration_30_league.py` | **Incremental:** `dim_league.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_LIGA` | `id_league` | ✅ | PK |
| `COD_LIGA_BGT` | `cod_league_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_LIGA_GENBET` | `cod_league_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `TXT_LIGA` | `txt_league` | ✅ | |
| `B_BGT` | `b_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `B_GENBET` | `b_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `FEC_FECHA_UTC_DWH_CREATE` | `insert_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FEC_FECHA_UTC_DWH_UPDATE` | `update_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `ROW_HASH` | `hashcode` | ✅ | |

**➕ EXTRA (0):** Ninguno.

**➖ FALTANTE (0):** Ninguno.

---

## 30. `dimensiones.deportes` → `dim_sports` (sportbook)

**Migration:** `migration_31_sports.py` | **Incremental:** `dim_sports.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_DEPORTE` | `id_sport` | ✅ | PK |
| `COD_TIPO_JUEGO_CDON` | `sport_cdon_type_code` | ✅ | |
| `TXT_DEPORTE` | `txt_sports` | ✅ | |
| `TXT_FAMILIA` | `txt_family` | ✅ | |
| `FEC_FECHA_UTC_DWH_CREATE` | `dwh_insert_date` | ➕ | Incremental no lo usa |
| `FEC_FECHA_UTC_DWH_UPDATE` | `dwh_update_date` | ➕ | Incremental no lo usa |
| `ROW_HASH` | `row_hash` | ✅ | ⚠️ Inc lo llama `hashcode` |

**➕ EXTRA (2):** `dwh_insert_date`, `dwh_update_date`.

**➖ FALTANTE (0):** Ninguno.

---

## 31. `dimensiones.deportes_eventos` → `dim_sports_event` (sportbook)

**Migration:** `migration_32_sports_event.py` | **Incremental:** `dim_sports_event.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_DEPORTE_EVENTO` | `id_sport_event` | ✅ | PK |
| `ID_DEPORTE` | `id_sport` | ✅ | |
| `COD_DEPORTE_BGT` | `cod_sport_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_DEPORTE_GENBET` | `cod_sport_genbet` | ✅ | |
| `TXT_DEPORTE` | `txt_sports` | ✅ | |
| `B_BGT` | `b_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `B_GENBET` | `b_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `FEC_FECHA_UTC_DWH_CREATE` | `insert_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FEC_FECHA_UTC_DWH_UPDATE` | `update_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `ROW_HASH` | `hashcode` | ✅ | |

**➕ EXTRA (0):** Ninguno.

**➖ FALTANTE (0):** Ninguno.

---

## 32. `dimensiones.eventos_resultados` → `dim_events_results` (sportbook)

**Migration:** `migration_33_events_results.py` | **Incremental:** `dim_events_results.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_EVENTO_RESULTADO` | `id_event_result` | ✅ | PK |
| `ID_EVENTO` | `id_event` | ✅ | |
| `ID_RESULTADO` | `id_result` | ✅ | |
| `COD_EVENTO_BGT` | `cod_event_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_EVENTO_GENBET` | `cod_event_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_RESULTADO_BGT` | `cod_result_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_RESULTADO_GENBET` | `cod_result_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `FEC_AUDIT_INSERT` | `insert_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `FEC_AUDIT_UPDATE` | `update_date` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `ROW_HASH` | `hashcode` | ✅ | |

**➕ EXTRA (0):** Ninguno.

**➖ FALTANTE (0):** Ninguno.

---

## 33. `dimensiones.eventos` → `dim_events` (sportbook)

**Migration:** `migration_34_events.py` | **Incremental:** `dim_events.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_EVENTO` | `id_event` | ✅ | PK |
| `ID_PAIS` | `id_country` | ✅ | |
| `ID_LIGA` | `id_league` | ✅ | |
| `ID_DEPORTE_EVENTO` | `id_sport_event` | ✅ | |
| `COD_EVENTO_BGT` | `cod_event_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_EVENTO_GENBET` | `cod_event_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `TXT_NOMBRE_EVENTO` | `txt_name_event` | ✅ | |
| `TXT_NOMBRE_EVENTO_DATE` | `txt_name_event_date` | ✅ | |
| `FEC_FECHA_EVENTO` | `date_event` | ✅ | ⚠️ Mig: `STRING`, Inc: `TIMESTAMP` |
| `INT_FEC_EVENTO` | `int_date_event` | ✅ | |
| `B_BGT` | `b_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `B_GENBET` | `b_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `FEC_AUDIT_INSERT` | `dwh_insert_date` | ➕ | Incremental no lo usa |
| `FEC_AUDIT_UPDATE` | `dwh_update_date` | ➕ | Incremental no lo usa |
| `ROW_HASH` | `hashcode` | ✅ | |

**➕ EXTRA (2):** `dwh_insert_date`, `dwh_update_date`.

**➖ FALTANTE (0):** Ninguno.

---

## 34. `dimensiones.paises` → `dim_country` (sportbook)

**Migration:** `migration_35_country.py` | **Incremental:** `dim_country.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_PAIS` | `id_country` | ✅ | PK |
| `COD_PAIS_BGT` | `cod_country_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `COD_PAIS_GENBET` | `cod_country_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BIGINT` |
| `TXT_PAIS` | `txt_country` | ✅ | |
| `B_BGT` | `b_bgt` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `B_GENBET` | `b_genbet` | ✅ | ⚠️ Mig: `STRING`, Inc: `BOOLEAN` |
| `FEC_FECHA_UTC_DWH_CREATE` | `dwh_insert_date` | ➕ | Incremental no lo usa |
| `FEC_FECHA_UTC_DWH_UPDATE` | `dwh_update_date` | ➕ | Incremental no lo usa |
| `ROW_HASH` | `hashcode` | ✅ | |

**➕ EXTRA (2):** `dwh_insert_date`, `dwh_update_date`.

**➖ FALTANTE (0):** Ninguno.

---

## 35. `dimensiones.grupospais` → `dim_group_country` (sportbook)

**Migration:** `migration_37_group_country.py` | **Incremental:** `dim_group_country.py`

| Campo Origen (LHF) | Campo Destino (Migracion) | ¿En incremental? | Notas |
|--------------------|--------------------------|-------------------|-------|
| `ID_GRUPO_PAIS` | `id_group_country` | ✅ | PK |
| `COD_GRUPO_PAIS` | `cod_group_country` | ✅ | |
| `TXT_GRUPO_PAIS` | `txt_group_country` | ✅ | |
| `B_PAIS` | `b_country` | ✅ | |

**✅ MATCH PERFECTO (4/4).**


