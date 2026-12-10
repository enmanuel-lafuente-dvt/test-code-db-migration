# Mapeo de Renombrado - Gold ESP

Renombrado de archivos, tablas y workflows de nombres antiguos (informeX/datasetX) a nomenclatura estandarizada (fact_/dim_).

**Patrón:** `{tipo}_{concepto}_{pais}` donde tipo = `fact` (hechos) o `dim` (dimensiones)  
**Catálogos:** `dv_gold_products` (dev) → `qa_enrch_products` (QA)

---

## Mapeo Completo

| Antiguo | Nuevo | Archivo Gold | Archivo DVtoQA | Tabla QA | Task Key Workflow |
|---------|-------|--------------|----------------|----------|-------------------|
| `dataset6_locales` | `dim_partners_esp` | `dim_partners_esp.py` | `dim_partners_esp_to_locales_esp.py` | `locales_esp` | `dim_partners_esp` |
| `dataset10` | `dim_slot_position_esp` | `dim_slot_position_esp.py` | `dim_slot_position_esp_to_huecos_local.py` | `huecos_local` | `dim_slot_position_esp` |
| `informe7` | `dim_slot_agreement_esp` | `dim_slot_agreement_esp.py` | `dim_slot_agreement_esp_to_contratos_revenue_share_slot_esp.py` | `contratos_revenue_share_slot_esp` | `dim_slot_agreement_esp` |
| `informe7_1` | `fact_taxes_esp` | `fact_taxes_esp.py` | `fact_taxes_esp_to_Costes_por_local_esp.py` | `Costes_por_local_esp` | `fact_taxes_esp` |
| `informe8` | `dim_slot_machine_esp` | `dim_slot_machine_esp.py` | `dim_slot_machine_esp_to_detalle_slots_esp.py` | `detalle_slots_esp` | `dim_slot_machine_esp` |
| `informe9_recaudacion` | `fact_collection_esp` | `fact_collection_esp.py` | `fact_collection_esp_to_recaudacion_esp.py` | `recaudacion_esp` | `fact_collection_esp` |
| `informe9_interconexion` | `fact_interconnection_esp` | `fact_interconnection_esp.py` | `fact_interconnection_esp_to_interconexion_esp.py` | `interconexion_esp` | `fact_interconnection_esp` |
| `informe16` | `fact_slot_component_esp` | `fact_slot_component_esp.py` | `fact_slot_component_esp_to_kit_componente.py` | `kit_componente` | `fact_slot_component_esp` |
| `informe17` | `fact_swaps_esp` | `fact_swaps_esp.py` | `fact_swaps_esp_to_canje_maquina.py` | `canje_maquina` | `fact_swaps_esp` |
| `informe18` | `fact_expiration_esp` | `fact_expiration_esp.py` | `fact_expiration_esp_to_vencimientos.py` | `vencimientos` | `fact_expiration_esp` |
| `informe19` | `fact_inactivity_esp` | `fact_inactivity_esp.py` | `fact_inactivity_esp_to_inactividad_locales_esp.py` | `inactividad_locales_esp` | `fact_inactivity_esp` |
| `dataset20_sesions` | `fact_session_esp` | `fact_session_esp.py` | `fact_session_esp_to_sesions_interconexion_esp.py` | `sesions_interconexion_esp` | `fact_session_esp` |

**Total:** 12 tablas (3 dimensiones + 9 hechos)

---

## Workflows Actualizados

### wf_gold_esp.yml
12 task_key actualizados en `core.workflows/workflows/Gold_ESP_products/wf_gold_esp.yml`:
- Commit: `9f30450` (6 marzo 2026)
- Task keys usan nuevos nombres: `dim_partners_esp`, `fct_collection_esp`, etc.

### wf_DVtoQA_esp.yml  
12 task_key actualizados en `core.workflows/workflows/Gold_ESP_products/wf_DVtoQA_esp.yml`:
- Commit: `9f30450` (6 marzo 2026)
- Task keys con sufijos de carril: `fct_collection_esp_to_recaudacion_esp_c6`, etc.

---

## Limpiar Tablas Antiguas (Opcional)

Después de validar que todo funciona en producción:

```sql
DROP TABLE IF EXISTS dv_gold_products.slots.informe9_recaudacion;
DROP TABLE IF EXISTS dv_gold_products.slots.informe9_interconexion;
DROP TABLE IF EXISTS dv_gold_products.slots.informe7;
DROP TABLE IF EXISTS dv_gold_products.slots.informe7_1;
DROP TABLE IF EXISTS dv_gold_products.slots.informe8;
DROP TABLE IF EXISTS dv_gold_products.slots.informe16;
DROP TABLE IF EXISTS dv_gold_products.slots.informe17;
DROP TABLE IF EXISTS dv_gold_products.slots.informe18;
DROP TABLE IF EXISTS dv_gold_products.slots.informe19;
DROP TABLE IF EXISTS dv_gold_products.slots.dataset6_locales;
DROP TABLE IF EXISTS dv_gold_products.slots.dataset10;
DROP TABLE IF EXISTS dv_gold_products.slots.dataset20_sesions;
-- Limpiar también tablas intermedias fct_* si existen
DROP TABLE IF EXISTS dv_gold_products.slots.fct_collection_esp;
DROP TABLE IF EXISTS dv_gold_products.slots.fct_interconnection_esp;
DROP TABLE IF EXISTS dv_gold_products.slots.fct_revenue_share_esp;
DROP TABLE IF EXISTS dv_gold_products.slots.fct_taxes_esp;
DROP TABLE IF EXISTS dv_gold_products.slots.fct_components_esp;
DROP TABLE IF EXISTS dv_gold_products.slots.fct_swaps_esp;
DROP TABLE IF EXISTS dv_gold_products.slots.fct_expirations_esp;
DROP TABLE IF EXISTS dv_gold_products.slots.fct_inactivity_esp;
DROP TABLE IF EXISTS dv_gold_products.slots.fct_sessions_esp;
```

---

## Commits Principales

| Fecha | Cambio | Commit |
|-------|--------|--------|
| 06-mar-2026 | Fix filtros fecha fct_collection_esp | `1bd1c69` |
| 06-mar-2026 | Fix DVtoQA source table names | `2b4c452` |
| 06-mar-2026 | Rename workflow task_key names | `9f30450` |

**Branch:** `gold_products_guille` (archivos), `workflows_guille` (workflows)
