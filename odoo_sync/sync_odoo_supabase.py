from __future__ import annotations

import os
import time
import re
import json
import hashlib
from typing import Any, Callable, Dict, List, Optional, Tuple, Iterable
from datetime import datetime, timedelta, timezone, date

import requests
from dateutil import parser as dtp
from supabase import create_client

from zoneinfo import ZoneInfo

# =========================
# ENV
# =========================

STOCK_FULL_RESYNC_HOUR = int(os.getenv("STOCK_FULL_RESYNC_HOUR", "7"))
FULL_RESYNC_SOFT_DELETE_DAYS = int(os.getenv("FULL_RESYNC_SOFT_DELETE_DAYS", "3650"))
PURCHASE_FULL_RESYNC_HOUR = int(os.getenv("PURCHASE_FULL_RESYNC_HOUR", "7"))



TZ_LOCAL = ZoneInfo(os.getenv("TZ_LOCAL", "America/Santiago"))
WORK_START_HOUR = int(os.getenv("WORK_START_HOUR", "7"))   # 07:00
WORK_END_HOUR   = int(os.getenv("WORK_END_HOUR", "19"))    # 19:00 (fin exclusivo)


ODOO_JSONRPC = os.environ["ODOO_JSONRPC"]  # https://bertonati.odoo.com/jsonrpc
ODOO_DB      = os.environ["ODOO_DB"]
ODOO_USER    = os.environ["ODOO_USER"]
ODOO_API_KEY = os.environ["ODOO_API_KEY"]

SUPABASE_URL = os.environ["SUPABASE_URL"]
# Acepta ambos nombres: SUPABASE_SERVICE_ROLE_KEY (este script) o SUPABASE_SERVICE_KEY (pipeline mp_sync)
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY") or os.environ["SUPABASE_SERVICE_KEY"]

ODOO_LANG = os.getenv("ODOO_LANG", "es_CL")

# Loop period (seconds)
LOOP_EVERY_SECONDS = int(os.getenv("LOOP_EVERY_SECONDS", str(20 * 60)))

# Batch sizes (RPC payloads)
BATCH_PICKINGS   = int(os.getenv("BATCH_PICKINGS", "500"))
BATCH_PBATCHES   = int(os.getenv("BATCH_PBATCHES", "500"))
BATCH_MOVES      = int(os.getenv("BATCH_MOVES", "500"))
BATCH_MOVE_LINES = int(os.getenv("BATCH_MOVE_LINES", "500"))
BATCH_AML        = int(os.getenv("BATCH_AML", "500"))
BATCH_MOVES_HDR  = int(os.getenv("BATCH_MOVES_HDR", "800"))
BATCH_PARTNERS   = int(os.getenv("BATCH_PARTNERS", "800"))
BATCH_TAXES      = int(os.getenv("BATCH_TAXES", "800"))
BATCH_ACCOUNTS   = int(os.getenv("BATCH_ACCOUNTS", "800"))
BATCH_JOURNALS   = int(os.getenv("BATCH_JOURNALS", "800"))
BATCH_PARTIAL_REC = int(os.getenv("BATCH_PARTIAL_REC", "800"))
BATCH_VALUATION = int(os.getenv("BATCH_VALUATION", "1000"))

# Full resync account_moves (1x al día al inicio del horario)
ACCOUNT_MOVES_FULL_RESYNC_HOUR = int(os.getenv("ACCOUNT_MOVES_FULL_RESYNC_HOUR", "7"))
ACCOUNT_MOVES_FULL_RESYNC_FROM = os.getenv("ACCOUNT_MOVES_FULL_RESYNC_FROM", "2024-01-01")

BATCH_AAL = int(os.getenv("BATCH_AAL", "1500"))
BATCH_QUANTS = int(os.getenv("BATCH_QUANTS", "1000"))

# Soft-delete (OFF by default for incremental)
ENABLE_SOFT_DELETE = os.getenv("ENABLE_SOFT_DELETE", "0").strip() == "1"
SOFT_DELETE_DAYS   = int(os.getenv("SOFT_DELETE_DAYS", "5"))

# Control de full-resync para runners efímeros (GitHub Actions), donde el
# centinela por archivo NO sobrevive entre corridas:
#   SKIP_FULL_RESYNC=1  -> nunca corre los full-resync (job frecuente cada 20 min)
#   FORCE_FULL_RESYNC=1 -> corre los full-resync sí o sí (job diario dedicado)
# Con ambos en 0 (default) se mantiene la lógica original por sentinel (uso local en loop).
SKIP_FULL_RESYNC  = os.getenv("SKIP_FULL_RESYNC", "0").strip() == "1"
FORCE_FULL_RESYNC = os.getenv("FORCE_FULL_RESYNC", "0").strip() == "1"

# Reconciliación de bajas (unlink) de las tablas de RECONCILE_TARGETS.
# ON por defecto y en todos los jobs, a diferencia de los full-resync: solo trae
# el campo `id` de cada modelo, así que es barata y conviene que corra seguido.
# El incremental avanza por write_date y una fila borrada en Odoo no tiene
# write_date que aparezca: sin esto queda viva en el espejo para siempre.
RECONCILE_DELETIONS = os.getenv("RECONCILE_DELETIONS", "1").strip() == "1"

# Ciclo "hot": corre SOLO los incrementales de los modelos que alimentan los
# paneles que se miran en el día (tesorería, cierre, cobertura, tablero CRE) y
# nada más. Sirve para una cadencia corta (cada 5 min) sin repetir cada vez los
# backfills y los recorridos completos del ciclo normal, que están pensados para
# cada 20 min. Se activa con HOT_ONLY=1 (mp-odoo-hot.yml).
HOT_ONLY = os.getenv("HOT_ONLY", "0").strip() == "1"
# Pasos del ciclo hot, en orden. Cambiar la lista NO requiere tocar código:
# HOT_STEPS="purchase_orders,purchase_order_lines" en el workflow.
HOT_STEPS_DEFAULT = "purchase_orders,purchase_order_lines,pickings,moves,manufacturing_orders,crm_projects,crm_lead_lines,budgets"
HOT_STEPS_ENV = [s.strip() for s in os.getenv("HOT_STEPS", HOT_STEPS_DEFAULT).split(",") if s.strip()]
# Minutos mínimos entre reconciliaciones (el job frecuente corre cada 20 min).
# 0 = sin espaciado. El job diario (FORCE_FULL_RESYNC=1) la corre siempre.
RECONCILE_MIN_MINUTES = int(os.getenv("RECONCILE_MIN_MINUTES", "55"))
RECONCILE_DATASET = "reconcile_bajas"

# ── Apuntes contables (account.move.line): dos agujeros del incremental ──────
# 1) LÍNEAS FANTASMA. Al pasar una factura a borrador y volver a publicarla, Odoo
#    BORRA sus líneas y crea otras con id nuevo. El incremental trae las nuevas
#    (write_date reciente) pero las borradas no tienen write_date que aparezca:
#    quedan is_active en el espejo y la factura muestra dos CxP con montos
#    distintos (caso FAC 32714103 COPEC, 2026-10-26; ~570 facturas afectadas).
#    → AML_MOVE_RECONCILE: después del incremental, para cada asiento que trajo
#      líneas se piden a Odoo los ids vivos del asiento y se da de baja (soft) lo
#      que sobra en el espejo. Barato: solo los asientos tocados en la corrida.
# 2) SALDO DESFASADO. amount_residual / reconciled son campos computados
#    almacenados: cuando se concilia un pago Odoo los recalcula SIN tocar el
#    write_date de la línea, así que el incremental nunca los vuelve a ver y la
#    factura pagada sigue "abierta" en el espejo (458 cuotas / $563 MM al 26-10).
#    → AML_OPEN_SWEEP: barrido de la cartera abierta (CxP + CxC no conciliadas,
#      ~2,5 k líneas) en cada corrida: re-trae de Odoo todo lo abierto con su
#      saldo actual, y lo que el espejo cree abierto pero Odoo ya no lo
#      re-consulta por id: si existe se actualiza (queda conciliado), si no
#      existe se da de baja.
AML_MOVE_RECONCILE = os.getenv("AML_MOVE_RECONCILE", "1").strip() == "1"
AML_OPEN_SWEEP     = os.getenv("AML_OPEN_SWEEP", "1").strip() == "1"
# Limpieza de fantasmas viejos (anteriores a este parche): recorre asiento por
# asiento los últimos AML_GHOST_DAYS días. Corre en el job diario
# (FORCE_FULL_RESYNC=1) o a mano con AML_GHOST_BACKFILL=1. AML_GHOST_DAYS=0 =
# todo el espejo (primera limpieza).
AML_GHOST_BACKFILL = os.getenv("AML_GHOST_BACKFILL", "0").strip() == "1"
AML_GHOST_DAYS     = int(os.getenv("AML_GHOST_DAYS", "120"))
# Freno de seguridad del barrido: si lo que habría que dar de baja supera esta
# fracción de la cartera abierta del espejo, no se marca nada (fetch parcial).
AML_SWEEP_MAX_FRAC = float(os.getenv("AML_SWEEP_MAX_FRAC", "0.25"))
# Compañías que se barren. Tiene que coincidir en Odoo y en el espejo: una línea
# de otra compañía que el usuario API no ve se re-consultaría por id, no
# volvería y se daría de baja en falso. Default: solo BVE (company_id=1).
AML_SWEEP_COMPANY_IDS = [int(x) for x in os.getenv("AML_SWEEP_COMPANY_IDS", "1").split(",") if x.strip()]

# EETT (ficha técnica en product.template, campos x_studio_* creados sep-2026).
# El backfill completo recorre los templates con ficha cargada; va en el ciclo
# diario, no en el de 20 min. FORCE_ETT_BACKFILL=1 lo dispara a mano (primera
# corrida después de crear las columnas en Supabase).
# ETT_BACKFILL_PREFIX="SE08" acota a una familia mientras se está cargando.
FORCE_ETT_BACKFILL  = os.getenv("FORCE_ETT_BACKFILL", "0").strip() == "1"
ETT_BACKFILL_PREFIX = os.getenv("ETT_BACKFILL_PREFIX", "").strip() or None
# 1 = propaga también las fichas borradas en Odoo (recorre TODOS los templates).
ETT_BACKFILL_ALL    = os.getenv("ETT_BACKFILL_ALL", "0").strip() == "1"

# Ubicación en bodega (m2m x_studio_ubicacin_en_bodega -> x_ubicaciones_bodega).
# Mismo esquema que EETT: incremental siempre, backfill en el full diario.
# FORCE_UBIC_BACKFILL=1 lo dispara a mano (primera corrida tras crear columnas).
# UBIC_BACKFILL_ALL=1 recorre TODOS los templates y propaga bins borrados.
FORCE_UBIC_BACKFILL = os.getenv("FORCE_UBIC_BACKFILL", "0").strip() == "1"
UBIC_BACKFILL_ALL   = os.getenv("UBIC_BACKFILL_ALL", "0").strip() == "1"

# =========================
# Tables
# =========================
TB_CRM        = "crm_projects"
# Líneas "Chasis ofertado" del lead (modelo Studio one2many en crm.lead, 23-nov-2026)
MODEL_CRM_LEAD_LINES = os.getenv("MODEL_CRM_LEAD_LINES", "x_crm_lead_line_96c8c")
TB_CRM_LEAD_LINES    = "crm_lead_lines"
TB_SALES      = "sales_notes"
TB_MO         = "manufacturing_orders"
TB_BOM        = "mrp_boms"
TB_BOM_LINES  = "mrp_bom_lines"
TB_WORKCENTERS         = "mrp_workcenters"
TB_ROUTING_WORKCENTERS = "mrp_routing_workcenters"
TB_ECO        = "mrp_ecos"
TB_ECO_APPROVALS  = "mrp_eco_approvals"    # mrp.eco.approval (KPI Modulación)
TB_ECO_STAGE_HIST = "mrp_eco_stage_hist"   # cambios de etapa de mrp.eco
TB_PICKINGS   = "stock_pickings"
TB_PICKING_BATCHES = "stock_picking_batches"
TB_MOVES      = "stock_moves"
TB_MOVE_LINES = "stock_move_lines"
TB_PRODUCTS   = "product_products"
TB_QUANTS     = "stock_quants"
TB_PURCHASE_ORDERS      = "purchase_orders"
TB_PURCHASE_ORDER_LINES = "purchase_order_lines"
TB_SALE_ORDER_LINES     = "sale_order_lines"
TB_ANALYTIC_ACCOUNTS = "account_analytic_accounts"
TB_PRODUCT_TEMPLATES = "product_templates"

# NEW - Accounting / Tax / Partner
TB_ACCOUNT_MOVES          = "account_moves"
TB_ACCOUNT_MOVE_LINES     = "account_move_lines"
TB_RES_PARTNERS           = "res_partners"
TB_ACCOUNT_TAXES          = "account_taxes"
TB_ACCOUNT_TAX_GROUPS     = "account_tax_groups"
TB_ACCOUNT_ACCOUNTS       = "account_accounts"
TB_ACCOUNT_JOURNALS       = "account_journals"
TB_PARTIAL_RECONCILES     = "account_partial_reconciles"

TB_ACCOUNT_ANALYTIC_LINES = "account_analytic_lines"

# Presupuesto analitico (Odoo 18: budget.analytic / budget.line)
TB_ODOO_BUDGETS      = "odoo_budgets"
TB_ODOO_BUDGET_LINES = "odoo_budget_lines"
BATCH_BUDGETS        = 500
# Campo de budget.line que dice el rubro (chasis, materia prima, documentacion,
# otros). Vacio = autodeteccion entre los campos custom x_* de budget.line.
# Fijarlo apenas se sepa el nombre real para que un campo Studio nuevo no
# cambie la regla sin aviso.
BUDGET_LINE_RUBRO_FIELD = os.getenv("BUDGET_LINE_RUBRO_FIELD", "").strip()


#Nuevas tablas

TB_PRODUCT_CATEGORIES      = "product_categories"
TB_STOCK_VALUATION_LAYERS  = "stock_valuation_layers"
TB_ACCOUNT_FULL_RECONCILES = "account_full_reconciles"
TB_RES_COMPANIES           = "res_companies"

TB_CGESTION_TASKS = "cgestion_tasks"
TB_CGESTION_PROJECTS = "cgestion_projects"





# =========================
# Regex MP
# =========================
# El token de tipo puede llevar un digito propio (B2, L1, R1, E2, H2, I2...), asi que
# el año son los DOS ULTIMOS digitos, no los dos que siguen a las letras. Con
# [A-Z]{1,4}\d{2} la regex cortaba "1180885-35-B225" en "1180885-35-B22" y dejaba
# el 5 afuera: el codigo quedaba invalido, no cruzaba con mp_licitaciones y ademas
# sync_crm.py creaba una cabecera fantasma con el codigo truncado.
# \d{0,1}\d{2} absorbe el digito del tipo cuando existe y el (?!\d) impide cortar
# a medias. Verificado contra B225/B226/L125 y contra LP, LR, LE, LQ, CO, RFI y COT.
_RE_MP_ANY = re.compile(r"(\d{3,}-\d{1,3}-[A-Z]{1,4}\d{0,1}\d{2})(?!\d)(?:/(\d+))?", re.IGNORECASE)

def parse_mp_from_name(name: Optional[str]) -> Tuple[Optional[str], Optional[int]]:
    if not name:
        return None, None
    m = _RE_MP_ANY.search(name)
    if not m:
        return None, None
    code = m.group(1).upper()
    item = int(m.group(2)) if m.group(2) else None
    return code, item

# =========================
# Parse helpers
# =========================
def parse_odoo_date(value: Any) -> Optional[str]:
    if value is False or value is None or value == "":
        return None
    try:
        dt = dtp.parse(str(value))
        return dt.date().isoformat()
    except Exception:
        return None

def parse_odoo_bool(value: Any) -> Optional[bool]:
    if value is False or value is None or value == "":
        return None
    if isinstance(value, bool):
        return value
    s = str(value).strip().lower()
    if s in ("true","1","t","yes","y","si","sí"):
        return True
    if s in ("false","0","f","no","n"):
        return False
    return None

def parse_odoo_dt(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    dt = dtp.parse(str(value))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()

def now_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def m2o(val: Any) -> Tuple[Optional[int], Optional[str]]:
    if not val:
        return None, None
    if isinstance(val, list) and len(val) >= 2:
        return int(val[0]), str(val[1])
    if isinstance(val, list) and len(val) == 1:
        return int(val[0]), None
    if isinstance(val, int):
        return val, None
    return None, str(val)

def chunked(items: List[Any], size: int) -> Iterable[List[Any]]:
    for i in range(0, len(items), size):
        yield items[i:i+size]

def uniq_ints(values: Iterable[Optional[int]]) -> List[int]:
    out: List[int] = []
    seen = set()
    for v in values:
        if v is None:
            continue
        iv = int(v)
        if iv not in seen:
            seen.add(iv)
            out.append(iv)
    return out

# =========================
# Hash helper
# =========================
def make_hash(d: dict, keys: List[str]) -> str:
    payload = {k: d.get(k) for k in keys}
    s = json.dumps(payload, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha1(s.encode("utf-8")).hexdigest()


def ensure_sales_orders_exist(odoo: OdooClient, order_ids: List[int]) -> int:
    """Backfill de sale.order (headers) por ids, para cumplir FK con sale_order_lines."""
    ids = uniq_ints(order_ids)
    if not ids:
        return 0

    desired = ["id", "name", "state", "date_order", "amount_total", "opportunity_id", "partner_id", "write_date"]
    fields = available_fields(odoo, "sale.order", desired)

    total = 0
    for part in chunked(ids, 300):
        domain = [["id", "in", part]]
        batch = odoo.search_read("sale.order", domain, fields, limit=100000, offset=0, order="id asc", context={"active_test": False}) or []
        rows = []
        for r in batch:
            opp_id, _ = m2o(r.get("opportunity_id"))
            partner_id, partner_name = m2o(r.get("partner_id"))
            rows.append({
                "odoo_id": int(r["id"]),
                "name": r.get("name"),
                "state": r.get("state"),
                "date_order": parse_odoo_dt(r.get("date_order")),
                "amount_total": r.get("amount_total"),
                "opportunity_id": opp_id,
                "partner_id": partner_id,
                "partner_name": partner_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })
        sb_upsert_basic(TB_SALES, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    return total

def backfill_missing_product_templates(odoo: OdooClient, chunk_ids: int = 300) -> int:
    # trae ids faltantes desde Supabase
    res = sb.table(TB_PRODUCTS).select("odoo_id").is_("product_tmpl_id", "null").limit(20000).execute()
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase error leyendo {TB_PRODUCTS} null templates: {err}")
    ids = [int(r["odoo_id"]) for r in (getattr(res, "data", None) or [])]
    if not ids:
        print("✅ product_products: no hay product_tmpl_id nulos")
        return 0

    desired = ["id", "product_tmpl_id", "write_date"]
    fields = available_fields(odoo, "product.product", desired)

    rows: List[dict] = []
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read("product.product", [["id", "in", part]], fields, limit=100000, offset=0, order="id asc", context=CTX_ALL_PRODUCTS) or []
        for r in batch:
            pid = int(r["id"])
            tmpl_id, _ = m2o(r.get("product_tmpl_id"))
            rows.append({
                "odoo_id": pid,
                "product_tmpl_id": tmpl_id,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

    if rows:
        sb_upsert_basic(TB_PRODUCTS, rows, on_conflict="odoo_id", batch_size=1000)

    print(f"✅ product_products backfill templates: {len(rows)} actualizados")
    return len(rows)

def sync_account_analytic_lines_incremental(odoo: OdooClient, run_ts_iso: str, chunk: int = 1500) -> int:
    """
    Sincroniza account.analytic.line (libro analítico).
    Es la tabla fuente para la clasificación satelital por proyecto × naturaleza.
    
    Tabla pesada → usa RPC con hash igual que account_move_lines.
    """
    model = "account.analytic.line"
    table = TB_ACCOUNT_ANALYTIC_LINES
 
    desired = [
        "id",
        "name",
        "date",
        "amount",
        "unit_amount",
        "account_id",           # cuenta analítica (proyecto)
        "partner_id",
        "product_id",
        "product_uom_id",
        "company_id",
        "currency_id",
        "move_line_id",         # ← clave para cruzar con account_move_lines
        "general_account_id",   # cuenta financiera del asiento relacionado
        "ref",
        "category",             # selection: invoice, other, etc
        "create_date",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)
 
    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])
 
    # Cache de cuentas financieras para enriquecer código y nombre
    acct_map: Dict[int, Tuple[Optional[str], Optional[str]]] = {}
    try:
        acct_fields = available_fields(odoo, "account.account", ["id", "code", "name"])
        acct_rows = odoo.search_read(
            "account.account",
            [],
            acct_fields,
            limit=100000,
            offset=0,
            order="id asc",
            context={"active_test": False},
        ) or []
        for a in acct_rows:
            acct_map[int(a["id"])] = ((a.get("code") or None), (a.get("name") or None))
    except Exception:
        acct_map = {}
 
    total_rows = 0
    affected = 0
    ctx = {"active_test": False}
 
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        # Enriquecer producto display
        prod_ids_batch: List[int] = []
        for r in batch:
            pid, _ = m2o(r.get("product_id"))
            if pid:
                prod_ids_batch.append(pid)
        prod_map = fetch_product_map(odoo, prod_ids_batch, chunk_ids=300)
 
        rows: List[dict] = []
        for r in batch:
            aal_id = int(r["id"])
 
            account_id, account_name = m2o(r.get("account_id"))
            partner_id, partner_name = m2o(r.get("partner_id"))
            product_id, _product_name = m2o(r.get("product_id"))
            product_uom_id, product_uom_name = m2o(r.get("product_uom_id"))
            company_id, company_name = m2o(r.get("company_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))
            move_line_id, _ = m2o(r.get("move_line_id"))
            general_account_id, _ = m2o(r.get("general_account_id"))
 
            # Display del producto desde cache
            pinfo = prod_map.get(int(product_id or 0), {"display": None})
            product_display = pinfo.get("display")
 
            # Código y nombre de cuenta financiera desde cache
            financial_account_code = None
            financial_account_name = None
            if general_account_id and int(general_account_id) in acct_map:
                financial_account_code, financial_account_name = acct_map[int(general_account_id)]
 
            row = {
                "odoo_id": aal_id,
                "name": r.get("name"),
                "date": parse_odoo_date(r.get("date")),
 
                "amount": r.get("amount"),
                "unit_amount": r.get("unit_amount"),
 
                # Cuenta analítica (proyecto)
                "account_id": account_id,
                "account_name": account_name,
 
                "partner_id": partner_id,
                "partner_name": partner_name,
 
                "product_id": product_id,
                "product_name": product_display,
                "product_uom_id": product_uom_id,
                "product_uom_name": product_uom_name,
 
                "company_id": company_id,
                "company_name": company_name,
 
                "currency_id": currency_id,
                "currency_name": currency_name,
 
                # Cruce con contabilidad financiera
                "move_line_id": move_line_id,
                "general_account_id": general_account_id,
                "financial_account_code": financial_account_code,
                "financial_account_name": financial_account_name,
 
                "ref": r.get("ref"),
                "category": r.get("category"),
 
                "create_date": parse_odoo_dt(r.get("create_date")),
                "write_date": parse_odoo_dt(r.get("write_date")),
 
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }
 
            row["row_hash"] = make_hash(row, [
                "odoo_id",
                "name",
                "date",
                "amount",
                "unit_amount",
                "account_id",
                "account_name",
                "partner_id",
                "partner_name",
                "product_id",
                "product_name",
                "product_uom_id",
                "product_uom_name",
                "company_id",
                "company_name",
                "currency_id",
                "currency_name",
                "move_line_id",
                "general_account_id",
                "financial_account_code",
                "financial_account_name",
                "ref",
                "category",
                "create_date",
                "write_date",
                "is_active",
                "missing_since",
            ])
 
            rows.append(row)
 
        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_account_analytic_lines", rows, batch_size=BATCH_AAL)
 
    print(f"✅ account_analytic_lines incremental: fetched={total_rows} | db_affected={affected} (desde write_date>{last})")
    return total_rows


def sync_account_moves_full_resync(
    odoo: OdooClient,
    run_ts_iso: str,
    chunk: int = 800,
    date_from: Optional[str] = None,
) -> int:
    """
    Sync FULL de account.move dentro de una ventana de fechas.
 
    Args:
        odoo: cliente RPC
        run_ts_iso: timestamp del inicio del run (marca last_seen_at)
        chunk: tamaño de batch para search_read
        date_from: 'YYYY-MM-DD'. Limita el universo a date >= date_from.
            CRÍTICO: el archivado posterior usa esta misma ventana, así que
            las filas fuera de ella no se tocan.
 
    Returns: filas fetched desde Odoo.
    """
    model = "account.move"
    table = TB_ACCOUNT_MOVES
 
    desired = [
        "id", "name", "ref",
        "move_type", "state",
        "invoice_date", "date", "invoice_date_due",
        "partner_id", "journal_id", "company_id",
        "currency_id",
        "amount_untaxed", "amount_tax", "amount_total",
        "payment_state",
        "invoice_origin",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)
 
    domain: list = []
    if date_from:
        domain.append(["date", ">=", date_from])
 
    total = 0
    ctx = {"active_test": False}
 
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            partner_id, partner_name = m2o(r.get("partner_id"))
            journal_id, journal_name = m2o(r.get("journal_id"))
            company_id, company_name = m2o(r.get("company_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))
 
            rows.append({
                "odoo_id": int(r["id"]),
                "name": r.get("name"),
                "ref": r.get("ref"),
                "move_type": r.get("move_type"),
                "state": r.get("state"),
                "invoice_date": parse_odoo_date(r.get("invoice_date")),
                "date": parse_odoo_date(r.get("date")),
                "invoice_date_due": parse_odoo_date(r.get("invoice_date_due")),
                "partner_id": partner_id,
                "partner_name": partner_name,
                "journal_id": journal_id,
                "journal_name": journal_name,
                "company_id": company_id,
                "company_name": company_name,
                "currency_id": currency_id,
                "currency_name": currency_name,
                "amount_untaxed": r.get("amount_untaxed"),
                "amount_tax": r.get("amount_tax"),
                "amount_total": r.get("amount_total"),
                "payment_state": r.get("payment_state"),
                "invoice_origin": r.get("invoice_origin"),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,    # ← clave para el archivado
            })
 
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)
 
    print(f"✅ account_moves FULL resync: {total} filas | date_from={date_from}")
    return total

def sync_account_move_lines_full_resync(
    odoo: OdooClient,
    run_ts_iso: str,
    chunk: int = 1500,
    date_from: Optional[str] = None,
) -> int:
    """
    Sync FULL de account.move.line dentro de una ventana de fechas.
 
    No hacemos archivado independiente para AML: cuando archivamos un
    account_moves, sus líneas se archivan en cascada vía la RPC. AML
    sueltas sin header serían un bug del modelo de Odoo, no de aquí.
    """
    model = "account.move.line"
    table = TB_ACCOUNT_MOVE_LINES
 
    desired = [
        "id", "move_id", "name",
        "account_id", "partner_id", "company_id", "journal_id",
        "debit", "credit", "balance",
        "amount_currency", "currency_id",
        "date", "date_maturity",
        "product_id", "quantity", "price_unit",
        "display_type", "analytic_distribution",
        "tax_ids", "tax_line_id",
        "reconciled", "full_reconcile_id",
        "amount_residual", "amount_residual_currency",
        "matched_debit_ids", "matched_credit_ids",
        # Seguimiento P0: enlace exacto línea de factura → línea / cabecera de OC
        "purchase_line_id", "purchase_order_id",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)
 
    domain: list = []
    if date_from:
        domain.append(["date", ">=", date_from])
 
    # Cache cuentas (igual que en el incremental)
    acct_map: Dict[int, Tuple[Optional[str], Optional[str]]] = {}
    try:
        acct_fields = available_fields(odoo, "account.account", ["id", "code", "name"])
        acct_rows = odoo.search_read(
            "account.account", [], acct_fields,
            limit=100000, offset=0, order="id asc",
            context={"active_test": False},
        ) or []
        for a in acct_rows:
            acct_map[int(a["id"])] = ((a.get("code") or None), (a.get("name") or None))
    except Exception:
        acct_map = {}
 
    total_rows = 0
    affected = 0
    ctx = {"active_test": False, "check_move_validity": False}
 
    def _coerce_num(v):
        if v is False or v is None:
            return None
        return v
 
    def _coerce_bool(v):
        if v is None or v is False or v is True:
            return v
        return None
 
    def _coerce_id_list(v):
        if v is False or v is None:
            return None
        if isinstance(v, list):
            return [int(x) for x in v if x not in (False, None)]
        return None
 
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            aml_id = int(r["id"])
 
            move_id, _ = m2o(r.get("move_id"))
            account_id, _ = m2o(r.get("account_id"))
            partner_id, _ = m2o(r.get("partner_id"))
            company_id, company_name = m2o(r.get("company_id"))
            journal_id, journal_name = m2o(r.get("journal_id"))
            currency_id, _ = m2o(r.get("currency_id"))
            product_id, _ = m2o(r.get("product_id"))
            tax_line_id, _ = m2o(r.get("tax_line_id"))
            full_reconcile_id, _ = m2o(r.get("full_reconcile_id"))
            purchase_line_id, _ = m2o(r.get("purchase_line_id"))
            purchase_order_id, _ = m2o(r.get("purchase_order_id"))
 
            account_code = None
            account_name = None
            if account_id and int(account_id) in acct_map:
                account_code, account_name = acct_map[int(account_id)]
 
            ad = r.get("analytic_distribution")
            if ad is False:
                ad = None
 
            tax_ids = r.get("tax_ids")
            if tax_ids is False:
                tax_ids = None
            if isinstance(tax_ids, list):
                tax_ids = [int(x) for x in tax_ids if x]
 
            row = {
                "odoo_id": aml_id,
                "move_id": move_id,
                "name": r.get("name") or None,
                "account_id": account_id,
                "account_code": account_code,
                "account_name": account_name,
                "partner_id": partner_id,
                "company_id": company_id,
                "company_name": company_name,
                "journal_id": journal_id,
                "journal_name": journal_name,
                "debit": _coerce_num(r.get("debit")),
                "credit": _coerce_num(r.get("credit")),
                "balance": _coerce_num(r.get("balance")),
                "amount_currency": _coerce_num(r.get("amount_currency")),
                "currency_id": currency_id,
                "date": parse_odoo_date(r.get("date")),
                "date_maturity": parse_odoo_date(r.get("date_maturity")),
                "product_id": product_id,
                "quantity": _coerce_num(r.get("quantity")),
                "price_unit": _coerce_num(r.get("price_unit")),
                "display_type": r.get("display_type") or None,
                "analytic_distribution": ad,
                "tax_line_id": tax_line_id,
                "tax_ids": tax_ids,
                "reconciled": _coerce_bool(r.get("reconciled")),
                "full_reconcile_id": full_reconcile_id,
                "amount_residual": _coerce_num(r.get("amount_residual")),
                "amount_residual_currency": _coerce_num(r.get("amount_residual_currency")),
                "matched_debit_ids": _coerce_id_list(r.get("matched_debit_ids")),
                "matched_credit_ids": _coerce_id_list(r.get("matched_credit_ids")),
                "purchase_line_id": purchase_line_id,
                "purchase_order_id": purchase_order_id,
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }
 
            row["row_hash"] = make_hash(row, [
                "odoo_id", "move_id", "name",
                "account_id", "account_code", "account_name",
                "partner_id", "company_id", "company_name",
                "journal_id", "journal_name",
                "debit", "credit", "balance",
                "amount_currency", "currency_id",
                "date", "date_maturity",
                "product_id", "quantity", "price_unit",
                "display_type", "analytic_distribution",
                "tax_line_id", "tax_ids",
                "reconciled", "full_reconcile_id",
                "amount_residual", "amount_residual_currency",
                "matched_debit_ids", "matched_credit_ids",
                "purchase_line_id", "purchase_order_id",
                "write_date", "is_active", "missing_since",
            ])
 
            rows.append(row)
 
        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_account_move_lines", rows, batch_size=BATCH_AML)
 
    print(f"✅ account_move_lines FULL resync: fetched={total_rows} | "
          f"db_affected={affected} | date_from={date_from}")
    return total_rows


def archive_orphan_account_moves(run_ts_iso: str, date_from: Optional[str] = None) -> dict:
    """
    Llama a rpc_archive_orphan_account_moves(run_ts, date_from).
    Archiva en account_moves_archive / account_move_lines_archive y luego borra.
 
    IMPORTANTE: solo llamar DESPUÉS de haber corrido los dos FULL resync con
    el mismo run_ts_iso y date_from. Si no, vas a archivar/borrar TODO.
    """
    payload = {"run_ts": run_ts_iso, "date_from": date_from}
    res = sb.rpc("rpc_archive_orphan_account_moves", payload).execute()
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"rpc_archive_orphan_account_moves error: {err}")
 
    data = getattr(res, "data", None) or []
    # PostgREST devuelve una lista de filas; nuestra RPC devuelve 1 fila
    if isinstance(data, list) and data:
        row = data[0]
        archived_lines = row.get("archived_lines", 0)
        archived_moves = row.get("archived_moves", 0)
    elif isinstance(data, dict):
        archived_lines = data.get("archived_lines", 0)
        archived_moves = data.get("archived_moves", 0)
    else:
        archived_lines = 0
        archived_moves = 0
 
    print(f"✅ Archivado account_moves: {archived_moves} headers, {archived_lines} líneas | "
          f"run_ts={run_ts_iso} | date_from={date_from}")
    return {"archived_lines": archived_lines, "archived_moves": archived_moves}



def full_resync_account_moves_with_archive(
    odoo: OdooClient,
    run_ts_iso: str,
    date_from: str = "2024-01-01",
    chunk_moves: int = 800,
    chunk_lines: int = 1500,
) -> dict:
    """
    Orquesta los 3 pasos: fetch headers FULL, fetch lines FULL, archivar+borrar.
 
    El orden importa:
      1) Headers primero (para que last_seen_at esté actualizado antes del
         archivado, que lee de account_moves).
      2) Lines después (por consistencia, aunque la RPC archive las líneas
         por header_id, no por last_seen_at de la línea).
      3) Archivado al final.
    """
    print(f"🔄 FULL resync account_moves desde {date_from} | run_ts={run_ts_iso}")
 
    moves_fetched = sync_account_moves_full_resync(
        odoo, run_ts_iso, chunk=chunk_moves, date_from=date_from
    )
    lines_fetched = sync_account_move_lines_full_resync(
        odoo, run_ts_iso, chunk=chunk_lines, date_from=date_from
    )
    archive_result = archive_orphan_account_moves(run_ts_iso, date_from=date_from)
 
    summary = {
        "moves_fetched": moves_fetched,
        "lines_fetched": lines_fetched,
        **archive_result,
    }
    print(f"📊 Resumen FULL resync: {summary}")
    return summary


# =========================
# Odoo JSON-RPC client
# =========================
class OdooClient:
    def __init__(self, url: str, db: str, user: str, api_key: str):
        self.url = url
        self.db = db
        self.user = user
        self.api_key = api_key
        self.default_context = {"lang": ODOO_LANG}
        self.s = requests.Session()
        self.s.headers.update({"Content-Type": "application/json"})
        self.uid = self.login()

    def _call(self, service: str, method: str, args: list, retries: int = 5) -> Any:
        payload = {
            "jsonrpc": "2.0",
            "method": "call",
            "params": {"service": service, "method": method, "args": args},
            "id": 1,
        }
        last_err = None
        for i in range(retries):
            try:
                r = self.s.post(self.url, json=payload, timeout=180)
                r.raise_for_status()
                out = r.json()
                if out.get("error"):
                    raise RuntimeError(out["error"])
                return out.get("result")
            except Exception as e:
                last_err = e
                time.sleep(1.5 * (i + 1))
        raise RuntimeError(f"Odoo JSON-RPC failed: {last_err}")

    def login(self) -> int:
        uid = self._call("common", "login", [self.db, self.user, self.api_key])
        if not uid:
            raise RuntimeError("Login Odoo falló (uid vacío).")
        return int(uid)

    def execute_kw(self, model: str, method: str, args: list, kwargs: Optional[dict] = None) -> Any:
        kwargs = kwargs or {}
        ctx = dict(self.default_context)
        if kwargs.get("context"):
            ctx.update(kwargs["context"])
        kwargs["context"] = ctx
        return self._call("object", "execute_kw", [self.db, self.uid, self.api_key, model, method, args, kwargs])

    def search_read(
        self,
        model: str,
        domain: list,
        fields: list,
        limit: int,
        offset: int,
        order: str = "id asc",
        context: Optional[dict] = None,
    ):
        kwargs = {"fields": fields, "limit": limit, "offset": offset, "order": order}
        if context is not None:
            kwargs["context"] = context
        return self.execute_kw(model, "search_read", [domain], kwargs)

    def fields_get(self, model: str) -> Dict[str, Any]:
        return self.execute_kw(model, "fields_get", [], {"attributes": ["string", "type"]})

def iter_search_read_all(
    odoo: OdooClient,
    model: str,
    domain: list,
    fields: list,
    chunk: int,
    context: Optional[dict] = None,
) -> Iterable[List[Dict[str, Any]]]:
    offset = 0
    while True:
        batch = odoo.search_read(model, domain, fields, limit=chunk, offset=offset, order="id asc", context=context)
        if not batch:
            break
        yield batch
        offset += len(batch)

def available_fields(odoo: OdooClient, model: str, desired: List[str]) -> List[str]:
    meta = odoo.fields_get(model)
    have = set(meta.keys())
    ok = [f for f in desired if f in have]
    missing = [f for f in desired if f not in have]
    if missing:
        print(f"⚠️ {model}: campos no disponibles y se omiten: {missing}")
    return ok

# =========================
# Supabase client + helpers
# =========================
sb = create_client(SUPABASE_URL, SUPABASE_KEY)

def sb_upsert_basic(table: str, rows: List[dict], on_conflict: str = "odoo_id", batch_size: int = 1000) -> None:
    """Para tablas NO pesadas (CRM, Sales, MO, BOM, Products, Quants)"""
    if not rows:
        return
    for part in chunked(rows, batch_size):
        res = sb.table(table).upsert(part, on_conflict=on_conflict).execute()
        err = getattr(res, "error", None)
        if err:
            raise RuntimeError(f"Supabase error upsert({table}): {err}")

def sb_rpc_upsert(func_name: str, rows: List[dict], batch_size: int) -> int:
    """Para tablas PESADAS, usando RPC con hash + update condicional"""
    if not rows:
        return 0
    total = 0
    for part in chunked(rows, batch_size):
        res = sb.rpc(func_name, {"payload": part}).execute()
        err = getattr(res, "error", None)
        if err:
            raise RuntimeError(f"Supabase RPC error {func_name}: {err}")
        # res.data suele ser el retorno de la función (bigint)
        val = 0
        data = getattr(res, "data", None)
        if isinstance(data, (int, float)):
            val = int(data)
        elif isinstance(data, list) and data and isinstance(data[0], (int, float)):
            val = int(data[0])
        total += val
    return total

def sb_get_max_write_date(table: str) -> Optional[str]:
    res = sb.table(table).select("write_date").order("write_date", desc=True).limit(1).execute()
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase error leyendo max write_date de {table}: {err}")
    data = getattr(res, "data", None) or []
    if not data:
        return None
    return data[0].get("write_date")


_SB_COL_CACHE: Dict[Tuple[str, str], bool] = {}

def sb_has_column(table: str, col: str) -> bool:
    """True si la columna existe en Supabase. Permite subir el sync antes que la
    migración sin romper el upsert (PostgREST rechaza columnas desconocidas)."""
    key = (table, col)
    if key not in _SB_COL_CACHE:
        try:
            res = sb.table(table).select(col).limit(1).execute()
            _SB_COL_CACHE[key] = getattr(res, "error", None) is None
        except Exception:
            _SB_COL_CACHE[key] = False
        if not _SB_COL_CACHE[key]:
            print(f"⏭️  {table}.{col} no existe en Supabase (¿falta la migración 20261027_mod_kpi?)")
    return _SB_COL_CACHE[key]


def creacion_cols(r: dict, fields: List[str], table: str) -> Dict[str, Any]:
    """create_date / create_uid / create_uid_name, solo si Odoo los entregó y la
    tabla ya tiene las columnas. Usado por product_templates y mrp_ecos."""
    out: Dict[str, Any] = {}
    if "create_date" in fields and sb_has_column(table, "create_date"):
        out["create_date"] = parse_odoo_dt(r.get("create_date"))
    if "create_uid" in fields and sb_has_column(table, "create_uid"):
        uid, uname = m2o(r.get("create_uid"))
        out["create_uid"] = uid
        out["create_uid_name"] = uname
    return out


# =========================
# CGestion
# =========================

def sync_cgestion_tasks_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "x_cgestion"
    table = TB_CGESTION_TASKS

    desired = [
        "id",
        "x_name",                           # Actividad (título)
        "x_studio_stage_id",                # Etapa (many2one)
        "x_studio_kanban_state",            # Estado de kanban (selection)
        "x_studio_clasificacin",            # Clasificación (selection)
        "x_studio_prioridad",               # Prioridad (integer, editable)
        "x_studio_indice_de_priorizacin",   # Índice de Priorización (integer, readonly)
        "x_studio_importancia",             # Importancia (integer)
        "x_studio_urgencia",                # Urgencia (integer)
        "x_studio_priority",                # Alta prioridad (boolean)
        "x_studio_rea_del_proyecto",        # Macro Proyecto (selection)
        "x_studio_proyecto_segundo_nivel",  # Sub Proyecto (selection)
        "x_studio_rea",                     # Área (selection)
        "x_studio_empresa",                 # Empresa (selection)
        "x_studio_proyecto_tdp",            # Proyecto TDP (many2one) ← clave
        "x_studio_proyecto",                # Proyecto (many2one)
        "x_studio_subproyecto",             # Subproyecto (many2one)
        "x_studio_sistema",                 # Sistema (selection)
        "x_studio_usuario_responsable",     # Usuario Responsable (many2one)
        "x_studio_analista_responsable",    # Analista Responsable (many2one)
        "x_studio_revisado_por",            # Asignado a (many2one)
        "x_studio_revisado_por_1",          # Revisado por (many2one)
        "x_studio_user_id",                 # Responsable (many2one)
        "x_studio_tarea",                   # Detalle (text)
        "x_studio_fecha_planificada_de_inicio", # Fecha Planificada de Inicio (date)
        "x_studio_date",                    # Fecha de Término (date)
        "x_studio_date_start",              # Rango Duración Estimado inicio (datetime)
        "x_studio_date_stop",               # Fecha de finalización (datetime)
        "x_studio_fecha_asignada",          # Fecha Asignada (date)
        "x_studio_solicitar_revisin",       # Solicitar Revisión (boolean)
        "x_studio_calidad",                 # Calidad (boolean)
        "x_studio_comercial",               # Comercial (boolean)
        "x_studio_compras",                 # Compras (boolean)
        "x_studio_operaciones",             # Operaciones (boolean)
        "x_studio_bodega",                  # Bodega (boolean)
        "x_studio_contabilidad",            # Contabilidad (boolean)
        "x_studio_personas_ssgg",           # Personas / SSGG (boolean)
        "x_active",                         # Activo (boolean)
        "create_date",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            stage_id, stage_name             = m2o(r.get("x_studio_stage_id"))
            proyecto_tdp_id, proyecto_tdp    = m2o(r.get("x_studio_proyecto_tdp"))
            proyecto_id, proyecto_nombre     = m2o(r.get("x_studio_proyecto"))
            subproyecto_id, subproyecto      = m2o(r.get("x_studio_subproyecto"))
            responsable_id, responsable      = m2o(r.get("x_studio_usuario_responsable"))
            analista_id, analista            = m2o(r.get("x_studio_analista_responsable"))
            asignado_id, asignado            = m2o(r.get("x_studio_revisado_por"))
            revisado_id, revisado_por        = m2o(r.get("x_studio_revisado_por_1"))
            user_id, user_name               = m2o(r.get("x_studio_user_id"))

            rows.append({
                "odoo_id":                   int(r["id"]),
                "nombre":                    (r.get("x_name") or "").strip() or None,
                "activo":                    r.get("x_active"),

                # Etapa / estado
                "stage_id":                  stage_id,
                "stage_nombre":              stage_name,
                "kanban_state":              r.get("x_studio_kanban_state"),
                "clasificacion":             r.get("x_studio_clasificacin"),

                # Priorización
                "prioridad":                 r.get("x_studio_prioridad"),
                "prioridad_alta":            r.get("x_studio_priority"),
                "importancia":               r.get("x_studio_importancia"),
                "urgencia":                  r.get("x_studio_urgencia"),
                "indice_priorizacion":       r.get("x_studio_indice_de_priorizacin"),

                # Jerarquía proyecto
                "macro_proyecto":            r.get("x_studio_rea_del_proyecto"),
                "sub_proyecto_sel":          r.get("x_studio_proyecto_segundo_nivel"),
                "area":                      r.get("x_studio_rea"),
                "empresa":                   r.get("x_studio_empresa"),
                "proyecto_tdp_id":           proyecto_tdp_id,
                "proyecto_tdp_nombre":       proyecto_tdp,
                "proyecto_id":               proyecto_id,
                "proyecto_nombre":           proyecto_nombre,
                "subproyecto_id":            subproyecto_id,
                "subproyecto_nombre":        subproyecto,
                "sistema":                   r.get("x_studio_sistema"),

                # Personas
                "responsable_id":            responsable_id,
                "responsable":               responsable,
                "analista_id":               analista_id,
                "analista":                  analista,
                "asignado_id":               asignado_id,
                "asignado":                  asignado,
                "revisado_por_id":           revisado_id,
                "revisado_por":              revisado_por,
                "user_id":                   user_id,
                "user_nombre":               user_name,

                # Contenido
                "detalle":                   r.get("x_studio_tarea"),
                "solicitar_revision":        r.get("x_studio_solicitar_revisin"),

                # Áreas relacionadas (booleans)
                "area_calidad":              r.get("x_studio_calidad"),
                "area_comercial":            r.get("x_studio_comercial"),
                "area_compras":              r.get("x_studio_compras"),
                "area_operaciones":          r.get("x_studio_operaciones"),
                "area_bodega":               r.get("x_studio_bodega"),
                "area_contabilidad":         r.get("x_studio_contabilidad"),
                "area_personas_ssgg":        r.get("x_studio_personas_ssgg"),

                # Fechas
                "fecha_planificada_inicio":  parse_odoo_date(r.get("x_studio_fecha_planificada_de_inicio")),
                "fecha_termino":             parse_odoo_date(r.get("x_studio_date")),
                "fecha_asignada":            parse_odoo_date(r.get("x_studio_fecha_asignada")),
                "fecha_inicio_estimado":     parse_odoo_dt(r.get("x_studio_date_start")),
                "fecha_fin_estimado":        parse_odoo_dt(r.get("x_studio_date_stop")),

                "create_date":               parse_odoo_dt(r.get("create_date")),
                "write_date":                parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ cgestion_tasks incremental: {total} filas (desde write_date>{last})")
    return total    


def sync_cgestion_projects_incremental(odoo: OdooClient, chunk: int = 500) -> int:
    model = "x_tdigital_project"
    table = TB_CGESTION_PROJECTS
 
    desired = [
        "id",
        "x_name",                           # Descripción (nombre interno)
        "x_studio_nombre_del_proyecto",     # Nombre del Proyecto
        "x_studio_codigo_del_proyecto",     # Código del Proyecto
        "x_active",                         # Activo
        "x_studio_stage_id",                # Etapa (many2one)
        "x_studio_kanban_state",            # Estado de kanban (selection)
        "x_studio_prioridad",               # Prioridad (selection: P1 Alta / P2 Media / P3 Baja)
        "x_studio_tipo_de_proyecto",        # Tipo de Proyecto (selection)
        "x_studio_tipologia_del_proyecto",  # Tipología del Proyecto (selection)
        "x_studio_responsable",             # Responsable (many2one)
        "x_studio_responsable_tdp",         # Responsable TDP (selection)
        "x_studio_solicitante",             # Solicitante (char)
        "x_studio_descripcin",              # Descripción
        "x_studio_resultado_esperado",      # Resultado Esperado
        "x_studio_fecha_inicio_planificada",# Fecha Inicio Planificada (date)
        "x_studio_fecha_fin_planificada",   # Fecha Fin Planificada (date)
        "x_studio_fecha_fin_real",          # Fecha Fin Real (date)
        "x_studio_date_start",              # Fecha de inicio (datetime)
        "x_studio_date_stop",               # Fecha de finalización (datetime)
        "x_studio_porcentaje_de_avance",    # % de Avance (float)
        "x_studio_priority",                # Alta prioridad (boolean)
        # Áreas relacionadas
        "x_studio_compras",
        "x_studio_bodega",
        "x_studio_comercial",
        "x_studio_operaciones",
        "x_studio_calidad",
        "x_studio_contabilidad",
        "x_studio_bservice",
        "x_studio_personas_rrhh",
        "create_date",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)
 
    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])
 
    total = 0
    ctx = {"active_test": False}
 
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            stage_id, stage_nombre     = m2o(r.get("x_studio_stage_id"))
            etapa_id, etapa_nombre     = m2o(r.get("x_studio_etapa")) if "x_studio_etapa" in r else (None, None)
            responsable_id, responsable = m2o(r.get("x_studio_responsable"))
 
            def cv(v: Any) -> Optional[str]:
                if v is False or v is None or v == "": return None
                s = str(v).strip()
                return None if s in ("false", "null") else s
 
            rows.append({
                "odoo_id":                      int(r["id"]),
                "nombre":                       cv(r.get("x_studio_nombre_del_proyecto")) or cv(r.get("x_name")),
                "codigo":                       cv(r.get("x_studio_codigo_del_proyecto")),
                "activo":                       r.get("x_active"),
 
                # Etapa / estado
                "stage_id":                     stage_id,
                "stage_nombre":                 cv(stage_nombre),
                "kanban_state":                 cv(r.get("x_studio_kanban_state")),
 
                # Prioridad
                "prioridad":                    cv(r.get("x_studio_prioridad")),       # P1 Alta / P2 Media / P3 Baja
                "prioridad_alta":               r.get("x_studio_priority"),
                "tipo_proyecto":                cv(r.get("x_studio_tipo_de_proyecto")),
                "tipologia":                    cv(r.get("x_studio_tipologia_del_proyecto")),
 
                # Personas
                "responsable_id":               responsable_id,
                "responsable":                  cv(responsable),
                "responsable_tdp":              cv(r.get("x_studio_responsable_tdp")),
                "solicitante":                  cv(r.get("x_studio_solicitante")),
 
                # Descripción
                "descripcion":                  cv(r.get("x_studio_descripcin")),
                "resultado_esperado":           cv(r.get("x_studio_resultado_esperado")),
 
                # Fechas
                "fecha_inicio_planificada":     parse_odoo_date(r.get("x_studio_fecha_inicio_planificada")),
                "fecha_fin_planificada":        parse_odoo_date(r.get("x_studio_fecha_fin_planificada")),
                "fecha_fin_real":               parse_odoo_date(r.get("x_studio_fecha_fin_real")),
                "fecha_inicio_dt":              parse_odoo_dt(r.get("x_studio_date_start")),
                "fecha_fin_dt":                 parse_odoo_dt(r.get("x_studio_date_stop")),
 
                # Avance
                "pct_avance":                   r.get("x_studio_porcentaje_de_avance"),
 
                # Áreas
                "area_compras":                 r.get("x_studio_compras"),
                "area_bodega":                  r.get("x_studio_bodega"),
                "area_comercial":               r.get("x_studio_comercial"),
                "area_operaciones":             r.get("x_studio_operaciones"),
                "area_calidad":                 r.get("x_studio_calidad"),
                "area_contabilidad":            r.get("x_studio_contabilidad"),
                "area_bservice":                r.get("x_studio_bservice"),
                "area_personas_rrhh":           r.get("x_studio_personas_rrhh"),
 
                "create_date":                  parse_odoo_dt(r.get("create_date")),
                "write_date":                   parse_odoo_dt(r.get("write_date")),
            })
 
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=500)
        total += len(rows)
 
    print(f"✅ cgestion_projects incremental: {total} filas (desde write_date>{last})")
    return total


# =========================
# Products Category
# =========================

def sync_product_categories_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "product.category"
    table = TB_PRODUCT_CATEGORIES

    desired = [
        "id",
        "name",
        "parent_id",
        "complete_name",
        "property_stock_valuation_account_id",
        "property_stock_account_input_categ_id",
        "property_stock_account_output_categ_id",
        "property_account_expense_categ_id",
        "property_account_income_categ_id",
        "property_account_creditor_price_difference_categ",
        "property_stock_account_production_cost_id",   # ← NUEVO
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []

        for r in batch:
            parent_id, parent_name = m2o(r.get("parent_id"))

            stock_valuation_account_id, stock_valuation_account_name = m2o(r.get("property_stock_valuation_account_id"))
            stock_input_account_id, stock_input_account_name = m2o(r.get("property_stock_account_input_categ_id"))
            stock_output_account_id, stock_output_account_name = m2o(r.get("property_stock_account_output_categ_id"))
            expense_account_id, expense_account_name = m2o(r.get("property_account_expense_categ_id"))
            income_account_id, income_account_name = m2o(r.get("property_account_income_categ_id"))
            price_diff_account_id, price_diff_account_name = m2o(r.get("property_account_creditor_price_difference_categ"))
            production_account_id, production_account_name = m2o(
                r.get("property_stock_account_production_cost_id")
            )
            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "parent_id": parent_id,
                "parent_name": parent_name,
                "complete_name": (r.get("complete_name") or "").strip() or None,

                "property_stock_valuation_account_id": stock_valuation_account_id,
                "property_stock_valuation_account_name": stock_valuation_account_name,

                "property_stock_account_input_categ_id": stock_input_account_id,
                "property_stock_account_input_categ_name": stock_input_account_name,

                "property_stock_account_output_categ_id": stock_output_account_id,
                "property_stock_account_output_categ_name": stock_output_account_name,

                "property_account_expense_categ_id": expense_account_id,
                "property_account_expense_categ_name": expense_account_name,

                "property_account_income_categ_id": income_account_id,
                "property_account_income_categ_name": income_account_name,

                "property_account_creditor_price_difference_categ_id": price_diff_account_id,
                "property_account_creditor_price_difference_categ_name": price_diff_account_name,

                # ← AGREGAR ESTAS DOS LÍNEAS:
                "property_stock_account_production_categ_id": production_account_id,
                "property_stock_account_production_categ_name": production_account_name,

                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ product_categories incremental: {total} filas (desde write_date>{last})")
    return total


# =========================
# Res Company
# =========================

def sync_res_companies_incremental(odoo: OdooClient, chunk: int = 300) -> int:
    model = "res.company"
    table = TB_RES_COMPANIES

    desired = ["id", "name", "partner_id", "currency_id", "write_date"]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            partner_id, partner_name = m2o(r.get("partner_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))

            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "partner_id": partner_id,
                "partner_name": partner_name,
                "currency_id": currency_id,
                "currency_name": currency_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ res_companies incremental: {total} filas (desde write_date>{last})")
    return total


# =========================
# MRP: centros de trabajo y operaciones de ruta
# =========================

def sync_mrp_workcenters_incremental(odoo: OdooClient, chunk: int = 300) -> int:
    """Centros de trabajo con su costo por hora. Es la base para valorizar la mano de
    obra del SE08 con horas reales en vez de un % sobre los materiales."""
    model = "mrp.workcenter"
    table = TB_WORKCENTERS

    if not _model_exists(odoo, model):
        print(f"⚠️ {model} no disponible en esta base; se omite")
        return 0

    desired = [
        "id", "name", "code", "costs_hour", "employee_costs_hour",
        "active", "company_id", "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            company_id, company_name = m2o(r.get("company_id"))

            # Odoo 17+ separa employee_costs_hour; costs_hour sigue siendo el costo del centro.
            costo_hora = r.get("costs_hour")
            if costo_hora in (None, False, 0) and r.get("employee_costs_hour") not in (None, False):
                costo_hora = r.get("employee_costs_hour")

            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "code": (r.get("code") or "").strip() or None,
                "costs_hour": _num_budget(costo_hora),
                # Igual que en mrp.routing.workcenter: bool() directo, NO
                # parse_odoo_bool(), que convierte False -> None. Con el helper
                # los centros de trabajo archivados quedaban en NULL (11 de 24
                # al 07-09-2026) en vez de false.
                "active": bool(r.get("active")),
                "company_id": company_id,
                "company_name": company_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ mrp_workcenters incremental: {total} filas (desde write_date>{last})")
    return total


def sync_mrp_routing_workcenters_incremental(odoo: OdooClient, chunk: int = 800,
                                             full: bool = False) -> int:
    """Operaciones de ruta por BOM: la fuente de horas del SE08.
    time_cycle es el valor efectivo con que Odoo costea; time_cycle_manual es el
    ingresado a mano y queda como respaldo cuando time_mode='manual'.
    bom_code se resuelve leyendo mrp.bom por id (no se confia en el display_name del m2o).

    ACTIVE: se espeja el campo `active` de Odoo, y NO se mezcla con is_active (que es
    el flag de fantasmas del espejo). Se lee con active_test=False a proposito —para
    poder marcar como archivada una operacion que ya lo esta—, asi que sin espejar
    `active` las operaciones archivadas entran indistinguibles de las vivas: en Odoo
    `bom.operation_ids` las excluye y el espejo las sumaba igual. Caso real
    (07-09-2026): la operacion 12733 "FABRICACION AMBULANCIA MODULADA AEB/AEA/ATS"
    (12.690 min = 211,5 h) archivada en la LdM 7741 del modulo SE08-0414 MUEBLE PORTA
    BOLSOS ALUMINIO —donde Odoo muestra 2 operaciones por 14 h— inflaba en 432,7 h el
    arbol del PT-000018 y su precio sugerido en 3,2%.
    Todo consumidor de horas debe filtrar `active is not false`.

    FULL: el incremental por write_date nunca vuelve a mirar una fila vieja, asi que
    una operacion archivada hace meses no se corrige sola. El job diario la llama con
    full=True para reestampar `active` en todas las filas."""
    model = "mrp.routing.workcenter"
    table = TB_ROUTING_WORKCENTERS

    if not _model_exists(odoo, model):
        print(f"⚠️ {model} no disponible en esta base; se omite")
        return 0

    desired = [
        "id", "name", "bom_id", "workcenter_id",
        "time_cycle", "time_cycle_manual", "time_mode",
        "sequence", "active", "company_id", "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = None if full else sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}
    bom_code_cache: Dict[int, Optional[str]] = {}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        pendientes = uniq_ints([
            m2o(r.get("bom_id"))[0] for r in batch
            if m2o(r.get("bom_id"))[0] not in bom_code_cache
        ])
        for part in chunked(pendientes, 300):
            try:
                for b in odoo.search_read("mrp.bom", [["id", "in", part]], ["id", "code"],
                                          limit=len(part), offset=0) or []:
                    bom_code_cache[int(b["id"])] = (b.get("code") or "").strip() or None
            except Exception as e:
                print(f"⚠️ mrp.bom code lookup: {e}")

        rows: List[dict] = []
        for r in batch:
            bom_id, _bom_disp = m2o(r.get("bom_id"))
            wc_id, wc_name = m2o(r.get("workcenter_id"))
            company_id, _company_name = m2o(r.get("company_id"))

            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "bom_id": bom_id,
                "bom_code": bom_code_cache.get(bom_id) if bom_id else None,
                "workcenter_id": wc_id,
                "workcenter_name": wc_name,
                "time_cycle": _num_budget(r.get("time_cycle")),
                "time_cycle_manual": _num_budget(r.get("time_cycle_manual")),
                "time_mode": (r.get("time_mode") or "").strip() or None,
                "sequence": r.get("sequence"),
                # 'active' va con bool() directo, NO con parse_odoo_bool():
                # ese helper convierte False -> None (porque en el JSON-RPC de Odoo
                # False es "vacio" para m2o y char), y aca False es el dato que
                # importa: la operacion archivada. Con parse_odoo_bool las 2.657
                # archivadas quedaron en NULL y siguieron sumando horas.
                "active": bool(r.get("active")),
                "company_id": company_id,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ mrp_routing_workcenters {'FULL' if full else 'incremental'}: "
          f"{total} filas (desde write_date>{last if not full else 'ALL'})")
    return total


# =========================
# Conciliacion
# =========================


def sync_account_full_reconciles_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "account.full.reconcile"
    table = TB_ACCOUNT_FULL_RECONCILES

    desired = ["id", "name", "create_date", "write_date"]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "create_date": parse_odoo_dt(r.get("create_date")),
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ account_full_reconciles incremental: {total} filas (desde write_date>{last})")
    return total


# =========================
# Stock Valuation
# =========================

def sync_stock_valuation_layers_incremental(odoo: OdooClient, run_ts_iso: str, chunk: int = 1200) -> int:
    model = "stock.valuation.layer"
    table = TB_STOCK_VALUATION_LAYERS

    desired = [
        "id",
        "product_id",
        "stock_move_id",
        "company_id",
        "description",
        "quantity",
        "unit_cost",
        "value",
        "remaining_qty",
        "remaining_value",
        "create_date",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total_rows = 0
    affected = 0
    ctx = {"active_test": False}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        prod_ids_batch: List[int] = []
        for r in batch:
            pid, _ = m2o(r.get("product_id"))
            if pid:
                prod_ids_batch.append(pid)

        prod_map = fetch_product_map(odoo, prod_ids_batch, chunk_ids=300)

        rows: List[dict] = []
        for r in batch:
            svl_id = int(r["id"])

            product_id, _ = m2o(r.get("product_id"))
            stock_move_id, stock_move_name = m2o(r.get("stock_move_id"))
            company_id, company_name = m2o(r.get("company_id"))

            pinfo = prod_map.get(int(product_id or 0), {})
            product_display = pinfo.get("display") or "—"
            product_tmpl_id = pinfo.get("product_tmpl_id")

            row = {
                "odoo_id": svl_id,
                "product_id": product_id,
                "product_name": product_display,
                "product_tmpl_id": product_tmpl_id,

                "stock_move_id": stock_move_id,
                "stock_move_name": stock_move_name,

                "company_id": company_id,
                "company_name": company_name,

                "description": r.get("description"),
                "quantity": r.get("quantity"),
                "unit_cost": r.get("unit_cost"),
                "value": r.get("value"),
                "remaining_qty": r.get("remaining_qty"),
                "remaining_value": r.get("remaining_value"),

                "create_date": parse_odoo_dt(r.get("create_date")),
                "write_date": parse_odoo_dt(r.get("write_date")),

                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }

            row["row_hash"] = make_hash(row, [
                "odoo_id",
                "product_id", "product_name", "product_tmpl_id",
                "stock_move_id", "stock_move_name",
                "company_id", "company_name",
                "description",
                "quantity", "unit_cost", "value",
                "remaining_qty", "remaining_value",
                "create_date", "write_date",
                "is_active", "missing_since"
            ])

            rows.append(row)

        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_stock_valuation_layers", rows, batch_size=BATCH_VALUATION)

    print(f"✅ stock_valuation_layers incremental: fetched={total_rows} | db_affected={affected} (desde write_date>{last})")
    return total_rows

# =========================
# Stock Quant sync
# =========================

def get_location_id_by_complete_name(odoo: OdooClient, complete_name: str) -> Optional[int]:
    rows = odoo.search_read(
        "stock.location",
        [["complete_name", "=", complete_name]],
        ["id", "complete_name"],
        limit=10,
        offset=0,
        order="id asc",
        context={"active_test": False},
    ) or []
    if not rows:
        return None
    return int(rows[0]["id"])

STOCK_QUANT_LOCATION_IDS = [
    int(x) for x in os.getenv(
        "STOCK_QUANT_LOCATION_IDS",
        "8,17,105"
    ).split(",")
]
 
 
def sync_stock_quants_incremental(
    odoo: OdooClient,
    run_ts_iso: str,
    chunk: int = 1500,
    location_ids: Optional[List[int]] = None,
    enable_soft_delete: bool = True,
    soft_delete_days: int = 7,
) -> int:
    """
    Sincroniza stock.quant para las ubicaciones configuradas con
    housekeeping completo (last_seen_at, is_active, missing_since, row_hash).
 
    Args:
        odoo: cliente RPC de Odoo
        run_ts_iso: timestamp del inicio del run (para marcar last_seen_at)
        chunk: tamaño del batch para search_read
        location_ids: lista de location_id a sincronizar. Si None, usa
            STOCK_QUANT_LOCATION_IDS del entorno (default [8, 17, 105]).
        enable_soft_delete: si True, marca como inactivos los quants que
            no se vieron en este run. Default True.
        soft_delete_days: días de gracia antes de eliminar físicamente
            los quants marcados como inactivos. Default 7.
 
    Returns:
        Cantidad de filas fetched desde Odoo (no db_affected).
    """
    model = "stock.quant"
    table = TB_QUANTS
 
    desired = [
        "id", "product_id", "location_id",
        "quantity", "reserved_quantity",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)
 
    # Resolver location_ids — si el usuario no pasó explícito, usar env
    locs = location_ids if location_ids is not None else STOCK_QUANT_LOCATION_IDS
    if not locs:
        print("⚠️ stock_quants: sin location_ids configuradas. Saliendo.")
        return 0
 
    # IMPORTANTE: usamos child_of por cada ubicación para capturar
    # sub-ubicaciones (bins) que cuelgan de cada una.
    # Odoo permite OR entre subdominios con el operador "|".
    # Para 3 ubicaciones: ["|", "|", ["location_id","child_of",8], ["location_id","child_of",17], ["location_id","child_of",105]]
    domain: list = []
    if len(locs) == 1:
        domain.append(["location_id", "child_of", locs[0]])
    else:
        # Agregar (n-1) operadores "|" al inicio, luego los predicados
        for _ in range(len(locs) - 1):
            domain.append("|")
        for lid in locs:
            domain.append(["location_id", "child_of", lid])
 
    # Filtro incremental por write_date (como antes)
    last = sb_get_max_write_date(table)
    if last:
        # Anidar con el filtro de ubicación ya construido
        # Odoo: combinar con "&" no es necesario porque es el default,
        # pero dejamos explícito para evitar confusiones con "|".
        # Truco: insertamos "&" al inicio para forzar AND con lo que sigue
        if domain:
            domain = ["&"] + [domain] if False else domain  # no-op, dejamos claro
        domain.append(["write_date", ">", last])
 
    total_rows = 0
    affected = 0
 
    for batch in iter_search_read_all(
        odoo, model, domain, fields, chunk=chunk,
        context={"active_test": False}
    ):
        rows: List[dict] = []
        for r in batch:
            qid = int(r["id"])
            prod_id, prod_disp = m2o(r.get("product_id"))
            loc_id, loc_disp = m2o(r.get("location_id"))
 
            row = {
                "odoo_id": qid,
                "product_id": prod_id,
                "product_display": prod_disp,
                "location_id": loc_id,
                "location_display": loc_disp,
                "bin_rack": None,  # reservado para futura expansión
                "quantity": r.get("quantity"),
                "reserved_quantity": r.get("reserved_quantity"),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }
 
            # Hash consistente con los otros syncs pesados
            row["row_hash"] = make_hash(row, [
                "odoo_id",
                "product_id", "product_display",
                "location_id", "location_display",
                "bin_rack",
                "quantity", "reserved_quantity",
                "write_date",
                "is_active", "missing_since",
            ])
 
            rows.append(row)
 
        total_rows += len(rows)
        affected += sb_rpc_upsert(
            "rpc_upsert_stock_quants",
            rows,
            batch_size=BATCH_QUANTS,
        )
 
    print(
        f"✅ stock_quants incremental: fetched={total_rows} | "
        f"db_affected={affected} | locs={locs} "
        f"(desde write_date>{last})"
    )
 
    # ─────────────────────────────────────────────────────────────────
    # Soft-delete de quants que no se vieron en este run.
    # IMPORTANTE: esto sólo es correcto cuando el fetch trae el universo
    # completo de quants relevantes. Como filtramos por ubicaciones Y por
    # write_date > last, NO podemos soft-deletear directamente — un quant
    # que no cambió desde el último sync no aparecería en este batch.
    #
    # Solución: el soft-delete se ejecuta SÓLO cuando last=NULL (primer run)
    # o en modo "full resync" (sin filtro de write_date).
    # Para prod, el soft-delete debe correrse periódicamente (ej. 1 vez
    # al día) con un sync completo — ver sync_stock_quants_full_resync.
    # ─────────────────────────────────────────────────────────────────
 
    if enable_soft_delete and not last:
        try:
            res = sb.rpc(
                "rpc_mark_missing_stock_quants",
                {"run_ts": run_ts_iso, "days": soft_delete_days},
            ).execute()
            err = getattr(res, "error", None)
            if err:
                print(f"⚠️ soft-delete stock_quants: {err}")
            else:
                marked = getattr(res, "data", None) or 0
                print(f"✅ soft-delete stock_quants: {marked} marcados inactivos")
        except Exception as e:
            print(f"⚠️ soft-delete stock_quants: {e}")
 
    return total_rows
 
 
def sync_stock_quants_full_resync(
    odoo: OdooClient,
    run_ts_iso: str,
    chunk: int = 1500,
    location_ids: Optional[List[int]] = None,
    soft_delete_days: int = 7,
) -> int:
    """
    Sync FULL (sin filtro write_date) + soft-delete al final.
 
    Pensado para correr 1 vez al día (ej. al inicio del horario laboral)
    para capturar quants eliminados en Odoo que no se ven vía incremental.
 
    El sync incremental normal (cada 20 min) NO hace soft-delete para no
    invalidar quants que simplemente no cambiaron desde el último run.
    """
    model = "stock.quant"
    table = TB_QUANTS
 
    desired = [
        "id", "product_id", "location_id",
        "quantity", "reserved_quantity",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)
 
    locs = location_ids if location_ids is not None else STOCK_QUANT_LOCATION_IDS
    if not locs:
        print("⚠️ stock_quants full resync: sin location_ids. Saliendo.")
        return 0
 
    # Dominio: sólo filtro de ubicación, sin write_date
    domain: list = []
    if len(locs) == 1:
        domain.append(["location_id", "child_of", locs[0]])
    else:
        for _ in range(len(locs) - 1):
            domain.append("|")
        for lid in locs:
            domain.append(["location_id", "child_of", lid])
 
    total_rows = 0
    affected = 0
 
    for batch in iter_search_read_all(
        odoo, model, domain, fields, chunk=chunk,
        context={"active_test": False}
    ):
        rows: List[dict] = []
        for r in batch:
            qid = int(r["id"])
            prod_id, prod_disp = m2o(r.get("product_id"))
            loc_id, loc_disp = m2o(r.get("location_id"))
 
            row = {
                "odoo_id": qid,
                "product_id": prod_id,
                "product_display": prod_disp,
                "location_id": loc_id,
                "location_display": loc_disp,
                "bin_rack": None,
                "quantity": r.get("quantity"),
                "reserved_quantity": r.get("reserved_quantity"),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }
            row["row_hash"] = make_hash(row, [
                "odoo_id", "product_id", "product_display",
                "location_id", "location_display",
                "bin_rack", "quantity", "reserved_quantity",
                "write_date", "is_active", "missing_since",
            ])
            rows.append(row)
 
        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_stock_quants", rows, batch_size=BATCH_QUANTS)
 
    print(
        f"✅ stock_quants FULL resync: fetched={total_rows} | "
        f"db_affected={affected} | locs={locs}"
    )
 
    # Soft-delete: ahora sí es seguro porque fetchamos el universo completo
    try:
        res = sb.rpc(
            "rpc_mark_missing_stock_quants",
            {"run_ts": run_ts_iso, "days": soft_delete_days},
        ).execute()
        err = getattr(res, "error", None)
        if err:
            print(f"⚠️ soft-delete stock_quants: {err}")
        else:
            marked = getattr(res, "data", None) or 0
            print(f"✅ soft-delete stock_quants: {marked} marcados inactivos")
    except Exception as e:
        print(f"⚠️ soft-delete stock_quants: {e}")
 
    return total_rows
 
 

# =========================
# Product sync + cache
# =========================
_PRODUCT_CACHE: Dict[int, Dict[str, Optional[Any]]] = {}
CTX_ALL_PRODUCTS = {"active_test": False}

# -------------------------
# EETT (Especificación Técnica) — campos Studio sobre product.template
# -------------------------
# Creados en Odoo (sep-2026) para consolidar la ficha técnica en el ERP y poder
# armar catálogos automáticos cruzando lo comercial con lo técnico.
# Se leen también en product.product: product.product _inherits product.template,
# así que Odoo los expone en el variant sin joins. Si algún día se mueven o se
# renombran, available_fields() los descarta solo y el sync sigue corriendo.
ETT_FIELD_MAP: Dict[str, str] = {
    "x_studio_nombre_comercial": "nombre_comercial",
    # Studio botó la "ó": el nombre técnico real es x_studio_descripcin (confirmado en
    # producción el 2026-12-09). Con x_studio_descripcion el campo no existía y
    # available_fields() lo descartaba sin avisar, así que descripcion_ett nunca se llenó.
    "x_studio_descripcin":       "descripcion_ett",
    "x_studio_item":             "item",
    "x_studio_seccion":          "seccion",
}
ETT_ODOO_FIELDS: List[str] = list(ETT_FIELD_MAP.keys())
ETT_SB_COLUMNS:  List[str] = list(ETT_FIELD_MAP.values())


def _ett_clean(v: Any) -> Optional[str]:
    """Odoo devuelve False para char/text vacíos; en el espejo queremos NULL."""
    if v is False or v is None:
        return None
    s = str(v).strip()
    return s or None


def ett_cols(r: dict, fields: List[str]) -> Dict[str, Optional[str]]:
    """Columnas EETT de una fila, SOLO para los campos que el modelo realmente tiene.

    Devolver un dict vacío cuando el campo no existe es deliberado: un upsert con
    la clave presente y valor None sobrescribiría con NULL lo que ya estuviera
    cargado en Supabase.
    """
    out: Dict[str, Optional[str]] = {}
    for odoo_field, col in ETT_FIELD_MAP.items():
        if odoo_field in fields:
            out[col] = _ett_clean(r.get(odoo_field))
    return out


# -------------------------
# Ubicación en bodega (bins) — many2many Studio sobre product.template
# -------------------------
# Campo x_studio_ubicacin_en_bodega (sic, la "ó" viene caída desde Studio) que
# apunta al modelo custom x_ubicaciones_bodega (etiquetas tipo "2B-161"). NO es
# stock.location: los quants siguen saliendo de stock_quants; esto es la
# ubicación física "nominal" que Bodega etiqueta a mano en la ficha.
# Se guarda en dos columnas: ids (para joins / filtros exactos) y nombres
# (para mostrar sin resolver nada). product.product lo hereda del template.
UBIC_ODOO_FIELD = "x_studio_ubicacin_en_bodega"
UBIC_MODEL      = "x_ubicaciones_bodega"
UBIC_COL_IDS    = "ubicacion_bodega_ids"
UBIC_COL_NAMES  = "ubicacion_bodega"


def ubic_cols(odoo: "OdooClient", r: dict, fields: List[str]) -> Dict[str, Any]:
    """Columnas de ubicación en bodega de una fila. Dict vacío si el campo no existe
    en el modelo (misma lógica que ett_cols: no pisar con NULL lo ya cargado).
    Sin etiquetas en Odoo -> ambas columnas NULL (sí se propaga el borrado)."""
    if UBIC_ODOO_FIELD not in fields:
        return {}
    ids = uniq_ints(r.get(UBIC_ODOO_FIELD) or [])
    if not ids:
        return {UBIC_COL_IDS: None, UBIC_COL_NAMES: None}
    names = m2m_names(odoo, UBIC_MODEL, ids)
    return {UBIC_COL_IDS: ids, UBIC_COL_NAMES: names}

def sync_product_products_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "product.product"
    table = TB_PRODUCTS

    desired = ["id", "default_code", "name", "barcode", "active", "write_date", "standard_price", "product_tmpl_id"] + ETT_ODOO_FIELDS + [UBIC_ODOO_FIELD]
    fields = available_fields(odoo, model, desired)

    domain: list = []
    last = sb_get_max_write_date(table)
    if last:
        domain = [["write_date", ">", last]]

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=CTX_ALL_PRODUCTS):
        rows: List[dict] = []
        for r in batch:
            pid = int(r["id"])
            code = (r.get("default_code") or "").strip() or None
            name = (r.get("name") or "").strip() or None
            barcode = (r.get("barcode") or "").strip() or None
            std = r.get("standard_price")
            tmpl_id, _tmpl_name = m2o(r.get("product_tmpl_id"))


            display = f"[{code}] {name}" if code and name else (name or (code and f"[{code}]") or "—")

            rows.append({
                "odoo_id": pid,
                "default_code": code,
                "name": name,
                "barcode": barcode,
                "standard_price": std,
                "active": r.get("active"),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "product_tmpl_id": tmpl_id,   # ✅ clave
                **ett_cols(r, fields),        # ✅ EETT heredada del template
                **ubic_cols(odoo, r, fields), # ✅ ubicación en bodega (heredada)
            })

            _PRODUCT_CACHE[pid] = {
                "default_code": code,
                "name": name,
                "display": display,
                "standard_price": std,
                "product_tmpl_id": tmpl_id,
            }


        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ product_products incremental: {total} filas")
    return total

def fetch_product_map(odoo: OdooClient, product_ids: List[int], chunk_ids: int = 300) -> Dict[int, Dict[str, Optional[Any]]]:
    product_ids_u = uniq_ints(product_ids)
    if not product_ids_u:
        return {}

    missing = [pid for pid in product_ids_u if pid not in _PRODUCT_CACHE]
    if missing:
        desired = ["id", "default_code", "name", "barcode", "active", "write_date", "standard_price", "product_tmpl_id"] + ETT_ODOO_FIELDS
        fields = available_fields(odoo, "product.product", desired)

        upsert_rows: List[dict] = []
        for part in chunked(missing, chunk_ids):
            domain = [["id", "in", part]]
            rows = odoo.search_read("product.product", domain, fields, limit=100000, offset=0, order="id asc", context=CTX_ALL_PRODUCTS)
            for r in rows:
                pid = int(r["id"])
                code = (r.get("default_code") or "").strip() or None
                name = (r.get("name") or "").strip() or None
                barcode = (r.get("barcode") or "").strip() or None
                std = r.get("standard_price")

                tmpl_id, _ = m2o(r.get("product_tmpl_id"))  # ✅ AQUÍ faltaba

                display = f"[{code}] {name}" if code and name else (name or (code and f"[{code}]") or "—")

                _PRODUCT_CACHE[pid] = {
                    "default_code": code,
                    "name": name,
                    "display": display,
                    "standard_price": std,
                    "product_tmpl_id": tmpl_id,  # ✅ ok
                }

                upsert_rows.append({
                    "odoo_id": pid,
                    "default_code": code,
                    "name": name,
                    "barcode": barcode,
                    "standard_price": std,
                    "active": r.get("active"),
                    "write_date": parse_odoo_dt(r.get("write_date")),
                    "product_tmpl_id": tmpl_id,  # ✅ ok
                    **ett_cols(r, fields),       # ✅ EETT
                })


        if upsert_rows:
            sb_upsert_basic(TB_PRODUCTS, upsert_rows, on_conflict="odoo_id", batch_size=1000)

        for pid in missing:
            if pid not in _PRODUCT_CACHE:
                _PRODUCT_CACHE[pid] = {"default_code": None, "name": None, "display": "—", "standard_price": None}

    return {pid: _PRODUCT_CACHE.get(pid, {"default_code": None, "name": None, "display": "—", "standard_price": None}) for pid in product_ids_u}

def sync_product_templates_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "product.template"
    table = TB_PRODUCT_TEMPLATES

    desired = [
        "id",
        "name",
        "default_code",
        "barcode",
        "active",
        "type",
        "uom_id",
        "uom_po_id",
        "categ_id",
        "standard_price",
        "write_date",
        "create_date",   # ✅ KPI Modulación: quién y cuándo creó el producto
        "create_uid",
    ] + ETT_ODOO_FIELDS + [UBIC_ODOO_FIELD]
    fields = available_fields(odoo, model, desired)

    domain: list = []
    last = sb_get_max_write_date(table)
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            tid = int(r["id"])

            uom_id, uom_name = m2o(r.get("uom_id"))
            uom_po_id, uom_po_name = m2o(r.get("uom_po_id"))
            categ_id, categ_name = m2o(r.get("categ_id"))

            rows.append({
                "odoo_id": tid,
                "name": (r.get("name") or "").strip() or None,
                "default_code": (r.get("default_code") or "").strip() or None,
                "barcode": (r.get("barcode") or "").strip() or None,
                "active": r.get("active"),
                "type": r.get("type"),
                "uom_id": uom_id,
                "uom_name": uom_name,
                "uom_po_id": uom_po_id,
                "uom_po_name": uom_po_name,
                "categ_id": categ_id,
                "categ_name": categ_name,
                "standard_price": r.get("standard_price"),
                "write_date": parse_odoo_dt(r.get("write_date")),
                **creacion_cols(r, fields, table),  # ✅ creación (KPI Modulación)
                **ett_cols(r, fields),         # ✅ EETT
                **ubic_cols(odoo, r, fields),  # ✅ ubicación en bodega
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ product_templates incremental: {total} filas")
    return total

def backfill_product_templates_from_products(odoo: OdooClient, chunk_ids: int = 300) -> int:
    """
    Inserta/actualiza product_templates para los product_tmpl_id que existen en product_products,
    pero aún no están en product_templates.
    Útil para primer poblamiento rápido.
    """
    # 1) tomar templates referenciados desde variants
    res = (
        sb.table(TB_PRODUCTS)
        .select("product_tmpl_id")
        .not_.is_("product_tmpl_id", "null")
        .limit(20000)
        .execute()
    )
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase error leyendo {TB_PRODUCTS} product_tmpl_id: {err}")

    tmpl_ids = uniq_ints([r.get("product_tmpl_id") for r in (getattr(res, "data", None) or [])])
    if not tmpl_ids:
        print("✅ product_templates backfill: no hay tmpl_ids en product_products")
        return 0

    # 2) filtrar los que ya existen en product_templates
    # (traemos existentes por chunks para no meter IN gigante)
    existing: set[int] = set()
    for part in chunked(tmpl_ids, 1000):
        r2 = sb.table(TB_PRODUCT_TEMPLATES).select("odoo_id").in_("odoo_id", part).execute()
        e2 = getattr(r2, "error", None)
        if e2:
            raise RuntimeError(f"Supabase error leyendo {TB_PRODUCT_TEMPLATES}: {e2}")
        for x in (getattr(r2, "data", None) or []):
            existing.add(int(x["odoo_id"]))

    missing = [tid for tid in tmpl_ids if int(tid) not in existing]
    if not missing:
        print("✅ product_templates backfill: ya estaban todos")
        return 0

    # 3) pedirlos a Odoo y upsert
    desired = [
        "id","name","default_code","barcode","active","type",
        "uom_id","uom_po_id","categ_id","write_date",
        "create_date","create_uid",
    ] + ETT_ODOO_FIELDS + [UBIC_ODOO_FIELD]
    fields = available_fields(odoo, "product.template", desired)

    rows: List[dict] = []
    for part in chunked(missing, chunk_ids):
        batch = odoo.search_read(
            "product.template",
            [["id", "in", part]],
            fields,
            limit=100000,
            offset=0,
            order="id asc",
            context={"active_test": False},
        ) or []
        for r in batch:
            tid = int(r["id"])
            uom_id, uom_name = m2o(r.get("uom_id"))
            uom_po_id, uom_po_name = m2o(r.get("uom_po_id"))
            categ_id, categ_name = m2o(r.get("categ_id"))

            rows.append({
                "odoo_id": tid,
                "name": (r.get("name") or "").strip() or None,
                "default_code": (r.get("default_code") or "").strip() or None,
                "barcode": (r.get("barcode") or "").strip() or None,
                "active": r.get("active"),
                "type": r.get("type"),
                "uom_id": uom_id,
                "uom_name": uom_name,
                "uom_po_id": uom_po_id,
                "uom_po_name": uom_po_name,
                "categ_id": categ_id,
                "categ_name": categ_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
                **creacion_cols(r, fields, TB_PRODUCT_TEMPLATES),  # ✅ creación
                **ett_cols(r, fields),         # ✅ EETT
                **ubic_cols(odoo, r, fields),  # ✅ ubicación en bodega
            })

    sb_upsert_basic(TB_PRODUCT_TEMPLATES, rows, on_conflict="odoo_id", batch_size=1000)
    print(f"✅ product_templates backfill desde product_products: {len(rows)}")
    return len(rows)


# =========================
# Creación de product.template: backfill (KPI Modulación)
# =========================
def backfill_product_templates_creacion(odoo: OdooClient, chunk_ids: int = 1000,
                                        limit_ids: int = 50000) -> int:
    """Llena create_date / create_uid / create_uid_name en los templates que ya
    estaban en el espejo antes de agregar las columnas.

    Idempotente: lee de Supabase los que tienen create_date NULL (paginando por
    odoo_id, PostgREST corta en 1.000 filas) y se los pide a Odoo. Cuando termina
    queda en no-op, así que puede correr en todos los ciclos.
    """
    if not sb_has_column(TB_PRODUCT_TEMPLATES, "create_uid"):
        return 0

    ids: List[int] = []
    last_id = 0
    while len(ids) < limit_ids:
        res = (
            sb.table(TB_PRODUCT_TEMPLATES)
            .select("odoo_id")
            .is_("create_date", "null")
            .gt("odoo_id", last_id)
            .order("odoo_id")
            .limit(1000)
            .execute()
        )
        err = getattr(res, "error", None)
        if err:
            raise RuntimeError(f"Supabase error leyendo templates sin create_date: {err}")
        data = getattr(res, "data", None) or []
        if not data:
            break
        ids.extend(int(r["odoo_id"]) for r in data)
        last_id = ids[-1]

    if not ids:
        print("✅ product_templates creación: nada pendiente")
        return 0

    fields = available_fields(odoo, "product.template", ["id", "create_date", "create_uid"])
    total = 0
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read("product.template", [["id", "in", part]], fields,
                                 limit=100000, offset=0, order="id asc",
                                 context={"active_test": False}) or []
        rows = [{"odoo_id": int(r["id"]), **creacion_cols(r, fields, TB_PRODUCT_TEMPLATES)}
                for r in batch]
        rows = [r for r in rows if r.get("create_date")]
        if rows:
            sb_upsert_basic(TB_PRODUCT_TEMPLATES, rows, on_conflict="odoo_id", batch_size=1000)
            total += len(rows)

    print(f"✅ product_templates creación backfill: {total}/{len(ids)} templates")
    return total


# =========================
# EETT: backfill completo
# =========================
def backfill_product_ett(
    odoo: OdooClient,
    chunk: int = 1000,
    only_filled: bool = True,
    default_code_prefix: Optional[str] = None,
) -> dict:
    """Recorre product.template y baja SOLO los campos EETT al espejo.

    Por qué existe: el incremental avanza por write_date. Los productos que ya
    tenían la ficha cargada ANTES de agregar estas columnas en Supabase no
    vuelven a aparecer en el incremental hasta que alguien los vuelva a tocar en
    Odoo. Este backfill los trae igual. También sirve como red de seguridad si
    alguien edita la ficha directo en Supabase.

    Args:
        only_filled: True (default) trae solo templates con al menos un campo
            EETT lleno. Es mucho más barato que recorrer los ~12.500 templates y
            no borra nada: lo vacío en Odoo ya está vacío en el espejo.
            Ponerlo en False propaga también los borrados de ficha.
        default_code_prefix: acota a una familia de códigos, p.ej. "SE08".

    Devuelve: {"templates": n, "variants": n}
    """
    model = "product.template"

    desired = ["id", "write_date"] + ETT_ODOO_FIELDS
    fields = available_fields(odoo, model, desired)

    presentes = [f for f in ETT_ODOO_FIELDS if f in fields]
    if not presentes:
        print("⏭️  EETT backfill: ningún campo x_studio_* de EETT existe en product.template")
        return {"templates": 0, "variants": 0}

    domain: list = []
    if default_code_prefix:
        domain.append(["default_code", "=like", f"{default_code_prefix}%"])
    if only_filled:
        # OR encadenado en notación polaca: ["|", c1, "|", c2, "|", c3, c4]
        conds = [[f, "!=", False] for f in presentes]
        domain += ["|"] * (len(conds) - 1) + conds

    tmpl_rows: List[dict] = []
    ett_by_tmpl: Dict[int, Dict[str, Optional[str]]] = {}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context={"active_test": False}):
        for r in batch:
            tid = int(r["id"])
            cols = ett_cols(r, fields)
            ett_by_tmpl[tid] = cols
            tmpl_rows.append({"odoo_id": tid, **cols})

    if not tmpl_rows:
        print("✅ EETT backfill: no hay templates con ficha para bajar")
        return {"templates": 0, "variants": 0}

    sb_upsert_basic(TB_PRODUCT_TEMPLATES, tmpl_rows, on_conflict="odoo_id", batch_size=1000)

    # Propagar al variant. Se resuelve leyendo el mapa desde Supabase en vez de
    # volver a preguntarle a Odoo: product_products ya tiene product_tmpl_id.
    variant_rows: List[dict] = []
    tmpl_ids = list(ett_by_tmpl.keys())
    for part in chunked(tmpl_ids, 500):
        res = (
            sb.table(TB_PRODUCTS)
            .select("odoo_id,product_tmpl_id")
            .in_("product_tmpl_id", part)
            .execute()
        )
        err = getattr(res, "error", None)
        if err:
            raise RuntimeError(f"Supabase error leyendo variants por template: {err}")
        for row in (getattr(res, "data", None) or []):
            tid = int(row["product_tmpl_id"])
            cols = ett_by_tmpl.get(tid)
            if cols:
                variant_rows.append({"odoo_id": int(row["odoo_id"]), **cols})

    if variant_rows:
        sb_upsert_basic(TB_PRODUCTS, variant_rows, on_conflict="odoo_id", batch_size=1000)

    print(f"✅ EETT backfill: {len(tmpl_rows)} templates | {len(variant_rows)} variants "
          f"| only_filled={only_filled} | prefix={default_code_prefix or '—'}")
    return {"templates": len(tmpl_rows), "variants": len(variant_rows)}


# =========================
# Ubicación en bodega: backfill completo
# =========================
def backfill_product_ubicaciones(
    odoo: OdooClient,
    chunk: int = 1000,
    only_filled: bool = True,
) -> dict:
    """Recorre product.template y baja SOLO la ubicación en bodega al espejo.

    Misma razón que backfill_product_ett: el incremental avanza por write_date y
    los productos que ya tenían bins etiquetados antes de crear las columnas no
    vuelven a pasar hasta que alguien los toque en Odoo. Odoo tampoco actualiza
    write_date del template cuando solo cambia una m2m en algunos casos, así que
    este backfill en el full diario es la red de seguridad.

    Args:
        only_filled: True (default) trae solo templates con al menos un bin.
            False recorre todos y propaga también los bins borrados.

    Devuelve: {"templates": n, "variants": n}
    """
    model = "product.template"
    fields = available_fields(odoo, model, ["id", "write_date", UBIC_ODOO_FIELD])
    if UBIC_ODOO_FIELD not in fields:
        print(f"⏭️  Ubicaciones backfill: {UBIC_ODOO_FIELD} no existe en product.template")
        return {"templates": 0, "variants": 0}

    domain: list = []
    if only_filled:
        domain.append([UBIC_ODOO_FIELD, "!=", False])

    tmpl_rows: List[dict] = []
    ubic_by_tmpl: Dict[int, Dict[str, Any]] = {}

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context={"active_test": False}):
        for r in batch:
            tid = int(r["id"])
            cols = ubic_cols(odoo, r, fields)
            ubic_by_tmpl[tid] = cols
            tmpl_rows.append({"odoo_id": tid, **cols})

    if not tmpl_rows:
        print("✅ Ubicaciones backfill: no hay templates con bins para bajar")
        return {"templates": 0, "variants": 0}

    sb_upsert_basic(TB_PRODUCT_TEMPLATES, tmpl_rows, on_conflict="odoo_id", batch_size=1000)

    # Propagar al variant vía product_products.product_tmpl_id (ya está en el espejo).
    variant_rows: List[dict] = []
    for part in chunked(list(ubic_by_tmpl.keys()), 500):
        res = (
            sb.table(TB_PRODUCTS)
            .select("odoo_id,product_tmpl_id")
            .in_("product_tmpl_id", part)
            .execute()
        )
        err = getattr(res, "error", None)
        if err:
            raise RuntimeError(f"Supabase error leyendo variants por template: {err}")
        for row in (getattr(res, "data", None) or []):
            cols = ubic_by_tmpl.get(int(row["product_tmpl_id"]))
            if cols:
                variant_rows.append({"odoo_id": int(row["odoo_id"]), **cols})

    if variant_rows:
        sb_upsert_basic(TB_PRODUCTS, variant_rows, on_conflict="odoo_id", batch_size=1000)

    print(f"✅ Ubicaciones backfill: {len(tmpl_rows)} templates | {len(variant_rows)} variants "
          f"| only_filled={only_filled}")
    return {"templates": len(tmpl_rows), "variants": len(variant_rows)}



# =========================
# Incremental: CRM
# =========================
def _clean_char(v):
    """Helper: limpia campos char que Odoo devuelve como False → None"""
    if v is False or v is None:
        return None
    s = str(v).strip()
    if s.lower() in ("false", ""):
        return None
    return s
 
 
# Cache de nombres para many2many: {modelo: {id: nombre}}.
# x_studio_estado_de_garanta_3 y x_studio_estado_fiel_cumplimiento_2 apuntan al
# MISMO modelo (x_estado_de_garantia), asi que un solo cache sirve para ambos.
_M2M_CACHE: Dict[str, Dict[int, str]] = {}


def m2m_names(odoo: "OdooClient", model: str, ids) -> Optional[List[str]]:
    """[3, 7] -> ['Emitida', 'Vigente'].  False / [] -> None."""
    if not ids:
        return None
    cache = _M2M_CACHE.setdefault(model, {})
    faltan = [i for i in ids if i not in cache]
    if faltan:
        try:
            recs = odoo.search_read(
                model, [["id", "in", faltan]], ["display_name"],
                limit=len(faltan), offset=0, order="id asc",
            ) or []
        except Exception as e:
            print(f"\u26a0\ufe0f m2m_names({model}): {e}")
            recs = []
        for rec in recs:
            cache[int(rec["id"])] = _clean_char(rec.get("display_name"))
    out = [cache[i] for i in ids if cache.get(i)]
    return out or None


def sync_crm_projects_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "crm.lead"
    table = TB_CRM
 
    desired = [
        # ── Core ──
        "id", "name", "write_date", "create_date",
        "won_status", "stage_id",
        "partner_id", "contact_name", "email_from", "phone",
        "user_id", "expected_revenue",
 
        # ── Existentes ──
        "x_studio_postulamos",
        "x_studio_activacin_preingreso",
        "x_studio_fecha_de_activacin_de_preingreso",
        "x_studio_fvc",
        "x_studio_es_una_licitacin",
        "x_studio_ofertado_neto",
        "x_studio_presupuesto_neto",
        "x_studio_fecha_de_adjudicacin",
        "x_studio_fecha_estimada_de_compra",
        "x_studio_oc",
        # FEOC = Fecha Estimada de la OC (date). Mientras la OC no llega es la
        # promesa de Comercial; cuando llega queda como fecha de la OC. El
        # embudo de OC del scorecard (v_kpi_oc_seguimiento) la usa para decir
        # en qué mes debería aterrizar el colchón adjudicado y levantar atraso.
        "x_studio_feoc",
        # Fecha OC (date): la fecha REAL en que llegó la OC, campo aparte de la
        # FEOC en el bloque CAMPOS BI. FEOC = promesa, Fecha OC = llegada.
        "x_studio_fecha_oc",
        "x_studio_cantidad_de_vehculos",
        "x_studio_fme",
        "x_studio_efme",

        # ── Fechas de licitación cargadas a mano en el CRM ──
        # Bloque FECHAS LICITACION del formulario de crm.lead. Son el respaldo
        # cuando la licitación no está en el espejo mp_licitaciones: sin esto
        # v_daily_comercial no las ve y la fila queda sin fechas.
        "x_studio_date_field_8lj_1ihj2dm7k",            # Fecha de Publicación (date)
        "x_studio_fecha_final_de_preguntas",            # datetime (UTC)
        "x_studio_fecha_de_publicacin_de_respuestas",   # date
        "x_studio_fecha_de_cierre_1",                   # datetime (UTC)
        "x_studio_fecha_de_acto_de_apertura_tcnica_1",  # date
        "x_studio_fecha_de_acto_de_apertura_econmica",  # date
        "x_studio_fecha_real_de_apertura",              # date
        "x_studio_fecha_real_de_adjudicacin",           # date
 
        # ── Segmentación (selection) ──
        "x_studio_empresa",
        "x_studio_tipo_de_cliente",
        # ── Segmentación (many2one) ──
        "x_studio_canal",
        "x_studio_subcanal",
 
        # ── Jefe de Proyecto (many2one) ──
        "x_studio_many2one_field_6v0_1ihnr0rrc",
 
        # ── Oferta ──
        "x_studio_chasis_ofertado",          # many2one
        "x_studio_presupuesto_estimado",
 
        # ── Cualificación (selection) ──
        "x_studio_autoridad_en_la_decisin",
        "x_studio_plazo_de_compra",
        "x_studio_compatibilidad_del_cliente",
 
        # ── BANT ──
        "x_studio_fecha_bant",
        "x_studio_bant_resultado",
 
        # ── Cotización / UET ──
        "x_studio_fecha_envio_cotizacion",
        "x_studio_uet",

        # ── Entrega / liberación ──
        "x_studio_fecha_entregado",
        "x_studio_fecha_liberacion",

        # ── Cierre / pérdida ──
        # Odoo estampa date_closed en write() cuando probability>=100 (ganada)
        # o active=False (perdida: action_set_lost -> action_archive).
        # Verificado 13-ago-2026: 1.332 archivadas == 1.332 won_status='lost'.
        "date_closed",
        "lost_reason_id",
        "probability",
        "active",

        # ── Garantías / fiel cumplimiento ──
        "x_studio_garanta_de_seriedad",            # monetary  "Garantía de seriedad"
        "x_studio_porcentaje_garanta_seriedad_1",  # float     sufijo _1, NO _3
        "x_studio_fiel_cumplimiento",              # monetary
        "x_studio_porcentaje_fiel_cumplimiento",   # float
        "x_studio_estado_de_garanta_3",            # m2m x_estado_de_garantia
        "x_studio_estado_fiel_cumplimiento_2",     # m2m x_estado_de_garantia
        "x_studio_boleta_fiel_sobre",              # selection
        "x_studio_fecha_solicitud_garantia",       # datetime
        "x_studio_fecha_de_vencimiento_emitida",   # date
        "x_studio_poliza_subida",                  # datetime

        # ── Comerciales de alto uso ──
        "x_studio_tipo_de_venta",                  # selection  100%
        "x_studio_producto",                       # selection  95,2%
        "x_studio_detalle_producto_1",             # m2o        94,2%
        "x_studio_monetary_field_81c_1ihnrqn6i",   # monetary   79,1% -> col x_studio_presupuesto_bruto
        "x_studio_presupuesto_unitario",           # monetary   75,7%

        # ── Ciclo de vida / embudo ──
        "date_last_stage_update",                  # datetime   100%
        "date_open",                               # datetime   99,4%
        "day_open",
        "day_close",
        "team_id",                                 # m2o crm.team 99,5%
        "automated_probability",                   # float      76,9%
        "x_studio_caducada",                       # boolean    70,2%
        "tag_ids",                                 # m2m crm.tag ("Estado BTI") 46,5%

        # ── Multas y plazos de licitación ──
        "x_studio_tipo_multa",
        "x_studio_valor_multa",
        "x_studio_multa_diaria",
        "x_studio_multa_sobre",
        "x_studio_total_multa_en_",
        "x_studio_plazo_ofertado_en_dias",
        "x_studio_selection_field_435_1impo93op",  # "Tipo Días" -> col x_studio_tipo_dias
        "x_studio_condicin_termino_anticipado",
        "x_studio_valor_chasis_ofertado",          # integer "Valor Neto Chasis Ofertado" (22-oct-2026)
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])
 
    ctx = {"active_test": False}
    total = 0
 
    def sv(v):
        if v is False or v is None or v == "":
            return None
        s = str(v).strip()
        return s if s else None
 
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            stage_id, stage_name = m2o(r.get("stage_id"))
            partner_id, partner_name = m2o(r.get("partner_id"))
            user_id, user_name = m2o(r.get("user_id"))
 
            # ✅ FIX: many2one procesados con m2o(), no sv()
            canal_id, canal_name = m2o(r.get("x_studio_canal"))
            subcanal_id, subcanal_name = m2o(r.get("x_studio_subcanal"))
            chasis_id, chasis_name = m2o(r.get("x_studio_chasis_ofertado"))
            jefe_id, jefe_name = m2o(r.get("x_studio_many2one_field_6v0_1ihnr0rrc"))

            # many2one nuevos (13-ago-2026)
            lost_id, lost_name = m2o(r.get("lost_reason_id"))
            team_id_, team_name_ = m2o(r.get("team_id"))
            _, detalle_prod_name = m2o(r.get("x_studio_detalle_producto_1"))

            full_name = (r.get("name") or "").strip()
            identificacion = full_name.split(" ", 1)[0].strip() or None
            mp_code, mp_item_no = parse_mp_from_name(full_name)
 
            rows.append({
                # ── Core ──
                "odoo_id":          int(r["id"]),
                "name":             full_name or None,
                "won_status":       r.get("won_status"),
                "stage_id":         stage_id,
                "stage_name":       stage_name,
                "partner_id":       partner_id,
                "partner_name":     partner_name,
                # ✅ FIX: char fields con _clean_char (False → None en vez de "false")
                "contact_name":     _clean_char(r.get("contact_name")),
                "email_from":       _clean_char(r.get("email_from")),
                "phone":            _clean_char(r.get("phone")),
                "user_id":          user_id,
                "user_name":        user_name,
                "expected_revenue": r.get("expected_revenue"),
                "create_date":      parse_odoo_dt(r.get("create_date")),
                "write_date":       parse_odoo_dt(r.get("write_date")),
                "identificacion":   identificacion,
                "mp_tender_code":   mp_code,
                "mp_item_no":       mp_item_no,
 
                # ── Existentes ──
                "x_studio_cantidad_de_vehculos":             r.get("x_studio_cantidad_de_vehculos"),
                "x_studio_ofertado_neto":                    r.get("x_studio_ofertado_neto"),
                "x_studio_presupuesto_neto":                 r.get("x_studio_presupuesto_neto"),
                "x_studio_fecha_de_adjudicacin":             parse_odoo_date(r.get("x_studio_fecha_de_adjudicacin")),
                "x_studio_fecha_estimada_de_compra":         parse_odoo_date(r.get("x_studio_fecha_estimada_de_compra")),
                "x_studio_oc":                               parse_odoo_bool(r.get("x_studio_oc")),
                "x_studio_feoc":                             parse_odoo_date(r.get("x_studio_feoc")),
                "x_studio_fecha_oc":                         parse_odoo_date(r.get("x_studio_fecha_oc")),
                "x_studio_postulamos":                       parse_odoo_bool(r.get("x_studio_postulamos")),
                "x_studio_activacin_preingreso":             parse_odoo_bool(r.get("x_studio_activacin_preingreso")),
                "x_studio_fecha_de_activacin_de_preingreso": parse_odoo_dt(r.get("x_studio_fecha_de_activacin_de_preingreso")),
                "x_studio_fvc":                              parse_odoo_date(r.get("x_studio_fvc")),
                "x_studio_es_una_licitacin":                 r.get("x_studio_es_una_licitacin"),
                "x_studio_fme":                              parse_odoo_dt(r.get("x_studio_fme")),
                "x_studio_efme":                             parse_odoo_dt(r.get("x_studio_efme")),

                # ── Fechas de licitación (CRM) ──
                # Cierre y fin de preguntas son datetime en Odoo (UTC): van con
                # parse_odoo_dt. Con parse_odoo_date se perdería la hora del
                # cierre, que es justo el dato que se mira en la reunión.
                "x_studio_date_field_8lj_1ihj2dm7k":           parse_odoo_date(r.get("x_studio_date_field_8lj_1ihj2dm7k")),
                "x_studio_fecha_final_de_preguntas":           parse_odoo_dt(r.get("x_studio_fecha_final_de_preguntas")),
                "x_studio_fecha_de_publicacin_de_respuestas":  parse_odoo_date(r.get("x_studio_fecha_de_publicacin_de_respuestas")),
                "x_studio_fecha_de_cierre_1":                  parse_odoo_dt(r.get("x_studio_fecha_de_cierre_1")),
                "x_studio_fecha_de_acto_de_apertura_tcnica_1": parse_odoo_date(r.get("x_studio_fecha_de_acto_de_apertura_tcnica_1")),
                "x_studio_fecha_de_acto_de_apertura_econmica": parse_odoo_date(r.get("x_studio_fecha_de_acto_de_apertura_econmica")),
                "x_studio_fecha_real_de_apertura":             parse_odoo_date(r.get("x_studio_fecha_real_de_apertura")),
                "x_studio_fecha_real_de_adjudicacin":          parse_odoo_date(r.get("x_studio_fecha_real_de_adjudicacin")),
 
                # ── Segmentación (selection siguen con sv) ──
                "x_studio_empresa":          sv(r.get("x_studio_empresa")),
                "x_studio_tipo_de_cliente":  sv(r.get("x_studio_tipo_de_cliente")),
 
                # ✅ FIX: many2one guardan SOLO el nombre
                "x_studio_canal":            canal_name,
                "x_studio_subcanal":         subcanal_name,
                "x_studio_chasis_ofertado":  chasis_name,
 
                # ── Jefe de Proyecto ──
                "x_studio_jefe_proyecto_id":   jefe_id,
                "x_studio_jefe_proyecto_name": jefe_name,
 
                # ── Oferta ──
                "x_studio_presupuesto_estimado": r.get("x_studio_presupuesto_estimado") or None,
 
                # ── Cualificación (selection) ──
                "x_studio_autoridad_en_la_decisin":    sv(r.get("x_studio_autoridad_en_la_decisin")),
                "x_studio_plazo_de_compra":            sv(r.get("x_studio_plazo_de_compra")),
                "x_studio_compatibilidad_del_cliente": sv(r.get("x_studio_compatibilidad_del_cliente")),
 
                # ── BANT ──
                "x_studio_fecha_bant":       parse_odoo_date(r.get("x_studio_fecha_bant")),
                "x_studio_bant_resultado":   sv(r.get("x_studio_bant_resultado")),
 
                # ── Cotización / UET ──
                "x_studio_fecha_envio_cotizacion": parse_odoo_date(r.get("x_studio_fecha_envio_cotizacion")),
                "x_studio_uet":                    r.get("x_studio_uet") or None,

                # ── Entrega / liberación ──
                "x_studio_fecha_entregado":  parse_odoo_date(r.get("x_studio_fecha_entregado")),
                "x_studio_fecha_liberacion": parse_odoo_date(r.get("x_studio_fecha_liberacion")),

                # ── Cierre / pérdida ──
                # lost_reason_id es many2one: va con m2o(), NO con sv().
                # odoo_active es el active DE ODOO. NO tocar is_active, que es
                # la marca de soft-delete del espejo (missing_since/last_seen_at).
                #
                # ⚠️ NO usar parse_odoo_bool() aquí: convierte False -> None
                # (criterio "checkbox sin marcar = null", que sirve para los
                # x_studio_*). Para 'active' es fatal: active=False ES el dato
                # que marca la oportunidad perdida, y quedaba NULL.
                "date_closed":      parse_odoo_dt(r.get("date_closed")),
                "lost_reason_id":   lost_id,
                "lost_reason_name": lost_name,
                "probability":      r.get("probability"),
                "odoo_active":      (None if r.get("active") is None else bool(r.get("active"))),

                # ── Garantías / fiel cumplimiento ──
                "x_studio_garanta_de_seriedad":           r.get("x_studio_garanta_de_seriedad"),
                "x_studio_porcentaje_garanta_seriedad_1": r.get("x_studio_porcentaje_garanta_seriedad_1"),
                "x_studio_fiel_cumplimiento":             r.get("x_studio_fiel_cumplimiento"),
                "x_studio_porcentaje_fiel_cumplimiento":  r.get("x_studio_porcentaje_fiel_cumplimiento"),
                "x_studio_estado_de_garanta_3":           m2m_names(odoo, "x_estado_de_garantia", r.get("x_studio_estado_de_garanta_3")),
                "x_studio_estado_fiel_cumplimiento_2":    m2m_names(odoo, "x_estado_de_garantia", r.get("x_studio_estado_fiel_cumplimiento_2")),
                "x_studio_boleta_fiel_sobre":             sv(r.get("x_studio_boleta_fiel_sobre")),
                "x_studio_fecha_solicitud_garantia":      parse_odoo_dt(r.get("x_studio_fecha_solicitud_garantia")),
                "x_studio_fecha_de_vencimiento_emitida":  parse_odoo_date(r.get("x_studio_fecha_de_vencimiento_emitida")),
                "x_studio_poliza_subida":                 parse_odoo_dt(r.get("x_studio_poliza_subida")),

                # ── Comerciales ──
                # ⚠️ ALIAS: la columna del espejo NO se llama igual que el campo
                # de Odoo (Studio le puso nombre mutilado).
                "x_studio_tipo_de_venta":        sv(r.get("x_studio_tipo_de_venta")),
                "x_studio_producto":             sv(r.get("x_studio_producto")),
                "x_studio_detalle_producto_1":   detalle_prod_name,
                "x_studio_presupuesto_bruto":    r.get("x_studio_monetary_field_81c_1ihnrqn6i"),  # ALIAS
                "x_studio_presupuesto_unitario": r.get("x_studio_presupuesto_unitario"),

                # ── Ciclo de vida / embudo ──
                "date_last_stage_update": parse_odoo_dt(r.get("date_last_stage_update")),
                "date_open":              parse_odoo_dt(r.get("date_open")),
                "day_open":               r.get("day_open"),
                "day_close":              r.get("day_close"),
                "team_id":                team_id_,
                "team_name":              team_name_,
                "automated_probability":  r.get("automated_probability"),
                "x_studio_caducada":      parse_odoo_bool(r.get("x_studio_caducada")),
                "tag_names":              m2m_names(odoo, "crm.tag", r.get("tag_ids")),

                # ── Multas y plazos ──
                "x_studio_tipo_multa":                  sv(r.get("x_studio_tipo_multa")),
                "x_studio_valor_multa":                 r.get("x_studio_valor_multa"),
                "x_studio_multa_diaria":                parse_odoo_bool(r.get("x_studio_multa_diaria")),
                "x_studio_multa_sobre":                 sv(r.get("x_studio_multa_sobre")),
                "x_studio_total_multa_en_":             r.get("x_studio_total_multa_en_"),
                "x_studio_plazo_ofertado_en_dias":      r.get("x_studio_plazo_ofertado_en_dias"),
                "x_studio_tipo_dias":                   sv(r.get("x_studio_selection_field_435_1impo93op")),  # ALIAS
                "x_studio_condicin_termino_anticipado": _clean_char(r.get("x_studio_condicin_termino_anticipado")),
                # Odoo integer: 0 = sin llenar -> NULL en el espejo
                "x_studio_valor_chasis_ofertado":       r.get("x_studio_valor_chasis_ofertado") or None,
            })
 
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)
 
    print(f"✅ CRM incremental: {total} filas (desde write_date>{last})")
    return total


def _crm_lead_lines_parent_field(odoo: OdooClient, model: str) -> Optional[str]:
    """Nombre del many2one que apunta a crm.lead en el modelo de líneas.

    Studio lo crea como x_crm_lead_id, pero se descubre por fields_get para no
    depender del nombre: fields_get() del cliente no pide 'relation', así que
    se llama directo.
    """
    try:
        meta = odoo.execute_kw(model, "fields_get", [], {"attributes": ["type", "relation"]})
    except Exception as e:
        print(f"⚠️ {model}: fields_get falló ({e})")
        return None
    if meta.get("x_crm_lead_id", {}).get("relation") == "crm.lead":
        return "x_crm_lead_id"
    for fname, fmeta in meta.items():
        if fmeta.get("type") == "many2one" and fmeta.get("relation") == "crm.lead":
            return fname
    return None


def sync_crm_lead_lines_incremental(odoo: OdooClient, chunk: int = 1000) -> int:
    """Líneas "Chasis ofertado" del lead (Información Oferta en el form de crm.lead).

    Modelo Studio x_crm_lead_line_96c8c -> tabla crm_lead_lines.
      x_studio_chasis_ofertado  m2o x_chasis  -> chasis_id / chasis_name
      x_studio_precio           monetary      -> precio
      x_studio_cantidad         integer       -> cantidad
      (subtotal = precio * cantidad, columna generada en Supabase)

    Incremental por write_date de la LÍNEA (editar una línea no siempre toca el
    write_date del lead). Las líneas borradas las marca reconcile_deletions
    (está en RECONCILE_TARGETS).
    """
    model = MODEL_CRM_LEAD_LINES
    table = TB_CRM_LEAD_LINES

    parent_field = _crm_lead_lines_parent_field(odoo, model)
    if not parent_field:
        print(f"⚠️ {model}: no se encontró el many2one a crm.lead; lead_id quedará NULL")

    desired = [
        "id", "create_date", "write_date",
        "x_name", "x_studio_sequence",
        "x_studio_chasis_ofertado",
        "x_studio_precio",
        "x_studio_cantidad",
    ]
    if parent_field:
        desired.append(parent_field)
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk,
                                      context={"active_test": False}):
        rows: List[dict] = []
        for r in batch:
            lead_id, _ = m2o(r.get(parent_field)) if parent_field else (None, None)
            chasis_id, chasis_name = m2o(r.get("x_studio_chasis_ofertado"))
            precio = r.get("x_studio_precio")
            cantidad = r.get("x_studio_cantidad")
            rows.append({
                "odoo_id":     int(r["id"]),
                "lead_id":     lead_id,
                "sequence":    r.get("x_studio_sequence") if r.get("x_studio_sequence") is not False else None,
                "name":        _clean_char(r.get("x_name")),
                "chasis_id":   chasis_id,
                "chasis_name": chasis_name,
                # monetary/integer: False -> NULL; 0 se respeta (puede ser real)
                "precio":      None if precio is False else precio,
                "cantidad":    None if cantidad is False else cantidad,
                "create_date": parse_odoo_dt(r.get("create_date")),
                "write_date":  parse_odoo_dt(r.get("write_date")),
                "synced_at":   now_utc_iso(),
                "is_active":   True,
            })
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ crm_lead_lines incremental: {total} filas (desde write_date>{last})")
    return total


def backfill_crm_cierre_y_garantias(odoo: OdooClient, chunk: int = 500) -> int:
    """
    Backfill ÚNICO de los campos agregados el 13-ago-2026:
    cierre/pérdida + garantías + comerciales + embudo + multas.

    Por qué hace falta: sync_crm_projects_incremental() avanza por
    write_date > last, así que las columnas nuevas SOLO se llenan en las
    oportunidades que alguien edite. Esto recorre las 3.461 de una pasada.

    Correr una vez; después el incremental las mantiene al día.
    Idempotente: se puede repetir sin daño.
    """
    model = "crm.lead"

    desired = [
        "id", "write_date",
        # cierre / pérdida
        "date_closed", "lost_reason_id", "probability", "active",
        # garantías / fiel cumplimiento
        "x_studio_garanta_de_seriedad", "x_studio_porcentaje_garanta_seriedad_1",
        "x_studio_fiel_cumplimiento", "x_studio_porcentaje_fiel_cumplimiento",
        "x_studio_estado_de_garanta_3", "x_studio_estado_fiel_cumplimiento_2",
        "x_studio_boleta_fiel_sobre", "x_studio_fecha_solicitud_garantia",
        "x_studio_fecha_de_vencimiento_emitida", "x_studio_poliza_subida",
        # comerciales
        "x_studio_tipo_de_venta", "x_studio_producto", "x_studio_detalle_producto_1",
        "x_studio_monetary_field_81c_1ihnrqn6i", "x_studio_presupuesto_unitario",
        # ciclo de vida / embudo
        "date_last_stage_update", "date_open", "day_open", "day_close",
        "team_id", "automated_probability", "x_studio_caducada", "tag_ids",
        # multas y plazos
        "x_studio_tipo_multa", "x_studio_valor_multa", "x_studio_multa_diaria",
        "x_studio_multa_sobre", "x_studio_total_multa_en_",
        "x_studio_plazo_ofertado_en_dias", "x_studio_selection_field_435_1impo93op",
        "x_studio_condicin_termino_anticipado",
        # Valor Neto Chasis Ofertado (22-oct-2026): mismo caso que FEOC, el full
        # diario la rellena en todas las oportunidades de una pasada.
        "x_studio_valor_chasis_ofertado",
        # FEOC (23-sep-2026): el incremental por write_date sólo la llena en las
        # oportunidades que alguien edite; acá entra en las 3.4k de una pasada.
        "x_studio_feoc",
        "x_studio_fecha_oc",
    ]
    fields = available_fields(odoo, model, desired)
    for _f in ("x_studio_feoc", "x_studio_fecha_oc"):
        if _f not in fields:
            print(f"⚠️  crm.lead no tiene el campo {_f}: la columna quedará en NULL")

    # active_test=False es OBLIGATORIO: las perdidas están archivadas y sin esto
    # el search_read no las devuelve (justo las 1.332 que nos interesan).
    ctx = {"active_test": False}

    def sv(v):
        if v is False or v is None or v == "":
            return None
        s = str(v).strip()
        return s if s else None

    total = 0
    for batch in iter_search_read_all(odoo, model, [], fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            lost_id, lost_name = m2o(r.get("lost_reason_id"))
            team_id_, team_name_ = m2o(r.get("team_id"))
            _, detalle_prod_name = m2o(r.get("x_studio_detalle_producto_1"))

            rows.append({
                "odoo_id":          int(r["id"]),
                "write_date":       parse_odoo_dt(r.get("write_date")),

                # cierre / pérdida
                # ⚠️ 'active' va con bool() directo, NO con parse_odoo_bool():
                # ese helper mapea False -> None y perderíamos justo la señal
                # de "perdida" (active=False).
                "date_closed":      parse_odoo_dt(r.get("date_closed")),
                "lost_reason_id":   lost_id,
                "lost_reason_name": lost_name,
                "probability":      r.get("probability"),
                "odoo_active":      (None if r.get("active") is None else bool(r.get("active"))),

                # garantías / fiel cumplimiento
                "x_studio_garanta_de_seriedad":           r.get("x_studio_garanta_de_seriedad"),
                "x_studio_porcentaje_garanta_seriedad_1": r.get("x_studio_porcentaje_garanta_seriedad_1"),
                "x_studio_fiel_cumplimiento":             r.get("x_studio_fiel_cumplimiento"),
                "x_studio_porcentaje_fiel_cumplimiento":  r.get("x_studio_porcentaje_fiel_cumplimiento"),
                "x_studio_estado_de_garanta_3":           m2m_names(odoo, "x_estado_de_garantia", r.get("x_studio_estado_de_garanta_3")),
                "x_studio_estado_fiel_cumplimiento_2":    m2m_names(odoo, "x_estado_de_garantia", r.get("x_studio_estado_fiel_cumplimiento_2")),
                "x_studio_boleta_fiel_sobre":             sv(r.get("x_studio_boleta_fiel_sobre")),
                "x_studio_fecha_solicitud_garantia":      parse_odoo_dt(r.get("x_studio_fecha_solicitud_garantia")),
                "x_studio_fecha_de_vencimiento_emitida":  parse_odoo_date(r.get("x_studio_fecha_de_vencimiento_emitida")),
                "x_studio_poliza_subida":                 parse_odoo_dt(r.get("x_studio_poliza_subida")),

                # comerciales (⚠️ ALIAS en presupuesto_bruto)
                "x_studio_tipo_de_venta":        sv(r.get("x_studio_tipo_de_venta")),
                "x_studio_producto":             sv(r.get("x_studio_producto")),
                "x_studio_detalle_producto_1":   detalle_prod_name,
                "x_studio_presupuesto_bruto":    r.get("x_studio_monetary_field_81c_1ihnrqn6i"),
                "x_studio_presupuesto_unitario": r.get("x_studio_presupuesto_unitario"),

                # ciclo de vida / embudo
                "date_last_stage_update": parse_odoo_dt(r.get("date_last_stage_update")),
                "date_open":              parse_odoo_dt(r.get("date_open")),
                "day_open":               r.get("day_open"),
                "day_close":              r.get("day_close"),
                "team_id":                team_id_,
                "team_name":              team_name_,
                "automated_probability":  r.get("automated_probability"),
                "x_studio_caducada":      parse_odoo_bool(r.get("x_studio_caducada")),
                "tag_names":              m2m_names(odoo, "crm.tag", r.get("tag_ids")),

                # multas y plazos (⚠️ ALIAS en tipo_dias)
                "x_studio_tipo_multa":                  sv(r.get("x_studio_tipo_multa")),
                "x_studio_valor_multa":                 r.get("x_studio_valor_multa"),
                "x_studio_multa_diaria":                parse_odoo_bool(r.get("x_studio_multa_diaria")),
                "x_studio_multa_sobre":                 sv(r.get("x_studio_multa_sobre")),
                "x_studio_total_multa_en_":             r.get("x_studio_total_multa_en_"),
                "x_studio_plazo_ofertado_en_dias":      r.get("x_studio_plazo_ofertado_en_dias"),
                "x_studio_tipo_dias":                   sv(r.get("x_studio_selection_field_435_1impo93op")),
                "x_studio_condicin_termino_anticipado": _clean_char(r.get("x_studio_condicin_termino_anticipado")),
                "x_studio_valor_chasis_ofertado":       r.get("x_studio_valor_chasis_ofertado") or None,

                # FEOC
                "x_studio_feoc":     parse_odoo_date(r.get("x_studio_feoc")),
                "x_studio_fecha_oc": parse_odoo_date(r.get("x_studio_fecha_oc")),
            })

        if rows:
            sb_upsert_basic(TB_CRM, rows, on_conflict="odoo_id", batch_size=1000)
            total += len(rows)
            print(f"  \u21b3 backfill cierre/garantías: {total} filas")

    print(f"\u2705 crm_projects backfill cierre/garantías: {total} filas")
    return total


def backfill_crm_nuevos_campos(
    odoo: OdooClient,
    chunk_ids: int = 300,
    limit_ids: int = 50_000,
) -> int:
    """
    Backfill de los campos nuevos del área privada.
 
    ✅ FIX: ahora también trae los registros que tienen STRINGS CRUDOS
       (formato "[N, '...']") en canal/subcanal/chasis_ofertado —
       legado del bug que los procesaba con sv() en vez de m2o().
    """
    # 1) IDs con null O con strings crudos
    res = (
        sb.table(TB_CRM)
          .select("odoo_id")
          .or_(
              "x_studio_empresa.is.null,"
              "x_studio_tipo_de_cliente.is.null,"
              "x_studio_canal.is.null,"
              "x_studio_canal.like.[%,"              # ✅ NUEVO: string crudo
              "x_studio_subcanal.like.[%,"           # ✅ NUEVO
              "x_studio_chasis_ofertado.like.[%,"    # ✅ NUEVO
              "x_studio_bant_resultado.is.null,"
              "x_studio_fecha_envio_cotizacion.is.null"
          )
          .limit(limit_ids)
          .execute()
    )
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase error leyendo CRM null/crudo: {err}")
 
    ids = uniq_ints([r["odoo_id"] for r in (getattr(res, "data", None) or [])])
    if not ids:
        print("✅ crm_projects backfill: nada que actualizar")
        return 0
 
    print(f"🔄 crm_projects backfill: {len(ids)} candidatos detectados")
 
    desired = [
        "id", "write_date",
        "x_studio_empresa", "x_studio_tipo_de_cliente",
        "x_studio_canal", "x_studio_subcanal",
        "x_studio_many2one_field_6v0_1ihnr0rrc",
        "x_studio_chasis_ofertado", "x_studio_presupuesto_estimado",
        "x_studio_autoridad_en_la_decisin", "x_studio_plazo_de_compra",
        "x_studio_compatibilidad_del_cliente",
        "x_studio_fecha_bant", "x_studio_bant_resultado",
        "x_studio_fecha_envio_cotizacion", "x_studio_uet",
    ]
    fields = available_fields(odoo, "crm.lead", desired)
 
    def sv(v):
        if v is False or v is None or v == "":
            return None
        s = str(v).strip()
        return s if s else None
 
    updated = 0
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read(
            "crm.lead", [["id", "in", part]], fields,
            limit=100_000, offset=0, order="id asc",
            context={"active_test": False},
        ) or []
 
        rows: List[dict] = []
        for r in batch:
            # ✅ FIX: many2one con m2o()
            canal_id, canal_name = m2o(r.get("x_studio_canal"))
            subcanal_id, subcanal_name = m2o(r.get("x_studio_subcanal"))
            chasis_id, chasis_name = m2o(r.get("x_studio_chasis_ofertado"))
            jefe_id, jefe_name = m2o(r.get("x_studio_many2one_field_6v0_1ihnr0rrc"))
 
            rows.append({
                "odoo_id":                              int(r["id"]),
                "write_date":                           parse_odoo_dt(r.get("write_date")),
                "x_studio_empresa":                     sv(r.get("x_studio_empresa")),
                "x_studio_tipo_de_cliente":             sv(r.get("x_studio_tipo_de_cliente")),
 
                # ✅ FIX: many2one → solo nombre
                "x_studio_canal":                       canal_name,
                "x_studio_subcanal":                    subcanal_name,
                "x_studio_chasis_ofertado":             chasis_name,
 
                "x_studio_jefe_proyecto_id":            jefe_id,
                "x_studio_jefe_proyecto_name":          jefe_name,
                "x_studio_presupuesto_estimado":        r.get("x_studio_presupuesto_estimado") or None,
                "x_studio_autoridad_en_la_decisin":     sv(r.get("x_studio_autoridad_en_la_decisin")),
                "x_studio_plazo_de_compra":             sv(r.get("x_studio_plazo_de_compra")),
                "x_studio_compatibilidad_del_cliente":  sv(r.get("x_studio_compatibilidad_del_cliente")),
                "x_studio_fecha_bant":                  parse_odoo_date(r.get("x_studio_fecha_bant")),
                "x_studio_bant_resultado":              sv(r.get("x_studio_bant_resultado")),
                "x_studio_fecha_envio_cotizacion":      parse_odoo_date(r.get("x_studio_fecha_envio_cotizacion")),
                "x_studio_uet":                         r.get("x_studio_uet") or None,
            })
 
        if rows:
            sb_upsert_basic(TB_CRM, rows, on_conflict="odoo_id", batch_size=1000)
            updated += len(rows)
            print(f"  ↳ chunk: {len(rows)} filas (acumulado {updated}/{len(ids)})")
 
    print(f"✅ crm_projects backfill: {updated} filas actualizadas")
    return updated
    

def backfill_crm_fme_efme(
    odoo: OdooClient,
    chunk_ids: int = 300,
    limit_ids: int = 20000,
) -> int:
    """
    Backfill de x_studio_fme / x_studio_efme en crm_projects,
    para registros antiguos que quedaron NULL al agregar columnas.

    - Lee desde Supabase los odoo_id que tengan fme o efme en NULL.
    - Trae esos leads desde Odoo por ID.
    - Upsert SOLO esas columnas + write_date (y opcionalmente name para debug).
    """
    # 1) buscar ids faltantes en Supabase (OR)
    res = (
        sb.table(TB_CRM)
          .select("odoo_id")
          .or_("x_studio_fme.is.null,x_studio_efme.is.null")
          .limit(limit_ids)
          .execute()
    )
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase error leyendo {TB_CRM} null fme/efme: {err}")

    ids = [int(r["odoo_id"]) for r in (getattr(res, "data", None) or []) if r.get("odoo_id") is not None]
    ids = uniq_ints(ids)

    if not ids:
        print("✅ crm_projects: no hay FME/EFME nulos (backfill no requerido)")
        return 0

    # 2) traer desde Odoo solo campos necesarios
    desired = ["id", "write_date", "x_studio_fme", "x_studio_efme"]
    # si quieres debug:
    # desired = ["id", "name", "write_date", "x_studio_fme", "x_studio_efme"]

    fields = available_fields(odoo, "crm.lead", desired)

    updated = 0
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read(
            "crm.lead",
            [["id", "in", part]],
            fields,
            limit=100000,
            offset=0,
            order="id asc",
            context={"active_test": False},
        ) or []

        rows: List[dict] = []
        for r in batch:
            rows.append({
                "odoo_id": int(r["id"]),
                "write_date": parse_odoo_dt(r.get("write_date")),
                # ✅ AJUSTA ESTO SEGÚN EL TIPO REAL EN ODOO:
                # Si son datetime:
                "x_studio_fme": parse_odoo_dt(r.get("x_studio_fme")),
                "x_studio_efme": parse_odoo_dt(r.get("x_studio_efme")),
                # Si son date, reemplaza por:
                # "x_studio_fme": parse_odoo_date(r.get("x_studio_fme")),
                # "x_studio_efme": parse_odoo_date(r.get("x_studio_efme")),
            })

        if rows:
            sb_upsert_basic(TB_CRM, rows, on_conflict="odoo_id", batch_size=1000)
            updated += len(rows)

    print(f"✅ crm_projects backfill fme/efme: {updated} filas actualizadas (sobre {len(ids)} ids candidatos)")
    return updated


# Fechas de licitación del CRM: nombre del campo en Odoo → tipo con el que se
# parsea ("dt" = datetime en UTC, "date" = fecha suelta).
CAMPOS_FECHAS_LICITACION: List[Tuple[str, str]] = [
    ("x_studio_date_field_8lj_1ihj2dm7k",           "date"),  # Fecha de Publicación
    ("x_studio_fecha_final_de_preguntas",           "dt"),    # Fecha Final de Preguntas
    ("x_studio_fecha_de_publicacin_de_respuestas",  "date"),  # Pub. de Respuestas
    ("x_studio_fecha_de_cierre_1",                  "dt"),    # Fecha de Cierre
    ("x_studio_fecha_de_acto_de_apertura_tcnica_1", "date"),  # Apertura Técnica
    ("x_studio_fecha_de_acto_de_apertura_econmica", "date"),  # Apertura Económica
    ("x_studio_fecha_real_de_apertura",             "date"),  # Apertura real
    ("x_studio_fecha_real_de_adjudicacin",          "date"),  # Adjudicación real
]


def backfill_crm_fechas_licitacion(
    odoo: OdooClient,
    chunk_ids: int = 300,
    limit_ids: int = 20000,
    solo_licitaciones: bool = True,
) -> int:
    """
    Backfill de las fechas de licitación del CRM en crm_projects.

    El sync de CRM es incremental por write_date: los leads que nadie tocó
    después del deploy nunca volverían a leerse y quedarían con las columnas
    nuevas en NULL para siempre. Esto los rellena.

    - `solo_licitaciones=True` limita a las oportunidades marcadas como
      licitación en el CRM, que son las únicas que usan ese bloque del
      formulario. Con False pasa por todas.
    - Solo trae los leads que aún no tienen Fecha de Cierre en el espejo, así
      la segunda corrida es casi gratis.
    """
    q = (
        sb.table(TB_CRM)
          .select("odoo_id")
          .is_("x_studio_fecha_de_cierre_1", "null")
          .eq("is_active", True)
    )
    if solo_licitaciones:
        q = q.eq("x_studio_es_una_licitacin", "Licitación")

    res = q.limit(limit_ids).execute()
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase error leyendo {TB_CRM} sin fecha de cierre: {err}")

    ids = uniq_ints([
        int(r["odoo_id"]) for r in (getattr(res, "data", None) or [])
        if r.get("odoo_id") is not None
    ])
    if not ids:
        print("✅ crm_projects: fechas de licitación al día (backfill no requerido)")
        return 0

    desired = ["id", "write_date"] + [n for n, _ in CAMPOS_FECHAS_LICITACION]
    fields = available_fields(odoo, "crm.lead", desired)

    ausentes = [n for n, _ in CAMPOS_FECHAS_LICITACION if n not in fields]
    if ausentes:
        print(f"⚠️  campos de fecha ausentes en Odoo (se ignoran): {', '.join(ausentes)}")

    updated = 0
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read(
            "crm.lead",
            [["id", "in", part]],
            fields,
            limit=100000,
            offset=0,
            order="id asc",
            context={"active_test": False},
        ) or []

        rows: List[dict] = []
        for r in batch:
            fila: dict = {
                "odoo_id": int(r["id"]),
                "write_date": parse_odoo_dt(r.get("write_date")),
            }
            for nombre, tipo in CAMPOS_FECHAS_LICITACION:
                if nombre not in fields:
                    continue
                fila[nombre] = (
                    parse_odoo_dt(r.get(nombre)) if tipo == "dt"
                    else parse_odoo_date(r.get(nombre))
                )
            rows.append(fila)

        if rows:
            sb_upsert_basic(TB_CRM, rows, on_conflict="odoo_id", batch_size=1000)
            updated += len(rows)
            print(f"  ↳ chunk: {len(rows)} filas (acumulado {updated}/{len(ids)})")

    print(f"✅ crm_projects backfill fechas licitación: {updated} filas (sobre {len(ids)} candidatos)")
    return updated



# =========================
# Analitycs Account
# =========================

def sync_account_analytic_accounts_full(odoo: OdooClient, chunk: int = 800) -> int:
    """
    Full sync (recomendado): account.analytic.account con debit/credit/balance.
    NO incremental por write_date porque los saldos pueden cambiar sin cambiar write_date.
    """
    model = "account.analytic.account"
    table = TB_ANALYTIC_ACCOUNTS

    desired = [
        "id",
        "name",
        "code",
        "active",
        "company_id",
        "partner_id",
        "currency_id",
        "debit",
        "credit",
        "balance",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    # Full: traemos todo (incluye inactivos)
    domain: list = []
    ctx = {"active_test": False}

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            company_id, company_name = m2o(r.get("company_id"))
            partner_id, partner_name = m2o(r.get("partner_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))

            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "code": (r.get("code") or "").strip() or None,
                "active": r.get("active"),
                "company_id": company_id,
                "company_name": company_name,
                "partner_id": partner_id,
                "partner_name": partner_name,
                "currency_id": currency_id,
                "currency_name": currency_name,
                "debit": r.get("debit"),
                "credit": r.get("credit"),
                "balance": r.get("balance"),
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ account_analytic_accounts full: {total} filas")
    return total


# =========================
# Presupuesto analitico
# =========================
# POR QUE FULL Y NO INCREMENTAL. committed_amount y achieved_amount son campos
# CALCULADOS: cambian cuando llega una OC o una factura, sin que nadie toque el
# presupuesto, asi que su write_date no se mueve. Un incremental por write_date
# congelaria los numeros en el valor del dia que se creo el presupuesto —
# exactamente el mismo motivo por el que account_analytic_accounts ya va full.
# Son decenas de registros, no miles: el costo es despreciable.
#
# POR QUE INTROSPECTIVO. Odoo movio el presupuesto de crossovered.budget (<=16)
# a budget.analytic / budget.line (17+) y renombro los montos en el camino. En
# vez de fijar nombres se pregunta por fields_get y se cae al modelo legacy si
# el nuevo no existe. Un sync que se muere entero por un campo renombrado es
# peor que uno que omite una columna y lo dice por consola.
#
# QUE MIRAR EN LA PRIMERA CORRIDA. La consola imprime el modelo detectado y los
# campos omitidos. Si aparece "campos no disponibles" con budget_amount,
# committed_amount o achieved_amount, hay que ajustar la lista de deseados con
# los nombres reales ANTES de creerle al panel.

def _model_exists(odoo: OdooClient, model: str) -> bool:
    """True si el modelo esta instalado en esta base. fields_get revienta si no."""
    try:
        return bool(odoo.fields_get(model))
    except Exception:
        return False


def _num_budget(v: Any) -> Optional[float]:
    """Odoo devuelve False donde no hay monto. Se guarda NULL y no 0 para no
    confundir 'sin dato' con 'cero': en un presupuesto no es lo mismo."""
    if v is False or v is None or v == "":
        return None
    try:
        return float(v)
    except Exception:
        return None


def _dist_jsonb(v: Any) -> Optional[dict]:
    """analytic_distribution llega como dict {'701': 100.0} o como False."""
    if isinstance(v, dict) and v:
        return {str(k): v[k] for k in v}
    return None


def _campos_analiticos_budget_line(meta: Dict[str, Any]) -> List[str]:
    """
    Todos los many2one de budget.line que apuntan a account.analytic.account.

    CORRECCION 2026-08-28. La version original asumia que budget.line guarda la
    cuenta en analytic_distribution (jsonb), como purchase.order.line. Medido
    contra la instancia: las 48 lineas llegaron con ese campo en NULL. En este
    Odoo la cuenta viaja en un many2one por plan analitico (x_plan<N>_id), que
    es la columna "Plan Analitico Bertonati" de la ficha.

    No se fija el nombre porque cada plan analitico que alguien cree en Odoo
    agrega otro campo. Se descubren por relation y se guardan todos crudos; que
    hacer cuando hay mas de uno lo decide v_budget_line_analytic, donde la regla
    se ve y se cambia sin volver a sincronizar.
    """
    return sorted(
        f for f, fm in meta.items()
        if fm.get("type") == "many2one"
        and fm.get("relation") == "account.analytic.account"
    )


# Tipos que pueden llevar un rubro. Se dejan fuera binarios, html y los
# x2many: un rubro es un valor, no una lista.
_TIPOS_RUBRO = {"char", "text", "selection", "many2one", "integer"}


def _campos_rubro_budget_line(meta: Dict[str, Any], excluir: List[str]) -> List[str]:
    """
    Campos candidatos a rubro en budget.line (agregado 2026-11-24).

    Los presupuestos nuevos vienen con una linea por rubro (chasis, materia
    prima, documentacion, otros) dentro de la MISMA cuenta analitica, asi que
    el rubro no esta en analytic_plan_fields. En Odoo 18 budget.line estandar
    no tiene un campo de descripcion propio (name es related al presupuesto),
    asi que el rubro tiene que venir de un campo custom (x_* / x_studio_*).

    Se traen TODOS los custom crudos a extra_fields y se elige uno para la
    columna rubro (ver _elegir_campo_rubro). Asi, si el nombre cambia o
    aparece otro campo, el dato ya esta en el espejo y solo cambia la regla.
    """
    excl = set(excluir)
    return sorted(
        f for f, fm in meta.items()
        if f.startswith("x_")
        and f not in excl
        and fm.get("type") in _TIPOS_RUBRO
        and not (fm.get("type") == "many2one"
                 and fm.get("relation") == "account.analytic.account")
    )


def _elegir_campo_rubro(meta: Dict[str, Any], candidatos: List[str]) -> Optional[str]:
    """
    Prioridad: 1) BUDGET_LINE_RUBRO_FIELD si existe en el modelo;
    2) un custom cuyo nombre tecnico o etiqueta diga rubro/categoria/tipo;
    3) el unico custom, si hay uno solo. Si hay varios y ninguno se llama
    parecido, NO se adivina: rubro queda NULL y la consola lo dice.
    """
    if BUDGET_LINE_RUBRO_FIELD:
        if BUDGET_LINE_RUBRO_FIELD in meta:
            return BUDGET_LINE_RUBRO_FIELD
        print(f"⚠️ presupuestos: BUDGET_LINE_RUBRO_FIELD="
              f"{BUDGET_LINE_RUBRO_FIELD} no existe en budget.line; se autodetecta.")
    for clave in ("rubro", "categ", "tipo"):
        for f in candidatos:
            etiqueta = str(meta.get(f, {}).get("string") or "").lower()
            if clave in f.lower() or clave in etiqueta:
                return f
    if len(candidatos) == 1:
        return candidatos[0]
    return None


def _valor_extra(fm: Dict[str, Any], v: Any) -> Any:
    """Normaliza un valor de Odoo para guardarlo en jsonb sin perder la etiqueta."""
    if v is False or v is None or v == "":
        return None
    tipo = fm.get("type")
    if tipo == "many2one":
        _id, _name = m2o(v)
        return {"id": _id, "name": _name}
    if tipo == "selection":
        etiquetas = {str(k): str(l) for k, l in (fm.get("selection") or [])}
        return {"value": v, "label": etiquetas.get(str(v), str(v))}
    return v


def _texto_rubro(valor: Any) -> Optional[str]:
    """Lo que va a la columna rubro: la etiqueta legible, no la clave tecnica."""
    if valor is None:
        return None
    if isinstance(valor, dict):
        t = valor.get("label") or valor.get("name") or valor.get("value")
        return str(t).strip() or None if t is not None else None
    return str(valor).strip() or None


def sync_budgets_full(odoo: OdooClient, run_ts_iso: str, chunk: int = 500) -> int:
    """
    Full sync de presupuestos analiticos hacia odoo_budgets / odoo_budget_lines.

    Odoo 18: budget.analytic (cabecera) + budget.line (lineas).
    Odoo <=16: crossovered.budget + crossovered.budget.lines, normalizado al
    MISMO esquema para que las vistas del espejo no se enteren.
    """
    if _model_exists(odoo, "budget.analytic"):
        head_model, line_model, legacy = "budget.analytic", "budget.line", False
    elif _model_exists(odoo, "crossovered.budget"):
        head_model, line_model, legacy = "crossovered.budget", "crossovered.budget.lines", True
    else:
        print("⏭️  presupuestos: no hay modelo de presupuesto instalado en Odoo, se omite.")
        return 0

    print(f"ℹ️  presupuestos: modelo detectado = {head_model} / {line_model}"
          f"{' (legacy)' if legacy else ''}")

    # ---------- cabeceras ----------
    desired_head = ["id", "name", "state", "date_from", "date_to",
                    "user_id", "company_id", "currency_id", "write_date"]
    if legacy:
        desired_head += ["creating_user_id"]
    else:
        desired_head += ["budget_type", "budget_amount", "committed_amount", "achieved_amount"]

    fields_head = available_fields(odoo, head_model, desired_head)

    heads: Dict[int, dict] = {}
    rows_head: List[dict] = []
    for batch in iter_search_read_all(odoo, head_model, [], fields_head,
                                      chunk=chunk, context={"active_test": False}):
        for r in batch:
            user_id, user_name = m2o(r.get("user_id") or r.get("creating_user_id"))
            company_id, company_name = m2o(r.get("company_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))
            row = {
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "budget_type": r.get("budget_type") or None,
                "state": r.get("state") or None,
                "date_from": parse_odoo_date(r.get("date_from")),
                "date_to": parse_odoo_date(r.get("date_to")),
                "user_id": user_id,
                "user_name": user_name,
                "company_id": company_id,
                "company_name": company_name,
                "currency_id": currency_id,
                "currency_name": currency_name,
                "budget_amount": _num_budget(r.get("budget_amount")),
                "committed_amount": _num_budget(r.get("committed_amount")),
                "achieved_amount": _num_budget(r.get("achieved_amount")),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
            }
            heads[row["odoo_id"]] = row
            rows_head.append(row)

    sb_rpc_upsert("rpc_upsert_odoo_budgets", rows_head, batch_size=500)
    print(f"✅ odoo_budgets full: {len(rows_head)} filas")

    # ---------- lineas ----------
    if legacy:
        desired_line = ["id", "crossovered_budget_id", "analytic_account_id", "company_id",
                        "currency_id", "date_from", "date_to", "planned_amount",
                        "practical_amount", "theoritical_amount", "percentage", "write_date"]
        fk_head = "crossovered_budget_id"
    else:
        desired_line = ["id", "budget_analytic_id", "analytic_distribution", "company_id",
                        "currency_id", "date_from", "date_to", "budget_amount",
                        "committed_amount", "achieved_amount", "theoritical_amount",
                        "achieved_percentage", "committed_percentage", "write_date"]
        fk_head = "budget_analytic_id"

    # fields_get() del cliente pide solo ["string","type"] y NO trae "relation".
    # Sin relation el detector no puede reconocer los many2one hacia
    # account.analytic.account y devuelve lista vacia: eso hacia que el sync
    # mandara analytic_plan_fields=None y BORRARA el vinculo analitico de las 48
    # lineas en cada ciclo. Se pide explicitamente aca en vez de tocar el helper
    # compartido, que usan otras 30 funciones.
    # "selection" se pide para guardar la etiqueta del rubro y no solo la clave.
    meta_line = odoo.execute_kw(line_model, "fields_get", [],
                                {"attributes": ["string", "type", "relation", "selection"]})
    campos_an = [] if legacy else _campos_analiticos_budget_line(meta_line)
    if campos_an:
        print(f"\u2139\ufe0f  presupuestos: campos de plan analitico = {campos_an}")
        desired_line += campos_an
    elif not legacy:
        print("\u26a0\ufe0f presupuestos: budget.line no expone ningun many2one a "
              "account.analytic.account. Si analytic_distribution tambien viene "
              "vacio, las lineas quedaran sin cuenta: revisar "
              "v_budget_lines_sin_analitica.")

    # Orden de la linea dentro del presupuesto (estandar en budget.line).
    desired_line += ["sequence"]

    # Rubro de la linea (ver _campos_rubro_budget_line).
    campos_extra = _campos_rubro_budget_line(meta_line, excluir=desired_line)
    campo_rubro = _elegir_campo_rubro(meta_line, campos_extra)
    if campo_rubro and campo_rubro not in campos_extra:
        campos_extra.append(campo_rubro)   # fijado por env y no es x_*
    if campos_extra:
        desc = ", ".join(f"{f} ({meta_line[f].get('type')}: "
                         f"{meta_line[f].get('string')})" for f in campos_extra)
        print(f"\u2139\ufe0f  presupuestos: campos custom de budget.line = {desc}")
        print(f"\u2139\ufe0f  presupuestos: campo de rubro = {campo_rubro or 'NINGUNO'}")
        desired_line += campos_extra
    else:
        print("\u26a0\ufe0f presupuestos: budget.line no tiene campos custom (x_*). "
              "El rubro no existe en Odoo: hay que crearlo (Studio) y que la "
              "accion que arma el presupuesto desde la NV lo llene.")

    fields_line = available_fields(odoo, line_model, desired_line)

    rows_line: List[dict] = []
    for batch in iter_search_read_all(odoo, line_model, [], fields_line,
                                      chunk=chunk, context={"active_test": False}):
        for r in batch:
            budget_id, budget_name = m2o(r.get(fk_head))
            head = heads.get(budget_id or -1) or {}
            company_id, company_name = m2o(r.get("company_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))

            if legacy:
                # La cuenta analitica es un m2o; se normaliza al mismo jsonb que
                # usa Odoo 18 para que la vista de explosion sea una sola.
                aa_id, _ = m2o(r.get("analytic_account_id"))
                dist = {str(aa_id): 100.0} if aa_id else None
                planes = {"analytic_account_id": aa_id} if aa_id else {}
                budget_amount = _num_budget(r.get("planned_amount"))
                # En el modelo viejo NO existe el compromiso separado del
                # devengado: practical_amount es lo ejecutado y punto. Se deja
                # committed en NULL en vez de duplicar el valor, para que el
                # panel muestre "sin dato" y no un compromiso inventado.
                committed_amount = None
                achieved_amount = _num_budget(r.get("practical_amount"))
                achieved_pct = _num_budget(r.get("percentage"))
                committed_pct = None
            else:
                dist = _dist_jsonb(r.get("analytic_distribution"))
                planes = {}
                for _f in campos_an:
                    _aid, _ = m2o(r.get(_f))
                    if _aid:
                        planes[_f] = _aid
                budget_amount = _num_budget(r.get("budget_amount"))
                committed_amount = _num_budget(r.get("committed_amount"))
                achieved_amount = _num_budget(r.get("achieved_amount"))
                achieved_pct = _num_budget(r.get("achieved_percentage"))
                committed_pct = _num_budget(r.get("committed_percentage"))

            fila = {
                "odoo_id": int(r["id"]),
                "budget_id": budget_id,
                "budget_name": budget_name or head.get("name"),
                "budget_state": head.get("state"),
                "budget_type": head.get("budget_type"),
                "date_from": parse_odoo_date(r.get("date_from")) or head.get("date_from"),
                "date_to": parse_odoo_date(r.get("date_to")) or head.get("date_to"),
                "company_id": company_id or head.get("company_id"),
                "company_name": company_name or head.get("company_name"),
                "currency_id": currency_id or head.get("currency_id"),
                "currency_name": currency_name or head.get("currency_name"),
                "analytic_distribution": dist,
                "budget_amount": budget_amount,
                "committed_amount": committed_amount,
                "achieved_amount": achieved_amount,
                "theoritical_amount": _num_budget(r.get("theoritical_amount")),
                "achieved_percentage": achieved_pct,
                "committed_percentage": committed_pct,
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
            }
            # La clave SOLO viaja si hay algo que escribir. El RPC conserva el
            # valor existente cuando la clave no viene, asi que un fallo de
            # deteccion deja de poder vaciar el vinculo.
            if planes:
                fila["analytic_plan_fields"] = planes

            _seq = r.get("sequence")
            fila["sequence"] = int(_seq) if isinstance(_seq, int) and not isinstance(_seq, bool) else None

            # Rubro: las claves solo viajan si Odoo expone campos custom. Si un
            # ciclo no los detecta, el RPC conserva lo que ya habia.
            if campos_extra:
                extra = {f: _valor_extra(meta_line[f], r.get(f))
                         for f in campos_extra if f in r}
                fila["extra_fields"] = extra or None
                fila["rubro_field"] = campo_rubro
                fila["rubro"] = _texto_rubro(extra.get(campo_rubro)) if campo_rubro else None
            rows_line.append(fila)

    sb_rpc_upsert("rpc_upsert_odoo_budget_lines", rows_line, batch_size=500)
    print(f"✅ odoo_budget_lines full: {len(rows_line)} filas")

    # Tombstones: es full sync, asi que lo que no se vio en esta corrida ya no
    # existe en Odoo. Se marca, no se borra: un presupuesto que desaparece por
    # un filtro mal puesto no puede evaporar el historico.
    try:
        res = sb.rpc("rpc_mark_deleted_odoo_budgets", {"run_ts": run_ts_iso}).execute()
        n = getattr(res, "data", 0) or 0
        if n:
            print(f"🪦 presupuestos: {n} registros marcados como eliminados")
    except Exception as e:
        print(f"⚠️ tombstones presupuestos: {e}")

    # Diagnostico barato y de alto valor: si aparecen claves compuestas
    # ("701,15", multi-plan), v_budget_line_analytic las descarta y el panel
    # subcuenta el presupuesto sin decirlo.
    raras = [r for r in rows_line
             if r["analytic_distribution"]
             and any(not str(k).isdigit() for k in r["analytic_distribution"].keys())]
    if raras:
        print(f"⚠️ presupuestos: {len(raras)} lineas con clave analitica compuesta "
              f"(multi-plan). Revisar v_budget_lines_clave_rara ANTES de usar el panel.")

    # Cada linea sin vinculo es presupuesto que el panel NO va a mostrar: es la
    # unica forma de que una cobertura incompleta se note.
    sin_vinculo = [r for r in rows_line
                   if not r["analytic_distribution"] and not r.get("analytic_plan_fields")]
    multi = [r for r in rows_line
             if r.get("analytic_plan_fields") and len(r["analytic_plan_fields"]) > 1]
    if sin_vinculo:
        print(f"⚠️ presupuestos: {len(sin_vinculo)}/{len(rows_line)} lineas sin cuenta "
              f"analitica. Revisar v_budget_lines_sin_analitica.")
    if multi:
        print(f"ℹ️  presupuestos: {len(multi)} lineas con mas de un plan analitico; "
              f"la vista elige la cuenta de tipo PROYECTO.")

    # Rubro: solo importa en presupuestos de mas de una linea. Una linea sin
    # rubro ahi es monto que el panel por rubro no puede asignar.
    if campos_extra:
        por_ppto: Dict[Any, int] = {}
        for r in rows_line:
            por_ppto[r["budget_id"]] = por_ppto.get(r["budget_id"], 0) + 1
        sin_rubro = [r for r in rows_line
                     if por_ppto.get(r["budget_id"], 0) > 1 and not r.get("rubro")]
        con_rubro = sum(1 for r in rows_line if r.get("rubro"))
        print(f"ℹ️  presupuestos: {con_rubro}/{len(rows_line)} lineas con rubro.")
        if sin_rubro:
            ids = sorted({r["budget_id"] for r in sin_rubro})
            print(f"⚠️ presupuestos: {len(sin_rubro)} lineas de presupuestos multi-linea "
                  f"sin rubro (budget_id {ids[:15]}{'...' if len(ids) > 15 else ''}).")

    return len(rows_head) + len(rows_line)



# =========================
# Incremental: Sales Notes
# =========================
# El costo de BOM de la NV vive en un campo x_studio cuyo nombre exacto no esta
# documentado en ninguna parte y que Studio pudo haber renombrado. En vez de
# fijarlo a ciegas se descubre una vez por corrida: primero los candidatos que
# ya vimos, y si ninguno existe, se busca entre los x_studio_* numericos de
# sale.order uno cuyo nombre tecnico o etiqueta hable de costo y BOM.
# Si no aparece, se sigue sin la columna y se avisa: perder una columna es
# mucho mas barato que escribir en ella el campo equivocado.
_NV_COSTO_BOM_CANDIDATOS = [
    "x_studio_costo_bom",
    "x_studio_costo_bom_1",
    "x_studio_costo_de_bom",
    "x_studio_costo_lista_de_materiales",
]
_NV_COSTO_BOM_FIELD: Optional[str] = None
_NV_COSTO_BOM_RESUELTO = False


def detectar_campo_costo_bom_nv(odoo: OdooClient) -> Optional[str]:
    global _NV_COSTO_BOM_FIELD, _NV_COSTO_BOM_RESUELTO
    if _NV_COSTO_BOM_RESUELTO:
        return _NV_COSTO_BOM_FIELD
    _NV_COSTO_BOM_RESUELTO = True
    try:
        meta = odoo.fields_get("sale.order")
    except Exception as e:
        print(f"\u26a0\ufe0f costo BOM NV: no se pudo leer fields_get(sale.order): {e}")
        return None

    for cand in _NV_COSTO_BOM_CANDIDATOS:
        if cand in meta:
            _NV_COSTO_BOM_FIELD = cand
            print(f"\u2139\ufe0f  costo BOM NV: campo detectado = {cand}")
            return cand

    numericos = {"float", "monetary", "integer"}
    for fname, fmeta in meta.items():
        if not fname.startswith("x_studio_"):
            continue
        if (fmeta.get("type") or "") not in numericos:
            continue
        etiqueta = f"{fname} {fmeta.get('string') or ''}".lower()
        if ("bom" in etiqueta or "materiales" in etiqueta) and "costo" in etiqueta:
            _NV_COSTO_BOM_FIELD = fname
            print(f"\u2139\ufe0f  costo BOM NV: campo detectado por heuristica = "
                  f"{fname} ({fmeta.get('string')})")
            return fname

    print("\u26a0\ufe0f costo BOM NV: no se encontro ningun x_studio_* numerico de costo/BOM "
          "en sale.order. sales_notes.costo_bom_nv queda en NULL.")
    return None


def sync_sales_notes_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "sale.order"
    table = TB_SALES

    desired = ["id", "name", "state", "date_order", "amount_total", "opportunity_id", "partner_id", "write_date"]
    campo_bom = detectar_campo_costo_bom_nv(odoo)
    if campo_bom:
        desired.append(campo_bom)
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk):
        rows = []
        for r in batch:
            opp_id, _ = m2o(r.get("opportunity_id"))
            partner_id, partner_name = m2o(r.get("partner_id"))
            rows.append({
                "odoo_id": int(r["id"]),
                "name": r.get("name"),
                "state": r.get("state"),
                "date_order": parse_odoo_dt(r.get("date_order")),
                "amount_total": r.get("amount_total"),
                "opportunity_id": opp_id,
                "partner_id": partner_id,
                "partner_name": partner_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
                "costo_bom_nv": _num_budget(r.get(campo_bom)) if campo_bom else None,
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ Sales notes incremental: {total} filas (desde write_date>{last})")
    return total


def sync_sale_order_lines_incremental(odoo: OdooClient, chunk: int = 1200) -> int:
    model = "sale.order.line"
    table = TB_SALE_ORDER_LINES

    desired = [
        "id","order_id","state",
        "product_id","name","product_uom_qty","qty_delivered","qty_invoiced",
        "price_unit","price_subtotal","price_total",
        "currency_id","company_id",
        "analytic_distribution",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context={"active_test": False}):

        # ✅ 1) antes de insertar líneas: asegurar que existan los sale.order (headers)
        batch_order_ids: List[int] = []
        for r in batch:
            oid, _ = m2o(r.get("order_id"))
            if oid:
                batch_order_ids.append(int(oid))

        # ✅ 2) backfill de headers faltantes en sales_notes (evita FK)
        ensured = ensure_sales_orders_exist(odoo, batch_order_ids)
        if ensured:
            print(f"ℹ️ Backfill sales_notes: {ensured} headers insertados/actualizados para cumplir FK")

        # ✅ 3) ahora sí: armar rows de líneas
        rows = []
        for r in batch:
            order_id, order_name = m2o(r.get("order_id"))
            product_id, product_name = m2o(r.get("product_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))
            company_id, company_name = m2o(r.get("company_id"))

            ad = r.get("analytic_distribution")
            if ad is False:
                ad = None

            rows.append({
                "odoo_id": int(r["id"]),
                "order_id": order_id,
                "order_name": order_name,
                "state": r.get("state"),
                "product_id": product_id,
                "product_name": product_name,
                "line_name": r.get("name"),
                "product_uom_qty": r.get("product_uom_qty"),
                "qty_delivered": r.get("qty_delivered"),
                "qty_invoiced": r.get("qty_invoiced"),
                "price_unit": r.get("price_unit"),
                "price_subtotal": r.get("price_subtotal"),
                "price_total": r.get("price_total"),
                "currency_id": currency_id,
                "currency_name": currency_name,
                "company_id": company_id,
                "company_name": company_name,
                "analytic_distribution": ad,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ sale_order_lines incremental: {total} filas (desde write_date>{last})")
    return total


def backfill_missing_account_moves(odoo: OdooClient, limit_ids: int = 20000, chunk_ids: int = 300) -> int:
    """
    Backfill de account.move (headers) faltantes, detectados por move_id en account_move_lines
    que no existen en account_moves.
    """
    # 1) Traer move_ids faltantes desde Supabase
    # OJO: esto requiere que account_move_lines tenga move_id poblado.
    res = (
        sb.rpc("rpc_missing_account_moves", {"limit_ids": limit_ids}).execute()
        if False else None
    )

    # Sin RPC: usamos una consulta simple con PostgREST (2 pasos)
    # (a) traer move_ids distintos desde AML (limitado)
    r1 = sb.table(TB_ACCOUNT_MOVE_LINES).select("move_id").not_.is_("move_id", "null").limit(limit_ids).execute()
    e1 = getattr(r1, "error", None)
    if e1:
        raise RuntimeError(f"Supabase error leyendo {TB_ACCOUNT_MOVE_LINES}.move_id: {e1}")
    move_ids = uniq_ints([x.get("move_id") for x in (getattr(r1, "data", None) or [])])

    if not move_ids:
        print("✅ backfill account_moves: no hay move_ids en account_move_lines")
        return 0

    # (b) filtrar los que ya existen en account_moves
    existing: set[int] = set()
    for part in chunked(move_ids, 1000):
        r2 = sb.table(TB_ACCOUNT_MOVES).select("odoo_id").in_("odoo_id", part).execute()
        e2 = getattr(r2, "error", None)
        if e2:
            raise RuntimeError(f"Supabase error leyendo {TB_ACCOUNT_MOVES}: {e2}")
        for x in (getattr(r2, "data", None) or []):
            existing.add(int(x["odoo_id"]))

    missing = [mid for mid in move_ids if int(mid) not in existing]
    if not missing:
        print("✅ backfill account_moves: ya estaban todos")
        return 0

    # 2) Traer desde Odoo y upsert
    desired = [
        "id","name","ref",
        "move_type","state",
        "invoice_date","date","invoice_date_due",
        "partner_id","journal_id","company_id",
        "currency_id",
        "amount_untaxed","amount_tax","amount_total",
        "payment_state",
        "invoice_origin",
        "write_date",
    ]
    fields = available_fields(odoo, "account.move", desired)
    ctx = {"active_test": False}

    total = 0
    rows: List[dict] = []

    for part in chunked(missing, chunk_ids):
        batch = odoo.search_read("account.move", [["id", "in", part]], fields, limit=100000, offset=0, order="id asc", context=ctx) or []
        for r in batch:
            partner_id, partner_name = m2o(r.get("partner_id"))
            journal_id, journal_name = m2o(r.get("journal_id"))
            company_id, company_name = m2o(r.get("company_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))

            rows.append({
                "odoo_id": int(r["id"]),
                "name": r.get("name"),
                "ref": r.get("ref"),
                "move_type": r.get("move_type"),
                "state": r.get("state"),
                "invoice_date": parse_odoo_date(r.get("invoice_date")),
                "date": parse_odoo_date(r.get("date")),
                "invoice_date_due": parse_odoo_date(r.get("invoice_date_due")),
                "partner_id": partner_id,
                "partner_name": partner_name,
                "journal_id": journal_id,
                "journal_name": journal_name,
                "company_id": company_id,
                "company_name": company_name,
                "currency_id": currency_id,
                "currency_name": currency_name,
                "amount_untaxed": r.get("amount_untaxed"),
                "amount_tax": r.get("amount_tax"),
                "amount_total": r.get("amount_total"),
                "payment_state": r.get("payment_state"),
                "invoice_origin": r.get("invoice_origin"),
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        if rows:
            sb_upsert_basic(TB_ACCOUNT_MOVES, rows, on_conflict="odoo_id", batch_size=1000)
            total += len(rows)
            rows = []

    print(f"✅ backfill account_moves: {total} headers insertados")
    return total

# =========================
# Incremental: Manufacturing Orders
# =========================
CTX_ALL = {"active_test": False}

def sync_manufacturing_orders_incremental(odoo: OdooClient, chunk: int = 800,
                                          full: bool = False, run_ts_iso: Optional[str] = None) -> Tuple[List[int], List[int], List[int]]:
    model = "mrp.production"
    table = TB_MO

    desired = [
        "id", "name", "origin", "state",
        "product_id", "product_qty",
        "date_start", "date_finished",
        "create_date",                                  # ← NUEVO
        "write_date", "bom_id", "procurement_group_id", "latest_bom_id",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last and not full:                               # full=True → trae TODO lo vivo (para reconciliar bajas)
        domain.append(["write_date", ">", last])
 
    total = 0
    mo_ids, bom_ids, group_ids = [], [], []
 
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=CTX_ALL):
        rows = []
        for r in batch:
            mo_id = int(r["id"])
            mo_ids.append(mo_id)
 
            product_id, product_name = m2o(r.get("product_id"))
            bom_id, _ = m2o(r.get("bom_id"))
            latest_bom_id, _ = m2o(r.get("latest_bom_id"))
            pg_id, _ = m2o(r.get("procurement_group_id"))
 
            if bom_id:
                bom_ids.append(bom_id)
            if latest_bom_id:
                bom_ids.append(latest_bom_id)
            if pg_id:
                group_ids.append(pg_id)
 
            row = {
                "odoo_id": mo_id,
                "name": r.get("name"),
                "origin": r.get("origin"),
                "state": r.get("state"),
                "product_id": product_id,
                "product_name": product_name,
                "qty": r.get("product_qty"),
                "bom_id": bom_id,
                "latest_bom_id": latest_bom_id,
                "procurement_group_id": pg_id,
                "date_start": parse_odoo_dt(r.get("date_start")),
                "date_finished": parse_odoo_dt(r.get("date_finished")),
                "create_date": parse_odoo_dt(r.get("create_date")),   # ← NUEVO
                "write_date": parse_odoo_dt(r.get("write_date")),
            }
            # Reconciliación de bajas: en la pasada full estampamos last_seen_at y
            # reactivamos (una fila vista sigue viva). Las no vistas las marca la RPC.
            if full and run_ts_iso:
                row["last_seen_at"] = run_ts_iso
                row["is_active"] = True
                row["missing_since"] = None
            rows.append(row)

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ MO {'FULL' if full else 'incremental'}: {total} filas (desde write_date>{last if not full else 'ALL'})")
    return uniq_ints(mo_ids), uniq_ints(bom_ids), uniq_ints(group_ids)


# ─────────────────────────────────────────────────────────────────────────
# (1b) Backfill create_date para las OF ya existentes (idempotente).
#      NUEVA función. Llamar 1 vez (o dejar en main: hace no-op cuando termina).
# ─────────────────────────────────────────────────────────────────────────
def backfill_manufacturing_orders_create_date(odoo: OdooClient, chunk_ids: int = 300, limit_ids: int = 50000) -> int:
    res = (
        sb.table(TB_MO)
          .select("odoo_id")
          .is_("create_date", "null")
          .limit(limit_ids)
          .execute()
    )
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase error leyendo {TB_MO} create_date null: {err}")
 
    ids = uniq_ints([r["odoo_id"] for r in (getattr(res, "data", None) or [])])
    if not ids:
        print("✅ manufacturing_orders backfill create_date: nada que actualizar")
        return 0
 
    desired = ["id", "create_date", "write_date"]
    fields = available_fields(odoo, "mrp.production", desired)
 
    updated = 0
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read(
            "mrp.production", [["id", "in", part]], fields,
            limit=100000, offset=0, order="id asc",
            context={"active_test": False},
        ) or []
        rows = [{
            "odoo_id": int(r["id"]),
            "create_date": parse_odoo_dt(r.get("create_date")),
            "write_date": parse_odoo_dt(r.get("write_date")),
        } for r in batch]
        if rows:
            sb_upsert_basic(TB_MO, rows, on_conflict="odoo_id", batch_size=1000)
            updated += len(rows)
 
    print(f"✅ manufacturing_orders backfill create_date: {updated} filas sobre {len(ids)} candidatos")
    return updated    

# =========================
# Incremental: BOM + BOM lines por bom_ids
# =========================
def sync_bom_and_lines_by_ids(odoo: OdooClient, bom_ids: List[int], chunk_ids: int = 300) -> None:
    if not bom_ids:
        print("ℹ️ No BOM IDs incrementales.")
        return

    # BOM
    bom_fields_desired = [
        "id", "code", "active", "type",
        "product_tmpl_id", "product_id",
        "product_qty", "product_uom_id",
        "company_id", "write_date",
    ]
    bom_fields = available_fields(odoo, "mrp.bom", bom_fields_desired)

    bom_rows: List[dict] = []
    for part in chunked(bom_ids, chunk_ids):
        domain = [["id", "in", part]]
        batch = odoo.search_read("mrp.bom", domain, bom_fields, limit=100000, offset=0)
        for r in batch:
            product_tmpl_id, product_tmpl_name = m2o(r.get("product_tmpl_id"))
            product_id, product_name = m2o(r.get("product_id"))
            uom_id, uom_name = m2o(r.get("product_uom_id"))
            company_id, company_name = m2o(r.get("company_id"))

            bom_rows.append({
                "odoo_id": int(r["id"]),
                "code": r.get("code"),
                "active": r.get("active"),
                "type": r.get("type"),
                "product_tmpl_id": product_tmpl_id,
                "product_tmpl_name": product_tmpl_name,
                "product_id": product_id,
                "product_name": product_name,
                "product_qty": r.get("product_qty"),
                "product_uom_id": uom_id,
                "product_uom_name": uom_name,
                "company_id": company_id,
                "company_name": company_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

    sb_upsert_basic(TB_BOM, bom_rows, on_conflict="odoo_id", batch_size=1000)
    print(f"✅ BOM upsert (por ids): {len(bom_rows)}")

    # BOM lines
    line_fields_desired = ["id", "bom_id", "product_id", "product_qty", "product_uom_id", "operation_id", "child_bom_id", "write_date"]
    line_fields = available_fields(odoo, "mrp.bom.line", line_fields_desired)

    line_rows: List[dict] = []
    for part in chunked(bom_ids, chunk_ids):
        domain = [["bom_id", "in", part]]
        batch = odoo.search_read("mrp.bom.line", domain, line_fields, limit=100000, offset=0)
        for r in batch:
            bom_id, bom_name = m2o(r.get("bom_id"))
            product_id, product_name = m2o(r.get("product_id"))
            uom_id, uom_name = m2o(r.get("product_uom_id"))
            child_bom_id, _ = m2o(r.get("child_bom_id"))
            op_id, op_name = m2o(r.get("operation_id"))

            line_rows.append({
                "odoo_id": int(r["id"]),
                "bom_id": bom_id,
                "bom_name": bom_name,
                "product_id": product_id,
                "product_name": product_name,
                "product_qty": r.get("product_qty"),
                "product_uom_id": uom_id,
                "product_uom_name": uom_name,
                "operation_id": op_id,
                "operation_name": op_name,
                "child_bom_id": child_bom_id,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

    sb_upsert_basic(TB_BOM_LINES, line_rows, on_conflict="odoo_id", batch_size=1000)
    print(f"✅ BOM lines upsert (por bom_ids): {len(line_rows)}")

# =========================
# Incremental: Pickings / Moves / MoveLines (pesadas) via RPC + HASH
# =========================
def sync_picking_batches_incremental(odoo: OdooClient, run_ts_iso: str,
                                     chunk: int = 500, full: bool = False) -> int:
    """Mirror de stock.picking.batch (lotes de traslado BATCH/xxxxx y waves).

    Modelo liviano: decenas de filas nuevas por semana. El link picking->batch
    se sincroniza aparte en sync_pickings_incremental (columna batch_id).
    """
    model = "stock.picking.batch"
    table = TB_PICKING_BATCHES

    fields_desired = [
        "id", "name", "state", "is_wave",
        "user_id", "company_id", "picking_type_id",
        "scheduled_date", "date_done", "description",
        "create_date", "write_date",
    ]
    fields = available_fields(odoo, model, fields_desired)
    ctx = {"active_test": False}

    last = sb_get_max_write_date(table)
    domain: list = []
    if last and not full:
        domain.append(["write_date", ">", last])

    total_rows = 0
    affected = 0

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            bid = int(r["id"])
            uid, uname = m2o(r.get("user_id"))
            cid, _ = m2o(r.get("company_id"))
            pt_id, pt_name = m2o(r.get("picking_type_id"))

            row = {
                "odoo_id": bid,
                "name": r.get("name"),
                "state": r.get("state"),
                "is_wave": bool(r.get("is_wave")),
                "user_id": uid,
                "user_name": uname,
                "company_id": cid,
                "picking_type_id": pt_id,
                "picking_type_name": pt_name,
                "scheduled_date": parse_odoo_dt(r.get("scheduled_date")),
                "date_done": parse_odoo_dt(r.get("date_done")),
                "description": r.get("description") or None,
                "create_date": parse_odoo_dt(r.get("create_date")),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }

            row["row_hash"] = make_hash(row, [
                "odoo_id", "name", "state", "is_wave",
                "user_id", "user_name", "company_id",
                "picking_type_id", "picking_type_name",
                "scheduled_date", "date_done", "description",
                "create_date", "write_date", "is_active", "missing_since",
            ])

            rows.append(row)

        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_stock_picking_batches", rows,
                                  batch_size=BATCH_PBATCHES)

    modo = "FULL" if full else "incremental"
    print(f"✅ PickingBatches {modo}: fetched={total_rows} | db_affected={affected} "
          f"(desde write_date>{last if not full else 'TODO'})")
    return total_rows


def sync_pickings_incremental(odoo: OdooClient, run_ts_iso: str, chunk: int = 1200, full: bool = False) -> int:
    model = "stock.picking"
    table = TB_PICKINGS
 
    pick_fields_desired = [
        "id", "name", "state", "origin",
        "x_studio_of_primaria",
        "x_studio_mdulo",
        "scheduled_date", "date_done",
        "create_date",
        "picking_type_id",
        "location_id", "location_dest_id",
        "group_id",
        "write_date", "return_id",
        "batch_id"
    ]
    pick_fields = available_fields(odoo, model, pick_fields_desired)
    ctx = {"active_test": False}
 
    last = sb_get_max_write_date(table)
    domain: list = []
    if last and not full:                               # ← full salta el filtro write_date
        domain.append(["write_date", ">", last])
 
    pt_map: Dict[int, Tuple[Optional[str], Optional[str]]] = {}
    try:
        pt_batch = odoo.search_read("stock.picking.type", [], ["id", "code", "name"], limit=100000, offset=0)
        pt_map = {int(r["id"]): (r.get("code"), r.get("name")) for r in (pt_batch or [])}
    except Exception:
        pt_map = {}
 
    total_rows = 0
    affected = 0
 
    for batch in iter_search_read_all(odoo, model, domain, pick_fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            pid = int(r["id"])
            pt_id, pt_name_disp = m2o(r.get("picking_type_id"))
            pt_code = None
            pt_name = None
            if pt_id and pt_id in pt_map:
                pt_code, pt_name = pt_map[pt_id]
            else:
                pt_name = pt_name_disp
 
            loc_id, loc_name = m2o(r.get("location_id"))
            locd_id, locd_name = m2o(r.get("location_dest_id"))
            gid, _ = m2o(r.get("group_id"))
 
            x_ofp = r.get("x_studio_of_primaria")
            ofp_id, ofp_name = m2o(r.get("x_studio_of_primaria"))
            ret_id, ret_name = m2o(r.get("return_id"))
            bat_id, bat_name = m2o(r.get("batch_id"))
 
            mod_id = None
            mod_name = None
            if "x_studio_modulo" in r:
                mod_id, mod_name = m2o(r.get("x_studio_modulo"))
            elif "x_studio_mdulo" in r:
                mod_id, mod_name = m2o(r.get("x_studio_mdulo"))
 
            row = {
                "odoo_id": pid,
                "name": r.get("name"),
                "state": r.get("state"),
                "origin": r.get("origin"),
                "scheduled_date": parse_odoo_dt(r.get("scheduled_date")),
                "date_done": parse_odoo_dt(r.get("date_done")),
                "create_date": parse_odoo_dt(r.get("create_date")),
                "picking_type_id": pt_id,
                "picking_type_name": pt_name,
                "picking_type_code": pt_code,
                "location_id": loc_id,
                "location_name": loc_name,
                "location_dest_id": locd_id,
                "location_dest_name": locd_name,
                "group_id": gid,
                "x_studio_modulo_id": mod_id,
                "x_studio_modulo_name": mod_name,
                "x_studio_of_primaria": x_ofp,
                "x_studio_of_primaria_id": ofp_id,
                "x_studio_of_primaria_name": ofp_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
                "return_id": ret_id,
                "batch_id": bat_id,
                "batch_name": bat_name,
            }
 
            row["row_hash"] = make_hash(row, [
                "odoo_id", "name", "state", "origin",
                "scheduled_date", "date_done", "create_date",
                "picking_type_id", "picking_type_name", "picking_type_code",
                "location_id", "location_name", "location_dest_id", "location_dest_name",
                "group_id", "x_studio_modulo_id", "x_studio_modulo_name",
                "x_studio_of_primaria", "x_studio_of_primaria_id", "x_studio_of_primaria_name",
                "write_date", "is_active", "missing_since", "return_id",
                "batch_id", "batch_name"
            ])
 
            rows.append(row)
 
        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_stock_pickings", rows, batch_size=BATCH_PICKINGS)
 
    modo = "FULL" if full else "incremental"
    print(f"✅ Pickings {modo}: fetched={total_rows} | db_affected={affected} (desde write_date>{last if not full else 'TODO'})")
    return total_rows



def sync_moves_incremental(odoo: OdooClient, run_ts_iso: str, chunk: int = 1500, full: bool = False) -> int:
    model = "stock.move"
    table = TB_MOVES
 
    move_fields_desired = [
        "id", "name", "picking_id",
        "product_id", "product_uom_qty", "quantity", "product_uom",
        "state", "location_id", "location_dest_id",
        "date", "reference", "group_id",
        "raw_material_production_id", "production_id",
        "bom_line_id",                                  # ← NUEVO
        "write_date",
    ]
    move_fields = available_fields(odoo, model, move_fields_desired)
 
    last = sb_get_max_write_date(table)
    domain: list = []
    if last and not full:                               # ← full salta el filtro write_date
        domain.append(["write_date", ">", last])
 
    total_rows = 0
    affected = 0
 
    for batch in iter_search_read_all(odoo, model, domain, move_fields, chunk=chunk, context={"active_test": False}):
        prod_ids_batch: List[int] = []
        for r in batch:
            pid, _ = m2o(r.get("product_id"))
            if pid:
                prod_ids_batch.append(pid)
        prod_map = fetch_product_map(odoo, prod_ids_batch, chunk_ids=300)
 
        rows: List[dict] = []
        for r in batch:
            mid = int(r["id"])
            picking_id, picking_name = m2o(r.get("picking_id"))
 
            product_id, _ = m2o(r.get("product_id"))
            pinfo = prod_map.get(int(product_id or 0), {"display": "—"})
            product_display = pinfo.get("display") or "—"
 
            uom_id, uom_name = m2o(r.get("product_uom"))
            loc_id, loc_name = m2o(r.get("location_id"))
            locd_id, locd_name = m2o(r.get("location_dest_id"))
            gid, _ = m2o(r.get("group_id"))
            rm_mo_id, rm_mo_name = m2o(r.get("raw_material_production_id"))
            prod_mo_id, prod_mo_name = m2o(r.get("production_id"))
            bom_line_id, _ = m2o(r.get("bom_line_id"))   # ← NUEVO
 
            row = {
                "odoo_id": mid,
                "name": r.get("name"),
                "picking_id": picking_id,
                "picking_name": picking_name,
                "product_id": product_id,
                "product_name": product_display,
                "product_uom_qty": r.get("product_uom_qty"),
                "quantity": r.get("quantity") if r.get("quantity") is not None else r.get("product_uom_qty"),
                "product_uom_id": uom_id,
                "product_uom_name": uom_name,
                "state": r.get("state"),
                "location_id": loc_id,
                "location_name": loc_name,
                "location_dest_id": locd_id,
                "location_dest_name": locd_name,
                "date": parse_odoo_dt(r.get("date")),
                "reference": r.get("reference"),
                "group_id": gid,
                "raw_material_production_id": rm_mo_id,
                "raw_material_production_name": rm_mo_name,
                "production_id": prod_mo_id,
                "production_name": prod_mo_name,
                "bom_line_id": bom_line_id,              # ← NUEVO
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }
 
            row["row_hash"] = make_hash(row, [
                "odoo_id", "name", "picking_id", "picking_name",
                "product_id", "product_name", "product_uom_qty", "quantity",
                "product_uom_id", "product_uom_name",
                "state", "location_id", "location_name", "location_dest_id", "location_dest_name",
                "date", "reference", "group_id",
                "raw_material_production_id", "raw_material_production_name",
                "production_id", "production_name",
                "bom_line_id",                           # ← NUEVO (entra al hash)
                "write_date", "is_active", "missing_since"
            ])
 
            rows.append(row)
 
        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_stock_moves", rows, batch_size=BATCH_MOVES)
 
    modo = "FULL" if full else "incremental"
    print(f"✅ Moves {modo}: fetched={total_rows} | db_affected={affected} (desde write_date>{last if not full else 'TODO'})")
    return total_rows




def sync_move_lines_incremental(odoo: OdooClient, run_ts_iso: str, chunk: int = 1500, full: bool = False) -> int:
    model = "stock.move.line"
    table = TB_MOVE_LINES
 
    ml_fields_desired = [
        "id", "picking_id", "move_id", "product_id", "qty_done", "product_uom_id",
        "location_id", "location_dest_id", "lot_id", "package_id", "result_package_id",
        "date", "state", "write_date",
    ]
    ml_fields = available_fields(odoo, model, ml_fields_desired)
 
    last = sb_get_max_write_date(table)
    domain: list = []
    if last and not full:                               # ← full salta el filtro write_date
        domain.append(["write_date", ">", last])
 
    total_rows = 0
    affected = 0
 
    for batch in iter_search_read_all(odoo, model, domain, ml_fields, chunk=chunk, context={"active_test": False}):
        prod_ids_batch: List[int] = []
        for r in batch:
            pid, _ = m2o(r.get("product_id"))
            if pid:
                prod_ids_batch.append(pid)
        prod_map = fetch_product_map(odoo, prod_ids_batch, chunk_ids=300)
 
        rows: List[dict] = []
        for r in batch:
            picking_id, picking_name = m2o(r.get("picking_id"))
            move_id, move_name = m2o(r.get("move_id"))
 
            product_id, _ = m2o(r.get("product_id"))
            pinfo = prod_map.get(int(product_id or 0), {"display": "—", "standard_price": None})
            product_display = pinfo.get("display") or "—"
            std_price = pinfo.get("standard_price")
 
            uom_id, uom_name = m2o(r.get("product_uom_id"))
            loc_id, loc_name = m2o(r.get("location_id"))
            locd_id, locd_name = m2o(r.get("location_dest_id"))
            lot_id, lot_name = m2o(r.get("lot_id"))
            pkg_id, pkg_name = m2o(r.get("package_id"))
            rpkg_id, rpkg_name = m2o(r.get("result_package_id"))
 
            row = {
                "odoo_id": int(r["id"]),
                "picking_id": picking_id,
                "picking_name": picking_name,
                "move_id": move_id,
                "move_name": move_name,
                "product_id": product_id,
                "product_name": product_display,
                "qty_done": r.get("qty_done"),
                "standard_price_snapshot": std_price,
                "product_uom_id": uom_id,
                "product_uom_name": uom_name,
                "location_id": loc_id,
                "location_name": loc_name,
                "location_dest_id": locd_id,
                "location_dest_name": locd_name,
                "lot_id": lot_id,
                "lot_name": lot_name,
                "package_id": pkg_id,
                "package_name": pkg_name,
                "result_package_id": rpkg_id,
                "result_package_name": rpkg_name,
                "date": parse_odoo_dt(r.get("date")),
                "state": r.get("state"),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }
 
            row["row_hash"] = make_hash(row, [
                "odoo_id", "picking_id", "picking_name", "move_id", "move_name",
                "product_id", "product_name", "qty_done", "standard_price_snapshot",
                "product_uom_id", "product_uom_name",
                "location_id", "location_name", "location_dest_id", "location_dest_name",
                "lot_id", "lot_name", "package_id", "package_name",
                "result_package_id", "result_package_name",
                "date", "state", "write_date", "is_active", "missing_since"
            ])
 
            rows.append(row)
 
        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_stock_move_lines", rows, batch_size=BATCH_MOVE_LINES)
 
    modo = "FULL" if full else "incremental"
    print(f"✅ MoveLines {modo}: fetched={total_rows} | db_affected={affected} (desde write_date>{last if not full else 'TODO'})")
    return total_rows

# ─────────────────────────────────────────────────────────────────────────
# (4) Full-resync diario de tablas de stock + soft-delete.
#     NUEVA función. Trae el universo completo y marca inactivo lo que ya
#     no existe en Odoo (mata filas fantasma). Reutiliza rpc_mark_missing_stock_tables.
# ─────────────────────────────────────────────────────────────────────────
def full_resync_stock_tables(odoo: OdooClient, run_ts_iso: str, soft_delete_days: Optional[int] = None) -> dict:
    days = soft_delete_days if soft_delete_days is not None else FULL_RESYNC_SOFT_DELETE_DAYS
    print(f"🔄 FULL resync stock (pickings/moves/move_lines) | run_ts={run_ts_iso} | days={days}")
 
    fetched = {
        "stock_picking_batches": sync_picking_batches_incremental(odoo, run_ts_iso, chunk=500, full=True),
        "stock_pickings":   sync_pickings_incremental(odoo, run_ts_iso, chunk=1200, full=True),
        "stock_moves":      sync_moves_incremental(odoo, run_ts_iso, chunk=1500, full=True),
        "stock_move_lines": sync_move_lines_incremental(odoo, run_ts_iso, chunk=1500, full=True),
    }
 
    # Soft-delete: marca inactivo lo NO visto en este full fetch.
    # Guard de seguridad: si una tabla devolvió 0 filas (fetch fallido) NO la tocamos,
    # para no desactivar todo por un error de red.
    marked = {}
    for table, n in fetched.items():
        if n <= 0:
            print(f"⚠️ {table}: fetch=0 → se omite soft-delete por seguridad")
            marked[table] = None
            continue
        try:
            res = sb.rpc("rpc_mark_missing_stock_tables",
                         {"table_name": table, "run_ts": run_ts_iso, "days": days}).execute()
            err = getattr(res, "error", None)
            if err:
                print(f"⚠️ soft-delete {table}: {err}")
                marked[table] = None
            else:
                val = getattr(res, "data", None) or 0
                marked[table] = val
                print(f"✅ soft-delete {table}: {val} marcados inactivos")
        except Exception as e:
            print(f"⚠️ soft-delete {table}: {e}")
            marked[table] = None
 
    summary = {"fetched": fetched, "marked_inactive": marked}
    print(f"📊 Resumen full-resync stock: {summary}")
    return summary

# =========================
# Purchase Order Incremental
# =========================

def sync_purchase_orders_incremental(odoo: OdooClient, chunk: int = 800, full: bool = False, run_ts_iso: Optional[str] = None) -> int:
    """
    full=True → ignora write_date y trae todo. Recomendado para PO: effective_date,
    use_approval_route y current_approvers son computed (store=False o recompute sin
    bump de write_date) y solo se mantienen frescos con full. La tabla es chica (~6.3k).
    """
    model = "purchase.order"
    table = TB_PURCHASE_ORDERS

    desired = [
        "id", "name", "state",
        "date_order", "date_approve", "date_planned",
        "effective_date", "real_reception_date",
        "partner_id", "partner_ref",
        "amount_total", "amount_untaxed", "amount_tax",
        "invoice_status", "receipt_status",
        "currency_id", "company_id", "user_id", "origin",
        "payment_term_id",
        "x_studio_estado_de_pago",
        "x_studio_fecha_de_pago_esperada",
        "x_studio_credito",
        # SOLPED prioritaria (boolean Studio, dic-2026). Si el campo no existe
        # en Odoo, available_fields lo descarta y la columna no se toca.
        "x_studio_es_solped_prioritaria",
        # Ruta de aprobación
        "use_approval_route", "is_under_approval",
        "is_fully_approved", "is_approval_received",
        "approval_route_id", "current_approval_stage_id",
        "next_approval_stage_id", "current_approvers",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last and not full:
        domain.append(["write_date", ">", last])

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context={"active_test": False}):
        rows = []
        for r in batch:
            partner_id, partner_name = m2o(r.get("partner_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))
            company_id, company_name = m2o(r.get("company_id"))
            user_id, user_name = m2o(r.get("user_id"))
            payterm_id, payterm_name = m2o(r.get("payment_term_id"))
            route_id, route_name = m2o(r.get("approval_route_id"))
            cur_stage_id, cur_stage_name = m2o(r.get("current_approval_stage_id"))
            nxt_stage_id, nxt_stage_name = m2o(r.get("next_approval_stage_id"))

            # many2many → lista de ids (o None)
            approvers = r.get("current_approvers")
            approvers = [int(x) for x in approvers if x] if isinstance(approvers, list) else None

            # SOLPED prioritaria: bool() directo, NO parse_odoo_bool() (que
            # convierte False -> None). Acá "no prioritaria" es un dato.
            # La clave solo viaja si Odoo expone el campo y la columna existe,
            # para no pisar con NULL ni romper el upsert antes de la migración.
            extra_po: Dict[str, Any] = {}
            if "x_studio_es_solped_prioritaria" in fields and sb_has_column(table, "x_studio_es_solped_prioritaria"):
                extra_po["x_studio_es_solped_prioritaria"] = bool(r.get("x_studio_es_solped_prioritaria"))

            rows.append({
                **extra_po,
                "odoo_id": int(r["id"]),
                "name": r.get("name"),
                "state": r.get("state"),

                # Fechas
                "date_order": parse_odoo_dt(r.get("date_order")),
                "date_approve": parse_odoo_dt(r.get("date_approve")),
                "date_planned": parse_odoo_dt(r.get("date_planned")),
                "effective_date": parse_odoo_dt(r.get("effective_date")),
                "real_reception_date": parse_odoo_date(r.get("real_reception_date")),  # date
                "fecha_pago_esperada": parse_odoo_date(r.get("x_studio_fecha_de_pago_esperada")),  # date

                # Proveedor / montos
                "partner_id": partner_id,
                "partner_name": partner_name,
                "partner_ref": r.get("partner_ref") or None,
                "amount_total": r.get("amount_total"),
                "amount_untaxed": r.get("amount_untaxed"),
                "amount_tax": r.get("amount_tax"),

                # Estados
                "invoice_status": r.get("invoice_status") or None,
                "receipt_status": r.get("receipt_status") or None,
                "x_studio_estado_de_pago": r.get("x_studio_estado_de_pago") or None,
                "x_studio_credito": bool(r.get("x_studio_credito")),

                # Comercial / contable
                "currency_id": currency_id,
                "currency_name": currency_name,
                "company_id": company_id,
                "company_name": company_name,
                "user_id": user_id,
                "user_name": user_name,
                "origin": r.get("origin"),
                "payment_term_id": payterm_id,
                "payment_term_name": payterm_name,

                # Ruta de aprobación
                "use_approval_route": r.get("use_approval_route") or None,  # selection (text)
                "is_under_approval": r.get("is_under_approval"),
                "is_fully_approved": r.get("is_fully_approved"),
                "is_approval_received": r.get("is_approval_received"),
                "approval_route_id": route_id,
                "approval_route_name": route_name,
                "current_approval_stage_id": cur_stage_id,
                "current_approval_stage_name": cur_stage_name,
                "next_approval_stage_id": nxt_stage_id,
                "next_approval_stage_name": nxt_stage_name,
                "current_approver_ids": approvers,  # jsonb

                "write_date": parse_odoo_dt(r.get("write_date")),

                # Reconciliación de borrados: si Odoo devuelve la OC, existe.
                # last_seen_at habilita rpc_mark_deleted_purchase_orders tras el FULL;
                # odoo_deleted=False "resucita" tombstones marcados por error.
                "last_seen_at": run_ts_iso or now_utc_iso(),
                "odoo_deleted": False,
                "odoo_deleted_at": None,
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    modo = "FULL" if full else "incremental"
    print(f"✅ purchase_orders {modo}: {total} filas (desde write_date>{last if not full else 'TODO'})")
    return total

def mark_deleted_purchase_orders(run_ts_iso: str) -> int:
    """
    Marca odoo_deleted=true en purchase_orders cuyo last_seen_at quedó
    anterior al run del FULL resync → la OC fue eliminada (unlink) en Odoo.

    SOLO llamar inmediatamente después de sync_purchase_orders_incremental
    con full=True y el MISMO run_ts_iso. La RPC aborta con excepción si el
    volumen a marcar supera el umbral de seguridad (max(50, 5% de vivas)),
    protegiendo contra fetch parciales o resyncs incompletos.
    """
    res = sb.rpc("rpc_mark_deleted_purchase_orders", {"run_ts": run_ts_iso}).execute()
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"rpc_mark_deleted_purchase_orders error: {err}")
    data = getattr(res, "data", None)
    n = int(data) if data is not None else 0
    if n:
        print(f"🪦 purchase_orders reconciliación: {n} OC marcadas como eliminadas en Odoo")
    else:
        print("✅ purchase_orders reconciliación: sin OC eliminadas")
    return n

def backfill_purchase_orders_estado_pago(
    odoo: OdooClient,
    chunk_ids: int = 300,
    limit_ids: int = 50000,
) -> int:
    # 1) IDs donde el campo es NULL en Supabase
    res = (
        sb.table(TB_PURCHASE_ORDERS)
          .select("odoo_id")
          .is_("x_studio_estado_de_pago", "null")
          .limit(limit_ids)
          .execute()
    )
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase error leyendo purchase_orders null estado_pago: {err}")

    ids = uniq_ints([r["odoo_id"] for r in (getattr(res, "data", None) or [])])
    if not ids:
        print("✅ purchase_orders backfill estado_pago: nada que actualizar")
        return 0

    desired = ["id", "write_date", "x_studio_estado_de_pago"]
    fields = available_fields(odoo, "purchase.order", desired)

    updated = 0
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read(
            "purchase.order",
            [["id", "in", part]],
            fields,
            limit=100000,
            offset=0,
            order="id asc",
            context={"active_test": False},
        ) or []

        rows = []
        for r in batch:
            rows.append({
                "odoo_id": int(r["id"]),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "x_studio_estado_de_pago": r.get("x_studio_estado_de_pago") or None,
            })

        if rows:
            sb_upsert_basic(TB_PURCHASE_ORDERS, rows, on_conflict="odoo_id", batch_size=1000)
            updated += len(rows)

    print(f"✅ purchase_orders backfill estado_pago: {updated} filas sobre {len(ids)} candidatos")
    return updated


def backfill_purchase_orders_solped_prioritaria(
    odoo: OdooClient,
    chunk_ids: int = 300,
) -> int:
    """Llena x_studio_es_solped_prioritaria en las OC que ya estaban en el espejo
    antes de crear la columna (el incremental por write_date no las vuelve a ver).

    Idempotente: solo toma las filas con la columna en NULL. Como el sync guarda
    siempre true/false, después de la primera pasada queda en no-op y puede
    correr en todos los ciclos.
    """
    col = "x_studio_es_solped_prioritaria"
    if not sb_has_column(TB_PURCHASE_ORDERS, col):
        return 0

    fields = available_fields(odoo, "purchase.order", ["id", col])
    if col not in fields:
        print(f"⏭️  purchase_orders backfill solped: {col} no existe en purchase.order")
        return 0

    # PostgREST corta en 1.000 filas: se pagina por odoo_id.
    ids: List[int] = []
    last_id = 0
    while True:
        res = (
            sb.table(TB_PURCHASE_ORDERS)
              .select("odoo_id")
              .is_(col, "null")
              .gt("odoo_id", last_id)
              .order("odoo_id")
              .limit(1000)
              .execute()
        )
        err = getattr(res, "error", None)
        if err:
            raise RuntimeError(f"Supabase error leyendo purchase_orders sin {col}: {err}")
        data = getattr(res, "data", None) or []
        if not data:
            break
        ids.extend(int(r["odoo_id"]) for r in data)
        last_id = ids[-1]

    if not ids:
        print("✅ purchase_orders backfill solped: nada pendiente")
        return 0

    updated = 0
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read(
            "purchase.order", [["id", "in", part]], fields,
            limit=100000, offset=0, order="id asc",
            context={"active_test": False},
        ) or []
        # Sin write_date a propósito: es un parche de columna, no debe mover
        # el watermark del incremental.
        rows = [{"odoo_id": int(r["id"]), col: bool(r.get(col))} for r in batch]
        if rows:
            sb_upsert_basic(TB_PURCHASE_ORDERS, rows, on_conflict="odoo_id", batch_size=1000)
            updated += len(rows)

    print(f"✅ purchase_orders backfill solped: {updated} filas sobre {len(ids)} candidatos")
    return updated
# =========================
# Purchase Order Line Incremental
# =========================

def sync_purchase_order_lines_incremental(odoo: OdooClient, chunk: int = 1200) -> int:
    model = "purchase.order.line"
    table = TB_PURCHASE_ORDER_LINES

    desired = [
        "id","order_id","state",
        "product_id","name","product_qty","qty_received",
        # Seguimiento P0: tercera cantidad (facturado) y la brecha que Odoo ya
        # calcula (qty_to_invoice = recibido − facturado, o pedido − facturado
        # si la política de facturación es "cantidades pedidas").
        "qty_invoiced","qty_to_invoice",
        "price_unit","price_subtotal","price_total",
        "date_planned",
        "currency_id","company_id",
        "analytic_distribution",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context={"active_test": False}):
        rows = []
        for r in batch:
            order_id, order_name = m2o(r.get("order_id"))
            product_id, product_name = m2o(r.get("product_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))
            company_id, company_name = m2o(r.get("company_id"))

            ad = r.get("analytic_distribution")
            if ad is False:
                ad = None

            rows.append({
                "odoo_id": int(r["id"]),
                "order_id": order_id,
                "order_name": order_name,
                "state": r.get("state"),
                "product_id": product_id,
                "product_name": product_name,
                "line_name": r.get("name"),
                "product_qty": r.get("product_qty"),
                "qty_received": r.get("qty_received"),
                "qty_invoiced": r.get("qty_invoiced"),
                "qty_to_invoice": r.get("qty_to_invoice"),
                "price_unit": r.get("price_unit"),
                "price_subtotal": r.get("price_subtotal"),
                "price_total": r.get("price_total"),
                "date_planned": parse_odoo_dt(r.get("date_planned")),
                "currency_id": currency_id,
                "currency_name": currency_name,
                "company_id": company_id,
                "company_name": company_name,
                "analytic_distribution": ad,   # ✅ JSON
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ purchase_order_lines incremental: {total} filas (desde write_date>{last})")
    return total


def refresh_purchase_order_lines_facturacion(
    odoo: OdooClient,
    alcance: str = "abiertas",
    chunk_ids: int = 1000,
) -> int:
    """
    Re-lee qty_invoiced / qty_to_invoice de las líneas de OC ya espejadas.

    Por qué existe: qty_invoiced es un campo computado almacenado que Odoo
    recalcula cuando se publica, revierte o edita una factura de proveedor.
    No hay garantía de que ese recálculo mueva write_date de la línea, así que
    el incremental por write_date podría dejarla desfasada. Este refresco lo
    cubre sin depender de write_date.

    alcance:
      'abiertas' → cada ciclo. Líneas de OC confirmadas que aún no calzan
                   (qty_invoiced nulo, qty_to_invoice ≠ 0 o la OC no está
                   'invoiced'). Son pocas miles.
      'todas'    → 1x al día. Todas las líneas de OC confirmadas (~20k).
                   También sirve como backfill inicial de las columnas nuevas.

    Solo ACTUALIZA filas existentes (RPC rpc_pol_facturacion_update): nunca
    inserta líneas a medias. Las líneas nuevas entran por el incremental normal.
    """
    res = sb.rpc("rpc_pol_ids_refresh_facturacion", {"p_alcance": alcance}).execute()
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"rpc_pol_ids_refresh_facturacion error: {err}")
    data = getattr(res, "data", None)
    ids = uniq_ints(data or []) if isinstance(data, list) else []
    if not ids:
        print(f"✅ purchase_order_lines facturación ({alcance}): nada que refrescar")
        return 0

    fields = available_fields(odoo, "purchase.order.line", ["id", "qty_invoiced", "qty_to_invoice"])
    if "qty_invoiced" not in fields:
        print("⚠️ purchase.order.line sin qty_invoiced en este Odoo: se omite el refresco")
        return 0

    leidas = 0
    cambiadas = 0
    for part in chunked(ids, chunk_ids):
        batch = odoo.search_read(
            "purchase.order.line",
            [["id", "in", part]],
            fields,
            limit=100000,
            offset=0,
            order="id asc",
            context={"active_test": False},
        ) or []
        rows = [{
            "odoo_id": int(r["id"]),
            "qty_invoiced": r.get("qty_invoiced"),
            "qty_to_invoice": r.get("qty_to_invoice"),
        } for r in batch]
        leidas += len(rows)
        cambiadas += sb_rpc_upsert("rpc_pol_facturacion_update", rows, batch_size=1000)

    print(f"✅ purchase_order_lines facturación ({alcance}): leídas={leidas} de {len(ids)} | cambiadas={cambiadas}")
    return cambiadas


# =========================
# Soft-delete (OPTIONAL / OFF by default)
# =========================
def soft_delete_stock_tables(run_ts_iso: str) -> None:
    if not ENABLE_SOFT_DELETE:
        print("ℹ️ Soft-delete OFF (recomendado para incremental).")
        return
    run_ts = dtp.parse(run_ts_iso)
    for table in (TB_PICKINGS, TB_MOVES, TB_MOVE_LINES):
        res = sb.rpc("rpc_mark_missing_stock_tables", {"table_name": table, "run_ts": run_ts.isoformat(), "days": SOFT_DELETE_DAYS}).execute()
        err = getattr(res, "error", None)
        if err:
            raise RuntimeError(f"rpc_mark_missing_stock_tables error ({table}): {err}")
        print(f"✅ Soft-delete {table}: affected={getattr(res,'data',None)}")

# =========================
# NEW: Accounting - Partners
# =========================
def sync_res_partners_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "res.partner"
    table = TB_RES_PARTNERS
 
    desired = [
        "id", "name", "vat", "is_company", "active", "write_date",
        # Contacto
        "email", "phone", "mobile",
        # Dirección
        "street", "street2", "zip", "city", "country_id",
        # Comercial
        "user_id",                    # vendedor
        "followup_responsible_id",    # cobrador
        "credit_limit",
    ]
    fields = available_fields(odoo, model, desired)
 
    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])
 
    total = 0
    ctx = {"active_test": False}
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            cid, _country_name = m2o(r.get("country_id"))
            uid, uname         = m2o(r.get("user_id"))
            fid, fname         = m2o(r.get("followup_responsible_id"))
 
            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "vat": (r.get("vat") or "").strip() or None,
                "is_company": r.get("is_company"),
                "active": r.get("active"),
 
                # Contacto
                "email": r.get("email") or None,
                "phone": r.get("phone") or None,
                "mobile": r.get("mobile") or None,
 
                # Dirección
                "street": r.get("street") or None,
                "street2": r.get("street2") or None,
                "zip": r.get("zip") or None,
                "city": r.get("city") or None,            # comuna en Odoo Chile
                "country_id": cid,
 
                # Comercial
                "user_id": uid,
                "user_name": uname,
                "followup_responsible_id": fid,
                "followup_responsible_name": fname,
                "credit_limit": r.get("credit_limit") if r.get("credit_limit") not in (False, None) else None,
 
                "write_date": parse_odoo_dt(r.get("write_date")),
            })
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)
 
    print(f"✅ res_partners incremental: {total} filas (desde write_date>{last})")
    return total


# =========================
# NEW: Accounting - Taxes & Tax Groups
# =========================
def sync_account_tax_groups_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "account.tax.group"
    table = TB_ACCOUNT_TAX_GROUPS

    desired = ["id", "name", "write_date"]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context={"active_test": False}):
        rows: List[dict] = []
        for r in batch:
            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ account_tax_groups incremental: {total} filas (desde write_date>{last})")
    return total

def sync_account_taxes_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "account.tax"
    table = TB_ACCOUNT_TAXES

    desired = ["id","name","amount","amount_type","type_tax_use","tax_group_id","company_id","active","write_date"]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            tg_id, tg_name = m2o(r.get("tax_group_id"))
            company_id, company_name = m2o(r.get("company_id"))
            rows.append({
                "odoo_id": int(r["id"]),
                "name": (r.get("name") or "").strip() or None,
                "amount": r.get("amount"),
                "amount_type": r.get("amount_type"),
                "type_tax_use": r.get("type_tax_use"),
                "tax_group_id": tg_id,
                "tax_group_name": tg_name,
                "company_id": company_id,
                "company_name": company_name,
                "active": r.get("active"),
                "write_date": parse_odoo_dt(r.get("write_date")),
            })
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ account_taxes incremental: {total} filas (desde write_date>{last})")
    return total

# =========================
# NEW: Accounting - Accounts & Journals
# =========================
def sync_account_accounts_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "account.account"
    table = TB_ACCOUNT_ACCOUNTS

    desired = ["id","code","name","account_type","reconcile","deprecated","company_id","write_date"]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            company_id, company_name = m2o(r.get("company_id"))
            rows.append({
                "odoo_id": int(r["id"]),
                "code": (r.get("code") or "").strip() or None,
                "name": (r.get("name") or "").strip() or None,
                "account_type": r.get("account_type"),
                "reconcile": r.get("reconcile"),
                "deprecated": r.get("deprecated"),
                "company_id": company_id,
                "company_name": company_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
            })
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ account_accounts incremental: {total} filas (desde write_date>{last})")
    return total

def sync_account_journals_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "account.journal"
    table = TB_ACCOUNT_JOURNALS

    desired = ["id","code","name","type","company_id","active","write_date"]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            company_id, company_name = m2o(r.get("company_id"))
            rows.append({
                "odoo_id": int(r["id"]),
                "code": (r.get("code") or "").strip() or None,
                "name": (r.get("name") or "").strip() or None,
                "type": r.get("type"),
                "company_id": company_id,
                "company_name": company_name,
                "active": r.get("active"),
                "write_date": parse_odoo_dt(r.get("write_date")),
            })
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ account_journals incremental: {total} filas (desde write_date>{last})")
    return total

# =========================
# NEW: Accounting - Account Moves (headers)
# =========================
def sync_account_moves_incremental(odoo: OdooClient, chunk: int = 800) -> int:
    model = "account.move"
    table = TB_ACCOUNT_MOVES

    desired = [
        "id","name","ref",
        "move_type","state",
        "invoice_date","date","invoice_date_due",
        "partner_id","journal_id","company_id",
        "currency_id",
        "amount_untaxed","amount_tax","amount_total",
        "payment_state",
        "invoice_origin",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            partner_id, partner_name = m2o(r.get("partner_id"))
            journal_id, journal_name = m2o(r.get("journal_id"))
            company_id, company_name = m2o(r.get("company_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))

            row = {
                "odoo_id": int(r["id"]),
                "name": r.get("name"),
                "ref": r.get("ref"),
                "move_type": r.get("move_type"),
                "state": r.get("state"),
                "invoice_date": parse_odoo_date(r.get("invoice_date")),
                "date": parse_odoo_date(r.get("date")),
                "invoice_date_due": parse_odoo_date(r.get("invoice_date_due")),
                "partner_id": partner_id,
                "partner_name": partner_name,
                "journal_id": journal_id,
                "journal_name": journal_name,
                "company_id": company_id,
                "company_name": company_name,
                "currency_id": currency_id,
                "currency_name": currency_name,
                "amount_untaxed": r.get("amount_untaxed"),
                "amount_tax": r.get("amount_tax"),
                "amount_total": r.get("amount_total"),
                "payment_state": r.get("payment_state"),
                "invoice_origin": r.get("invoice_origin"),
                "write_date": parse_odoo_dt(r.get("write_date")),
            }

            rows.append(row)

        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ account_moves incremental: {total} filas (desde write_date>{last})")
    return total

# =========================
# NEW: Accounting - Account Move Lines (heavy) via your RPC
# You said you created rpc_upsert_account_move_lines already.
# =========================
def sync_account_move_lines_incremental(
    odoo: OdooClient,
    run_ts_iso: str,
    chunk: int = 1500,
    domain_override: Optional[list] = None,
    collect_ids: Optional[set] = None,
    collect_move_ids: Optional[set] = None,
    label: str = "incremental",
) -> int:
    """Incremental de account.move.line por write_date.

    domain_override: si viene, reemplaza el filtro por write_date (lo usan el
      barrido de cartera abierta y la re-consulta por id).
    collect_ids / collect_move_ids: sets que se llenan con los ids de línea y de
      asiento traídos, para la reconciliación por asiento.
    """
    model = "account.move.line"
    table = TB_ACCOUNT_MOVE_LINES
 
    desired = [
        "id",
        "move_id",
        "name",
        "account_id",
        "partner_id",
        "company_id",
        "journal_id",
        "debit",
        "credit",
        "balance",
        "amount_currency",
        "currency_id",
        "date",
        "date_maturity",
        "product_id",
        "quantity",
        "price_unit",
        "display_type",
        "analytic_distribution",
        "tax_ids",
        "tax_line_id",
        "reconciled",
        "full_reconcile_id",
        "amount_residual",
        "amount_residual_currency",
        # NUEVOS — respaldo para calcular residual cuando Odoo devuelve null
        "matched_debit_ids",
        "matched_credit_ids",
        # Seguimiento P0: enlace exacto línea de factura → línea / cabecera de OC
        "purchase_line_id",
        "purchase_order_id",
        "write_date",
    ]
    fields = available_fields(odoo, model, desired)
 
    if domain_override is not None:
        last = None
        domain: list = list(domain_override)
    else:
        last = sb_get_max_write_date(table)
        domain = []
        if last:
            domain.append(["write_date", ">", last])
 
    acct_map: Dict[int, Tuple[Optional[str], Optional[str]]] = {}
    try:
        acct_fields = available_fields(odoo, "account.account", ["id", "code", "name"])
        acct_rows = odoo.search_read(
            "account.account",
            [],
            acct_fields,
            limit=100000,
            offset=0,
            order="id asc",
            context={"active_test": False},
        ) or []
        for a in acct_rows:
            acct_map[int(a["id"])] = ((a.get("code") or None), (a.get("name") or None))
    except Exception:
        acct_map = {}
 
    total_rows = 0
    affected = 0
    # Forzamos check_move_validity=False para que Odoo compute amount_residual al leer
    ctx = {"active_test": False, "check_move_validity": False}
 
    def _coerce_num(v):
        # Odoo devuelve False para numéricos vacíos. En Postgres queremos null.
        if v is False or v is None:
            return None
        return v
 
    def _coerce_bool(v):
        if v is None:
            return None
        if v is False or v is True:
            return v
        return None
 
    def _coerce_id_list(v):
        # Para arrays de bigint en Postgres (matched_*_ids).
        if v is False or v is None:
            return None
        if isinstance(v, list):
            return [int(x) for x in v if x not in (False, None)]
        return None
 
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
 
        for r in batch:
            aml_id = int(r["id"])
 
            move_id, _move_name = m2o(r.get("move_id"))
            if collect_ids is not None:
                collect_ids.add(aml_id)
            if collect_move_ids is not None and move_id:
                collect_move_ids.add(int(move_id))
            account_id, _acc_name = m2o(r.get("account_id"))
            partner_id, _partner_name = m2o(r.get("partner_id"))
            company_id, company_name = m2o(r.get("company_id"))
            journal_id, journal_name = m2o(r.get("journal_id"))
            currency_id, _currency_name = m2o(r.get("currency_id"))
            product_id, _product_name = m2o(r.get("product_id"))
            tax_line_id, _tax_line_name = m2o(r.get("tax_line_id"))
            full_reconcile_id, _full_reconcile_name = m2o(r.get("full_reconcile_id"))
            purchase_line_id, _ = m2o(r.get("purchase_line_id"))
            purchase_order_id, _ = m2o(r.get("purchase_order_id"))
 
            account_code = None
            account_name = None
            if account_id and int(account_id) in acct_map:
                account_code, account_name = acct_map[int(account_id)]
 
            ad = r.get("analytic_distribution")
            if ad is False:
                ad = None
 
            # tax_ids → lista de Python (jsonb), igual que en la RPC original
            tax_ids = r.get("tax_ids")
            if tax_ids is False:
                tax_ids = None
            if isinstance(tax_ids, list):
                tax_ids = [int(x) for x in tax_ids if x]
 
            # matched_*_ids → lista de int (van a bigint[] vía RPC)
            matched_debit_ids = _coerce_id_list(r.get("matched_debit_ids"))
            matched_credit_ids = _coerce_id_list(r.get("matched_credit_ids"))
 
            row = {
                "odoo_id": aml_id,
                "move_id": move_id,
                "name": r.get("name") or None,
 
                "account_id": account_id,
                "account_code": account_code,
                "account_name": account_name,
 
                "partner_id": partner_id,
 
                "company_id": company_id,
                "company_name": company_name,
 
                "journal_id": journal_id,
                "journal_name": journal_name,
 
                "debit": _coerce_num(r.get("debit")),
                "credit": _coerce_num(r.get("credit")),
                "balance": _coerce_num(r.get("balance")),
 
                "amount_currency": _coerce_num(r.get("amount_currency")),
                "currency_id": currency_id,
 
                "date": parse_odoo_date(r.get("date")),
                "date_maturity": parse_odoo_date(r.get("date_maturity")),
 
                "product_id": product_id,
                "quantity": _coerce_num(r.get("quantity")),
                "price_unit": _coerce_num(r.get("price_unit")),
 
                "display_type": r.get("display_type") or None,
                "analytic_distribution": ad,
 
                "tax_line_id": tax_line_id,
                "tax_ids": tax_ids,   # ← jsonb-friendly
 
                "reconciled": _coerce_bool(r.get("reconciled")),
                "full_reconcile_id": full_reconcile_id,
                "amount_residual": _coerce_num(r.get("amount_residual")),
                "amount_residual_currency": _coerce_num(r.get("amount_residual_currency")),
 
                # NUEVOS
                "matched_debit_ids": matched_debit_ids,
                "matched_credit_ids": matched_credit_ids,

                # Seguimiento P0
                "purchase_line_id": purchase_line_id,
                "purchase_order_id": purchase_order_id,
 
                "write_date": parse_odoo_dt(r.get("write_date")),
 
                "last_seen_at": run_ts_iso,
                "is_active": True,
                "missing_since": None,
            }
 
            row["row_hash"] = make_hash(row, [
                "odoo_id",
                "move_id",
                "name",
                "account_id",
                "account_code",
                "account_name",
                "partner_id",
                "company_id",
                "company_name",
                "journal_id",
                "journal_name",
                "debit",
                "credit",
                "balance",
                "amount_currency",
                "currency_id",
                "date",
                "date_maturity",
                "product_id",
                "quantity",
                "price_unit",
                "display_type",
                "analytic_distribution",
                "tax_line_id",
                "tax_ids",
                "reconciled",
                "full_reconcile_id",
                "amount_residual",
                "amount_residual_currency",
                "matched_debit_ids",
                "matched_credit_ids",
                "purchase_line_id",
                "purchase_order_id",
                "write_date",
                "is_active",
                "missing_since",
            ])
 
            rows.append(row)
 
        total_rows += len(rows)
        affected += sb_rpc_upsert("rpc_upsert_account_move_lines", rows, batch_size=BATCH_AML)
 
    if domain_override is not None:
        print(f"✅ account_move_lines {label}: fetched={total_rows} | db_affected={affected}")
    else:
        print(f"✅ account_move_lines {label}: fetched={total_rows} | db_affected={affected} (desde write_date>{last})")
    return total_rows

# =========================
# NEW: Accounting - Partial Reconcile (for Aging)
# =========================
def sync_account_partial_reconciles_incremental(odoo: OdooClient, chunk: int = 1200) -> int:
    model = "account.partial.reconcile"
    table = TB_PARTIAL_RECONCILES

    desired = ["id","debit_move_id","credit_move_id","amount","max_date","create_date","write_date"]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            dmid, _ = m2o(r.get("debit_move_id"))
            cmid, _ = m2o(r.get("credit_move_id"))
            rows.append({
                "odoo_id": int(r["id"]),
                "debit_move_id": dmid,
                "credit_move_id": cmid,
                "amount": r.get("amount"),
                "max_date": parse_odoo_date(r.get("max_date")),
                "create_date": parse_odoo_dt(r.get("create_date")),
                "write_date": parse_odoo_dt(r.get("write_date")),
            })
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ account_partial_reconciles incremental: {total} filas (desde write_date>{last})")
    return total


def seconds_until_next_window(now_local: datetime) -> int:
    """Si estás fuera de ventana, calcula segundos hasta el próximo inicio (WORK_START_HOUR)."""
    today_start = now_local.replace(hour=WORK_START_HOUR, minute=0, second=0, microsecond=0)
    today_end   = now_local.replace(hour=WORK_END_HOUR,   minute=0, second=0, microsecond=0)

    if now_local < today_start:
        return int((today_start - now_local).total_seconds())

    # si ya pasó el cierre, dormir hasta mañana a las 07:00
    if now_local >= today_end:
        tomorrow_start = today_start + timedelta(days=1)
        return int((tomorrow_start - now_local).total_seconds())

    return 0  # estás dentro de horario

def in_work_window(now_local: datetime) -> bool:
    start = now_local.replace(hour=WORK_START_HOUR, minute=0, second=0, microsecond=0)
    end   = now_local.replace(hour=WORK_END_HOUR,   minute=0, second=0, microsecond=0)
    return start <= now_local < end

def backfill_missing_account_moves_rpc(odoo: OdooClient, limit_ids: int = 20000, chunk_ids: int = 300) -> int:
    """
    Backfill de account.move (headers) faltantes detectados en Supabase vía RPC:
    rpc_missing_account_move_ids(limit_ids)
    """
    # 1) pedir missing ids a Supabase (DISTINCT + LEFT JOIN en SQL)
    res = sb.rpc("rpc_missing_account_move_ids", {"limit_ids": limit_ids}).execute()
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase RPC rpc_missing_account_move_ids error: {err}")

    data = getattr(res, "data", None) or []
    missing_ids = uniq_ints([r.get("move_id") for r in data if r.get("move_id") is not None])

    if not missing_ids:
        print("✅ backfill account_moves: no hay headers faltantes")
        return 0

    desired = [
        "id","name","ref",
        "move_type","state",
        "invoice_date","date","invoice_date_due",
        "partner_id","journal_id","company_id",
        "currency_id",
        "amount_untaxed","amount_tax","amount_total",
        "payment_state",
        "invoice_origin",
        "write_date",
    ]
    fields = available_fields(odoo, "account.move", desired)
    ctx = {"active_test": False}

    total = 0
    for part in chunked(missing_ids, chunk_ids):
        batch = odoo.search_read(
            "account.move",
            [["id", "in", part]],
            fields,
            limit=100000,
            offset=0,
            order="id asc",
            context=ctx
        ) or []

        rows = []
        for r in batch:
            partner_id, partner_name = m2o(r.get("partner_id"))
            journal_id, journal_name = m2o(r.get("journal_id"))
            company_id, company_name = m2o(r.get("company_id"))
            currency_id, currency_name = m2o(r.get("currency_id"))

            rows.append({
                "odoo_id": int(r["id"]),
                "name": r.get("name"),
                "ref": r.get("ref"),
                "move_type": r.get("move_type"),
                "state": r.get("state"),
                "invoice_date": parse_odoo_date(r.get("invoice_date")),
                "date": parse_odoo_date(r.get("date")),
                "invoice_date_due": parse_odoo_date(r.get("invoice_date_due")),
                "partner_id": partner_id,
                "partner_name": partner_name,
                "journal_id": journal_id,
                "journal_name": journal_name,
                "company_id": company_id,
                "company_name": company_name,
                "currency_id": currency_id,
                "currency_name": currency_name,
                "amount_untaxed": r.get("amount_untaxed"),
                "amount_tax": r.get("amount_tax"),
                "amount_total": r.get("amount_total"),
                "payment_state": r.get("payment_state"),
                "invoice_origin": r.get("invoice_origin"),
                "write_date": parse_odoo_dt(r.get("write_date")),
            })

        if rows:
            sb_upsert_basic(TB_ACCOUNT_MOVES, rows, on_conflict="odoo_id", batch_size=1000)
            total += len(rows)

    print(f"✅ backfill account_moves (RPC): {total} headers insertados (de {len(missing_ids)} faltantes)")
    return total

def backfill_missing_child_boms(odoo: OdooClient, limit_ids: int = 5000, max_rounds: int = 10) -> int:
    """
    Cierra el hueco de child BOMs (módulos semi-elaborados) referenciados en
    mrp_bom_lines cuyo header nunca entró al espejo.

    Causa raíz: sync_all_boms_incremental filtra write_date > watermark (estricto),
    y el watermark solo avanza. Los BOMs con write_date <= watermark al estrenar
    esa función quedaron invisibles. Esta función los recupera por id y reintenta
    hasta cerrar (un módulo nuevo puede revelar más hijos en sus líneas).
    """
    total = 0
    for i in range(1, max_rounds + 1):
        res = sb.rpc("rpc_missing_child_bom_ids", {"limit_ids": limit_ids}).execute()
        err = getattr(res, "error", None)
        if err:
            raise RuntimeError(f"rpc_missing_child_bom_ids error: {err}")
        data = getattr(res, "data", None) or []
        missing = uniq_ints([r.get("child_bom_id") for r in data if r.get("child_bom_id") is not None])
        if not missing:
            print(f"✅ backfill child BOMs: cerrado en ronda {i} (0 faltantes)")
            break
        print(f"🔄 backfill child BOMs ronda {i}: {len(missing)} headers faltantes")
        sync_bom_and_lines_by_ids(odoo, missing, chunk_ids=300)
        total += len(missing)
    else:
        print(f"⚠️ backfill child BOMs: alcanzó max_rounds={max_rounds}, puede quedar cola")
    print(f"✅ backfill child BOMs: {total} headers recuperados")
    return total    


def backfill_account_moves_until_done(
    odoo: OdooClient,
    batch_missing: int = 5000,
    chunk_ids: int = 300,
    max_rounds: int = 50,
    sleep_seconds: float = 0.5,
) -> int:
    """
    Backfill de account_moves usando rpc_missing_account_move_ids en rondas
    hasta completar o llegar a max_rounds.
    """
    total_inserted = 0
    for i in range(1, max_rounds + 1):
        inserted = backfill_missing_account_moves_rpc(
            odoo,
            limit_ids=batch_missing,
            chunk_ids=chunk_ids,
        )
        total_inserted += inserted
        print(f"🔁 backfill round {i}: inserted={inserted} | total={total_inserted}")

        if inserted == 0:
            break

        time.sleep(sleep_seconds)

    return total_inserted

def sync_all_boms_incremental(odoo: OdooClient, chunk: int = 800,
                              full: bool = False, run_ts_iso: Optional[str] = None) -> int:
    """
    Sincroniza TODOS los mrp.bom (no solo los referenciados por OFs).
    Esto captura BOMs de productos que aún no tienen Manufacturing Orders,
    típicamente semi-elaborados y productos terminados nuevos.

    full=True → trae TODO lo vivo (sin filtro write_date) y estampa last_seen_at
    para reconciliar bajas (unlink) en Odoo.
    """
    model = "mrp.bom"
    table = TB_BOM

    desired = [
        "id", "code", "active", "type",
        "product_tmpl_id", "product_id",
        "product_qty", "product_uom_id",
        "company_id", "write_date",
    ]
    fields = available_fields(odoo, model, desired)

    last = sb_get_max_write_date(table)
    domain: list = []
    if last and not full:
        domain.append(["write_date", ">", last])

    total = 0
    bom_ids_synced: List[int] = []
    ctx = {"active_test": False}  # incluir BOMs inactivos también, por consistencia

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            bom_id = int(r["id"])
            bom_ids_synced.append(bom_id)

            product_tmpl_id, product_tmpl_name = m2o(r.get("product_tmpl_id"))
            product_id, product_name = m2o(r.get("product_id"))
            uom_id, uom_name = m2o(r.get("product_uom_id"))
            company_id, company_name = m2o(r.get("company_id"))

            row = {
                "odoo_id": bom_id,
                "code": r.get("code"),
                "active": r.get("active"),
                "type": r.get("type"),
                "product_tmpl_id": product_tmpl_id,
                "product_tmpl_name": product_tmpl_name,
                "product_id": product_id,
                "product_name": product_name,
                "product_qty": r.get("product_qty"),
                "product_uom_id": uom_id,
                "product_uom_name": uom_name,
                "company_id": company_id,
                "company_name": company_name,
                "write_date": parse_odoo_dt(r.get("write_date")),
            }
            if full and run_ts_iso:
                row["last_seen_at"] = run_ts_iso
                row["is_active"] = True
                row["missing_since"] = None
            rows.append(row)

        sb_upsert_basic(TB_BOM, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ mrp_boms {'FULL' if full else 'incremental'}: {total} filas (desde write_date>{last if not full else 'ALL'})")

    # Ahora sincronizar las líneas de TODOS los BOMs sincronizados
    if bom_ids_synced:
        sync_bom_lines_only(odoo, uniq_ints(bom_ids_synced), chunk_ids=300,
                            full=full, run_ts_iso=run_ts_iso)

    return total


def sync_bom_lines_only(odoo: OdooClient, bom_ids: List[int], chunk_ids: int = 300,
                        full: bool = False, run_ts_iso: Optional[str] = None) -> int:
    """Sincroniza solo las líneas de los BOMs especificados (sin tocar los headers).
    full=True → estampa last_seen_at en cada línea vigente (para reconciliar bajas)."""
    if not bom_ids:
        return 0

    line_fields_desired = [
        "id", "bom_id", "product_id", "product_qty", "product_uom_id",
        "operation_id", "child_bom_id", "write_date"
    ]
    line_fields = available_fields(odoo, "mrp.bom.line", line_fields_desired)

    line_rows: List[dict] = []
    for part in chunked(bom_ids, chunk_ids):
        domain = [["bom_id", "in", part]]
        batch = odoo.search_read("mrp.bom.line", domain, line_fields, limit=100000, offset=0) or []
        for r in batch:
            bom_id, bom_name = m2o(r.get("bom_id"))
            product_id, product_name = m2o(r.get("product_id"))
            uom_id, uom_name = m2o(r.get("product_uom_id"))
            child_bom_id, _ = m2o(r.get("child_bom_id"))
            op_id, op_name = m2o(r.get("operation_id"))

            row = {
                "odoo_id": int(r["id"]),
                "bom_id": bom_id,
                "bom_name": bom_name,
                "product_id": product_id,
                "product_name": product_name,
                "product_qty": r.get("product_qty"),
                "product_uom_id": uom_id,
                "product_uom_name": uom_name,
                "operation_id": op_id,
                "operation_name": op_name,
                "child_bom_id": child_bom_id,
                "write_date": parse_odoo_dt(r.get("write_date")),
            }
            if full and run_ts_iso:
                row["last_seen_at"] = run_ts_iso
                row["is_active"] = True
                row["missing_since"] = None
            line_rows.append(row)

    sb_upsert_basic(TB_BOM_LINES, line_rows, on_conflict="odoo_id", batch_size=1000)
    print(f"✅ mrp_bom_lines{' FULL' if full else ''}: {len(line_rows)} líneas sincronizadas")
    return len(line_rows)


# =========================
# Incremental: mrp.eco (Engineering Change Orders)
# =========================
def sync_mrp_ecos_incremental(odoo: OdooClient, chunk: int = 500,
                              full: bool = False, run_ts_iso: Optional[str] = None) -> int:
    """
    Sincroniza mrp.eco -> mrp_ecos.

    El vinculo con el proyecto es bom_id -> mrp_boms.code = nombre de la NV
    (las BOM de proyecto se nombran 'S00895'), asi que corre DESPUES de
    sync_all_boms_incremental.

    Guarda ademas el registro completo en la columna `raw`: la ECO tiene campos
    studio y asi no se pierde nada si manana queremos uno mas sin migrar esquema
    ni hacer backfill.

    full=True -> trae TODO lo vivo (sin filtro write_date) y estampa last_seen_at
    para reconciliar bajas (unlink) en Odoo.
    """
    model = "mrp.eco"
    table = TB_ECO

    desired = [
        "id", "name", "state", "stage_id", "type_id",
        "product_tmpl_id", "bom_id", "new_bom_id",
        "user_id", "effectivity", "effectivity_date",
        "approved", "allow_apply_change", "priority", "note",
        "active", "company_id", "create_date", "write_date",
        "create_uid",   # ✅ KPI Modulación: quién creó la ECO
    ]
    try:
        fields = available_fields(odoo, model, desired)
    except Exception as e:
        print(f"⚠️ mrp.eco no disponible (¿modulo mrp_plm no instalado?): {e}")
        return 0
    if "id" not in fields:
        print("⚠️ mrp.eco sin campos disponibles; se omite")
        return 0

    last = sb_get_max_write_date(table)
    domain: list = []
    if last and not full:
        domain.append(["write_date", ">", last])

    total = 0
    ctx = {"active_test": False}  # incluir ECOs archivadas, igual que en BOMs

    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context=ctx):
        rows: List[dict] = []
        for r in batch:
            stage_id, stage_name             = m2o(r.get("stage_id"))
            type_id, type_name               = m2o(r.get("type_id"))
            product_tmpl_id, product_tmpl_nm = m2o(r.get("product_tmpl_id"))
            bom_id, bom_name                 = m2o(r.get("bom_id"))
            new_bom_id, new_bom_name         = m2o(r.get("new_bom_id"))
            user_id, user_name               = m2o(r.get("user_id"))
            company_id, company_name         = m2o(r.get("company_id"))

            row = {
                "odoo_id": int(r["id"]),
                "name": r.get("name"),
                "state": r.get("state"),
                "stage_id": stage_id,
                "stage_name": stage_name,
                "type_id": type_id,
                "type_name": type_name,
                "product_tmpl_id": product_tmpl_id,
                "product_tmpl_name": product_tmpl_nm,
                "bom_id": bom_id,
                "bom_name": bom_name,
                "new_bom_id": new_bom_id,
                "new_bom_name": new_bom_name,
                "user_id": user_id,
                "user_name": user_name,
                "effectivity": r.get("effectivity"),
                "effectivity_date": parse_odoo_dt(r.get("effectivity_date")),
                "approved": r.get("approved"),
                "allow_apply_change": r.get("allow_apply_change"),
                "priority": r.get("priority"),
                "note": r.get("note"),
                "active": r.get("active"),
                "company_id": company_id,
                "company_name": company_name,
                "create_date": parse_odoo_dt(r.get("create_date")),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "raw": r,
            }
            if "create_uid" in fields and sb_has_column(TB_ECO, "create_uid"):
                cu_id, cu_name = m2o(r.get("create_uid"))
                row["create_uid"] = cu_id
                row["create_uid_name"] = cu_name
            if full and run_ts_iso:
                row["last_seen_at"] = run_ts_iso
                row["is_active"] = True
                row["missing_since"] = None
            rows.append(row)

        sb_upsert_basic(TB_ECO, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ mrp_ecos {'FULL' if full else 'incremental'}: {total} filas (desde write_date>{last if not full else 'ALL'})")
    return total


def backfill_mrp_ecos_create_uid(odoo: OdooClient) -> int:
    """Una pasada FULL de mrp.eco si quedan ECO sin create_uid (son ~550 filas,
    es barato). En régimen queda en no-op."""
    if not sb_has_column(TB_ECO, "create_uid"):
        return 0
    res = sb.table(TB_ECO).select("odoo_id").is_("create_uid", "null").limit(1).execute()
    if not (getattr(res, "data", None) or []):
        return 0
    print("🔁 mrp_ecos: hay ECO sin create_uid → pasada FULL")
    return sync_mrp_ecos_incremental(odoo, chunk=500, full=True)


# =========================
# mrp.eco.approval -> mrp_eco_approvals (KPI Modulación)
# =========================
def sync_mrp_eco_approvals_incremental(odoo: OdooClient, chunk: int = 500, full: bool = False) -> int:
    """Aprobaciones del PLM: quién aprobó / rechazó / comentó cada ECO y cuándo."""
    model = "mrp.eco.approval"
    table = TB_ECO_APPROVALS
    if not sb_has_column(table, "odoo_id"):
        return 0

    desired = [
        "id", "eco_id", "name", "approval_template_id", "approval_type",
        "user_id", "status", "approval_date", "eco_stage_id", "template_stage_id",
        "is_closed", "create_date", "write_date",
    ]
    try:
        fields = available_fields(odoo, model, desired)
    except Exception as e:
        print(f"⚠️ mrp.eco.approval no disponible: {e}")
        return 0
    if "id" not in fields:
        return 0

    domain: list = []
    last = None if full else sb_get_max_write_date(table)
    if last:
        domain.append(["write_date", ">", last])

    total = 0
    for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk, context={"active_test": False}):
        rows: List[dict] = []
        for r in batch:
            eco_id, eco_name = m2o(r.get("eco_id"))
            tpl_id, tpl_name = m2o(r.get("approval_template_id"))
            user_id, user_name = m2o(r.get("user_id"))
            es_id, es_name = m2o(r.get("eco_stage_id"))
            ts_id, ts_name = m2o(r.get("template_stage_id"))
            rows.append({
                "odoo_id": int(r["id"]),
                "eco_id": eco_id,
                "eco_name": eco_name,
                "name": r.get("name") or None,
                "approval_template_id": tpl_id,
                "approval_template_name": tpl_name,
                "approval_type": r.get("approval_type") or None,
                "user_id": user_id,
                "user_name": user_name,
                "status": r.get("status") or None,
                "approval_date": parse_odoo_dt(r.get("approval_date")),
                "eco_stage_id": es_id,
                "eco_stage_name": es_name,
                "template_stage_id": ts_id,
                "template_stage_name": ts_name,
                "is_closed": r.get("is_closed"),
                "create_date": parse_odoo_dt(r.get("create_date")),
                "write_date": parse_odoo_dt(r.get("write_date")),
                "raw": r,
            })
        sb_upsert_basic(table, rows, on_conflict="odoo_id", batch_size=1000)
        total += len(rows)

    print(f"✅ mrp_eco_approvals {'FULL' if full else 'incremental'}: {total} filas")
    return total


# =========================
# Historial de etapas de ECO (mail.tracking.value) -> mrp_eco_stage_hist
# =========================
def sync_mrp_eco_stage_tracking(odoo: OdooClient, chunk: int = 1000) -> int:
    """Baja los cambios de etapa (stage_id) de mrp.eco desde el chatter.

    Incremental por id de mail.tracking.value (> el mayor ya bajado). La primera
    corrida trae toda la historia. Odoo restringe mail.tracking.value a
    administradores: si el usuario del sync no tiene acceso, se avisa y se sigue;
    el trigger trg_mrp_eco_stage_log de Supabase registra los cambios igual
    (source='espejo', resolución del ciclo de 20 min, sin autor).
    """
    table = TB_ECO_STAGE_HIST
    if not sb_has_column(table, "odoo_tracking_id"):
        return 0

    model = "mail.tracking.value"
    try:
        meta = odoo.fields_get(model)
    except Exception as e:
        print(f"⚠️ {model} sin acceso para el usuario del sync (queda solo el trigger del espejo): {e}")
        return 0
    # Odoo 17+ usa field_id; 16 usaba field (m2o a ir.model.fields)
    fcol = "field_id" if "field_id" in meta else ("field" if "field" in meta else None)
    if not fcol:
        print(f"⚠️ {model}: no encuentro la columna del campo trackeado; se omite")
        return 0

    res = (sb.table(table).select("odoo_tracking_id").not_.is_("odoo_tracking_id", "null")
           .order("odoo_tracking_id", desc=True).limit(1).execute())
    data = getattr(res, "data", None) or []
    last_id = int(data[0]["odoo_tracking_id"]) if data else 0

    domain = [
        [f"{fcol}.model", "=", "mrp.eco"],
        [f"{fcol}.name", "=", "stage_id"],
        ["id", ">", last_id],
    ]
    fields = [f for f in ["id", "mail_message_id", "old_value_integer", "new_value_integer",
                          "old_value_char", "new_value_char", "create_date"] if f in meta]

    total = 0
    try:
        for batch in iter_search_read_all(odoo, model, domain, fields, chunk=chunk):
            msg_ids = uniq_ints([m2o(r.get("mail_message_id"))[0] for r in batch])
            msgs: Dict[int, dict] = {}
            for part in chunked(msg_ids, 500):
                for m in odoo.search_read("mail.message", [["id", "in", part]],
                                          ["id", "model", "res_id", "date", "create_uid", "author_id"],
                                          limit=100000, offset=0, order="id asc") or []:
                    msgs[int(m["id"])] = m

            rows: List[dict] = []
            for r in batch:
                mid, _ = m2o(r.get("mail_message_id"))
                m = msgs.get(mid or -1)
                if not m or m.get("model") != "mrp.eco" or not m.get("res_id"):
                    continue
                uid, uname = m2o(m.get("create_uid"))
                if not uname:
                    _, uname = m2o(m.get("author_id"))
                rows.append({
                    "odoo_tracking_id": int(r["id"]),
                    "eco_id": int(m["res_id"]),
                    "old_stage_id": r.get("old_value_integer") or None,
                    "old_stage_name": r.get("old_value_char") or None,
                    "new_stage_id": r.get("new_value_integer") or None,
                    "new_stage_name": r.get("new_value_char") or None,
                    "changed_at": parse_odoo_dt(m.get("date") or r.get("create_date")),
                    "changed_by_id": uid,
                    "changed_by_name": uname,
                    "source": "odoo_tracking",
                })
            rows = [x for x in rows if x["changed_at"]]
            if rows:
                sb_upsert_basic(table, rows, on_conflict="odoo_tracking_id", batch_size=1000)
                total += len(rows)
    except Exception as e:
        print(f"⚠️ tracking de etapas ECO: {e} (queda solo el trigger del espejo)")

    print(f"✅ mrp_eco_stage_hist (tracking Odoo): {total} cambios nuevos desde id>{last_id}")
    return total


def full_resync_mrp_tables(odoo: OdooClient, run_ts_iso: str) -> dict:
    """
    FULL resync de mrp_boms / mrp_bom_lines / manufacturing_orders + reconciliación
    de bajas (soft-delete). El incremental por write_date NO detecta unlinks en Odoo;
    esto trae TODO lo vivo (estampa last_seen_at) y marca is_active=false a lo que
    ya no aparece. Correr 1x/día (bloque FORCE_FULL_RESYNC).
    """
    print(f"🔄 FULL resync MRP (boms/lines/MO) + reconciliación | run_ts={run_ts_iso}")
    sync_all_boms_incremental(odoo, chunk=800, full=True, run_ts_iso=run_ts_iso)          # boms + líneas
    sync_manufacturing_orders_incremental(odoo, chunk=800, full=True, run_ts_iso=run_ts_iso)  # OFs
    # Operaciones de ruta: el FULL es lo único que reestampa `active` en las filas
    # viejas. Sin esto una operación archivada hace meses sigue sumando horas para
    # siempre, porque el incremental por write_date no la vuelve a mirar.
    try:
        sync_mrp_routing_workcenters_incremental(odoo, chunk=800, full=True)
    except Exception as e:
        print(f"⚠️ mrp_routing_workcenters FULL: {e}")

    out = {}
    for fn, label in [
        ("rpc_mark_deleted_mrp_boms", "mrp_boms"),
        ("rpc_mark_deleted_mrp_bom_lines", "mrp_bom_lines"),
        ("rpc_mark_deleted_manufacturing_orders", "manufacturing_orders"),
    ]:
        try:
            res = sb.rpc(fn, {"run_ts": run_ts_iso}).execute()
            n = getattr(res, "data", None)
            n = int(n) if isinstance(n, (int, float)) else 0
            out[label] = n
            print(f"🪦 {label}: {n} marcadas como baja (soft-delete)")
        except Exception as e:
            out[label] = f"error: {e}"
            print(f"⚠️ reconciliación {label}: {e}")
    return out


def reconcile_deletions(odoo: OdooClient, model: str, table: str, run_ts_iso: str, id_chunk: int = 5000) -> bool:
    """Detección de bajas genérica (soft-delete) para tablas que YA sincronizan
    incrementalmente por su propio write_date (no necesitan re-fetch completo de datos):
    trae solo los IDs vivos de Odoo (liviano), estampa last_seen_at, y marca
    is_active=false las que ya no aparecen (con umbral de seguridad en la RPC).

    Devuelve True si completó las dos etapas (estampar + marcar). Importa: si el
    estampado falla a mitad de camino hay que ABORTAR sin marcar, porque las filas
    que quedaron sin estampar se verían como bajas y se darían de baja en falso.
    """
    live_ids: List[int] = []
    try:
        for batch in iter_search_read_all(odoo, model, [], ["id"], chunk=2000, context={"active_test": False}):
            live_ids.extend(int(r["id"]) for r in batch)
    except Exception as e:
        print(f"⚠️ reconcile {table}: no se pudieron traer los ids vivos de Odoo: {e}")
        return False

    # Sin ids no se marca nada: un fetch vacío por error de red daría de baja la
    # tabla completa (la RPC igual tiene umbral, pero mejor no llegar ahí).
    if not live_ids:
        print(f"⚠️ reconcile {table}: Odoo devolvió 0 ids vivos, se aborta por seguridad")
        return False

    for part in chunked(live_ids, id_chunk):
        try:
            sb.rpc("rpc_stamp_last_seen", {"p_table": table, "p_ids": part, "run_ts": run_ts_iso}).execute()
        except Exception as e:
            print(f"⚠️ stamp {table}: {e} → se aborta el marcado para no dar de baja en falso")
            return False
    try:
        res = sb.rpc("rpc_mark_deleted_generic", {"p_table": table, "run_ts": run_ts_iso}).execute()
        n = getattr(res, "data", None)
        print(f"🪦 {table}: {n} marcadas baja (soft) | vivos_odoo={len(live_ids)}")
        return True
    except Exception as e:
        # El caso típico es el umbral de la RPC ("posible fetch parcial"): no es
        # ruido, significa que quedó sin reconciliar y hay que mirarlo.
        print(f"⚠️ reconcile {table}: {e}")
        return False


# Tablas que se reconcilian con reconcile_deletions. Deben estar en la lista
# blanca de rpc_stamp_last_seen / rpc_mark_deleted_generic.
RECONCILE_TARGETS = [
    ("purchase.order.line", "purchase_order_lines"),
    ("sale.order.line",     "sale_order_lines"),
    ("sale.order",          "sales_notes"),
    ("crm.lead",            "crm_projects"),
    (MODEL_CRM_LEAD_LINES,  TB_CRM_LEAD_LINES),
    ("mrp.eco",          "mrp_ecos"),
    ("mrp.routing.workcenter", "mrp_routing_workcenters"),
]


def _reconcile_ultimo_run() -> Optional[datetime]:
    """Última vez que corrió la reconciliación, leída de data_freshness.

    Los runners de GitHub Actions son efímeros, así que un centinela por archivo
    no sirve para espaciar corridas: el estado tiene que vivir en la base. Se usa
    data_freshness, que ya es donde se mira la frescura del resto de los datasets.
    """
    try:
        res = (sb.table("data_freshness").select("refreshed_at")
               .eq("dataset", RECONCILE_DATASET).limit(1).execute())
        data = getattr(res, "data", None) or []
        if not data or not data[0].get("refreshed_at"):
            return None
        return dtp.parse(data[0]["refreshed_at"])
    except Exception as e:
        # Si no se puede leer, se corre igual: perder una reconciliación es peor
        # que hacerla de más.
        print(f"⚠️ reconciliación: no se pudo leer data_freshness ({e}), se corre igual")
        return None


def reconcile_all_deletions(odoo: OdooClient, run_ts_iso: str) -> dict:
    """Corre la reconciliación de bajas de todas las tablas de RECONCILE_TARGETS.

    POR QUÉ VIVE APARTE DE LOS FULL-RESYNC
      Antes este loop estaba dentro del mismo try que full_resync_mrp_tables(), y
      solo en el job diario (FORCE_FULL_RESYNC). Dos consecuencias:
        1. Si el resync MRP se caía o se pasaba del timeout, la reconciliación no
           corría y el único rastro era un ⚠️ en el log.
        2. Al correr 1x/día a las 07:00 CL, una línea de OC borrada a las 09:00
           quedaba viva en el espejo ~22 h — y si se borraba un viernes, hasta el
           lunes a las 07:00. Mientras tanto seguía sumando al monto del proyecto
           en el panel de tesorería. Caso real (2026-09-04): 6 OC con 20 líneas
           borradas entre 08:12 y 09:23 por $810.541, todas con analítica, que
           inflaban 5 proyectos hasta la pasada del día siguiente.
      Es barato: solo trae el campo `id` de cada modelo (~25 k ids en total) y hace
      unas pocas RPC, así que puede correr en el job de 20 minutos.
    """
    # Espaciado: estampar last_seen_at reescribe ~19 k filas de
    # purchase_order_lines, así que hacerlo en cada corrida de 20 min sería
    # generar basura para autovacuum sin ganar nada. Una vez por hora deja la
    # ventana de una línea fantasma en <1 h, contra las ~22 h (o el fin de semana
    # completo) de cuando esto colgaba del job diario.
    if not FORCE_FULL_RESYNC and RECONCILE_MIN_MINUTES > 0:
        ultimo = _reconcile_ultimo_run()
        if ultimo is not None:
            edad_min = (datetime.now(timezone.utc) - ultimo).total_seconds() / 60
            if edad_min < RECONCILE_MIN_MINUTES:
                print(f"⏭️  Reconciliación de bajas: skip "
                      f"(última hace {edad_min:.0f} min, mínimo {RECONCILE_MIN_MINUTES})")
                return {}

    print(f"🧹 Reconciliación de bajas | run_ts={run_ts_iso}")
    out = {}
    for model, table in RECONCILE_TARGETS:
        try:
            out[table] = reconcile_deletions(odoo, model, table, run_ts_iso)
        except Exception as e:
            # Una tabla que falla no puede arrastrar a las demás.
            out[table] = False
            print(f"⚠️ reconcile {table}: {e}")

    fallaron = [t for t, ok in out.items() if not ok]
    if fallaron:
        print(f"⚠️ Reconciliación incompleta en: {', '.join(fallaron)}")

    # Se estampa la corrida incluso si alguna tabla falló: lo que interesa es
    # cuándo fue el último intento, para no repetirlo en la corrida siguiente.
    try:
        sb.rpc("stamp_freshness", {
            "p_dataset": RECONCILE_DATASET,
            "p_rows_changed": None,
            "p_duration_ms": None,
            "p_source": "sync_odoo_supabase",
        }).execute()
    except Exception as e:
        print(f"⚠️ reconciliación: no se pudo estampar data_freshness ({e})")
    return out


# =========================
# Apuntes contables: fantasmas y cartera abierta
# =========================
def _sb_rpc_value(fn: str, params: dict):
    """Llama una RPC que devuelve un escalar o un arreglo y lo devuelve tal cual."""
    res = sb.rpc(fn, params).execute()
    err = getattr(res, "error", None)
    if err:
        raise RuntimeError(f"Supabase RPC error {fn}: {err}")
    data = getattr(res, "data", None)
    # PostgREST a veces envuelve el escalar en una lista de un elemento
    if isinstance(data, list) and len(data) == 1 and not isinstance(data[0], (int, float)) and isinstance(data[0], (list, dict)):
        data = data[0]
    return data


def reconcile_aml_by_moves(odoo: OdooClient, move_ids: Iterable[int], run_ts_iso: str, chunk: int = 200) -> int:
    """Da de baja (soft) las líneas del espejo que ya no existen en Odoo, asiento
    por asiento.

    Para cada bloque de asientos pide a Odoo SOLO los ids de sus líneas vivas y
    llama a rpc_aml_mark_missing_by_move, que marca is_active=false lo que el
    espejo tiene de más en esos asientos. Los asientos para los que Odoo no
    devuelve ninguna línea se SALTAN (puede ser un asiento borrado entero: eso lo
    resuelve el archivado diario de account_moves, no esto), así un error que
    devuelva vacío nunca da de baja un asiento completo.
    """
    ids = sorted({int(m) for m in move_ids if m})
    if not ids:
        return 0
    total = 0
    for part in chunked(ids, chunk):
        live: List[int] = []
        moves_con_lineas: set = set()
        for batch in iter_search_read_all(odoo, "account.move.line", [["move_id", "in", part]],
                                          ["id", "move_id"], chunk=5000):
            for r in batch:
                live.append(int(r["id"]))
                mid, _ = m2o(r.get("move_id"))
                if mid:
                    moves_con_lineas.add(int(mid))
        if not moves_con_lineas:
            continue
        n = _sb_rpc_value("rpc_aml_mark_missing_by_move", {
            "p_move_ids": sorted(moves_con_lineas),
            "p_live_ids": live,
            "p_run_ts": run_ts_iso,
        })
        total += int(n or 0)
    print(f"🪦 account_move_lines por asiento: {total} líneas fantasma dadas de baja | asientos revisados={len(ids)}")
    return total


def sweep_open_items_aml(odoo: OdooClient, run_ts_iso: str) -> dict:
    """Barrido de la cartera abierta (CxP + CxC no conciliadas).

    1. Trae de Odoo TODAS las líneas de cuentas por pagar / por cobrar publicadas
       y no conciliadas, con todos sus campos, y las upsertea (refresca
       amount_residual, que Odoo recalcula sin tocar write_date).
    2. Pide al espejo los ids que él cree abiertos. Lo que el espejo tiene abierto
       y Odoo no, se re-consulta por id: si existe, el upsert lo deja conciliado;
       si no existe, se da de baja.
    """
    dom = [
        ["account_id.account_type", "in", ["liability_payable", "asset_receivable"]],
        ["reconciled", "=", False],
        ["parent_state", "=", "posted"],
        ["company_id", "in", AML_SWEEP_COMPANY_IDS],
    ]
    odoo_open: set = set()
    sync_account_move_lines_incremental(odoo, run_ts_iso, chunk=1500, domain_override=dom,
                                        collect_ids=odoo_open, label="cartera abierta")
    if not odoo_open:
        print("⚠️ barrido cartera: Odoo devolvió 0 líneas abiertas, se aborta por seguridad")
        return {"abiertas_odoo": 0}

    espejo = _sb_rpc_value("rpc_aml_open_items_ids", {"p_company_ids": AML_SWEEP_COMPANY_IDS}) or []
    espejo_open = {int(x) for x in espejo}
    stale = sorted(espejo_open - odoo_open)

    refrescadas: set = set()
    for part in chunked(stale, 500):
        sync_account_move_lines_incremental(odoo, run_ts_iso, chunk=1500,
                                            domain_override=[["id", "in", part]],
                                            collect_ids=refrescadas, label="cierre de cartera")
    borradas = [i for i in stale if i not in refrescadas]

    marcadas = 0
    tope = max(50, int(len(espejo_open) * AML_SWEEP_MAX_FRAC))
    if len(borradas) > tope:
        print(f"⚠️ barrido cartera: {len(borradas)} líneas a dar de baja > tope {tope}; "
              f"no se marca nada (posible fetch parcial)")
    elif borradas:
        for part in chunked(borradas, 2000):
            marcadas += int(_sb_rpc_value("rpc_aml_mark_missing_ids",
                                          {"p_ids": part, "p_run_ts": run_ts_iso}) or 0)

    out = {
        "abiertas_odoo": len(odoo_open),
        "abiertas_espejo": len(espejo_open),
        "cerradas_refrescadas": len(refrescadas),
        "borradas_marcadas": marcadas,
    }
    print(f"🧾 Barrido cartera abierta: {out}")
    try:
        sb.rpc("stamp_freshness", {
            "p_dataset": "aml_cartera_abierta",
            "p_rows_changed": len(refrescadas) + marcadas,
            "p_duration_ms": None,
            "p_source": "sync_odoo_supabase",
        }).execute()
    except Exception as e:
        print(f"⚠️ barrido cartera: no se pudo estampar data_freshness ({e})")
    return out


def backfill_aml_ghosts(odoo: OdooClient, run_ts_iso: str, days: int = AML_GHOST_DAYS) -> int:
    """Limpieza de fantasmas anteriores al parche: reconcilia por asiento todos
    los asientos del espejo con fecha en los últimos `days` días (0 = todos)."""
    desde = None if days <= 0 else (datetime.now(TZ_LOCAL).date() - timedelta(days=days)).isoformat()
    move_ids = _sb_rpc_value("rpc_aml_move_ids", {"p_desde": desde, "p_company_ids": AML_SWEEP_COMPANY_IDS}) or []
    print(f"🧹 Backfill fantasmas account_move_lines | asientos={len(move_ids)} | desde={desde or 'siempre'}")
    return reconcile_aml_by_moves(odoo, [int(x) for x in move_ids], run_ts_iso)


def sync_account_move_lines_with_reconcile(odoo: OdooClient, run_ts_iso: str) -> None:
    """Incremental de apuntes + reconciliación por asiento + barrido de cartera.
    Cada etapa en su try: si una falla, las otras corren igual."""
    tocados: set = set()
    try:
        sync_account_move_lines_incremental(odoo, run_ts_iso, chunk=1500, collect_move_ids=tocados)
    except Exception as e:
        print(f"⚠️ account_move_lines incremental: {e}")

    if AML_MOVE_RECONCILE and tocados:
        try:
            reconcile_aml_by_moves(odoo, tocados, run_ts_iso)
        except Exception as e:
            print(f"⚠️ account_move_lines reconciliación por asiento: {e}")

    if AML_OPEN_SWEEP:
        try:
            sweep_open_items_aml(odoo, run_ts_iso)
        except Exception as e:
            print(f"⚠️ barrido cartera abierta: {e}")

    if AML_GHOST_BACKFILL or FORCE_FULL_RESYNC:
        try:
            backfill_aml_ghosts(odoo, run_ts_iso, AML_GHOST_DAYS)
        except Exception as e:
            print(f"⚠️ backfill fantasmas account_move_lines: {e}")


# =========================
# Ciclo "hot" (cadencia corta)
# =========================
# Cada entrada es (nombre, función). Se define acá abajo y no arriba con las
# constantes porque necesita que las funciones de sync ya existan.
HOT_STEP_FNS: Dict[str, Callable[[OdooClient, str], object]] = {
    # Tesorería / P2P
    "purchase_orders":      lambda odoo, ts: sync_purchase_orders_incremental(odoo, chunk=800, full=False),
    "purchase_order_lines": lambda odoo, ts: sync_purchase_order_lines_incremental(odoo, chunk=1200),
    # Recepciones y demanda de planta
    "pickings":             lambda odoo, ts: sync_pickings_incremental(odoo, ts, chunk=1200),
    "moves":                lambda odoo, ts: sync_moves_incremental(odoo, ts, chunk=1500),
    "manufacturing_orders": lambda odoo, ts: sync_manufacturing_orders_incremental(odoo, chunk=800),
    # Etapas de proyecto (tablero CRE)
    "crm_projects":         lambda odoo, ts: sync_crm_projects_incremental(odoo, chunk=800),
    "crm_lead_lines":       lambda odoo, ts: sync_crm_lead_lines_incremental(odoo, chunk=1000),
    # Presupuestos por rubro (panel CIP). Es full, pero son ~130 cabeceras y
    # ~175 lineas: un par de segundos. Las cuentas analiticas van antes porque
    # un presupuesto recien confirmado desde la NV cuelga de una cuenta nueva.
    # NO refresca las materializadas (rpc_refresh_budget_control): eso queda en
    # el ciclo normal, junto al BOM, para que no se lean dos fotos distintas.
    "budgets":              lambda odoo, ts: (sync_account_analytic_accounts_full(odoo, chunk=800),
                                              sync_budgets_full(odoo, ts, chunk=BATCH_BUDGETS)),
    # Disponibles pero fuera del set por defecto: son más pesados y no suelen
    # cambiar la lectura del día.
    "sales_notes":          lambda odoo, ts: sync_sales_notes_incremental(odoo, chunk=800),
    "sale_order_lines":     lambda odoo, ts: sync_sale_order_lines_incremental(odoo, chunk=1200),
    "move_lines":           lambda odoo, ts: sync_move_lines_incremental(odoo, ts, chunk=1500),
    "stock_quants":         lambda odoo, ts: sync_stock_quants_incremental(odoo, ts, chunk=1000),
    "analytic_lines":       lambda odoo, ts: sync_account_analytic_lines_incremental(odoo, ts, chunk=1500),
    # Cartera CxP / CxC al minuto (dossier de proveedores, crédito, tesorería):
    # cabeceras + apuntes con reconciliación por asiento y barrido de abiertas.
    "cartera":              lambda odoo, ts: (sync_account_moves_incremental(odoo, chunk=800),
                                              sync_account_move_lines_with_reconcile(odoo, ts)),
}


def run_hot_cycle(odoo: OdooClient, run_ts_iso: str) -> None:
    """Ciclo corto: solo incrementales de los modelos calientes + reconciliación.

    No corre backfills, ni full-resyncs, ni los recorridos completos del ciclo
    normal: la idea es que entre y salga en menos de un minuto para poder
    dispararlo cada 5. Cada paso va en su propio try, así que un modelo que
    falla no se lleva el resto del ciclo.
    """
    t0 = time.time()
    print(f"🔥 Ciclo HOT | pasos={','.join(HOT_STEPS_ENV)} | run_ts={run_ts_iso}")

    desconocidos = [p for p in HOT_STEPS_ENV if p not in HOT_STEP_FNS]
    if desconocidos:
        print(f"⚠️ HOT_STEPS desconocidos (se ignoran): {', '.join(desconocidos)} "
              f"| válidos: {', '.join(HOT_STEP_FNS)}")

    for paso in HOT_STEPS_ENV:
        fn = HOT_STEP_FNS.get(paso)
        if fn is None:
            continue
        try:
            fn(odoo, run_ts_iso)
        except Exception as e:
            print(f"⚠️ hot {paso}: {e}")

    # La reconciliación de bajas trae su propio espaciado (RECONCILE_MIN_MINUTES),
    # así que ponerla acá no la hace correr cada 5 min: corre la primera vez que
    # pasó la hora, sea desde el ciclo hot o desde el normal.
    if RECONCILE_DELETIONS:
        try:
            reconcile_all_deletions(odoo, run_ts_iso)
        except Exception as e:
            print(f"⚠️ reconciliación de bajas: {e}")

    print(f"🔥 Ciclo HOT terminado en {time.time() - t0:.1f}s")


# =========================
# Main
# =========================
def main():
    odoo = OdooClient(ODOO_JSONRPC, ODOO_DB, ODOO_USER, ODOO_API_KEY)
    run_ts_iso = now_utc_iso()

    # El ciclo hot es excluyente: entra, sincroniza lo caliente y se va.
    if HOT_ONLY:
        run_hot_cycle(odoo, run_ts_iso)
        return

    # Productos/quants incremental (ligeros)
    try:
        sync_product_products_incremental(odoo, chunk=800)
        backfill_missing_product_templates(odoo, chunk_ids=300)  # ✅

        sync_product_templates_incremental(odoo, chunk=800)

        backfill_product_templates_from_products(odoo, chunk_ids=300)

    except Exception as e:
        print(f"⚠️ product_products: {e}")

    # Creación de productos (KPI Modulación): no-op cuando ya está todo lleno.
    try:
        backfill_product_templates_creacion(odoo, chunk_ids=1000)
    except Exception as e:
        print(f"⚠️ product_templates creación backfill: {e}")

    # EETT: red de seguridad para las fichas que ya estaban cargadas antes de que
    # existieran las columnas (el incremental por write_date no las ve). Va en el
    # full diario, no cada 20 min.
    try:
        if FORCE_ETT_BACKFILL or FORCE_FULL_RESYNC or not SKIP_FULL_RESYNC:
            backfill_product_ett(
                odoo,
                chunk=1000,
                only_filled=not ETT_BACKFILL_ALL,
                default_code_prefix=ETT_BACKFILL_PREFIX,
            )
        else:
            print("⏭️  EETT backfill: skip (job frecuente)")
    except Exception as e:
        print(f"⚠️ EETT backfill: {e}")

    # Ubicación en bodega: misma red de seguridad que EETT (solo full diario).
    try:
        if FORCE_UBIC_BACKFILL or FORCE_FULL_RESYNC or not SKIP_FULL_RESYNC:
            backfill_product_ubicaciones(odoo, chunk=1000, only_filled=not UBIC_BACKFILL_ALL)
        else:
            print("⏭️  Ubicaciones backfill: skip (job frecuente)")
    except Exception as e:
        print(f"⚠️ Ubicaciones backfill: {e}")

    try:
        sync_stock_quants_incremental(odoo, run_ts_iso, chunk=1000)
    except Exception as e:
        print(f"⚠️ stock_quants: {e}")

    # CRM/Sales incremental
    try:
        sync_crm_projects_incremental(odoo, chunk=800)
        backfill_crm_fme_efme(odoo, chunk_ids=300, limit_ids=20000)
        backfill_crm_nuevos_campos(odoo, chunk_ids=300, limit_ids=50_000)
        backfill_crm_fechas_licitacion(odoo, chunk_ids=300, limit_ids=20000)
        # Campos agregados 13-ago-2026 (cierre/pérdida, garantías, comerciales,
        # embudo, multas). Recorre las 3.461 oportunidades completas, así que
        # NO tiene sentido cada 20 min: queda solo en el full diario.
        #   job de 20 min  -> SKIP_FULL_RESYNC=1  -> se salta
        #   full diario    -> FORCE_FULL_RESYNC=1 -> corre
        # Vale como red de seguridad: el incremental por write_date no detecta
        # campos nuevos ni correcciones hechas del lado de Supabase.
        if FORCE_FULL_RESYNC or not SKIP_FULL_RESYNC:
            backfill_crm_cierre_y_garantias(odoo, chunk=500)
    except Exception as e:
        print(f"⚠️ crm_projects: {e}")

    # Líneas "Chasis ofertado" (chasis / precio / cantidad) — try propio para
    # que un fallo acá no arrastre al resto del CRM ni viceversa.
    try:
        sync_crm_lead_lines_incremental(odoo, chunk=1000)
    except Exception as e:
        print(f"⚠️ crm_lead_lines: {e}")

    try:
        sync_cgestion_projects_incremental(odoo, chunk=500)
    except Exception as e:
        print(f"⚠️ cgestion_projects incremental: {e}")

    try:
        sync_cgestion_tasks_incremental(odoo, chunk=800)
    except Exception as e:
        print(f"⚠️ cgestion_tasks incremental: {e}")

    try:
        sync_sales_notes_incremental(odoo, chunk=800)
    except Exception as e:
        print(f"⚠️ sales_notes incremental: {e}")

    # MO incremental (no necesitamos los bom_ids, ahora sincronizamos TODOS los BOMs)
    try:
        sync_manufacturing_orders_incremental(odoo, chunk=800)
    except Exception as e:
        print(f"⚠️ MO incremental: {e}")

    # Backfill create_date para las OF existentes (idempotente: no-op cuando termina)
    try:
        backfill_manufacturing_orders_create_date(odoo, chunk_ids=300, limit_ids=50000)
    except Exception as e:
        print(f"⚠️ backfill MO create_date: {e}")

    # ✅ NUEVO: sincronizar TODOS los BOMs de Odoo, no solo los de OFs
    try:
        sync_all_boms_incremental(odoo, chunk=800)
    except Exception as e:
        print(f"⚠️ mrp_boms full incremental: {e}")

    try:
        backfill_missing_child_boms(odoo, limit_ids=5000, max_rounds=10)
    except Exception as e:
        print(f"⚠️ backfill child BOMs: {e}")

    # ECOs (mrp.eco): vinculo al proyecto via bom_id -> mrp_boms.code = nombre NV.
    # Va despues de los BOMs porque los referencia.
    try:
        sync_mrp_ecos_incremental(odoo, chunk=500)
    except Exception as e:
        print(f"⚠️ mrp_ecos incremental: {e}")

    # KPI Modulación: create_uid de ECO, aprobaciones PLM e historial de etapas.
    try:
        backfill_mrp_ecos_create_uid(odoo)
    except Exception as e:
        print(f"⚠️ mrp_ecos create_uid backfill: {e}")
    try:
        sync_mrp_eco_approvals_incremental(odoo, chunk=500, full=FORCE_FULL_RESYNC)
    except Exception as e:
        print(f"⚠️ mrp_eco_approvals: {e}")
    try:
        sync_mrp_eco_stage_tracking(odoo, chunk=1000)
    except Exception as e:
        print(f"⚠️ mrp_eco_stage_hist: {e}")

    # Batches de pickings (liviano; va antes para que batch_id ya tenga su fila)
    try:
        sync_picking_batches_incremental(odoo, run_ts_iso, chunk=500)
    except Exception as e:
        print(f"⚠️ picking_batches incremental: {e}")

    # Pesadas incremental + hash + RPC
    try:
        sync_pickings_incremental(odoo, run_ts_iso, chunk=1200)
    except Exception as e:
        print(f"⚠️ pickings incremental: {e}")

    try:
        sync_moves_incremental(odoo, run_ts_iso, chunk=1500)
    except Exception as e:
        print(f"⚠️ moves incremental: {e}")

    try:
        sync_move_lines_incremental(odoo, run_ts_iso, chunk=1500)
    except Exception as e:
        print(f"⚠️ move_lines incremental: {e}")

    # Soft-delete incremental (OFF por defecto; el real va en el full-resync diario)
    try:
        soft_delete_stock_tables(run_ts_iso)
    except Exception as e:
        print(f"⚠️ soft-delete: {e}")

    # ============================================================
    # FULL resync de tablas de stock (1x al día) + soft-delete
    # ============================================================
    # El incremental por write_date NO detecta borrados en Odoo.
    # Este bloque trae el universo completo de pickings/moves/move_lines,
    # puebla bom_line_id en TODO lo existente y marca inactivo (is_active=false)
    # lo que ya no está en Odoo (mata filas fantasma). Corre 1x al día al
    # cruzar STOCK_FULL_RESYNC_HOUR.
    try:
        now_local = datetime.now(TZ_LOCAL)
        import tempfile
        sentinel_stock = os.path.join(
            tempfile.gettempdir(),
            f"stock_full_resync_{now_local.date().isoformat()}.done"
        )
        if FORCE_FULL_RESYNC or (not SKIP_FULL_RESYNC
            and now_local.hour >= STOCK_FULL_RESYNC_HOUR
            and not os.path.exists(sentinel_stock)):
            print(f"🕖 Disparando FULL resync stock ({now_local})")
            full_resync_stock_tables(odoo, run_ts_iso)
            with open(sentinel_stock, "w") as f:
                f.write(now_local.isoformat())
        else:
            print(f"⏭️  FULL resync stock: skip "
                  f"(hora={now_local.hour}, target>={STOCK_FULL_RESYNC_HOUR}, "
                  f"sentinel={'existe' if os.path.exists(sentinel_stock) else 'no existe'})")
    except Exception as e:
        print(f"⚠️ FULL resync stock: {e}")

    # purchase_orders: incremental cada ciclo, FULL 1x al día (sentinel).
    # El full recupera el drift de effective_date / use_approval_route /
    # current_approvers (computed que no mueven write_date de la OC).
    try:
        now_local = datetime.now(TZ_LOCAL)
        import tempfile
        sentinel_po = os.path.join(
            tempfile.gettempdir(),
            f"purchase_orders_full_resync_{now_local.date().isoformat()}.done"
        )
        if FORCE_FULL_RESYNC or (not SKIP_FULL_RESYNC and now_local.hour >= PURCHASE_FULL_RESYNC_HOUR and not os.path.exists(sentinel_po)):
            print(f"🕖 Disparando FULL resync purchase_orders ({now_local})")
            sync_purchase_orders_incremental(odoo, chunk=800, full=True, run_ts_iso=run_ts_iso)
            mark_deleted_purchase_orders(run_ts_iso)
            with open(sentinel_po, "w") as f:
                f.write(now_local.isoformat())
        else:
            sync_purchase_orders_incremental(odoo, chunk=800, full=False)
    except Exception as e:
        print(f"⚠️ purchase_orders sync: {e}")

    try:
        backfill_purchase_orders_estado_pago(odoo, chunk_ids=300, limit_ids=50000)
    except Exception as e:
        print(f"⚠️ backfill purchase_orders estado_pago: {e}")

    # SOLPED prioritaria: no-op cuando ya no quedan NULL.
    try:
        backfill_purchase_orders_solped_prioritaria(odoo, chunk_ids=300)
    except Exception as e:
        print(f"⚠️ backfill purchase_orders solped: {e}")

    try:
        sync_purchase_order_lines_incremental(odoo, chunk=1200)
    except Exception as e:
        print(f"⚠️ purchase_order_lines incremental: {e}")

    # Seguimiento P0: qty_invoiced / qty_to_invoice. 'abiertas' en cada ciclo,
    # 'todas' 1x al día (también hace el backfill inicial de las columnas).
    try:
        now_local = datetime.now(TZ_LOCAL)
        import tempfile
        sentinel_polf = os.path.join(
            tempfile.gettempdir(),
            f"pol_facturacion_full_{now_local.date().isoformat()}.done"
        )
        if FORCE_FULL_RESYNC or (not SKIP_FULL_RESYNC and now_local.hour >= PURCHASE_FULL_RESYNC_HOUR and not os.path.exists(sentinel_polf)):
            refresh_purchase_order_lines_facturacion(odoo, alcance="todas")
            with open(sentinel_polf, "w") as f:
                f.write(now_local.isoformat())
        else:
            refresh_purchase_order_lines_facturacion(odoo, alcance="abiertas")
    except Exception as e:
        print(f"⚠️ purchase_order_lines facturación: {e}")

    try:
        sync_sale_order_lines_incremental(odoo, chunk=1200)
    except Exception as e:
        print(f"⚠️ sale_order_lines incremental: {e}")

    try:
        sync_account_analytic_accounts_full(odoo, chunk=800)
    except Exception as e:
        print(f"⚠️ account_analytic_accounts full: {e}")

    # Presupuestos: van DESPUES de las cuentas analiticas porque las lineas se
    # cuelgan de ellas, y ANTES de las vistas del panel, que las cruzan.
    try:
        sync_budgets_full(odoo, run_ts_iso, chunk=BATCH_BUDGETS)
    except Exception as e:
        print(f"⚠️ presupuestos full: {e}")

    # Las dos materializadas del control presupuestario se refrescan al final
    # del bloque, no en pg_cron aparte: si el BOM se recalcula en otro momento
    # que la cuadratura de OF, el panel muestra un lado de hoy contra otro de
    # ayer y nadie se entera.
    try:
        sb.rpc("rpc_refresh_budget_control", {}).execute()
        print("✅ materializadas del control presupuestario refrescadas")
    except Exception as e:
        print(f"⚠️ refresh materializadas presupuesto: {e}")

    # -------- NEW Accounting first (recommended) --------
    try:
        sync_res_partners_incremental(odoo, chunk=BATCH_PARTNERS)
    except Exception as e:
        print(f"⚠️ res_partners incremental: {e}")

    try:
        sync_account_tax_groups_incremental(odoo, chunk=BATCH_TAXES)
        sync_account_taxes_incremental(odoo, chunk=BATCH_TAXES)
    except Exception as e:
        print(f"⚠️ taxes incremental: {e}")

    try:
        sync_account_accounts_incremental(odoo, chunk=BATCH_ACCOUNTS)
        sync_account_journals_incremental(odoo, chunk=BATCH_JOURNALS)
    except Exception as e:
        print(f"⚠️ accounts/journals incremental: {e}")

    try:
        sync_account_moves_incremental(odoo, chunk=BATCH_MOVES_HDR)
    except Exception as e:
        print(f"⚠️ account_moves incremental: {e}")

    # Incremental + reconciliación por asiento (líneas fantasma) + barrido de
    # cartera abierta (saldos que Odoo recalcula sin tocar write_date). Ver
    # AML_MOVE_RECONCILE / AML_OPEN_SWEEP arriba.
    sync_account_move_lines_with_reconcile(odoo, run_ts_iso)

    # ============================================================
    # FULL resync de account_moves (1x al día)
    # ============================================================
    # El incremental por write_date NO detecta borrados en Odoo.
    # Este bloque corre 1x al día al cruzar ACCOUNT_MOVES_FULL_RESYNC_HOUR
    # y archiva en account_moves_archive antes de borrar.
    # Filosofía: Odoo es la ley. Si una fila no aparece, Supabase la borra.
    try:
        now_local = datetime.now(TZ_LOCAL)
        import tempfile
        sentinel = os.path.join(
            tempfile.gettempdir(),
            f"account_moves_full_resync_{now_local.date().isoformat()}.done"
        )

        if FORCE_FULL_RESYNC or (not SKIP_FULL_RESYNC
            and now_local.hour >= ACCOUNT_MOVES_FULL_RESYNC_HOUR
            and not os.path.exists(sentinel)):
            print(f"🕖 Disparando FULL resync account_moves ({now_local})")
            full_resync_account_moves_with_archive(
                odoo,
                run_ts_iso,
                date_from=ACCOUNT_MOVES_FULL_RESYNC_FROM,
            )
            with open(sentinel, "w") as f:
                f.write(now_local.isoformat())
        else:
            print(f"⏭️  FULL resync account_moves: skip "
                  f"(hora={now_local.hour}, target>={ACCOUNT_MOVES_FULL_RESYNC_HOUR}, "
                  f"sentinel={'existe' if os.path.exists(sentinel) else 'no existe'})")
    except Exception as e:
        print(f"⚠️ FULL resync account_moves: {e}")

    # ============================================================
    # FULL resync MRP (boms / bom_lines / OFs) + reconciliación de bajas (1x/día)
    # ============================================================
    try:
        now_local = datetime.now(TZ_LOCAL)
        import tempfile
        sentinel_mrp = os.path.join(
            tempfile.gettempdir(),
            f"mrp_full_resync_{now_local.date().isoformat()}.done"
        )
        if FORCE_FULL_RESYNC or (not SKIP_FULL_RESYNC
            and now_local.hour >= STOCK_FULL_RESYNC_HOUR
            and not os.path.exists(sentinel_mrp)):
            full_resync_mrp_tables(odoo, run_ts_iso)
            # La detección de bajas de líneas de OC/NV, cabeceras de venta y
            # oportunidades CRM se movió a su propio bloque (reconcile_all_deletions,
            # más abajo): acá quedaba colgada del resync MRP y no corría si ese
            # fallaba, y además solo se ejecutaba en el job diario.
            with open(sentinel_mrp, "w") as f:
                f.write(now_local.isoformat())
        else:
            print(f"⏭️  FULL resync MRP: skip "
                  f"(hora={now_local.hour}, skip={SKIP_FULL_RESYNC}, force={FORCE_FULL_RESYNC})")
    except Exception as e:
        print(f"⚠️ FULL resync MRP: {e}")

    # ============================================================
    # Reconciliación de bajas (unlink) — bloque propio, corre en TODOS los jobs
    # ------------------------------------------------------------
    # Va después de los incrementales (así las filas nuevas del día ya están en
    # el espejo cuando se estampa last_seen_at) y fuera de cualquier full-resync,
    # para que un resync caído no la arrastre. Apagable con RECONCILE_DELETIONS=0.
    # ============================================================
    if RECONCILE_DELETIONS:
        try:
            reconcile_all_deletions(odoo, run_ts_iso)
        except Exception as e:
            print(f"⚠️ reconciliación de bajas: {e}")
    else:
        print("⏭️  Reconciliación de bajas: OFF (RECONCILE_DELETIONS=0)")

    try:
        sync_account_analytic_lines_incremental(odoo, run_ts_iso, chunk=1500)
    except Exception as e:
        print(f"⚠️ account_analytic_lines incremental: {e}")

    try:
        sync_account_partial_reconciles_incremental(odoo, chunk=BATCH_PARTIAL_REC)
    except Exception as e:
        print(f"⚠️ account_partial_reconciles incremental: {e}")

    try:
        backfill_missing_account_moves_rpc(odoo, limit_ids=20000, chunk_ids=300)
    except Exception as e:
        print(f"⚠️ backfill account_moves rpc: {e}")

    try:
        backfill_account_moves_until_done(odoo, batch_missing=5000, chunk_ids=300, max_rounds=10, sleep_seconds=0.5)
    except Exception as e:
        print(f"⚠️ backfill account_moves until done: {e}")

    try:
        sync_product_categories_incremental(odoo, chunk=800)
    except Exception as e:
        print(f"⚠️ product_categories incremental: {e}")

    try:
        sync_res_companies_incremental(odoo, chunk=300)
    except Exception as e:
        print(f"⚠️ res_companies incremental: {e}")

    try:
        sync_mrp_workcenters_incremental(odoo, chunk=300)
    except Exception as e:
        print(f"⚠️ mrp_workcenters incremental: {e}")

    try:
        sync_mrp_routing_workcenters_incremental(odoo, chunk=800)
    except Exception as e:
        print(f"⚠️ mrp_routing_workcenters incremental: {e}")

    try:
        sync_stock_valuation_layers_incremental(odoo, run_ts_iso, chunk=1200)
    except Exception as e:
        print(f"⚠️ stock_valuation_layers incremental: {e}")

    try:
        sync_account_full_reconciles_incremental(odoo, chunk=800)
    except Exception as e:
        print(f"⚠️ account_full_reconciles incremental: {e}")

    try:
        backfill_missing_account_moves(odoo, limit_ids=20000, chunk_ids=300)
    except Exception as e:
        print(f"⚠️ backfill account_moves: {e}")

if __name__ == "__main__":
    # Modo one-shot para GitHub Actions: una sola pasada y salir (el cron controla la cadencia).
    if os.getenv("RUN_ONCE", "0").strip() == "1":
        _now = datetime.now(TZ_LOCAL)
        if _now.weekday() >= 5 or not in_work_window(_now):
            print(f"🛌 Fuera de ventana L-V {WORK_START_HOUR:02d}:00-{WORK_END_HOUR:02d}:00 "
                  f"({_now.strftime('%Y-%m-%d %H:%M %Z')}). Nada que hacer.")
            raise SystemExit(0)
        main()
        raise SystemExit(0)

    while True:
        now_local = datetime.now(TZ_LOCAL)

        # Fuera de horario: dormir hasta el próximo inicio de ventana
        wait = seconds_until_next_window(now_local)
        if wait > 0:
            print(f"🛌 Fuera de horario ({now_local.strftime('%Y-%m-%d %H:%M:%S %Z')}). "
                  f"Dormiré {wait}s hasta las {WORK_START_HOUR:02d}:00.")
            time.sleep(wait)
            continue

        # Dentro de horario: ejecutar ciclo normal
        start = time.time()
        try:
            main()
        except Exception as e:
            print(f"❌ main() falló: {e}")

        elapsed = time.time() - start
        sleep_for = max(0, LOOP_EVERY_SECONDS - elapsed)

        now_local = datetime.now(TZ_LOCAL)
        if in_work_window(now_local):
            end_today = now_local.replace(hour=WORK_END_HOUR, minute=0, second=0, microsecond=0)
            to_close = (end_today - now_local).total_seconds()
            if to_close > 0:
                sleep_for = min(sleep_for, to_close)

        print(f"⏳ Esperando {int(sleep_for)}s para la próxima ejecución…")
        time.sleep(sleep_for)
