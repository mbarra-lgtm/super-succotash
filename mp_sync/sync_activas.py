"""
sync_activas.py
===============
Busca licitaciones ACTIVAS nuevas o modificadas.
Programar: cada 1 hora (ver mp-licitaciones-oc.yml).

Lógica:
  - Trae el listado completo de estado=activas
  - Prefetch de hashes en bulk (troceado) de TODO el listado
  - Procesa PRIMERO las que no están en BD: una licitación nueva entra el mismo
    día sin importar dónde caiga en el orden alfabético
  - Con el cupo restante refresca en round-robin, con un cursor que NO se
    resetea por fecha (ver nota abajo)
  - Solo escribe las que son nuevas o cambiaron

Nota sobre las fichas rotas (bug corregido 2026-12-24)
------------------------------------------------------
Algunas licitaciones aparecen en el listado de activas pero su ficha responde
HTTP 500 siempre. Como las altas se procesan en orden alfabetico, las rotas
quedaban primeras en TODAS las corridas, y cada una gastaba 3,5 min en
reintentos: con cuatro se iban los 15 min del job y GitHub lo cancelaba (sin
correo) antes de llegar a las sanas. Entre el 16 y el 24-12-2026 se acumularon
~1.600 licitaciones sin ingestar por ese motivo. Ahora:
  - un 5xx en una ficha se reintenta una vez, corto, y se sigue con la proxima
  - la ficha que falla queda en espera (1 h, 2 h, 4 h... hasta 24 h) y no vuelve
    a ocupar los primeros lugares; se sigue reintentando, no se descarta
  - la corrida tiene presupuesto de tiempo: termina sola y guarda su estado
    antes de que GitHub la cancele

Nota sobre el cursor (bug corregido 2026-08-28)
-----------------------------------------------
El cursor se reseteaba a 0 cada medianoche UTC. Con ~4.000 activas, ventana de
200 y corridas cada 2 h (12/día = 2.400 posiciones), el barrido volvía todos los
días al mismo tramo inicial y la cola de la lista ordenada nunca se visitaba:
las activas sobre la posición ~2.400 acumulaban 5+ días sin sincronizar y las
licitaciones nuevas que caían ahí no se insertaban nunca. El cursor ahora es
round-robin real: avanza, da la vuelta con módulo y persiste entre días.
"""

import os, sys, time, json, random, logging, requests
from datetime import datetime, timedelta, timezone
from typing import Optional

try:
    from dotenv import load_dotenv; load_dotenv()
except ImportError:
    pass

from cursor_store import load_cursor, save_cursor
# Después de load_dotenv: sb_client lee las credenciales al importarse.
import sb_client as sb

logging.basicConfig(level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S")
log = logging.getLogger("sync_activas")

# ── Config ──────────────────────────────────
MP_TICKET    = os.environ["TICKET_ACTIVAS"]
MP_API       = "https://api.mercadopublico.cl/servicios/v1/publico/licitaciones.json"
SUPABASE_URL = os.environ["SUPABASE_URL"]
SB_KEY       = os.environ["SUPABASE_SERVICE_KEY"]
SB_REST      = f"{SUPABASE_URL}/rest/v1"

SLEEP        = float(os.getenv("SLEEP_BETWEEN", "2.0"))
MAX_POR_RUN  = int(os.getenv("LIC_MAX_POR_RUN", "100"))   # licitaciones por ejecución
# Cupo maximo de la ventana que se reserva a licitaciones que aun no estan en BD.
# Por defecto toda la ventana: una corrida puede ser 100% altas si hay atraso.
MAX_NUEVAS   = int(os.getenv("LIC_MAX_NUEVAS", str(MAX_POR_RUN)))
# Modo diurno: solo altas, sin refresco round-robin.
#
# Las dos mitades de este script tienen costos y valores muy distintos. Detectar
# una licitacion nueva son pocas llamadas (hoy suele haber 0-2 pendientes) y es
# lo que tiene valor comercial: una licitacion que se publica hay que verla el
# mismo dia. El refresco de las ~4.500 activas son cientos de escrituras por
# corrida y solo actualiza datos que ya tenemos.
#
# Con LIC_SOLO_NUEVAS=1 la corrida hace unicamente las altas. Asi el barrido
# pesado se puede mover a la madrugada sin perder la deteccion temprana, que es
# el motivo por el que este job corre cada hora.
SOLO_NUEVAS  = os.getenv("LIC_SOLO_NUEVAS", "0").strip().lower() in ("1", "true", "si", "yes")
# Codigos por request al prefetch de hashes. El filtro va en la URL (in.(...)),
# asi que trocear evita pasarse del largo maximo con listados de miles.
HASH_CHUNK   = int(os.getenv("LIC_HASH_CHUNK", "400"))
# Presupuesto de tiempo de la corrida, en minutos. Tiene que quedar por debajo del
# timeout-minutes del workflow: un job cancelado por GitHub no guarda el cursor,
# no deja resultado en el log y no manda correo de fallo.
MAX_MINUTOS  = float(os.getenv("LIC_MAX_MINUTOS", "12"))
# Espera de una ficha que falla: ESPERA_BASE_H * 2^(fallos-1), con techo.
ESPERA_BASE_H = float(os.getenv("LIC_ESPERA_BASE_H", "1"))
ESPERA_MAX_H  = float(os.getenv("LIC_ESPERA_MAX_H", "24"))
CURSOR_FILE  = os.getenv("LIC_CURSOR_FILE",
               os.path.join(os.path.dirname(os.path.abspath(__file__)), ".cursor_activas.json"))

T_LIC       = "mp_licitaciones"
T_COMP      = "mp_licitacion_comprador"
T_FECHAS    = "mp_licitacion_fechas"
T_ITEMS     = "mp_licitacion_items"
T_ADJ       = "mp_adjudicaciones"

# ── HTTP ─────────────────────────────────────
_session = requests.Session()
_session.headers.update({"Accept": "application/json"})

class RateLimited(Exception):
    """429 persistente: la cuota del ticket esta agotada, no es un error del codigo."""


class MPNoDisponible(Exception):
    """MP respondio 5xx o no respondio. El mensaje no incluye la URL (lleva el ticket)."""


def _mp_get(params: dict, intentos: int = 4, intentos_5xx: Optional[int] = None,
            espera_5xx: float = 30) -> dict:
    """GET a la API de MP con backoff ante 429, 5xx y cortes de red.

    Los 429 y los 5xx se cuentan por separado porque significan cosas distintas:
      - 429: hay que bajar el ritmo. Si persiste sube como RateLimited para que
        main() corte la corrida sin mover el cursor por encima de lo procesado.
      - 5xx / timeout: al pedir UNA ficha suele ser esa ficha la rota, y esperar
        minutos no la arregla. main() pide las fichas con intentos_5xx=2.

    Mezclarlos hacia que "500, 500, 500, 429" se informara como cuota agotada.
    Los timeouts antes no se reintentaban: uno solo en el listado tumbaba el job.
    """
    max_5xx = intentos if intentos_5xx is None else intentos_5xx
    n429 = n5xx = 0
    espera_429 = 30
    while True:
        r, detalle = None, ""
        try:
            r = _session.get(MP_API, params={**params, "ticket": MP_TICKET}, timeout=45)
        except (requests.Timeout, requests.ConnectionError) as e:
            detalle = type(e).__name__

        if r is not None and r.status_code == 429:
            n429 += 1
            if n429 >= intentos:
                raise RateLimited(f"429 tras {intentos} intentos")
            log.warning("HTTP 429 — reintento %d/%d en %ds", n429, intentos, espera_429)
            time.sleep(espera_429)
            espera_429 = min(espera_429 * 2, 240)
            continue

        if r is None or r.status_code >= 500:
            n5xx += 1
            detalle = detalle or f"HTTP {r.status_code}"
            if n5xx >= max_5xx:
                raise MPNoDisponible(f"{detalle} tras {n5xx} intento(s)")
            log.warning("%s — reintento %d/%d en %ds", detalle, n5xx, max_5xx, espera_5xx)
            time.sleep(espera_5xx)
            espera_5xx = min(espera_5xx * 2, 240)
            continue

        r.raise_for_status()
        return r.json()

def _sb_headers():
    return {"apikey": SB_KEY, "Authorization": f"Bearer {SB_KEY}",
            "Content-Type": "application/json",
            "Prefer": "resolution=merge-duplicates,return=minimal"}

_sb_upsert = sb.upsert

def _sb_delete(table, col, val):
    sb.delete(table, {col: f"eq.{val}"})

def _sb_hashes_bulk(codigos: list) -> dict:
    """Retorna dict codigo_externo -> raw_hash de las que ya existen en BD.

    Trocea en lotes de HASH_CHUNK: el filtro viaja en la URL y con listados de
    miles de codigos un solo request se pasa del largo maximo y vuelve vacio,
    lo que haria ver TODAS las licitaciones como nuevas.

    Un lote que no se puede leer aborta el prefetch entero (select_in levanta):
    devolver un dict incompleto marcaria como "nuevas" licitaciones que si
    estan. Lo que cambia respecto de antes es que ahora reintenta 5 veces con
    backoff antes de rendirse — el 16-09-2026 un 522 pasajero tumbaba la corrida
    al primer intento.
    """
    filas = sb.select_in(T_LIC, "codigo_externo,raw_hash",
                         "codigo_externo", codigos, chunk=HASH_CHUNK)
    return {f["codigo_externo"]: f.get("raw_hash")
            for f in filas if f.get("codigo_externo")}

def _reemplazar_adj(codigo: str, adj_rows: list):
    """Deja en BD exactamente las adjudicaciones recién leídas.

    Escribe primero y borra después sólo lo que sobró, para que la licitación
    nunca quede sin adjudicaciones si una de las dos operaciones falla.
    """
    previas = sb.select(T_ADJ, {"select": "item_no,proveedor_rut",
                                "licitacion_id": f"eq.{codigo}"})
    sb.upsert(T_ADJ, "licitacion_id,item_no,proveedor_rut", adj_rows)

    vivas = {(str(r.get("item_no")), str(r.get("proveedor_rut"))) for r in adj_rows}
    for p in previas:
        if (str(p.get("item_no")), str(p.get("proveedor_rut"))) not in vivas:
            sb.delete(T_ADJ, {"licitacion_id": f"eq.{codigo}",
                              "item_no": f"eq.{p['item_no']}",
                              "proveedor_rut": f"eq.{p['proveedor_rut']}"})

# ── Cursor (persistido en Supabase: mp_sync_cursor, key="activas") ───
def _load_cursor() -> int:
    """Posicion del round-robin. NO se resetea por fecha: el barrido de la lista
    de activas dura mas de un dia y reiniciarlo cada medianoche dejaba la cola
    de la lista permanentemente sin visitar."""
    try:
        return max(0, int(load_cursor("activas", {}).get("pos", 0)))
    except Exception:
        return 0

def _save_cursor(pos: int, total: int = 0, nuevas_pend: int = 0):
    # 'date' se conserva solo como marca de la ultima corrida (observabilidad);
    # ya no participa en la decision de resetear.
    save_cursor("activas", {
        "date": datetime.now(timezone.utc).date().isoformat(),
        "pos": pos,
        "total_activas": total,
        "nuevas_pendientes": nuevas_pend,
    })

# ── Fichas en espera (mp_sync_cursor, key="activas_en_espera") ───────────────
def _cargar_espera() -> dict:
    """codigo -> {"n": fallos seguidos, "hasta": ISO UTC en que se reintenta}."""
    return dict(load_cursor("activas_en_espera", {}).get("codigos") or {})

def _guardar_espera(espera: dict):
    save_cursor("activas_en_espera", {"codigos": espera, "total": len(espera)})

def _en_espera(espera: dict, codigo: str, ahora: datetime) -> bool:
    e = espera.get(codigo)
    return bool(e) and datetime.fromisoformat(e["hasta"]) > ahora

def _anotar_fallo(espera: dict, codigo: str, ahora: datetime):
    n = int((espera.get(codigo) or {}).get("n", 0)) + 1
    horas = min(ESPERA_MAX_H, ESPERA_BASE_H * 2 ** min(n - 1, 10))
    espera[codigo] = {"n": n, "hasta": (ahora + timedelta(hours=horas)).isoformat()}

# ── Parser ───────────────────────────────────
import hashlib

def _hash(obj) -> str:
    return hashlib.md5(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()

def _ts(v) -> Optional[str]:
    if not v: return None
    try:
        from dateutil import parser as dtp
        dt = dtp.parse(str(v))
        if not dt.tzinfo: dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    except: return None

def _num(v):
    try: return float(str(v).replace(",", ".").strip())
    except: return None

def _parse(lic: dict):
    from dateutil import parser as dtp
    codigo = str(lic.get("CodigoExterno") or "").strip()
    fechas = lic.get("Fechas") or {}
    comp   = lic.get("Comprador") or {}
    items  = ((lic.get("Items") or {}).get("Listado")) or []

    cab = {
        "codigo_externo":    codigo,
        "nombre":            lic.get("Nombre"),
        "descripcion":       lic.get("Descripcion"),
        "tipo":              lic.get("Tipo"),
        "estado":            lic.get("Estado"),
        "codigo_estado":     lic.get("CodigoEstado"),
        "moneda":            lic.get("Moneda"),
        "raw":               lic,  # monto_estimado es columna GENERADA desde raw->>'MontoEstimado'
        "fecha_publicacion": _ts(fechas.get("FechaPublicacion")),
        "fecha_cierre":      _ts(fechas.get("FechaCierre")),
        "fecha_adjudicacion":_ts(fechas.get("FechaAdjudicacion")),
        "raw_hash":          _hash(lic),
        "last_sync_at":      datetime.now(timezone.utc).isoformat(),
    }
    comp_row = {
        "codigo_externo":   codigo,
        "nombre_organismo": str(comp.get("NombreOrganismo") or "").strip() or None,
        "rut_unidad":       str(comp.get("RutUnidad") or "").strip() or None,
        "nombre_unidad":    str(comp.get("NombreUnidad") or "").strip() or None,
        "region_unidad":    str(comp.get("RegionUnidad") or "").strip() or None,
        "comuna_unidad":    str(comp.get("ComunaUnidad") or "").strip() or None,
    }
    fechas_row = {
        "codigo_externo":      codigo,
        "fecha_publicacion":   _ts(fechas.get("FechaPublicacion")),
        "fecha_cierre":        _ts(fechas.get("FechaCierre")),
        "fecha_adjudicacion":  _ts(fechas.get("FechaAdjudicacion")),
        "fecha_apertura_tecnica": _ts(fechas.get("FechaActoAperturaTecnica")),
    }
    item_rows, adj_rows = [], []
    seen_i, seen_a = set(), set()
    for it in items:
        if not isinstance(it, dict): continue
        try: correl = int(it.get("Correlativo"))
        except: continue
        if correl in seen_i: continue
        seen_i.add(correl)
        item_rows.append({
            "codigo_externo":  codigo, "correlativo": correl,
            "nombre_producto": str(it.get("NombreProducto") or "").strip() or None,
            "categoria":       str(it.get("Categoria") or "").strip() or None,
            "cantidad":        _num(it.get("Cantidad")),
            "unidad_medida":   str(it.get("UnidadMedida") or "").strip() or None,
        })
        adj = it.get("Adjudicacion")
        for a in (adj if isinstance(adj, list) else ([adj] if isinstance(adj, dict) else [])):
            if not isinstance(a, dict): continue
            rut = str(a.get("RutProveedor") or "").strip() or None
            if not rut: continue
            key = f"{codigo}|{correl}|{rut}"
            if key in seen_a: continue
            seen_a.add(key)
            mu  = _num(a.get("MontoUnitario"))
            mt  = _num(a.get("MontoTotal"))
            # Cantidad adjudicada a ESTE proveedor; el item de la licitacion es
            # solo respaldo (difieren en ~1,4% de los casos y ahi sobreestima).
            cant = _num(a.get("Cantidad"))
            if cant is None:
                cant = _num(it.get("Cantidad"))
            if mt is None and mu is not None and cant is not None:
                mt = mu * cant
            adj_rows.append({
                "licitacion_id":    codigo, "item_no": correl,
                "proveedor_rut":    rut,
                "proveedor_nombre": str(a.get("NombreProveedor") or "").strip() or None,
                "cantidad":         cant,
                "monto_unitario":   mu,
                "monto_total":      mt,
                "monto_total_fuente": "api_mu_x_cantidad" if mt is not None else None,
                "moneda":           str(a.get("Moneda") or lic.get("Moneda") or "").strip() or None,
                "fecha_resolucion": _ts(a.get("FechaResolucion")),
            })
    return cab, comp_row, fechas_row, item_rows, adj_rows

# ── Main ─────────────────────────────────────
def main():
    log.info("=== sync_activas ===")
    limite = time.monotonic() + MAX_MINUTOS * 60

    # 1. Listado de activas
    data    = _mp_get({"estado": "activas"})
    listado = data.get("Listado") or []
    # Orden estable: list(set(...)) depende de la aleatorizacion de hash de CPython,
    # que cambia en cada proceso. El cursor quedaba apuntando a una permutacion que
    # ya no existe en la corrida siguiente, asi que la ventana no era "las que
    # faltan" sino una muestra al azar y habia licitaciones nunca visitadas.
    vistos, todos = set(), []
    for l in listado:
        c = str(l.get("CodigoExterno") or "").strip()
        if c and c not in vistos:
            vistos.add(c); todos.append(c)
    todos.sort()
    total = len(todos)
    if not total:
        log.warning("Listado de activas vacío — se aborta sin tocar el cursor")
        return

    # 2. Prefetch raw_hash de TODO el listado (troceado). Sirve para dos cosas:
    #    saber cuáles faltan en BD y detectar cambios sin reescribir de más.
    hashes      = _sb_hashes_bulk(todos)
    nuevas_pend = [c for c in todos if c not in hashes]

    # 3. Ventana de trabajo: primero las altas, después el refresco round-robin.
    #    Las nuevas van con prioridad porque su posición alfabética es azarosa:
    #    esperar a que el cursor pase por ahí es lo que hacía que una licitación
    #    publicada hoy tardara días — o no entrara nunca — en aparecer.
    #    Las fichas que vienen fallando se saltan hasta que se cumpla su espera, y
    #    cuando vuelven van al final: nunca pueden tapar a las sanas.
    ahora  = datetime.now(timezone.utc)
    activas = set(todos)
    espera = {c: e for c, e in _cargar_espera().items() if c in activas}
    listas = [c for c in nuevas_pend if not _en_espera(espera, c, ahora)]
    listas.sort(key=lambda c: c in espera)      # estable: conserva el orden
    tramo_nuevas = listas[:MAX_NUEVAS]
    set_nuevas   = set(tramo_nuevas)

    cursor = _load_cursor() % total
    # En modo solo-altas el cupo de refresco es 0 y el cursor NO se mueve: la
    # corrida nocturna lo retoma exactamente donde quedó, así el barrido no
    # pierde posiciones por las corridas livianas del día.
    cupo   = 0 if SOLO_NUEVAS else max(0, MAX_POR_RUN - len(tramo_nuevas))
    tramo_refresh, pos, avance = [], cursor, 0
    while len(tramo_refresh) < cupo and avance < total:
        codigo = todos[pos]
        if codigo not in set_nuevas:
            tramo_refresh.append(codigo)
        pos = (pos + 1) % total
        avance += 1
    nuevo_cursor = pos

    tramo = tramo_nuevas + tramo_refresh
    log.info("Activas [%s]: %d total | %d sin ingestar (%d en esta corrida) | "
             "refresco %d desde pos %d | %d en espera por fallas de MP",
             "solo altas" if SOLO_NUEVAS else "altas + refresco",
             total, len(nuevas_pend), len(tramo_nuevas), len(tramo_refresh), cursor,
             len(nuevas_pend) - len(listas))

    # 4. Procesar el tramo: inserta nuevas y re-lee abiertas modificadas
    ok = nuevas = actualizadas = sin_cambio = err = 0
    procesadas_refresh = 0
    corte_cuota = corte_tiempo = False
    leidas = 0          # fichas que MP si entrego, hayan cambiado o no
    err_nuevos = 0      # fallas de fichas que NO venian ya en espera
    for codigo in tramo:
        if time.monotonic() >= limite:
            log.warning("Presupuesto de %.0f min cumplido — se cierra la corrida; "
                        "lo que falta sigue en la próxima", MAX_MINUTOS)
            corte_tiempo = True
            break
        try:
            data_det = _mp_get({"codigo": codigo}, intentos_5xx=2, espera_5xx=5)
            time.sleep(SLEEP)
            leidas += 1
            espera.pop(codigo, None)
            if codigo not in set_nuevas:
                procesadas_refresh += 1
            lics = data_det.get("Listado") or []
            if not lics: continue
            lic = lics[0]
            cab, comp_row, fechas_row, item_rows, adj_rows = _parse(lic)

            # Si ya está en BD y el hash no cambió, no reescribimos (ahorra writes)
            prev_hash = hashes.get(codigo)
            if prev_hash and prev_hash == cab["raw_hash"]:
                sin_cambio += 1
                continue

            # El raw_hash es el testigo de "cabecera + hijos escritos", asi que se
            # estampa al final: si el upsert de items falla, la proxima corrida
            # reintenta en vez de darla por sincronizada.
            nuevo_hash = cab.pop("raw_hash")
            _sb_upsert(T_LIC,    "codigo_externo", [cab])
            _sb_upsert(T_COMP,   "codigo_externo", [comp_row])
            _sb_upsert(T_FECHAS, "codigo_externo", [fechas_row])
            if item_rows: _sb_upsert(T_ITEMS, "codigo_externo,correlativo", item_rows)
            if adj_rows:  _reemplazar_adj(codigo, adj_rows)
            _sb_upsert(T_LIC, "codigo_externo",
                       [{"codigo_externo": codigo, "raw_hash": nuevo_hash}])

            if codigo in hashes: actualizadas += 1
            else:                nuevas += 1
            ok += 1

        except RateLimited as e:
            # Cuota del ticket agotada: seguir pidiendo solo gasta la ventana y
            # deja licitaciones saltadas. Se corta y el cursor avanza únicamente
            # sobre lo que alcanzó a procesarse.
            log.error("Cuota MP agotada en %s (%s) — se corta la corrida", codigo, e)
            corte_cuota = True
            break
        except MPNoDisponible as e:
            log.warning("Ficha %s no disponible en MP (%s) — queda en espera", codigo, e)
            err += 1
            err_nuevos += codigo not in espera
            if codigo in set_nuevas:
                _anotar_fallo(espera, codigo, datetime.now(timezone.utc))
            else:
                procesadas_refresh += 1     # el barrido sigue; vuelve en la otra vuelta
        except Exception as e:
            log.warning("Error %s: %s", codigo, repr(e))
            err += 1

    # El cursor solo avanza sobre el refresco efectivamente recorrido. Si la
    # corrida se cortó por cuota, lo pendiente se retoma en la siguiente en vez
    # de quedar saltado hasta la próxima vuelta completa.
    if corte_cuota or corte_tiempo:
        nuevo_cursor = (cursor + procesadas_refresh) % total
    _save_cursor(nuevo_cursor, total, max(0, len(nuevas_pend) - nuevas))
    # Que MP no entregue NINGUNA de varias fichas que venian bien es la API caida,
    # no fichas puntuales: rojo, y sin castigarlas con espera. Si las unicas
    # pendientes son las rotas de siempre (tipico de madrugada) no es alarma.
    api_caida = err_nuevos >= 5 and leidas == 0
    if not api_caida:
        _guardar_espera(espera)
    log.info("Resultado: %d nuevas, %d actualizadas, %d sin cambio, %d errores | "
             "cursor %d→%d de %d | quedan %d sin ingestar",
             nuevas, actualizadas, sin_cambio, err, cursor, nuevo_cursor, total,
             max(0, len(nuevas_pend) - nuevas))
    if corte_cuota:
        sys.exit(1)

    if api_caida:
        log.error("MP no entregó ninguna de las %d fichas pedidas", err)
        sys.exit(1)

    # Rojo también si se perdió alguna escritura hacia Supabase, no sólo por
    # cuota de MP: una corrida que no escribió nada no puede quedar en verde.
    sb.exit_si_hubo_fallos()

if __name__ == "__main__":
    main()
