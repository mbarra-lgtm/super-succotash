"""Prueba offline: fichas que MP devuelve siempre con 500 no tapan la cola.

Reproduce diciembre 2026: 5 fichas rotas al principio del orden alfabético y
muchas sanas detrás. No toca la red ni espera de verdad (reloj simulado).
"""
import os, sys, types

os.environ.update({"TICKET_ACTIVAS": "SECRETO", "SUPABASE_URL": "https://e.supabase.co",
                   "SUPABASE_SERVICE_KEY": "x", "SLEEP_BETWEEN": "2",
                   "LIC_SOLO_NUEVAS": "1", "LIC_MAX_POR_RUN": "120",
                   "LIC_MAX_NUEVAS": "120", "LIC_MAX_MINUTOS": "12"})
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
CUR = {"activas": {"pos": 100}}
fs = types.ModuleType("cursor_store")
fs.load_cursor = lambda k, d=None: CUR.get(k, d or {})
fs.save_cursor = lambda k, v: CUR.__setitem__(k, v)
sys.modules["cursor_store"] = fs
import requests
import sync_activas as sa

RELOJ = [0.0]
sa.time = types.SimpleNamespace(sleep=lambda s: RELOJ.__setitem__(0, RELOJ[0] + s),
                                monotonic=lambda: RELOJ[0])
ROTAS = {f"0000-{i}" for i in range(5)}
SANAS = [f"LIC-{i:04d}" for i in range(300)]
BD, LISTADO_FALLA, TODO_CAIDO, SIEMPRE_429 = {}, [0], [False], [False]
PEDIDAS = []

class Resp:
    def __init__(self, code, data=None): self.status_code, self._d = code, data
    def json(self): return self._d
    def raise_for_status(self):
        if self.status_code >= 400: raise requests.HTTPError(str(self.status_code))

def falso_get(url, params=None, timeout=None):
    RELOJ[0] += 1.5
    if "codigo" not in params:
        if LISTADO_FALLA[0]:
            LISTADO_FALLA[0] -= 1; RELOJ[0] += 45
            raise requests.ReadTimeout("read timeout")
        return Resp(200, {"Listado": [{"CodigoExterno": c} for c in [*ROTAS, *SANAS]]})
    c = params["codigo"]; PEDIDAS.append(c)
    if SIEMPRE_429[0]: return Resp(429)
    if TODO_CAIDO[0] or c in ROTAS: return Resp(500)
    return Resp(200, {"Listado": [{"CodigoExterno": c, "Estado": "Publicada"}]})

sa._session.get = falso_get
sa._sb_hashes_bulk = lambda cods: {c: BD[c] for c in cods if c in BD}
def upsert(tabla, conflicto, filas):
    if tabla == sa.T_LIC:
        for f in filas: BD[f["codigo_externo"]] = f.get("raw_hash", BD.get(f["codigo_externo"]))
sa._sb_upsert = upsert

fallidas = []
def check(nombre, cond, detalle=""):
    print(("  OK    " if cond else "  FALLA ") + nombre + (f" — {detalle}" if detalle else ""))
    if not cond: fallidas.append(nombre)

def correr():
    ini, PEDIDAS[:] = RELOJ[0], []
    try: sa.main(); cod = 0
    except SystemExit as e: cod = e.code
    return cod, (RELOJ[0] - ini) / 60

LISTADO_FALLA[0] = 1
cod, mins = correr()
check("un timeout del listado se reintenta", cod == 0)
check("1ª corrida ingresa las sanas", len(BD) == 115, f"{len(BD)} altas en {mins:.1f} min")
check("termina antes del timeout de 15 min", mins < 15)
check("las rotas quedan en espera", set(CUR["activas_en_espera"]["codigos"]) == ROTAS)
check("el cursor del barrido no se mueve", CUR["activas"]["pos"] == 100)

cod, _ = correr()
check("2ª corrida no vuelve a pedir las rotas", not ROTAS & set(PEDIDAS))
check("2ª corrida sigue avanzando", len(BD) == 235, f"{len(BD)}")

for e in CUR["activas_en_espera"]["codigos"].values(): e["hasta"] = "2020-01-01T00:00:00+00:00"
cod, _ = correr()
check("cumplida la espera se reintentan, al final", set(PEDIDAS[65:]) == ROTAS and len(BD) == 300)
check("la espera crece", all(e["n"] == 2 for e in CUR["activas_en_espera"]["codigos"].values()))

for e in CUR["activas_en_espera"]["codigos"].values(): e["hasta"] = "2020-01-01T00:00:00+00:00"
cod, _ = correr()
check("solo quedan las rotas de siempre = verde", cod == 0 and set(PEDIDAS) == ROTAS)

for e in CUR["activas_en_espera"]["codigos"].values(): e["hasta"] = "2020-01-01T00:00:00+00:00"
sanadas = set(ROTAS); LISTA = list(ROTAS); ROTAS.clear(); SANAS.extend(LISTA)
cod, _ = correr()
check("si MP las arregla, entran y salen de la espera",
      sanadas <= set(BD) and not CUR["activas_en_espera"]["codigos"])

BD.clear(); TODO_CAIDO[0] = True
cod, mins = correr()
check("API caída completa = rojo, dentro del tiempo", cod == 1 and mins < 15, f"{mins:.1f} min")
check("API caída no deja las fichas en espera", not CUR["activas_en_espera"]["codigos"])

CUR["activas_en_espera"] = {}; TODO_CAIDO[0] = False; SIEMPRE_429[0] = True
cod, _ = correr()
check("429 persistente corta en rojo y no castiga la ficha",
      cod == 1 and len(set(PEDIDAS)) == 1 and not CUR["activas_en_espera"]["codigos"])

print(); print("TODO OK" if not fallidas else f"FALLARON: {fallidas}")
sys.exit(bool(fallidas))
