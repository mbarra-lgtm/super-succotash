#!/usr/bin/env python3
"""
Carga diaria del DÓLAR OBSERVADO en Odoo (res.currency.rate) y en el espejo
Supabase (public.fx_tasa_referencia).

Por qué existe: el servicio "[CL] Banco Central de Chile" de Odoo depende de
mindicador.cl, que responde tan lento que Odoo corta la conexión; desde el
07-10-2026 no entró ninguna tasa. Este script toma el dato de fuentes oficiales
y sólo crea las fechas que faltan, así que se recupera solo de días perdidos.

Fuentes, en orden (la primera que responda con datos manda):
  1. API BDE del Banco Central (serie F073.TCO.PRE.Z.D). Requiere BCCH_USER y
     BCCH_PASS (registro gratuito en si3.bcentral.cl). Si no están, se salta.
  2. mindicador.cl/api/dolar (mismos valores del Banco Central; lento).
  3. Tabla del SII (sii.cl/valores_y_fechas/dolar/dolarAAAA.htm). Oficial pero
     publica con atraso de días o semanas.

Convención de fechas: la de Odoo y el SII — el valor publicado para el día D
es la tasa del día D (verificado: 07-10-2026 = 967,79 en Odoo y en el SII).

Variables de entorno:
  ODOO_JSONRPC (o ODOO_URL), ODOO_DB, ODOO_USER, ODOO_API_KEY (o ODOO_PASSWORD)
  ODOO_COMPANY_ID     opcional; si falta, todas las compañías con moneda CLP
  SUPABASE_URL, SUPABASE_SERVICE_KEY            opcional; si faltan, no escribe en el espejo
  BCCH_USER, BCCH_PASS                          opcional
  FECHA_DESDE         opcional, AAAA-MM-DD (relleno histórico). Por defecto: hoy − DIAS_ATRAS
  DIAS_ATRAS          por defecto 15
  DRY_RUN             '1' = no escribe nada, sólo muestra lo que haría
"""
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
import xmlrpc.client

SERIE_BCCH = 'F073.TCO.PRE.Z.D'
MESES = ['enero', 'febrero', 'marzo', 'abril', 'mayo', 'junio', 'julio', 'agosto',
         'septiembre', 'octubre', 'noviembre', 'diciembre']
UA = {'User-Agent': 'Bertonati-TDigital-fx/1.0'}


def env(nombre, defecto=None):
    v = os.environ.get(nombre, '').strip()
    return v if v else defecto


def http_get(url, timeout=60, intentos=3):
    ultimo = None
    for i in range(intentos):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            ultimo = e
            time.sleep(5 * (i + 1))
    raise RuntimeError('GET %s falló: %s' % (url.split('?')[0], ultimo))


def texto(raw):
    """La API del Banco Central responde en Latin-1 ("dólar"), no en UTF-8."""
    try:
        return raw.decode('utf-8')
    except UnicodeDecodeError:
        return raw.decode('latin-1')


def valido(v):
    return v is not None and 500 < v < 2000  # rango de cordura CLP/USD


# --------------------------------------------------------------------------
# Fuentes: cada una devuelve {date: valor}
# --------------------------------------------------------------------------
def fuente_bcch(desde, hasta):
    user, pwd = env('BCCH_USER'), env('BCCH_PASS')
    if not (user and pwd):
        return {}
    q = urllib.parse.urlencode({
        'user': user, 'pass': pwd, 'firstdate': desde.isoformat(),
        'lastdate': hasta.isoformat(), 'timeseries': SERIE_BCCH, 'function': 'GetSeries'})
    data = json.loads(texto(http_get('https://si3.bcentral.cl/SieteRestWS/SieteRestWS.ashx?' + q)))
    if data.get('Codigo') != 0:
        raise RuntimeError('BCCh: %s' % data.get('Descripcion'))
    out = {}
    for o in (data.get('Series') or {}).get('Obs') or []:
        try:
            v = float(o.get('value'))
        except (TypeError, ValueError):
            continue  # feriados vienen como NaN
        f = dt.datetime.strptime(o['indexDateString'], '%d-%m-%Y').date()
        if valido(v):
            out[f] = v
    return out


def fuente_mindicador(desde, hasta):
    out = {}
    anios = range(desde.year, hasta.year + 1)
    # /api/dolar trae ~30 días; para rellenos largos se pide por año
    urls = (['https://mindicador.cl/api/dolar'] if (hasta - desde).days <= 25
            else ['https://mindicador.cl/api/dolar/%d' % a for a in anios])
    for url in urls:
        # mindicador es lento: un solo reintento para no frenar el job si está caído
        data = json.loads(texto(http_get(url, timeout=60, intentos=2)))
        for s in data.get('serie', []):
            # '2026-12-01T03:00:00.000Z' = 01-12-2026 en Chile
            f = dt.date.fromisoformat(s['fecha'][:10])
            v = float(s['valor'])
            if valido(v):
                out[f] = v
    return out


def fuente_sii(desde, hasta):
    out = {}
    for anio in range(desde.year, hasta.year + 1):
        html = http_get('https://www.sii.cl/valores_y_fechas/dolar/dolar%d.htm' % anio
                        ).decode('latin-1', errors='ignore')
        for mi, mes in enumerate(MESES, 1):
            i = html.find("id='mes_%s'" % mes)
            if i < 0:
                continue
            bloque = html[i:html.find('</table>', i)]
            for d, v in re.findall(r"<strong>(\d+)</strong></th>\s*<td[^>]*>([\d.,]*)</td>", bloque):
                v = v.strip()
                if not v:
                    continue
                if ',' in v:  # 1.034,97
                    v = v.replace('.', '').replace(',', '.')
                try:
                    f = dt.date(anio, mi, int(d))
                    val = float(v)
                except ValueError:
                    continue
                if valido(val):
                    out[f] = val
    return out


def obtener(desde, hasta):
    """Combina fuentes: la de mayor prioridad gana por fecha."""
    combinado, origen = {}, {}
    for nombre, fn in (('SII', fuente_sii), ('mindicador', fuente_mindicador), ('BCCh', fuente_bcch)):
        # se recorren de menor a mayor prioridad: la última en escribir manda
        try:
            datos = fn(desde, hasta)
            n = 0
            for f, v in datos.items():
                if desde <= f <= hasta:
                    combinado[f] = v
                    origen[f] = nombre
                    n += 1
            print('  %-11s %3d fechas' % (nombre, n))
        except Exception as e:  # noqa: BLE001
            print('  %-11s no disponible: %s' % (nombre, e))
    return combinado, origen


# --------------------------------------------------------------------------
# Destinos
# --------------------------------------------------------------------------
def cargar_odoo(tasas, dry):
    # Acepta los secrets del repo: ODOO_JSONRPC (endpoint .../jsonrpc) y ODOO_API_KEY
    url = env('ODOO_URL') or env('ODOO_JSONRPC')
    db, user = env('ODOO_DB'), env('ODOO_USER')
    pwd = env('ODOO_PASSWORD') or env('ODOO_API_KEY')
    if not all((url, db, user, pwd)):
        print('Odoo: faltan ODOO_JSONRPC/ODOO_DB/ODOO_USER/ODOO_API_KEY, se omite')
        return 0
    url = re.sub(r'/(jsonrpc|xmlrpc(/2)?(/\w+)?)/?$', '', url.strip().rstrip('/'))
    uid = xmlrpc.client.ServerProxy(url + '/xmlrpc/2/common').authenticate(db, user, pwd, {})
    if not uid:
        raise RuntimeError('Odoo: autenticación fallida')
    m = xmlrpc.client.ServerProxy(url + '/xmlrpc/2/object', allow_none=True)

    def call(model, method, *args, **kw):
        return m.execute_kw(db, uid, pwd, model, method, list(args), kw)

    usd = call('res.currency', 'search', [('name', '=', 'USD')], limit=1)
    if not usd:
        raise RuntimeError('Odoo: no existe la moneda USD')
    usd = usd[0]
    if env('ODOO_COMPANY_ID'):
        companias = [int(env('ODOO_COMPANY_ID'))]
    else:
        companias = call('res.company', 'search', [('currency_id.name', '=', 'CLP')])
    creadas = 0
    fechas = sorted(tasas)
    for cid in companias:
        existentes = call('res.currency.rate', 'search_read',
                          [('currency_id', '=', usd), ('company_id', '=', cid),
                           ('name', '>=', fechas[0].isoformat()), ('name', '<=', fechas[-1].isoformat())],
                          fields=['name'])
        ya = {r['name'] for r in existentes}
        nuevas = [f for f in fechas if f.isoformat() not in ya]
        print('Odoo compañía %s: %d ya cargadas, %d por crear' % (cid, len(ya), len(nuevas)))
        for f in nuevas:
            vals = {'name': f.isoformat(), 'currency_id': usd, 'company_id': cid,
                    'rate': 1.0 / tasas[f]}
            if dry:
                print('  [dry] %s  %.2f' % (f, tasas[f]))
            else:
                call('res.currency.rate', 'create', vals)
            creadas += 1
    return creadas


def cargar_supabase(tasas, origen, dry):
    url, key = env('SUPABASE_URL'), env('SUPABASE_SERVICE_KEY') or env('SUPABASE_SERVICE_ROLE_KEY')
    if not (url and key):
        print('Supabase: faltan SUPABASE_URL/SUPABASE_SERVICE_KEY, se omite')
        return 0
    filas = [{'moneda': 'USD', 'vigente_desde': f.isoformat(), 'tasa_clp': round(v, 2),
              'fuente': '%s dólar observado' % origen[f], 'nota': 'carga diaria fx_dolar_observado'}
             for f, v in sorted(tasas.items())]
    if dry:
        print('Supabase [dry]: %d filas a upsert en fx_tasa_referencia' % len(filas))
        return len(filas)
    req = urllib.request.Request(
        url.rstrip('/') + '/rest/v1/fx_tasa_referencia?on_conflict=moneda,vigente_desde',
        data=json.dumps(filas).encode(), method='POST',
        headers={'apikey': key, 'Authorization': 'Bearer ' + key,
                 'Content-Type': 'application/json',
                 'Prefer': 'resolution=merge-duplicates,return=minimal'})
    with urllib.request.urlopen(req, timeout=60) as r:
        r.read()
    # el trigger fx_recalcular de la tabla recalcula los montos *_clp
    print('Supabase: %d filas upsert en fx_tasa_referencia' % len(filas))
    return len(filas)


def main():
    hoy = dt.date.today()
    desde = (dt.date.fromisoformat(env('FECHA_DESDE')) if env('FECHA_DESDE')
             else hoy - dt.timedelta(days=int(env('DIAS_ATRAS', '15'))))
    dry = env('DRY_RUN') == '1'
    print('Dólar observado %s → %s%s' % (desde, hoy, ' (DRY RUN)' if dry else ''))
    tasas, origen = obtener(desde, hoy)
    if not tasas:
        print('ERROR: ninguna fuente entregó datos')
        sys.exit(1)
    ultima = max(tasas)
    print('Última fecha disponible: %s = %.2f (%s)' % (ultima, tasas[ultima], origen[ultima]))
    cargar_odoo(tasas, dry)
    cargar_supabase(tasas, origen, dry)
    # Alerta si la última tasa tiene más de 4 días: algo está fallando en las fuentes
    if (hoy - ultima).days > 4:
        print('ALERTA: la última tasa disponible tiene %d días' % (hoy - ultima).days)
        sys.exit(2)


if __name__ == '__main__':
    main()
