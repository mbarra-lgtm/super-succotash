#!/usr/bin/env python3
"""
Carga diaria de tipos de cambio en Odoo (res.currency.rate) y en el espejo
Supabase (public.fx_tasa_referencia): USD, EUR, UF, UTM y USD aduanero (ADU).

Por qué existe: el servicio "[CL] Banco Central de Chile" de Odoo depende de
mindicador.cl, que responde tan lento que Odoo corta la conexión; desde el
07-10-2026 dejaron de entrar las tasas. Este script toma el dato de fuentes
oficiales y sólo crea las fechas que faltan, así que se recupera solo de días
perdidos.

Monedas y fuentes (la de mayor prioridad gana por fecha):
  USD  dólar observado, diario    BCCh F073.TCO.PRE.Z.D   > mindicador 'dolar' > SII
  EUR  euro, diario               BCCh F072.CLP.EUR.N.O.D > mindicador 'euro'
  UF   unidad de fomento, diaria  BCCh F073.UFF.PRE.Z.D   > mindicador 'uf'    > SII
  UTM  mensual (día 1 del mes)    BCCh F073.UTR.PRE.Z.M   > mindicador 'utm'   > SII
  ADU  dólar aduanero, mensual    derivado: dólar observado del PENÚLTIMO día
                                  hábil del mes anterior, vigente desde el día 1
                                  (verificado: mayo-2026 = 896,03 = observado
                                  del 29-04-2026, igual a lo que tenía Odoo)

  BCCh requiere BCCH_USER y BCCH_PASS (registro gratuito en si3.bcentral.cl).
  Si un código de serie no existe, esa fuente se informa como "no disponible" y
  se usa la siguiente; la corrida no se cae.

Convención de fechas: la de Odoo y el SII — el valor publicado para el día D
es la tasa del día D (verificado: 07-10-2026 = 967,79 en Odoo y en el SII).
En Odoo la tasa se guarda como 1 / valor (unidades de la moneda por 1 CLP).

Variables de entorno:
  ODOO_JSONRPC (o ODOO_URL), ODOO_DB, ODOO_USER, ODOO_API_KEY (o ODOO_PASSWORD)
  ODOO_COMPANY_ID     opcional; si falta, todas las compañías con moneda CLP
  SUPABASE_URL, SUPABASE_SERVICE_KEY            opcional; si faltan, no escribe en el espejo
  BCCH_USER, BCCH_PASS                          opcional, recomendado
  FECHA_DESDE         opcional, AAAA-MM-DD (relleno histórico). Por defecto: hoy − DIAS_ATRAS
  DIAS_ATRAS          por defecto 15
  MONEDAS             opcional, ej. 'USD,EUR'. Por defecto todas
  DRY_RUN             '1' = no escribe nada, sólo muestra lo que haría
"""
import datetime as dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xmlrpc.client

UA = {'User-Agent': 'Bertonati-TDigital-fx/1.1'}
MESES = ['enero', 'febrero', 'marzo', 'abril', 'mayo', 'junio', 'julio', 'agosto',
         'septiembre', 'octubre', 'noviembre', 'diciembre']

# moneda: (serie BCCh, indicador mindicador, tabla SII, frecuencia, rango de cordura, días máx. de atraso)
MONEDAS = {
    'USD': ('F073.TCO.PRE.Z.D', 'dolar', 'dolar', 'D', (500, 2000), 4),
    'EUR': ('F072.CLP.EUR.N.O.D', 'euro', None, 'D', (500, 2500), 4),
    'UF':  ('F073.UFF.PRE.Z.D', 'uf', 'uf', 'D', (20000, 80000), 2),
    'UTM': ('F073.UTR.PRE.Z.M', 'utm', 'utm', 'M', (40000, 150000), None),
    'ADU': (None, None, None, 'M', (500, 2000), None),   # derivado del USD
}


def env(nombre, defecto=None):
    v = os.environ.get(nombre, '').strip()
    return v if v else defecto


def texto(raw):
    """La API del Banco Central responde en Latin-1 ("dólar"), no en UTF-8."""
    try:
        return raw.decode('utf-8')
    except UnicodeDecodeError:
        return raw.decode('latin-1')


def http_get(url, timeout=60, intentos=3):
    ultimo = None
    for i in range(intentos):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:          # no existe: no tiene sentido reintentar
                raise RuntimeError('GET %s: 404' % url.split('?')[0])
            ultimo = e
            time.sleep(5 * (i + 1))
        except Exception as e:  # noqa: BLE001
            ultimo = e
            time.sleep(5 * (i + 1))
    raise RuntimeError('GET %s falló: %s' % (url.split('?')[0], ultimo))


def primer_dia(f):
    return f.replace(day=1)


def mes_anterior(f):
    return (f.replace(day=1) - dt.timedelta(days=1)).replace(day=1)


# --------------------------------------------------------------------------
# Fuentes: cada una devuelve {date: valor}
# --------------------------------------------------------------------------
def fuente_bcch(serie, desde, hasta):
    user, pwd = env('BCCH_USER'), env('BCCH_PASS')
    if not (user and pwd) or not serie:
        return {}
    q = urllib.parse.urlencode({
        'user': user, 'pass': pwd, 'firstdate': desde.isoformat(),
        'lastdate': hasta.isoformat(), 'timeseries': serie, 'function': 'GetSeries'})
    data = json.loads(texto(http_get('https://si3.bcentral.cl/SieteRestWS/SieteRestWS.ashx?' + q)))
    if data.get('Codigo') != 0:
        raise RuntimeError('BCCh %s: %s' % (serie, data.get('Descripcion')))
    out = {}
    for o in (data.get('Series') or {}).get('Obs') or []:
        try:
            v = float(o.get('value'))
        except (TypeError, ValueError):
            continue
        if v != v:  # NaN = fin de semana / feriado
            continue
        out[dt.datetime.strptime(o['indexDateString'], '%d-%m-%Y').date()] = v
    return out


MINDICADOR_CAIDO = {'si': False}


def fuente_mindicador(indicador, desde, hasta):
    if not indicador:
        return {}
    if MINDICADOR_CAIDO['si']:
        raise RuntimeError('se omite: ya falló en esta corrida')
    out = {}
    # el endpoint corto trae ~30 días; para rellenos largos se pide por año
    urls = (['https://mindicador.cl/api/%s' % indicador] if (hasta - desde).days <= 25
            else ['https://mindicador.cl/api/%s/%d' % (indicador, a)
                  for a in range(desde.year, hasta.year + 1)])
    for url in urls:
        # mindicador es lento: un solo reintento, y si falla no se vuelve a
        # intentar con las otras monedas de la misma corrida
        try:
            data = json.loads(texto(http_get(url, timeout=60, intentos=2)))
        except Exception:
            MINDICADOR_CAIDO['si'] = True
            raise
        for s in data.get('serie', []):
            out[dt.date.fromisoformat(s['fecha'][:10])] = float(s['valor'])
    return out


def _numero(v, tipo):
    v = v.strip()
    if tipo == 'utm':                 # 69.751  (punto = miles)
        return float(v.replace('.', ''))
    if ',' in v:                      # 41.252,94 / 1.034,97
        return float(v.replace('.', '').replace(',', '.'))
    return float(v)                   # 1034.97 (tabla del dólar)


def fuente_sii(tipo, desde, hasta):
    """Tablas del SII: 'dolar' y 'uf' (diarias), 'utm' (mensual)."""
    if not tipo:
        return {}
    out = {}
    for anio in range(desde.year, hasta.year + 1):
        try:
            html = texto(http_get('https://www.sii.cl/valores_y_fechas/%s/%s%d.htm' % (tipo, tipo, anio)))
        except RuntimeError:
            if anio > dt.date.today().year:   # el año siguiente aún no está publicado
                continue
            raise
        if tipo == 'utm':
            for mes, v in re.findall(r"<th>\s*([A-Za-z]+)\s*</th>\s*<td[^>]*>([\d.,]+)</td>", html):
                m = mes.strip().lower()
                if m in MESES and v.strip():
                    out[dt.date(anio, MESES.index(m) + 1, 1)] = _numero(v, tipo)
            continue
        for mi, mes in enumerate(MESES, 1):
            i = html.find("id='mes_%s'" % mes)
            if i < 0:
                continue
            bloque = html[i:html.find('</table>', i)]
            for d, v in re.findall(r"<strong>(\d+)</strong></th>\s*<td[^>]*>([\d.,]*)</td>", bloque):
                if not v.strip():
                    continue
                try:
                    out[dt.date(anio, mi, int(d))] = _numero(v, tipo)
                except ValueError:
                    continue
    return out


def obtener(moneda, desde, hasta):
    """Combina fuentes de una moneda: la de mayor prioridad gana por fecha."""
    serie, indicador, tabla_sii, frec, (vmin, vmax), _ = MONEDAS[moneda]
    fuentes = []
    if tabla_sii:
        fuentes.append(('SII', lambda: fuente_sii(tabla_sii, desde, hasta)))
    fuentes.append(('mindicador', lambda: fuente_mindicador(indicador, desde, hasta)))
    fuentes.append(('BCCh', lambda: fuente_bcch(serie, desde, hasta)))
    combinado, origen = {}, {}
    for nombre, fn in fuentes:  # de menor a mayor prioridad: la última en escribir manda
        try:
            n = 0
            for f, v in fn().items():
                if desde <= f <= hasta and vmin < v < vmax:
                    if frec == 'M':
                        f = primer_dia(f)
                    combinado[f] = v
                    origen[f] = nombre
                    n += 1
            print('    %-11s %3d fechas' % (nombre, n))
        except Exception as e:  # noqa: BLE001
            print('    %-11s no disponible: %s' % (nombre, e))
    return combinado, origen


def derivar_aduanero(usd, origen_usd, desde, hasta):
    """ADU del mes M = dólar observado del penúltimo día con publicación del mes
    M-1, vigente desde el día 1 de M. Sólo meses cuyo dato ya existe."""
    out, origen = {}, {}
    mes = primer_dia(desde)
    while mes <= hasta:
        previo = mes_anterior(mes)
        dias = sorted(f for f in usd if previo <= f < mes)
        if len(dias) >= 2:
            f = dias[-2]
            out[mes] = usd[f]
            origen[mes] = 'observado %s (%s)' % (f.isoformat(), origen_usd[f])
        mes = (mes.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return out, origen


# --------------------------------------------------------------------------
# Destinos
# --------------------------------------------------------------------------
class Odoo:
    def __init__(self):
        url = env('ODOO_URL') or env('ODOO_JSONRPC')
        self.db, user = env('ODOO_DB'), env('ODOO_USER')
        self.pwd = env('ODOO_PASSWORD') or env('ODOO_API_KEY')
        self.ok = all((url, self.db, user, self.pwd))
        if not self.ok:
            print('Odoo: faltan ODOO_JSONRPC/ODOO_DB/ODOO_USER/ODOO_API_KEY, se omite')
            return
        url = re.sub(r'/(jsonrpc|xmlrpc(/2)?(/\w+)?)/?$', '', url.strip().rstrip('/'))
        self.uid = xmlrpc.client.ServerProxy(url + '/xmlrpc/2/common').authenticate(
            self.db, user, self.pwd, {})
        if not self.uid:
            raise RuntimeError('Odoo: autenticación fallida')
        self.m = xmlrpc.client.ServerProxy(url + '/xmlrpc/2/object', allow_none=True)
        if env('ODOO_COMPANY_ID'):
            self.companias = [int(env('ODOO_COMPANY_ID'))]
        else:
            self.companias = self.call('res.company', 'search', [('currency_id.name', '=', 'CLP')])

    def call(self, model, method, *args, **kw):
        return self.m.execute_kw(self.db, self.uid, self.pwd, model, method, list(args), kw)

    def cargar(self, moneda, tasas, dry):
        if not self.ok or not tasas:
            return 0
        cur = self.call('res.currency', 'search',
                        [('name', '=', moneda), '|', ('active', '=', True), ('active', '=', False)],
                        limit=1)
        if not cur:
            print('  Odoo: no existe la moneda %s, se omite' % moneda)
            return 0
        cur = cur[0]
        fechas = sorted(tasas)
        creadas = 0
        for cid in self.companias:
            existentes = self.call('res.currency.rate', 'search_read',
                                   [('currency_id', '=', cur), ('company_id', '=', cid),
                                    ('name', '>=', fechas[0].isoformat()),
                                    ('name', '<=', fechas[-1].isoformat())],
                                   fields=['name'])
            ya = {r['name'] for r in existentes}
            nuevas = [f for f in fechas if f.isoformat() not in ya]
            print('  Odoo %s compañía %s: %d ya cargadas, %d por crear' % (moneda, cid, len(ya), len(nuevas)))
            for f in nuevas:
                if dry:
                    print('    [dry] %s  %s' % (f, '{:,.2f}'.format(tasas[f])))
                else:
                    self.call('res.currency.rate', 'create',
                              {'name': f.isoformat(), 'currency_id': cur,
                               'company_id': cid, 'rate': 1.0 / tasas[f]})
                creadas += 1
        return creadas


def cargar_supabase(moneda, tasas, origen, dry):
    url, key = env('SUPABASE_URL'), env('SUPABASE_SERVICE_KEY') or env('SUPABASE_SERVICE_ROLE_KEY')
    if not (url and key) or not tasas:
        return 0
    filas = [{'moneda': moneda, 'vigente_desde': f.isoformat(), 'tasa_clp': round(v, 2),
              'fuente': '%s' % origen[f], 'nota': 'carga diaria fx_dolar_observado'}
             for f, v in sorted(tasas.items())]
    if dry:
        print('  Supabase %s [dry]: %d filas a upsert' % (moneda, len(filas)))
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
    print('  Supabase %s: %d filas upsert' % (moneda, len(filas)))
    return len(filas)


def main():
    hoy = dt.date.today()
    desde = (dt.date.fromisoformat(env('FECHA_DESDE')) if env('FECHA_DESDE')
             else hoy - dt.timedelta(days=int(env('DIAS_ATRAS', '15'))))
    dry = env('DRY_RUN') == '1'
    pedidas = [m.strip().upper() for m in env('MONEDAS', ','.join(MONEDAS)).split(',') if m.strip()]
    print('Tipos de cambio %s → %s · %s%s' % (desde, hoy, ', '.join(pedidas), ' (DRY RUN)' if dry else ''))
    odoo = Odoo()
    alertas = []
    usd_cache = None
    for moneda in pedidas:
        if moneda not in MONEDAS:
            print('%s: moneda no configurada, se omite' % moneda)
            continue
        print('%s' % moneda)
        frec, max_atraso = MONEDAS[moneda][3], MONEDAS[moneda][5]
        if moneda == 'ADU':
            # necesita el dólar observado desde el mes anterior a 'desde'
            d_usd = mes_anterior(desde)
            if usd_cache is None or usd_cache[2] > d_usd:
                usd, ousd = obtener('USD', d_usd, hoy)
                usd_cache = (usd, ousd, d_usd)
            tasas, origen = derivar_aduanero(usd_cache[0], usd_cache[1], desde, hoy)
            print('    derivado    %3d meses' % len(tasas))
        else:
            d = primer_dia(desde) if frec == 'M' else desde
            if moneda == 'USD':
                d = mes_anterior(desde)   # el ADU necesita el mes anterior
            # la UF se publica con un mes de anticipación: se carga lo ya publicado
            hasta = hoy + dt.timedelta(days=40) if moneda == 'UF' else hoy
            tasas, origen = obtener(moneda, d, hasta)
            if moneda == 'USD':
                usd_cache = (dict(tasas), dict(origen), d)
                # a Odoo/Supabase sólo desde 'desde'
                tasas = {f: v for f, v in tasas.items() if f >= desde}
                origen = {f: o for f, o in origen.items() if f >= desde}
        if not tasas:
            alertas.append('%s: ninguna fuente entregó datos' % moneda)
            continue
        ultima = max(tasas)
        print('    última: %s = %s (%s)' % (ultima, '{:,.2f}'.format(tasas[ultima]), origen[ultima]))
        if frec == 'D' and max_atraso is not None and (hoy - min(ultima, hoy)).days > max_atraso:
            alertas.append('%s: la última tasa tiene %d días' % (moneda, (hoy - ultima).days))
        if frec == 'M' and ultima < primer_dia(hoy):
            alertas.append('%s: falta el valor del mes en curso' % moneda)
        odoo.cargar(moneda, tasas, dry)
        cargar_supabase(moneda, tasas, origen, dry)
    if alertas:
        print('ALERTAS:\n  ' + '\n  '.join(alertas))
        sys.exit(2)


if __name__ == '__main__':
    main()
