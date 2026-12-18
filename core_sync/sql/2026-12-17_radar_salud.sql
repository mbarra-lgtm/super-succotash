-- ═══════════════════════════════════════════════════════════════════════
-- Radar: aviso de salud de la ingesta (17-12-2026)
--
-- Del 28-11 al 17-12-2026 el clasificador recibió 404 de la API de Anthropic
-- (claude-sonnet-4-5 retirado), el workflow core-radar salió "success" todos
-- los días y nadie se enteró. Esto agrega un chequeo diario que avisa por
-- correo cuando la ingesta se cae:
--
--   fn_core_radar_salud()  problemas que ameritan aviso + fuentes ya caídas
--                          como contexto (ver reglas abajo)
--   radar-salud            Edge Function que la lee y manda el correo por
--                          Brevo solo si hay problemas (core_sync/edge/radar-salud)
--   radar-salud-diario     pg_cron L-V 12:15 UTC, después de la corrida de la
--                          mañana del workflow (11:00 UTC) y antes del digest
--                          (12:45 UTC)
--
-- Destinatarios: secret RADAR_SALUD_PARA de las Edge Functions (coma), por
-- defecto m.barra@bertonati.cl. Los envíos quedan en digest_envio_log con
-- digest_key = 'radar_salud'.
--
-- YA APLICADO en Supabase (AccessRose) el 17-12-2026. Idempotente salvo el
-- cron.schedule, que falla si el job ya existe (cron.unschedule primero).
-- ═══════════════════════════════════════════════════════════════════════

-- ── 1. Reglas ───────────────────────────────────────────────────────────────
-- Cualquiera de estas dispara el aviso:
--   sin_corridas : ninguna fuente habilitada se revisó en las últimas
--                  p_horas_sin_corrida (el workflow no corrió o GitHub
--                  deshabilitó el cron).
--   error_api    : una fuente falló en las últimas 24 h con error de la API de
--                  Anthropic distinto de 429 (modelo retirado, parámetro no
--                  soportado, API key). Avisa desde el primer error.
--   tipo_caido   : todas las fuentes habilitadas de un mismo fuente_tipo llevan
--                  2+ errores seguidos.
--   recien_caida : una fuente acaba de llegar a 3-4 errores seguidos (con dos
--                  corridas al día avisa ~1 vez).
-- Las fuentes caídas de antes (5+ errores) van como contexto, sin disparar.
create or replace function public.fn_core_radar_salud(p_horas_sin_corrida int default 6)
returns jsonb
language sql
stable
security definer
set search_path = public
as $$
with f as (
  select id, slug, nombre, fuente_tipo, region, consecutive_errors, last_error,
         last_error_at, last_ok_at, last_checked_at
  from core_sources where enabled
),
ult as (select max(last_checked_at) t from f),
probs as (
  select 'sin_corridas' tipo, null::text fuente_tipo, null::text slug,
         'Ninguna fuente se revisó desde ' ||
           coalesce(to_char((select t from ult) at time zone 'America/Santiago', 'DD-MM HH24:MI'), 'nunca') ||
           ': el workflow core-radar de GitHub no está corriendo.' detalle
  where coalesce((select t from ult), 'epoch') < now() - make_interval(hours => p_horas_sin_corrida)
  union all
  select 'error_api', fuente_tipo, slug,
         nombre || ': ' || left(last_error, 220)
  from f
  where consecutive_errors >= 1 and last_error_at > now() - interval '24 hours'
    and (last_error ilike '%api.anthropic.com%' or last_error ~* '\mAPI 4\d\d')
    and last_error !~ '\m429\M'
  union all
  select 'tipo_caido', fuente_tipo, null,
         'Las ' || count(*) || ' fuentes de tipo ' || fuente_tipo || ' fallan (2+ corridas seguidas). Último error: ' ||
         left((array_agg(last_error order by last_error_at desc nulls last))[1], 200)
  from f group by fuente_tipo
  having bool_and(consecutive_errors >= 2)
  union all
  select 'recien_caida', fuente_tipo, slug,
         nombre || ' lleva ' || consecutive_errors || ' errores seguidos: ' || left(last_error, 200)
  from f where consecutive_errors between 3 and 4
)
select jsonb_build_object(
  'generado_at', now(),
  'ultima_revision', (select t from ult),
  'fuentes_habilitadas', (select count(*) from f),
  'problemas', coalesce((select jsonb_agg(to_jsonb(p) order by p.tipo, p.fuente_tipo, p.slug) from probs p), '[]'::jsonb),
  'caidas_previas', coalesce((
     select jsonb_agg(jsonb_build_object('slug', slug, 'nombre', nombre, 'errores', consecutive_errors,
              'desde_ok', last_ok_at, 'error', left(last_error, 160)) order by consecutive_errors desc)
     from f where consecutive_errors >= 5), '[]'::jsonb)
);
$$;

revoke all on function public.fn_core_radar_salud(int) from public, anon, authenticated;
grant execute on function public.fn_core_radar_salud(int) to service_role;

comment on function public.fn_core_radar_salud(int) is
  'Salud del radar comercial: problemas que ameritan aviso (sin_corridas, error_api, tipo_caido, recien_caida) y fuentes caídas de antes como contexto. La usa la Edge Function radar-salud.';

-- ── 2. Cron ─────────────────────────────────────────────────────────────────
select cron.schedule('radar-salud-diario', '15 12 * * 1-5', $cron$
  -- Aviso de salud del radar (Edge Function radar-salud). Solo manda correo si
  -- fn_core_radar_salud() encuentra problemas. Ver comentario de la funcion.
  select net.http_post(
    url := 'https://lxuwltssfnofapyzcwnh.supabase.co/functions/v1/radar-salud',
    headers := jsonb_build_object(
      'Content-Type', 'application/json',
      'Authorization', 'Bearer ' || (select decrypted_secret from vault.decrypted_secrets where name='anon_key')),
    body := jsonb_build_object(
      'internal_secret', (select decrypted_secret from vault.decrypted_secrets where name='internal_notification_secret'),
      'origen', 'pg_cron'),
    timeout_milliseconds := 60000
  );
$cron$);

-- ── 3. Más espacio entre fuentes de Google News ─────────────────────────────
-- Prensa y avisos de Defensa consultan news.google.com; con 3 s entre fuentes
-- la última de la corrida caía en 429 desde el 11-12. Va junto con el reintento
-- con espera (_get_con_espera) y la pausa PRENSA_PAUSA_RESOLVER_S del código.
update public.core_sources set rate_limit_ms = 15000, updated_at = now()
 where fuente_tipo in ('rss_prensa', 'aviso_legal');
