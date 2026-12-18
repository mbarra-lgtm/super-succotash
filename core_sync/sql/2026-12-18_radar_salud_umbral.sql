-- ═══════════════════════════════════════════════════════════════════════
-- Radar: umbral de "workflow detenido" según el atraso real de GitHub (18-12-2026)
--
-- Los cron de GitHub llegan con 2 a 6 h de atraso (la corrida de las 11:00 UTC
-- del 17-12 partió a las 17:00 y la de las 23:00 a las 01:53), así que el
-- umbral de 6 h de 2026-12-17_radar_salud.sql daba falsas alarmas. Ahora:
-- 30 h de martes a viernes y 84 h el lunes (cubre el fin de semana, cuando el
-- workflow no corre). p_horas_sin_corrida sigue sirviendo para forzar otro valor.
-- La respuesta suma 'umbral_horas_sin_corrida'.
--
-- YA APLICADO en Supabase (AccessRose) el 18-12-2026. Idempotente.
-- ═══════════════════════════════════════════════════════════════════════
create or replace function public.fn_core_radar_salud(p_horas_sin_corrida int default null)
returns jsonb
language sql
stable
security definer
set search_path = public
as $$
with prm as (
  select coalesce(p_horas_sin_corrida,
           case when extract(isodow from now() at time zone 'America/Santiago') = 1 then 84 else 30 end) h
),
f as (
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
  where coalesce((select t from ult), 'epoch') < now() - make_interval(hours => (select h from prm))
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
  'umbral_horas_sin_corrida', (select h from prm),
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
