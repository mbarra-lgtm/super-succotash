# Edge Functions del radar (copia versionada)

Las Edge Functions viven y se despliegan en Supabase (AccessRose,
`lxuwltssfnofapyzcwnh`); esta carpeta es su copia de referencia. Si cambias
una aquí, vuelve a desplegarla en Supabase (y al revés).

| Función        | Qué hace                                                        | Cron                         |
|----------------|-----------------------------------------------------------------|------------------------------|
| `radar-salud`  | Avisa por correo si la ingesta del radar se cae (fn_core_radar_salud) | `radar-salud-diario`, L-V 12:15 UTC |

`radar-digest` (el correo diario de señales) todavía no tiene copia aquí.

Ambas autentican con `internal_secret` en el body (secret
`INTERNAL_NOTIFICATION_SECRET`) y se despliegan con `verify_jwt = false`.
