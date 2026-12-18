// deno-lint-ignore-file no-explicit-any
// ═══════════════════════════════════════════════════════════════════════
// radar-salud — aviso por correo cuando el radar comercial deja de funcionar.
//
// Lee public.fn_core_radar_salud() (reglas sin_corridas, error_api,
// tipo_caido, recien_caida) y, si hay problemas, manda un correo corto.
// Sin problemas no manda nada (salvo forzar). Nace del caso 28-11 → 17-12-2026:
// el clasificador recibía 404 de la API, el workflow salía "success" y nadie
// se enteró en tres semanas.
//
// Body: { internal_secret, origen?, dry_run?, forzar?, previsualizar_a? }
// Destinatarios: secret RADAR_SALUD_PARA (lista separada por coma),
//                por defecto m.barra@bertonati.cl.
// Cron: radar-salud-diario, L-V 12:15 UTC (09:15 Chile en verano), después de
//       la corrida de la mañana del workflow (11:00 UTC) y antes del digest
//       (12:45 UTC).
// ═══════════════════════════════════════════════════════════════════════
import { serve } from "https://deno.land/std@0.224.0/http/server.ts";
import { createClient } from "https://esm.sh/@supabase/supabase-js@2";

function env(n: string) {
  const v = Deno.env.get(n);
  if (!v) throw new Error(`Missing env ${n}`);
  return v;
}
function envOpt(n: string) { return (Deno.env.get(n) ?? "").trim(); }
function esc(s: any) {
  return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;")
    .replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

const TINTA = "#16202D";
const NARANJA = "#F4511E";
const FONDO = "#F4F4F5";
const GRIS = "#6B7280";

const ETIQUETA: Record<string, { txt: string; color: string; fondo: string; que_hacer: string }> = {
  sin_corridas: { txt: "Workflow detenido", color: "#991B1B", fondo: "#FEE2E2",
    que_hacer: "Revisar Actions → CORE · Radar comercial en super-succotash (GitHub deshabilita los cron tras 60 días sin actividad en el repo)." },
  error_api: { txt: "Error de la API de Anthropic", color: "#991B1B", fondo: "#FEE2E2",
    que_hacer: "Suele ser un modelo retirado, un parámetro no soportado o la API key. Revisar RADAR_MODELO en core-radar.yml y el log del paso que falla." },
  tipo_caido: { txt: "Tipo de fuente caído", color: "#9A3412", fondo: "#FFEDD5",
    que_hacer: "Todas las fuentes de ese tipo fallan: es un problema común (código, credencial o bloqueo), no de un sitio." },
  recien_caida: { txt: "Fuente recién caída", color: "#92400E", fondo: "#FEF3C7",
    que_hacer: "Un sitio dejó de responder o cambió. Si sigue así, deshabilitarla o ajustar su parser." },
};

function fechaCl(iso: string | null) {
  if (!iso) return "—";
  return new Date(iso).toLocaleString("es-CL", { timeZone: "America/Santiago",
    day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" });
}

function armarHtml(salud: any, preview: string | null) {
  const probs: any[] = salud.problemas ?? [];
  const grupos = new Map<string, any[]>();
  for (const p of probs) grupos.set(p.tipo, [...(grupos.get(p.tipo) ?? []), p]);

  const bloques = [...grupos.entries()].map(([tipo, lista]) => {
    const e = ETIQUETA[tipo] ?? { txt: tipo, color: TINTA, fondo: FONDO, que_hacer: "" };
    const items = lista.map((p) => `<li style="margin:0 0 6px 0;color:#1A1A1A;font-size:13px;line-height:1.45">${esc(p.detalle)}</li>`).join("");
    return `
      <div style="background:#fff;border-radius:12px;padding:16px 18px;margin:0 0 12px 0;border:1px solid #E5E7EB">
        <span style="display:inline-block;background:${e.fondo};color:${e.color};font-size:11px;font-weight:700;padding:3px 10px;border-radius:999px;letter-spacing:.3px">● ${esc(e.txt)}</span>
        <ul style="margin:12px 0 8px 18px;padding:0">${items}</ul>
        <div style="color:${GRIS};font-size:12px;line-height:1.45">${esc(e.que_hacer)}</div>
      </div>`;
  }).join("");

  const previas: any[] = salud.caidas_previas ?? [];
  const contexto = previas.length ? `
      <div style="color:${GRIS};font-size:12px;margin:18px 0 6px 0;font-weight:700;text-transform:uppercase;letter-spacing:.5px">Ya caídas de antes (no disparan aviso)</div>
      <div style="color:${GRIS};font-size:12px;line-height:1.6">${previas.map((c) =>
        `${esc(c.nombre)} · ${c.errores} errores · último OK ${fechaCl(c.desde_ok)}`).join("<br>")}</div>` : "";

  return `<!doctype html><html><body style="margin:0;background:${FONDO};font-family:-apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif">
  <div style="max-width:620px;margin:0 auto;padding:20px 14px">
    ${preview ? `<div style="background:#FEF3C7;color:#92400E;font-size:12px;padding:8px 12px;border-radius:8px;margin-bottom:12px">Prueba enviada a ${esc(preview)}</div>` : ""}
    <div style="background:${TINTA};border-radius:12px 12px 0 0;padding:18px 20px;color:#fff">
      <div style="font-size:12px;opacity:.7;letter-spacing:.5px;text-transform:uppercase">Radar Bertonati · salud</div>
      <div style="font-size:19px;font-weight:700;margin-top:4px">${probs.length} problema${probs.length === 1 ? "" : "s"} en la ingesta del radar</div>
    </div>
    <div style="height:4px;background:${NARANJA};margin-bottom:14px"></div>
    ${bloques || `<div style="color:${GRIS};font-size:13px">Sin problemas (envío forzado).</div>`}
    ${contexto}
    <div style="color:${GRIS};font-size:11px;margin-top:18px;line-height:1.5">
      Última revisión de fuentes: ${fechaCl(salud.ultima_revision)} · ${salud.fuentes_habilitadas} fuentes habilitadas.<br>
      Detalle en v_core_fuentes_salud (AccessRose). Este aviso sale L-V solo si hay problemas.
    </div>
  </div></body></html>`;
}

serve(async (req) => {
  const t0 = Date.now();
  const SECRET = envOpt("INTERNAL_NOTIFICATION_SECRET") || envOpt("INTERNAL_SECRET");
  let body: any = {};
  try { body = await req.json(); } catch { /* vacío ok */ }
  if (!SECRET || body?.internal_secret !== SECRET) return new Response("Unauthorized", { status: 401 });

  const previewA = typeof body?.previsualizar_a === "string" && body.previsualizar_a.includes("@")
    ? String(body.previsualizar_a).trim() : null;
  const dryRun = body?.dry_run === true;
  const forzar = body?.forzar === true || !!previewA;
  const origen = String(body?.origen ?? "manual");
  const sb = createClient(env("SUPABASE_URL"), env("SUPABASE_SERVICE_ROLE_KEY"), { auth: { persistSession: false } });
  const json = (o: any, status = 200) => new Response(JSON.stringify(o, null, 2),
    { status, headers: { "Content-Type": "application/json" } });

  try {
    const { data: salud, error } = await sb.rpc("fn_core_radar_salud");
    if (error) throw new Error(`fn_core_radar_salud: ${error.message}`);
    const probs: any[] = salud?.problemas ?? [];

    if (probs.length === 0 && !forzar) return json({ ok: true, origen, problemas: 0, enviado: false });

    const para = previewA ? [previewA]
      : (envOpt("RADAR_SALUD_PARA") || "m.barra@bertonati.cl").split(",").map((s) => s.trim()).filter(Boolean);
    const tipos = [...new Set(probs.map((p) => ETIQUETA[p.tipo]?.txt ?? p.tipo))];
    const asunto = (previewA ? "[PRUEBA] " : "") + (probs.length
      ? `⚠ Radar: ${tipos.join(" · ")}`
      : "Radar: sin problemas (envío forzado)");

    if (dryRun) return json({ ok: true, origen, dry_run: true, para, asunto, salud });

    const BREVO = envOpt("BREVO_API_KEY");
    const SENDER = envOpt("BREVO_SENDER_EMAIL");
    if (!BREVO || !SENDER) throw new Error("faltan BREVO_API_KEY o BREVO_SENDER_EMAIL");

    const r = await fetch("https://api.brevo.com/v3/smtp/email", {
      method: "POST",
      headers: { "Content-Type": "application/json", "api-key": BREVO, accept: "application/json" },
      body: JSON.stringify({
        sender: { email: SENDER, name: envOpt("RADAR_SENDER_NAME") || "Radar Bertonati" },
        to: para.map((email) => ({ email })),
        subject: asunto, htmlContent: armarHtml(salud, previewA),
      }),
    });
    const jr: any = await r.json().catch(() => ({}));
    const ahora = new Date().toISOString();
    if (!previewA) {
      await sb.from("digest_envio_log").insert({
        digest_key: "radar_salud",
        fecha_cl: new Date(new Date().toLocaleString("en-US", { timeZone: "America/Santiago" })).toISOString().slice(0, 10),
        source: "radar-salud", disparado_at: ahora, resuelto_at: ahora,
        status_code: r.status, ok: r.ok,
        respuesta: { origen, para, problemas: probs, messageId: jr?.messageId ?? null },
        error_msg: r.ok ? null : JSON.stringify(jr).slice(0, 500),
      });
    }
    return json({ ok: r.ok, origen, para, problemas: probs.length, messageId: jr?.messageId ?? null,
      error: r.ok ? null : jr, duracion_ms: Date.now() - t0 }, r.ok ? 200 : 502);
  } catch (e: any) {
    console.error("[radar-salud]", e);
    return json({ ok: false, error: String(e?.message ?? e) }, 500);
  }
});
