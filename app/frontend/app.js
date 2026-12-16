/* PrixBTP Analytics — interface de la plateforme (API FastAPI + moteur Spark) */
const C = { s1: "#257de0", s2: "#f47230", s3: "#00b894", s4: "#f2a600", s5: "#ee7fac", s6: "#008a17", s7: "#6a4ce2", s8: "#ec4647",
            muted: "#c4c9d1", ink: "#191919", ink2: "#5f6368", grid: "#eceef1", up: "#dc3c3d", down: "#2370cd" };
const SERIES = [C.s1, C.s2, C.s3, C.s4, C.s5, C.s6, C.s7, C.s8];
const state = { catalog: null, charts: {}, overview: null, periode: "2007-2022", zone: null, estimVille: null, batch: null };

/* ---------------- utilitaires ---------------- */
const $ = (s) => document.querySelector(s);
const nf = (d) => new Intl.NumberFormat("fr-FR", { minimumFractionDigits: d, maximumFractionDigits: d });
const fmt = (v, d = 2) => (v == null || isNaN(v) ? "—" : nf(d).format(v));
const dh = (v) => (v == null ? "—" : `${fmt(v, v >= 1000 ? 0 : 2)} DH`);
const pct = (v, d = 1, sign = true) => (v == null ? "—" : `${sign && v > 0 ? "+" : ""}${fmt(v, d)} %`);
const unit = (item) => (item.match(/\(([^)]+)\)\s*$/) || [, ""])[1];
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

async function api(path, body) {
  const r = await fetch(path, body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {});
  if (!r.ok) { const e = await r.json().catch(() => ({})); throw new Error(e.detail || `Erreur ${r.status}`); }
  return r.json();
}
function toast(msg) { const t = $("#toast"); t.textContent = msg; t.classList.add("show"); clearTimeout(t._h); t._h = setTimeout(() => t.classList.remove("show"), 3500); }
function debounce(fn, ms) { let h; return (...a) => { clearTimeout(h); h = setTimeout(() => fn(...a), ms); }; }
function chart(id, cfg) { if (state.charts[id]) state.charts[id].destroy(); state.charts[id] = new Chart(document.getElementById(id), cfg); return state.charts[id]; }
function kpi(label, value, sub = "", cls = "") { return `<div class="kpi ${cls}"><div class="label">${label}</div><div class="value">${value}</div><div class="sub">${sub}</div></div>`; }
function errBadge(e) { const a = Math.abs(e); return `<span class="badge ${a < 2 ? "good" : a < 5 ? "neutral" : "bad"}">${pct(e, 2)}</span>`; }
function busy(btn, on, label) { btn.disabled = on; if (on) { btn._html = btn.innerHTML; btn.innerHTML = `<span class="loader"></span>${label}`; } else if (btn._html) btn.innerHTML = btn._html; }

Chart.defaults.font.family = 'system-ui, -apple-system, "Segoe UI", Roboto, sans-serif';
Chart.defaults.font.size = 12;
Chart.defaults.locale = "fr-FR";
Chart.defaults.color = C.ink2;
Chart.defaults.borderColor = C.grid;
Chart.defaults.maintainAspectRatio = false;
Chart.defaults.plugins.legend.labels.boxWidth = 10;
Chart.defaults.plugins.legend.labels.boxHeight = 10;
Chart.defaults.plugins.legend.labels.usePointStyle = true;
Object.assign(Chart.defaults.plugins.tooltip, { backgroundColor: "#191919", padding: 10, cornerRadius: 8, titleFont: { weight: "600" }, boxPadding: 4 });
const lineOpts = (yTitle, extra = {}) => ({
  interaction: { mode: "index", intersect: false },
  scales: { x: { grid: { display: false } }, y: { title: { display: !!yTitle, text: yTitle }, grid: { color: C.grid } } },
  ...extra,
});
const valueLabels = { id: "valueLabels", afterDatasetsDraw(ch, a, o) {
  if (!o.on) return; const { ctx } = ch; ctx.save(); ctx.font = "600 12px system-ui"; ctx.fillStyle = C.ink; ctx.textAlign = "center";
  ch.getDatasetMeta(0).data.forEach((b, i) => ctx.fillText(o.fmt(ch.data.datasets[0].data[i]), b.x, b.y - 6)); ctx.restore(); } };

/* ---------------- navigation ---------------- */
const TITLES = {
  overview: ["Vue d'ensemble", "Indicateurs clés issus de la couche Gold du lakehouse"],
  predict: ["Tester le modèle", "Comparer les prédictions au prix réellement publié"],
  simulate: ["Simulateur de scénarios", "Que se passe-t-il si les tendances nationales changent ?"],
  batch: ["Exécution Spark", "Scoring distribué d'une région ou d'une année entière"],
  estim: ["Estimations 2020-2022", "Prix estimés pour les régions dont les relevés ne sont pas publiés"],
  proj: ["Projections 2023-2028", "Trajectoires de prix selon des scénarios d'évolution nationale"],
  zones: ["Zones de prix", "Segmentation des 75 villes par profil de coût (KMeans)"],
};
const loaded = {};
function go(view) {
  document.querySelectorAll("#nav a").forEach((a) => a.classList.toggle("active", a.dataset.view === view));
  document.querySelectorAll(".view").forEach((v) => v.classList.toggle("active", v.id === `view-${view}`));
  $("#page-title").textContent = TITLES[view][0]; $("#page-sub").textContent = TITLES[view][1];
  if (!loaded[view]) { loaded[view] = true; ({ overview: loadOverview, estim: loadEstim, zones: loadZones, simulate: initSim, proj: initProj }[view] || (() => {}))(); }
  history.replaceState(null, "", `#${view}`);
}
document.querySelectorAll("#nav a").forEach((a) => a.addEventListener("click", () => go(a.dataset.view)));

/* ---------------- sélecteurs partagés ---------------- */
function fillRegions(sel, withAll) {
  sel.innerHTML = (withAll ? `<option value="">Toutes les régions</option>` : "") +
    state.catalog.regions.map((r) => `<option>${esc(r.region)}</option>`).join("");
}
function fillVilles(sel, region) {
  const regs = region ? state.catalog.regions.filter((r) => r.region === region) : state.catalog.regions;
  sel.innerHTML = regs.map((r) => (region ? "" : `<optgroup label="${esc(r.region)}">`) +
    r.villes.map((v) => `<option>${esc(v.ville)}</option>`).join("") + (region ? "" : "</optgroup>")).join("");
}
function fillItems(sel) {
  sel.innerHTML = state.catalog.corps.map((c) => `<optgroup label="${esc(c.corps)}">` +
    c.items.map((i) => `<option value="${esc(i.item)}">${esc(i.item)}</option>`).join("") + "</optgroup>").join("");
  sel.value = "Ciment CPJ 35 | CPJ 35 (t)";
}
async function fillYears(sel, ville, item, keep) {
  const h = await api(`/api/history?ville=${encodeURIComponent(ville)}&item=${encodeURIComponent(item)}`);
  const ys = h.annees_testables, last = ys.length ? ys[ys.length - 1] : 2022;
  const est = []; for (let y = last + 1; y <= 2022; y++) est.push(y);                 // régions non publiées : 2020-2022 estimées
  sel.dataset.last = last;
  sel.innerHTML = `<optgroup label="Prix publiés (test du modèle)">${ys.map((y) => `<option>${y}</option>`).join("")}</optgroup>` +
    (est.length ? `<optgroup label="Non publiés (estimations)">${est.map((y) => `<option value="${y}">${y} · estimé</option>`).join("")}</optgroup>` : "") +
    `<optgroup label="Futur (projections)">${[2023, 2024, 2025, 2026, 2027, 2028].map((y) => `<option value="${y}">${y} · projection</option>`).join("")}</optgroup>`;
  if (keep && +keep <= last && ys.includes(+keep)) sel.value = keep; else if (ys.length) sel.value = last;
  return h;
}

/* ---------------- VUE D'ENSEMBLE ---------------- */
async function loadOverview() {
  const o = (state.overview = await api("/api/overview"));
  const k = o.kpis, best = o.metrics.find((m) => m.periode === "2007-2022" && m.modele === "XGBoost");
  $("#kpis").innerHTML =
    kpi("Observations nettoyées", fmt(k.observations, 0), `${k.villes} villes · ${k.regions} régions`) +
    kpi("Matériaux suivis", k.materiaux, "7 corps de métier · 2005-2022") +
    kpi("Indice national 2022", `${fmt(k.indice_2022, 1)}`, `<span class="badge bad">${pct(100 * (k.indice_2022 / k.indice_2019 - 1))}</span> depuis 2019`) +
    kpi("Erreur du meilleur modèle", `${fmt(best["mape_prix_%"], 2)}<small>%</small>`, `XGBoost · ${pct(best["gain_vs_naif_%"], 0, false)} d'erreur en moins vs naïf`, "accent");

  chart("ch-indice", { type: "line", data: { labels: o.indice_national.annees, datasets: [{
      label: "Indice national", data: o.indice_national.valeurs, borderColor: C.s1, borderWidth: 2, pointRadius: 3, pointHoverRadius: 6,
      fill: true, backgroundColor: (c) => { const g = c.chart.ctx.createLinearGradient(0, 0, 0, 280); g.addColorStop(0, "#257de033"); g.addColorStop(1, "#257de000"); return g; }, tension: .25 }] },
    options: lineOpts("indice (2005 = 100)", { plugins: { legend: { display: false } } }) });

  const periods = [...new Set(o.metrics.map((m) => m.periode))];
  $("#seg-periode").innerHTML = periods.map((p) => `<button data-p="${p}" class="${p === state.periode ? "on" : ""}">${p.replace(" (choc)", "")}</button>`).join("");
  $("#seg-periode").onclick = (e) => { if (e.target.dataset.p) { state.periode = e.target.dataset.p; drawMape(); } };
  drawMape();

  const sel = $("#sel-corps-ov");
  sel.innerHTML = `<option value="">Tous les corps</option>` + o.inflation_corps.series.map((s) => `<option>${esc(s.corps)}</option>`).join("");
  sel.onchange = drawCorps; drawCorps();

  const ec = [...o.ecarts.bas, ...o.ecarts.haut].sort((a, b) => a.ecart_vs_mediane_pct - b.ecart_vs_mediane_pct);
  chart("ch-ecarts", { type: "bar", data: { labels: ec.map((e) => e.ville), datasets: [{ data: ec.map((e) => e.ecart_vs_mediane_pct),
      backgroundColor: ec.map((e) => (e.ecart_vs_mediane_pct > 0 ? C.up : C.down)), borderRadius: 4, barPercentage: .75 }] },
    options: { indexAxis: "y", plugins: { legend: { display: false }, tooltip: { callbacks: { label: (c) => `${pct(c.raw)} vs médiane · ${ec[c.dataIndex].region}` } } },
      scales: { x: { grid: { color: C.grid }, ticks: { callback: (v) => `${v} %` } }, y: { grid: { display: false }, ticks: { font: { size: 11 }, autoSkip: false } } } } });

  const rows = [...o.metrics].sort((a, b) => a.periode.localeCompare(b.periode) || MODEL_ORDER.indexOf(a.modele) - MODEL_ORDER.indexOf(b.modele));
  const bestByP = {}; rows.forEach((r) => { if (!bestByP[r.periode] || r["mape_prix_%"] < bestByP[r.periode]) bestByP[r.periode] = r["mape_prix_%"]; });
  $("#tbl-metrics").innerHTML = `<thead><tr><th>Période</th><th>Modèle</th><th class="num">R²</th><th class="num">MAE</th><th class="num">MAPE prix</th><th class="num">Gain vs naïf</th></tr></thead><tbody>` +
    rows.map((r) => `<tr class="${r["mape_prix_%"] === bestByP[r.periode] ? "best" : ""}"><td style="white-space:nowrap">${r.periode.replace(" (choc)", "")}</td><td>${esc(r.modele)}</td>
      <td class="num">${fmt(r.r2, 3)}</td><td class="num">${fmt(r.mae, 4)}</td><td class="num">${fmt(r["mape_prix_%"], 2)} %</td><td class="num">${pct(r["gain_vs_naif_%"], 1, false)}</td></tr>`).join("") + "</tbody>";

  const mx = Math.max(...o.importance.map((i) => i.share));
  $("#importance").innerHTML = o.importance.slice(0, 9).map((i) => `<div class="bar-row"><span>${esc(i.label)}</span>
    <div class="bar-track"><div class="bar-fill" style="width:${(100 * i.share) / mx}%"></div></div><span class="num muted">${fmt(i.share, 1)} %</span></div>`).join("");
}
const MODEL_ORDER = ["Naïf (prix inchangé)", "Tendance autres régions", "Spark MLlib GBT", "XGBoost"];
const SHORT = { "Naïf (prix inchangé)": "Naïf", "Tendance autres régions": "Tendance", "Spark MLlib GBT": "GBT MLlib", XGBoost: "XGBoost" };
function drawMape() {
  document.querySelectorAll("#seg-periode button").forEach((b) => b.classList.toggle("on", b.dataset.p === state.periode));
  const r = state.overview.metrics.filter((m) => m.periode === state.periode).sort((a, b) => MODEL_ORDER.indexOf(a.modele) - MODEL_ORDER.indexOf(b.modele));
  chart("ch-mape", { type: "bar", plugins: [valueLabels], data: { labels: r.map((m) => SHORT[m.modele] || m.modele), datasets: [{
      data: r.map((m) => m["mape_prix_%"]), backgroundColor: r.map((m) => (m.modele === "XGBoost" ? C.s1 : m.modele.startsWith("Spark") ? "#84b9f3" : C.muted)), borderRadius: 4, maxBarThickness: 46 }] },
    options: { layout: { padding: { top: 18 } }, plugins: { legend: { display: false }, valueLabels: { on: true, fmt: (v) => `${fmt(v, 2)} %` },
      tooltip: { callbacks: { label: (c) => `MAPE ${fmt(c.raw, 2)} % · R² ${fmt(r[c.dataIndex].r2, 3)}` } } },
      scales: { x: { grid: { display: false }, ticks: { font: { size: 11 }, maxRotation: 0 } }, y: { beginAtZero: true, grid: { color: C.grid }, ticks: { callback: (v) => `${v} %` } } } } });
}
function drawCorps() {
  const o = state.overview, focus = $("#sel-corps-ov").value;
  chart("ch-corps", { type: "line", data: { labels: o.inflation_corps.annees, datasets: o.inflation_corps.series.map((s, i) => ({
      label: s.corps, data: s.valeurs, borderColor: !focus || focus === s.corps ? SERIES[i] : "#e3e5e9", backgroundColor: SERIES[i],
      borderWidth: focus === s.corps ? 3 : 2, pointRadius: 0, pointHoverRadius: 5, tension: .25, order: focus === s.corps ? 0 : 1 })) },
    options: lineOpts("inflation (%)", { plugins: { legend: { position: "bottom", labels: { font: { size: 11 } } },
      tooltip: { callbacks: { label: (c) => `${c.dataset.label} : ${pct(c.raw)}` } } } }) });
}

/* ---------------- TESTER LE MODÈLE ---------------- */
function initPredict() {
  const reg = $("#p-region"), vil = $("#p-ville"), it = $("#p-item"), an = $("#p-annee");
  fillRegions(reg); reg.value = "Casablanca-Settat"; fillVilles(vil, reg.value); vil.value = "Casa"; fillItems(it);
  const refresh = () => fillYears(an, vil.value, it.value, an.value).catch((e) => toast(e.message));
  reg.onchange = () => { fillVilles(vil, reg.value); refresh(); };
  vil.onchange = refresh; it.onchange = refresh;
  refresh().then(() => { an.value = "2021"; });
  $("#p-run").onclick = runPredict;
  an.onchange = () => redirectYear(an, vil.value, it.value);
}
function redirectYear(sel, ville, item) {
  const annee = +sel.value;
  if (annee <= +sel.dataset.last) return false;
  if (annee <= 2022) { toast(`${annee} n'est pas publié pour ${ville} : affichage des estimations du modèle.`); openEstim(ville); }
  else { toast(`${annee} est dans le futur : affichage des projections par scénario.`); openProj(ville, item, annee); }
  sel.value = sel.dataset.last;
  return true;
}
function openProj(ville, item, annee) {
  state.projPreset = { ville, item, annee };
  if (loaded.proj) { applyProjPreset(); loadProj(); }
  go("proj");
}
function applyProjPreset() {
  const p = state.projPreset; if (!p) return;
  $("#j-ville").value = p.ville; $("#j-item").value = p.item; $("#j-horizon").value = String(Math.max(2023, Math.min(2028, p.annee)));
  state.projPreset = null;
}
function openEstim(ville) {
  state.estimPreset = ville;
  if (loaded.estim) selectEstim(ville);
  go("estim");
}
async function runPredict() {
  const btn = $("#p-run"), ville = $("#p-ville").value, item = $("#p-item").value, annee = +$("#p-annee").value;
  if (!annee) return toast("Aucune année testable pour cette combinaison.");
  if (redirectYear($("#p-annee"), ville, item)) return;
  busy(btn, true, "Calcul Spark…");
  try {
    const [p, h] = await Promise.all([api("/api/predict", { ville, item, annee }),
      api(`/api/history?ville=${encodeURIComponent(ville)}&item=${encodeURIComponent(item)}`)]);
    $("#p-empty").classList.add("hidden"); $("#p-result").classList.remove("hidden");
    const u = unit(item), t = p.test;
    $("#p-kpis").innerHTML =
      kpi(`Prix publié ${annee - 1}`, dh(p.prix_precedent), `par ${u}`) +
      kpi(`Prix réel publié ${annee}`, dh(p.prix_reel), `variation réelle ${pct(p.variation_reelle_pct, 2)}`) +
      kpi("Prédiction XGBoost", dh(t.xgb.prix), `écart au réel ${errBadge(t.xgb.erreur_pct)}`, "accent") +
      kpi("Spark MLlib GBT", dh(t.gbt.prix), `écart au réel ${errBadge(t.gbt.erreur_pct)}`) +
      kpi("Référence naïve", dh(t.naif.prix), `écart au réel ${errBadge(t.naif.erreur_pct)}`);
    $("#p-case").textContent = `${ville} · ${annee}`;
    $("#p-timing").textContent = `inférence en direct : XGBoost ${p.timing.xgb_ms} ms · Pipeline Spark MLlib ${p.timing.gbt_spark_ms} ms`;
    const rows = [["XGBoost", "Test (région non vue)", t.xgb, true], ["Spark MLlib GBT", "Test (région non vue)", t.gbt], ["Tendance autres régions", "Référence", t.tendance],
      ["Naïf (prix inchangé)", "Référence", t.naif], ["XGBoost", "Production (MinIO)", p.production.xgb], ["Spark MLlib GBT", "Production (MinIO)", p.production.gbt]];
    $("#tbl-pred").innerHTML = `<thead><tr><th>Modèle</th><th>Type</th><th class="num">Variation prédite</th><th class="num">Prix prédit</th><th class="num">Écart au réel</th></tr></thead><tbody>` +
      rows.map(([m, ty, r, b]) => `<tr class="${b ? "best" : ""}"><td>${m}</td><td class="muted">${ty}</td><td class="num">${pct(r.variation_pct, 2)}</td><td class="num">${dh(r.prix)}</td><td class="num">${errBadge(r.erreur_pct)}</td></tr>`).join("") + "</tbody>";
    drawContrib("#p-contrib", p.contributions, p.base_pct, 9);
    drawHistory(h, annee, item);
  } catch (e) { toast(e.message); } finally { busy(btn, false); }
}
function drawHistory(h, annee, item) {
  $("#p-hist-title").textContent = `Historique — ${item.split(" | ")[0]}`;
  const years = [...new Set([...h.observe.map((o) => o.annee), ...h.estimation.map((e) => e.annee)])].sort();
  const by = (arr, key = "prix") => years.map((y) => { const r = arr.find((a) => a.annee === y); return r ? r[key] : null; });
  const sel = (arr) => years.map((y) => (y === annee ? 7 : 3));
  const ds = [
    { label: "Prix publié", data: by(h.observe), borderColor: C.s1, backgroundColor: C.s1, borderWidth: 2, pointRadius: sel(), tension: .2 },
    { label: "XGBoost (test)", data: by(h.validation, "xgb"), borderColor: C.s2, backgroundColor: C.s2, showLine: false, pointRadius: sel(), pointStyle: "rectRot" },
    { label: "GBT MLlib (test)", data: by(h.validation, "gbt"), borderColor: C.s3, backgroundColor: C.s3, showLine: false, pointRadius: years.map((y) => (y === annee ? 6 : 2.5)) },
    { label: "Médiane nationale", data: years.map((y) => { const r = h.mediane_nationale.find((a) => a.annee === y); return r ? r.prix : null; }), borderColor: "#9aa0a8", borderDash: [5, 4], borderWidth: 1.5, pointRadius: 0 },
  ];
  if (h.estimation.length) ds.push({ label: "Estimation 2020-22", data: by(h.estimation), borderColor: C.s2, borderDash: [6, 4], backgroundColor: C.s2, pointRadius: 3 });
  chart("ch-hist", { type: "line", data: { labels: years, datasets: ds }, options: lineOpts(`DH / ${unit(item)}`, {
    plugins: { legend: { position: "bottom" }, tooltip: { callbacks: { label: (c) => (c.raw == null ? null : `${c.dataset.label} : ${dh(c.raw)}`) } } } }) });
}
function drawContrib(sel, items, base, n) {
  const top = items.slice(0, n), mx = Math.max(...top.map((c) => Math.abs(c.valeur_pct)), 0.01);
  $(sel).innerHTML = `<div class="c-row c-head"><span>Facteur</span><span style="text-align:right">tire à la baisse</span><span>tire à la hausse</span><span class="v">effet</span></div>` +
    top.map((c) => { const w = (50 * Math.abs(c.valeur_pct)) / mx * 2; return `<div class="c-row" title="${esc(c.label)}"><span>${esc(c.label)}</span>
      <div class="neg">${c.valeur_pct < 0 ? `<span style="width:${w}%"></span>` : ""}</div><div class="pos">${c.valeur_pct > 0 ? `<span style="width:${w}%"></span>` : ""}</div>
      <span class="v">${c.valeur_pct > 0 ? "+" : ""}${fmt(c.valeur_pct, 2)}</span></div>`; }).join("") +
    `<p class="note">Effet de chaque facteur sur la variation prédite, en points de %. Valeur de départ du modèle : ${pct(base, 2)}.</p>`;
}

/* ---------------- SIMULATEUR ---------------- */
const SLIDERS = [
  { key: "hausse_materiau", name: "Hausse nationale du matériau", desc: "variation moyenne du même matériau dans les autres régions", min: -10, max: 25, step: .5, unit: "%" },
  { key: "hausse_activite", name: "Hausse de l'activité", desc: "ex. tous les aciers, tous les ciments…", min: -10, max: 25, step: .5, unit: "%" },
  { key: "hausse_corps", name: "Hausse du corps de métier", desc: "ex. tout le gros œuvre", min: -10, max: 25, step: .5, unit: "%" },
  { key: "variation_locale", name: "Variation locale l'an dernier", desc: "inertie du marché local", min: -20, max: 30, step: .5, unit: "%" },
  { key: "prix_precedent", name: "Prix local de l'an dernier", desc: "niveau de prix de départ", min: 0, max: 0, step: 0, unit: "DH" },
];
const sim = { defaults: null };
async function initSim() {
  fillVilles($("#s-ville")); $("#s-ville").value = "Casa"; fillItems($("#s-item"));
  const reload = async () => { await fillYears($("#s-annee"), $("#s-ville").value, $("#s-item").value, $("#s-annee").value); await simDefaults(); };
  $("#s-ville").onchange = reload; $("#s-item").onchange = reload; $("#s-annee").onchange = simDefaults; $("#s-reset").onclick = simDefaults;
  await reload();
}
async function simDefaults() {
  if (redirectYear($("#s-annee"), $("#s-ville").value, $("#s-item").value)) return;
  const base = { ville: $("#s-ville").value, item: $("#s-item").value, annee: +$("#s-annee").value };
  try { const r = await api("/api/simulate", base); sim.defaults = r.defaults; buildSliders(); renderSim(r); } catch (e) { toast(e.message); }
}
function buildSliders() {
  const d = sim.defaults;
  $("#sliders").innerHTML = SLIDERS.map((s) => {
    let v = d[s.key], min = s.min, max = s.max, step = s.step;
    if (s.key === "prix_precedent") { min = v * .6; max = v * 1.4; }
    else { min = Math.min(min, Math.floor(v)); max = Math.max(max, Math.ceil(v)); }
    return `<div class="slider"><div class="slider-top"><span class="name">${s.name}</span><span class="val" id="v-${s.key}"></span></div>
      <input type="range" id="r-${s.key}" min="${min}" max="${max}" step="any" value="${v}">
      <div class="slider-desc"><span>${s.desc}</span><span>observé : ${s.unit === "DH" ? dh(v) : pct(v)}</span></div></div>`;
  }).join("");
  SLIDERS.forEach((s) => { const r = $(`#r-${s.key}`); const show = () => ($(`#v-${s.key}`).textContent = s.unit === "DH" ? dh(+r.value) : pct(+r.value)); show();
    r.oninput = () => { r.dataset.dirty = "1"; show(); simRun(); }; });
}
const simRun = debounce(async () => {
  const body = { ville: $("#s-ville").value, item: $("#s-item").value, annee: +$("#s-annee").value };
  SLIDERS.forEach((s) => { const r = $(`#r-${s.key}`); body[s.key] = r.dataset.dirty ? +r.value : null; });   // curseur non touché = valeur observée exacte
  try { renderSim(await api("/api/simulate", body)); } catch (e) { toast(e.message); }
}, 180);
function renderSim(r) {
  const u = unit($("#s-item").value);
  const delta = (el, v) => { el.className = `delta ${v >= 0 ? "up" : "down"}`; el.textContent = `${v >= 0 ? "▲" : "▼"} ${pct(v, 2)} vs an dernier`; };
  const s = r.scenario, o = r.observe, d = 100 * (s.prix / o.prix - 1);
  $("#s-xgb").textContent = dh(s.prix); delta($("#s-xgb-var"), s.variation_pct);
  $("#s-gbt").textContent = dh(o.prix);
  $("#s-gbt-var").innerHTML = `prix réellement publié : <b>${dh(o.prix_reel)}</b>`;
  $("#s-impact").innerHTML = Math.abs(d) < 0.05 ? "Hypothèses identiques à la situation observée. Déplacez les curseurs pour simuler un scénario."
    : `Impact de votre scénario : <b>${pct(d, 2)}</b> soit <b>${d > 0 ? "+" : ""}${dh(s.prix - o.prix)}</b> par ${u} par rapport à la situation observée.`;
  $("#s-prev").innerHTML = `Prix de départ : <b>${dh(r.prix_precedent)}</b> / ${u} · modèle XGBoost <b>monotone</b> chargé depuis MinIO (une hausse des tendances nationales ne peut pas faire baisser le prix local)`;
  $("#s-timing").textContent = `inférence ${r.timing.xgb_ms} ms`;
  drawContrib("#s-contrib", r.contributions, r.base_pct, 7);
}

/* ---------------- EXÉCUTION SPARK ---------------- */
function initBatch() {
  fillRegions($("#b-region"), true); $("#b-region").value = "Casablanca-Settat";
  $("#b-annee").innerHTML = `<option value="">Toutes (2007-2022)</option>` + Array.from({ length: 16 }, (_, i) => 2022 - i).map((y) => `<option>${y}</option>`).join("");
  $("#b-annee").value = "2022";
  const c = $("#b-choc"); c.oninput = () => ($("#b-choc-val").textContent = pct(+c.value, 0));
  $("#b-run").onclick = runBatch; $("#b-csv").onclick = exportCsv;
}
async function runBatch() {
  const btn = $("#b-run"), choc = +$("#b-choc").value;
  busy(btn, true, "Job Spark en cours…");
  try {
    const r = (state.batch = await api("/api/batch", { region: $("#b-region").value || null, annee: +$("#b-annee").value || null, choc_pct: choc, distribue: $("#b-distrib").checked }));
    $("#b-empty").classList.add("hidden"); $("#b-result").classList.remove("hidden");
    const t = r.total;
    $("#b-kpis").innerHTML =
      kpi("Lignes scorées", fmt(t.n, 0), `${r.villes.length} villes · ${r.partitions} partitions Spark`) +
      kpi("Durée du job", `${fmt(r.duree_s, 1)}<small>s</small>`, r.mode === "driver" ? "GBT Spark + XGBoost vectorisé" : "GBT Spark + XGBoost mapInPandas") +
      kpi("Hausse prédite", pct(t.hausse_xgb_pct, 2), `${r.modele_xgb}${choc ? ` · choc ${pct(choc, 0)}` : ""}`, "accent") +
      kpi("Hausse réellement observée", pct(t.hausse_reelle_pct, 2), choc ? "sans choc (référence)" : "moyenne des variations") +
      kpi("Erreur hors-échantillon", `${fmt(t.mape_xgb, 2)}<small>%</small>`, `XGBoost · GBT ${fmt(t.mape_gbt, 2)} % · naïf ${fmt(t.mape_naif, 2)} %`);
    $("#b-plan").textContent = r.plan;
    const v = [...r.villes].sort((a, b) => b.hausse_xgb_pct - a.hausse_xgb_pct).slice(0, 30);
    $("#ch-batch").parentElement.style.height = `${Math.max(300, v.length * 22 + 60)}px`;
    chart("ch-batch", { type: "bar", data: { labels: v.map((x) => x.ville), datasets: [
        { label: r.modele_xgb, data: v.map((x) => x.hausse_xgb_pct), backgroundColor: C.s1, borderRadius: 4, barPercentage: .8, categoryPercentage: .7 },
        { label: "Observé", data: v.map((x) => x.hausse_reelle_pct), backgroundColor: C.muted, borderRadius: 4, barPercentage: .8, categoryPercentage: .7 }] },
      options: { indexAxis: "y", interaction: { mode: "index", axis: "y", intersect: false }, plugins: { legend: { position: "top", align: "end" },
        tooltip: { callbacks: { label: (c) => `${c.dataset.label} : ${pct(c.raw, 2)}` } } },
        scales: { x: { grid: { color: C.grid }, ticks: { callback: (x) => `${x} %` } }, y: { grid: { display: false }, ticks: { font: { size: 11 } } } } } });
    drawBatchTable("hausse_xgb_pct", -1);
    toast(`Job Spark terminé en ${fmt(r.duree_s, 1)} s — ${fmt(t.n, 0)} lignes`);
  } catch (e) { toast(e.message); } finally { busy(btn, false); }
}
function drawBatchTable(key, dir) {
  const cols = [["ville", "Ville"], ["region", "Région"], ["n", "Lignes"], ["hausse_xgb_pct", "Hausse XGBoost"], ["hausse_gbt_pct", "Hausse GBT"], ["hausse_reelle_pct", "Hausse observée"],
    ["mape_xgb", "MAPE XGBoost"], ["mape_gbt", "MAPE GBT"], ["mape_naif", "MAPE naïf"]];
  const rows = [...state.batch.villes].sort((a, b) => (a[key] > b[key] ? dir : -dir));
  const t = $("#tbl-batch");
  t.innerHTML = `<thead><tr>${cols.map(([k, l]) => `<th class="sortable ${k === "ville" || k === "region" ? "" : "num"}" data-k="${k}">${l}${k === key ? (dir < 0 ? " ↓" : " ↑") : ""}</th>`).join("")}</tr></thead><tbody>` +
    rows.map((r) => `<tr>${cols.map(([k]) => `<td class="${typeof r[k] === "number" ? "num" : ""}">${k === "n" ? r[k] : typeof r[k] === "number" ? (k.startsWith("mape") ? `${fmt(r[k], 2)} %` : pct(r[k], 2)) : esc(r[k] ?? "—")}</td>`).join("")}</tr>`).join("") + "</tbody>";
  t.querySelectorAll("th").forEach((th) => (th.onclick = () => drawBatchTable(th.dataset.k, th.dataset.k === key ? -dir : -1)));
}
function exportCsv() {
  const rows = state.batch.villes, keys = Object.keys(rows[0]);
  const csv = [keys.join(";"), ...rows.map((r) => keys.map((k) => (typeof r[k] === "number" ? String(r[k]).replace(".", ",") : `"${r[k]}"`)).join(";"))].join("\n");
  const a = document.createElement("a"); a.href = URL.createObjectURL(new Blob(["﻿" + csv], { type: "text/csv" })); a.download = "scoring_spark.csv"; a.click();
}

/* ---------------- ESTIMATIONS ---------------- */
async function loadEstim() {
  const e = await api("/api/estimations");
  $("#e-regions").textContent = e.regions.join(", ");
  const top = e.villes[0];
  $("#e-kpis").innerHTML =
    kpi("Villes estimées", e.villes.length, `${e.regions.length} régions non publiées depuis 2019`) +
    kpi("Hausse estimée 2019 → 2022", pct(e.hausse_moyenne_estimee), "moyenne des villes non publiées", "accent") +
    kpi("Hausse observée ailleurs", pct(e.hausse_observee_autres), "9 régions publiées, même période") +
    kpi("Plus forte hausse estimée", esc(top.ville), `${pct(top.hausse_pct)} · ${esc(top.region)}`);
  const v = e.villes;
  const draw = () => chart("ch-estim", { type: "bar", data: { labels: v.map((x) => x.ville), datasets: [{ data: v.map((x) => x.hausse_pct),
      backgroundColor: v.map((x) => (x.ville === state.estimVille ? C.s2 : C.s1)), borderRadius: 4, barPercentage: .78 }] },
    options: { indexAxis: "y", onClick: (_, els) => els.length && selectEstim(v[els[0].index].ville), onHover: (ev, els) => (ev.native.target.style.cursor = els.length ? "pointer" : "default"),
      plugins: { legend: { display: false }, tooltip: { callbacks: { label: (c) => `${pct(c.raw)} · ${v[c.dataIndex].region}` } } },
      scales: { x: { grid: { color: C.grid }, ticks: { callback: (x) => `${x} %` } }, y: { grid: { display: false }, ticks: { font: { size: 11 } } } } } });
  state.drawEstim = draw;
  $("#e-search").oninput = () => drawEstimTable();
  selectEstim(state.estimPreset || top.ville); state.estimPreset = null;
}
async function selectEstim(ville) {
  state.estimVille = ville; state.drawEstim();
  const d = await api(`/api/estimations?ville=${encodeURIComponent(ville)}`);
  state.estimDetail = d.detail; $("#e-title").textContent = `Prix estimés — ${ville}`; drawEstimTable();
}
function drawEstimTable() {
  const q = $("#e-search").value.toLowerCase();
  const rows = state.estimDetail.filter((r) => !q || r.item.toLowerCase().includes(q) || r.corps.toLowerCase().includes(q));
  $("#tbl-estim").innerHTML = `<thead><tr><th>Matériau</th><th class="num">Publié 2019</th><th class="num">Estimé 2020</th><th class="num">2021</th><th class="num">2022</th><th class="num">Hausse</th></tr></thead><tbody>` +
    rows.map((r) => `<tr><td><div>${esc(r.item)}</div><div class="muted small">${esc(r.corps)}</div></td><td class="num">${dh(r.prix_2019)}</td>
      <td class="num">${dh(r["2020"])}</td><td class="num">${dh(r["2021"])}</td><td class="num"><b>${dh(r["2022"])}</b></td>
      <td class="num"><span class="badge ${r.hausse_pct > 15 ? "bad" : "neutral"}">${pct(r.hausse_pct)}</span></td></tr>`).join("") + "</tbody>";
}

/* ---------------- ZONES ---------------- */
async function loadZones() {
  const z = (state.zonesData = await api("/api/zones"));
  const avgN = z.points.reduce((s, p) => s + p.niveau_pct, 0) / z.points.length, avgI = z.points.reduce((s, p) => s + p.inflation_moy_pct, 0) / z.points.length;
  z.profils.forEach((p) => {
    p.nom = `${p.niveau_pct > avgN + 1 ? "Prix élevés" : p.niveau_pct < avgN - 1 ? "Prix bas" : "Prix médians"} · ${p.inflation_pct > avgI + 2 ? "inflation forte" : p.inflation_pct < avgI - 2 ? "inflation faible" : "inflation modérée"}`;
  });
  $("#z-cards").innerHTML = z.profils.map((p) => `<div class="zone" data-k="${p.cluster}"><div class="zt"><span>Zone ${p.cluster + 1}</span><span class="muted small">${p.nb} villes</span></div>
    <div class="small" style="font-weight:600;color:#1b64be">${p.nom}</div>
    <div class="zs"><span>niveau ${pct(p.niveau_pct)}</span><span>inflation ${pct(p.inflation_pct)}</span></div>
    <div class="zv">${p.villes.slice(0, 8).map(esc).join(", ")}${p.villes.length > 8 ? "…" : ""}</div></div>`).join("");
  $("#z-cards").onclick = (e) => { const c = e.target.closest(".zone"); if (c) selectZone(+c.dataset.k); };
  selectZone(z.profils.sort((a, b) => b.nb - a.nb)[0].cluster);
}
function selectZone(k) {
  const z = state.zonesData, p = z.profils.find((x) => x.cluster === k);
  document.querySelectorAll(".zone").forEach((el) => el.classList.toggle("on", +el.dataset.k === k));
  const pts = (inZone) => z.points.filter((x) => (x.cluster === k) === inZone).map((x) => ({ x: x.niveau_pct, y: x.inflation_moy_pct, v: x.ville, r: x.region }));
  chart("ch-zones", { type: "scatter", data: { datasets: [
      { label: `Zone ${k + 1}`, data: pts(true), backgroundColor: C.s1, borderColor: "#fff", borderWidth: 1.5, pointRadius: 7, pointHoverRadius: 9 },
      { label: "Autres villes", data: pts(false), backgroundColor: "#cfd4db", borderColor: "#fff", borderWidth: 1, pointRadius: 5, pointHoverRadius: 7 }] },
    options: { plugins: { legend: { position: "bottom" }, tooltip: { callbacks: { label: (c) => `${c.raw.v} (${c.raw.r}) · niveau ${pct(c.raw.x)} · inflation ${pct(c.raw.y)}` } } },
      scales: { x: { title: { display: true, text: "niveau de prix vs médiane nationale (2019)" }, grid: { color: C.grid }, ticks: { callback: (v) => `${v} %` } },
        y: { title: { display: true, text: "inflation cumulée 2005-2019" }, grid: { color: C.grid }, ticks: { callback: (v) => `${v} %` } } } } });
  $("#z-detail-title").textContent = `Inflation cumulée 2005-2019 par corps de métier — Zone ${k + 1} vs ensemble des villes`;
  const all = p.corps.map((c) => { const vals = z.profils.map((q) => ({ w: q.nb, v: q.corps.find((x) => x.corps === c.corps).pct })); return vals.reduce((s, x) => s + x.w * x.v, 0) / vals.reduce((s, x) => s + x.w, 0); });
  chart("ch-zone-corps", { type: "bar", data: { labels: p.corps.map((c) => c.corps), datasets: [
      { label: `Zone ${k + 1}`, data: p.corps.map((c) => c.pct), backgroundColor: C.s1, borderRadius: 4, maxBarThickness: 34 },
      { label: "Toutes les villes", data: all, backgroundColor: C.muted, borderRadius: 4, maxBarThickness: 34 }] },
    options: { interaction: { mode: "index", intersect: false }, plugins: { legend: { position: "top", align: "end" }, tooltip: { callbacks: { label: (c) => `${c.dataset.label} : ${pct(c.raw)}` } } },
      scales: { x: { grid: { display: false } }, y: { grid: { color: C.grid }, ticks: { callback: (v) => `${v} %` } } } } });
}

/* ---------------- PROJECTIONS ---------------- */
const SCEN_COLOR = { calme: C.s3, central: C.s1, choc: C.s2, perso: C.s7 };
const SHORT_SCEN = { calme: "Calme", central: "Tendance longue", choc: "Choc prolongé", perso: "Personnalisé" };
function initProj() {
  fillVilles($("#j-ville")); $("#j-ville").value = "Casa"; fillItems($("#j-item"));
  $("#j-horizon").innerHTML = [2023, 2024, 2025, 2026, 2027, 2028].map((y) => `<option>${y}</option>`).join(""); $("#j-horizon").value = "2028";
  applyProjPreset();
  const p = $("#j-perso"); p.oninput = () => { $("#j-perso-val").textContent = `${pct(+p.value)}/an`; loadProjDebounced(); };
  ["#j-ville", "#j-item", "#j-horizon"].forEach((s) => ($(s).onchange = loadProj));
  $("#j-csv").onclick = () => {
    const r = state.proj, years = r.scenarios[0].serie.map((x) => x.annee);
    const csv = ["annee;" + r.scenarios.map((s) => `"${s.libelle}"`).join(";"),
      ...years.map((y, i) => [y, ...r.scenarios.map((s) => String(s.serie[i].prix.toFixed(2)).replace(".", ","))].join(";"))].join("\n");
    const a = document.createElement("a"); a.href = URL.createObjectURL(new Blob(["\ufeff" + csv], { type: "text/csv" })); a.download = `projections_${r.ville}.csv`; a.click();
  };
  loadProj();
}
const loadProjDebounced = debounce(() => loadProj(), 300);
async function loadProj() {
  const ville = $("#j-ville").value, item = $("#j-item").value, horizon = $("#j-horizon").value, perso = $("#j-perso").value;
  try {
    const r = (state.proj = await api(`/api/projections?ville=${encodeURIComponent(ville)}&item=${encodeURIComponent(item)}&horizon=${horizon}&custom_pct=${perso}`));
    const u = unit(item), base = r.historique[r.historique.length - 1], S = Object.fromEntries(r.scenarios.map((s) => [s.cle, s]));
    const end = (k) => S[k].serie[S[k].serie.length - 1].prix, cum = (k) => 100 * (end(k) / base.prix - 1);
    $("#j-kpis").innerHTML =
      kpi(`Prix ${r.annee_base}${base.estime ? " (estimé)" : ""}`, dh(base.prix), `par ${u} · ${esc(r.region)}`) +
      kpi(`Projection ${horizon} · tendance longue`, dh(end("central")), `${pct(cum("central"))} sur la période`, "accent") +
      kpi("Fourchette des scénarios", `${dh(end("calme"))} – ${dh(end("choc"))}`, `${pct(cum("calme"))} à ${pct(cum("choc"))}`) +
      kpi(`Ville entière · ${horizon}`, pct(S.central.hausse_ville_pct), `moyenne des ${state.catalog.corps.reduce((n, c) => n + c.items.length, 0)} matériaux, tendance longue`);
    $("#j-title").textContent = `Trajectoire — ${item.split(" | ")[0]} à ${ville}`;
    const years = [...r.historique.map((h) => h.annee), ...S.central.serie.map((x) => x.annee)];
    const histData = years.map((y) => (r.historique.find((h) => h.annee === y) || {}).prix ?? null);
    const ds = [{ label: "Historique", data: histData, borderColor: "#3b4252", backgroundColor: "#3b4252", borderWidth: 2, pointRadius: 2.5, tension: .2,
      segment: { borderDash: (c) => (r.historique[c.p1DataIndex]?.estime ? [4, 3] : undefined) } }];
    r.scenarios.forEach((s) => ds.push({ label: s.libelle, borderColor: SCEN_COLOR[s.cle], backgroundColor: SCEN_COLOR[s.cle], borderDash: [6, 4], borderWidth: 2, pointRadius: 3, tension: .2,
      data: years.map((y) => (y === r.annee_base ? base.prix : (s.serie.find((x) => x.annee === y) || {}).prix ?? null)) }));
    chart("ch-proj", { type: "line", data: { labels: years, datasets: ds }, options: lineOpts(`DH / ${u}`, {
      plugins: { legend: { position: "bottom" }, tooltip: { callbacks: { label: (c) => (c.raw == null ? null : `${c.dataset.label} : ${dh(c.raw)}`) } } } }) });
    $("#tbl-scen").innerHTML = `<thead><tr><th>Scénario</th><th class="num">Hyp./an</th><th class="num">Prix ${horizon}</th><th class="num">Cumul</th></tr></thead><tbody>` +
      r.scenarios.map((s) => `<tr title="Année historique de régime comparable : ${s.annee_analogue}"><td style="white-space:nowrap"><span class="dot" style="background:${SCEN_COLOR[s.cle]};margin-right:6px"></span>${esc(SHORT_SCEN[s.cle])}</td>
        <td class="num">${pct(s.hypothese_nationale_pct, 1)}</td><td class="num"><b>${dh(end(s.cle))}</b></td><td class="num">${pct(cum(s.cle))}</td></tr>`).join("") + "</tbody>";
    $("#j-corps-title").textContent = `Hausse cumulée ${r.annee_base} → ${horizon} par corps de métier — ${ville}`;
    chart("ch-proj-corps", { type: "bar", data: { labels: S.central.par_corps.map((c) => c.corps), datasets: r.scenarios.map((s) => ({
        label: s.libelle, data: s.par_corps.map((c) => c.pct), backgroundColor: SCEN_COLOR[s.cle], borderRadius: 3, maxBarThickness: 16 })) },
      options: { interaction: { mode: "index", intersect: false }, plugins: { legend: { position: "bottom", labels: { font: { size: 11 } } }, tooltip: { callbacks: { label: (c) => `${c.dataset.label} : ${pct(c.raw)}` } } },
        scales: { x: { grid: { display: false }, ticks: { font: { size: 11 } } }, y: { grid: { color: C.grid }, ticks: { callback: (v) => `${v} %` } } } } });
    $("#tbl-proj").innerHTML = `<thead><tr><th>Année</th>${r.scenarios.map((s) => `<th class="num">${SHORT_SCEN[s.cle]}</th>`).join("")}</tr></thead><tbody>` +
      S.central.serie.map((x, i) => `<tr><td>${x.annee}</td>${r.scenarios.map((s) => `<td class="num">${dh(s.serie[i].prix)}</td>`).join("")}</tr>`).join("") + "</tbody>";
  } catch (e) { toast(e.message); }
}

/* ---------------- démarrage ---------------- */
(async function boot() {
  const pill = $("#status");
  try {
    const [s, cat] = await Promise.all([api("/api/status"), api("/api/catalog")]);
    state.catalog = cat;
    pill.className = "status-pill ok";
    pill.innerHTML = `<span class="dot"></span><span>Spark ${s.spark} · XGBoost ${s.xgboost} · ${s.models.length} modèles chargés depuis MinIO</span>`;
    initPredict(); initBatch();
    const v = location.hash.slice(1); go(TITLES[v] ? v : "overview");
  } catch (e) {
    pill.className = "status-pill err"; pill.innerHTML = `<span class="dot"></span><span>Moteur indisponible — lancez l'API</span>`; toast(e.message);
  }
})();
