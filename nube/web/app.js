/* Web pública del pipeline de dengue. Sin dependencias: lee los JSON que escribe paso_06_web
   (datos/resumen.json y datos/departamentos/<cod_dep>.json) y dibuja todo con SVG. */
"use strict";

// Mapa esquemático: [columna, fila] aproximadas de norte (arriba) a sur, costa a la izquierda.
const MOSAICO = {
  "24": ["TUM", 0, 0, "Tumbes"], "16": ["LOR", 3, 0, "Loreto"],
  "20": ["PIU", 0, 1, "Piura"], "06": ["CAJ", 1, 1, "Cajamarca"], "01": ["AMA", 2, 1, "Amazonas"], "22": ["SMA", 3, 1, "San Martín"],
  "14": ["LAM", 0, 2, "Lambayeque"], "13": ["LLI", 1, 2, "La Libertad"], "10": ["HUC", 2, 2, "Huánuco"], "25": ["UCA", 3, 2, "Ucayali"],
  "02": ["ANC", 1, 3, "Áncash"], "19": ["PAS", 2, 3, "Pasco"],
  "07": ["CAL", 0, 4, "Callao"], "15": ["LIM", 1, 4, "Lima"], "12": ["JUN", 2, 4, "Junín"], "08": ["CUS", 3, 4, "Cusco"], "17": ["MDD", 4, 4, "Madre de Dios"],
  "11": ["ICA", 1, 5, "Ica"], "09": ["HCV", 2, 5, "Huancavelica"], "03": ["APU", 3, 5, "Apurímac"], "21": ["PUN", 4, 5, "Puno"],
  "05": ["AYA", 2, 6, "Ayacucho"], "04": ["ARE", 3, 6, "Arequipa"],
  "18": ["MOQ", 3, 7, "Moquegua"], "23": ["TAC", 4, 7, "Tacna"],
};
const NOMBRES_MODELO = {
  casos: "Casos", contexto: "Casos + estación", contexto_clima: "Casos + estación + clima",
  persistencia: "Persistencia (referencia)", casos_solos: "Solo log(casos) (referencia)",
};
const SEMANA_MS = 7 * 864e5;

const estado = { resumen: null, cache: new Map(), dep: null, rango: { detalle: "2", nacional: "5" }, serie: null };
const $ = (sel) => document.querySelector(sel);
const fmtEntero = new Intl.NumberFormat("es-PE", { maximumFractionDigits: 0 });
const fmtCompacto = new Intl.NumberFormat("es-PE", { notation: "compact", maximumFractionDigits: 1 });
const fmtDec = (v, d = 2) => (v == null ? "—" : v.toLocaleString("es-PE", { minimumFractionDigits: d, maximumFractionDigits: d }));
const fmtPct = (v, d = 0) => (v == null ? "—" : `${(v * 100).toLocaleString("es-PE", { maximumFractionDigits: d })} %`);
const fmtFecha = (iso, opciones = { day: "numeric", month: "short", year: "numeric" }) =>
  iso ? new Date(`${iso.slice(0, 10)}T12:00:00`).toLocaleDateString("es-PE", opciones) : "—";
const nombre = (cod, respaldo) => (MOSAICO[cod] ? MOSAICO[cod][3] : respaldo || cod);
const escapar = (t) => String(t).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const css = (v) => getComputedStyle(document.documentElement).getPropertyValue(v).trim();

async function leer(ruta) {
  // Sin caché: cada corrida semanal reemplaza los JSON con el mismo nombre.
  const r = await fetch(`${ruta}?v=${Date.now()}`, { cache: "no-store" });
  if (!r.ok) throw new Error(`${ruta}: HTTP ${r.status}`);
  return r.json();
}

/* ---------- Color secuencial ---------- */
function rampa() {
  return css("--rampa").split(",").map((c) => c.trim()).filter(Boolean);
}
function hexRgb(h) {
  const n = parseInt(h.replace("#", ""), 16);
  return [(n >> 16) & 255, (n >> 8) & 255, n & 255];
}
function colorProb(p) {
  const pasos = rampa().map(hexRgb);
  const t = Math.min(Math.max(p, 0), 1) * (pasos.length - 1);
  const i = Math.min(Math.floor(t), pasos.length - 2);
  const f = t - i;
  return pasos[i].map((c, k) => Math.round(c + (pasos[i + 1][k] - c) * f));
}
function tintaSobre(rgb) {
  const lin = rgb.map((c) => { c /= 255; return c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4; });
  const l = 0.2126 * lin[0] + 0.7152 * lin[1] + 0.0722 * lin[2];
  return l > 0.36 ? "#0b0b0b" : "#ffffff";
}

/* ---------- Tooltip ---------- */
const tooltip = $("#tooltip");
function mostrarTooltip(html, x, y) {
  tooltip.innerHTML = html;
  tooltip.hidden = false;
  const { width, height } = tooltip.getBoundingClientRect();
  let left = x + 14;
  let top = y + 14;
  if (left + width > innerWidth - 8) left = x - width - 14;
  if (top + height > innerHeight - 8) top = y - height - 14;
  tooltip.style.left = `${Math.max(8, left)}px`;
  tooltip.style.top = `${Math.max(8, top)}px`;
}
function ocultarTooltip() { tooltip.hidden = true; }
const filaTip = (clave, etiqueta, valor) => `<div class="tooltip__fila"><span>${clave}${etiqueta}</span><span>${valor}</span></div>`;

/* ---------- Gráficos SVG ---------- */
const NS = "http://www.w3.org/2000/svg";
function el(nombreEl, attrs = {}, padre) {
  const nodo = document.createElementNS(NS, nombreEl);
  for (const [k, v] of Object.entries(attrs)) nodo.setAttribute(k, v);
  if (padre) padre.appendChild(nodo);
  return nodo;
}
function marcasY(max, n = 4) {
  if (!(max > 0)) return [0, 1];
  const paso0 = max / n;
  const mag = 10 ** Math.floor(Math.log10(paso0));
  const paso = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((p) => p >= paso0);
  const marcas = [];
  for (let v = 0; v <= max + paso * 0.001; v += paso) marcas.push(+v.toFixed(10));
  if (marcas[marcas.length - 1] < max) marcas.push(marcas[marcas.length - 1] + paso);
  return marcas;
}
function marcasX(t0, t1) {
  const anios = (t1 - t0) / (365.25 * 864e5);
  const d0 = new Date(t0);
  const marcas = [];
  if (anios > 2.5) {
    const salto = anios > 12 ? 4 : anios > 6 ? 2 : 1;
    for (let a = d0.getFullYear() + 1; a <= new Date(t1).getFullYear(); a++) {
      if (a % salto === 0) marcas.push([Date.UTC(a, 0, 1), String(a)]);
    }
  } else {
    const salto = anios > 1.2 ? 6 : 3;
    for (let a = d0.getFullYear(); a <= new Date(t1).getFullYear(); a++) {
      for (let m = 0; m < 12; m += salto) {
        const t = Date.UTC(a, m, 1);
        if (t >= t0 && t <= t1) {
          const mes = new Date(t).toLocaleDateString("es-PE", { month: "short", timeZone: "UTC" }).replace(".", "");
          marcas.push([t, m === 0 ? `${mes} ${a}` : mes]);
        }
      }
    }
  }
  return marcas;
}

/* Un grupo de gráficos comparte el eje x y la línea de lectura (crosshair). */
function crearGrupo(tooltipDe) {
  const grupo = { graficos: [], tooltipDe };
  grupo.mostrar = (i, evento) => {
    grupo.graficos.forEach((g) => g.marcar(i));
    mostrarTooltip(grupo.tooltipDe(i), evento.clientX, evento.clientY);
  };
  grupo.ocultar = () => { grupo.graficos.forEach((g) => g.marcar(null)); ocultarTooltip(); };
  return grupo;
}

/**
 * opciones: { x: [ms], alto, grupo, series: [{valores, color, tipo: "linea"|"columnas"|"area"}],
 *   referencias: [{valores | valor, color, ancho, etiqueta}], yMax, formatoY, franjas: [{valores, color, etiqueta}],
 *   banda: {hasta: ms, etiqueta} }
 */
function dibujar(contenedor, o) {
  contenedor.innerHTML = "";
  const ancho = Math.max(contenedor.clientWidth, 280);
  const franjas = o.franjas || [];
  const altoFranja = 12;
  const m = { arriba: 10, derecha: 12, abajo: 24 + franjas.length * (altoFranja + 4), izquierda: 44 };
  const alto = o.alto;
  const svg = el("svg", { viewBox: `0 0 ${ancho} ${alto}`, role: "img", "aria-label": o.descripcion || "" }, contenedor);
  const w = ancho - m.izquierda - m.derecha;
  const h = alto - m.arriba - m.abajo;
  const n = o.x.length;
  if (!n) return;
  const t0 = o.x[0];
  const t1 = o.x[n - 1] + SEMANA_MS;
  const sx = (t) => m.izquierda + ((t - t0) / (t1 - t0)) * w;
  const maximos = [...o.series.flatMap((s) => s.valores), ...(o.referencias || []).flatMap((r) => r.valores || [r.valor])]
    .filter((v) => v != null);
  const marcas = o.yMax ? marcasY(o.yMax, 4).filter((v) => v <= o.yMax) : marcasY(Math.max(...maximos, 1));
  const yMax = o.yMax || marcas[marcas.length - 1];
  const sy = (v) => m.arriba + h - (v / yMax) * h;
  const formato = o.formatoY || ((v) => (v >= 10000 ? fmtCompacto.format(v) : fmtEntero.format(v)));

  // Banda de años de entrenamiento (fondo tenue, rotulada).
  if (o.banda && o.banda.hasta > t0) {
    const xb = sx(Math.min(o.banda.hasta, t1));
    el("rect", { x: m.izquierda, y: m.arriba, width: xb - m.izquierda, height: h, fill: css("--superficie-2") }, svg);
    if (xb - m.izquierda > 120) {
      const t = el("text", { x: m.izquierda + 6, y: m.arriba + 12, class: "etiqueta-svg" }, svg);
      t.textContent = o.banda.etiqueta;
    }
  }
  // Rejilla y eje y.
  const ejeY = el("g", { class: "eje" }, svg);
  marcas.forEach((v) => {
    el("line", { x1: m.izquierda, x2: m.izquierda + w, y1: sy(v), y2: sy(v), stroke: v === 0 ? css("--eje") : css("--rejilla"), "stroke-width": 1 }, ejeY);
    const t = el("text", { x: m.izquierda - 6, y: sy(v) + 4, "text-anchor": "end" }, ejeY);
    t.textContent = formato(v);
  });
  // Eje x.
  const ejeX = el("g", { class: "eje" }, svg);
  marcasX(t0, t1).forEach(([t, etiqueta]) => {
    el("line", { x1: sx(t), x2: sx(t), y1: m.arriba + h, y2: m.arriba + h + 4, stroke: css("--eje") }, ejeX);
    const tx = el("text", { x: sx(t), y: alto - 6, "text-anchor": "middle" }, ejeX);
    tx.textContent = etiqueta;
  });

  const paso = w / n;
  const tramo = (valores) => {
    let d = "";
    let abierto = false;
    valores.forEach((v, i) => {
      if (v == null) { abierto = false; return; }
      d += `${abierto ? "L" : "M"}${(sx(o.x[i]) + paso / 2).toFixed(1)},${sy(v).toFixed(1)}`;
      abierto = true;
    });
    return d;
  };
  o.series.forEach((s) => {
    if (s.tipo === "columnas") {
      const anchoBarra = Math.max(1, Math.min(24, paso > 4 ? paso - 2 : paso));
      s.valores.forEach((v, i) => {
        if (!v) return;
        el("rect", { x: sx(o.x[i]) + (paso - anchoBarra) / 2, y: sy(v), width: anchoBarra, height: m.arriba + h - sy(v), fill: s.color }, svg);
      });
    } else {
      if (s.tipo === "area") {
        const d = tramo(s.valores);
        if (d) {
          const primero = s.valores.findIndex((v) => v != null);
          const ultimo = s.valores.length - 1 - [...s.valores].reverse().findIndex((v) => v != null);
          const base = sy(0).toFixed(1);
          el("path", { d: `${d}L${(sx(o.x[ultimo]) + paso / 2).toFixed(1)},${base}L${(sx(o.x[primero]) + paso / 2).toFixed(1)},${base}Z`,
            fill: s.color, "fill-opacity": 0.1 }, svg);
        }
      }
      el("path", { d: tramo(s.valores), fill: "none", stroke: s.color, "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }, svg);
    }
  });
  (o.referencias || []).forEach((r) => {
    if (r.valores) {
      el("path", { d: tramo(r.valores), fill: "none", stroke: r.color, "stroke-width": r.ancho || 1.5, "stroke-linejoin": "round" }, svg);
    } else {
      el("line", { x1: m.izquierda, x2: m.izquierda + w, y1: sy(r.valor), y2: sy(r.valor), stroke: r.color, "stroke-width": r.ancho || 1 }, svg);
      const t = el("text", { x: m.izquierda + w - 4, y: sy(r.valor) - 5, "text-anchor": "end", class: "etiqueta-svg etiqueta-svg--fuerte" }, svg);
      t.textContent = r.etiqueta;
    }
  });
  // Franjas de eventos (alerta emitida, brote vigente) debajo del área del gráfico.
  franjas.forEach((f, k) => {
    const y = m.arriba + h + 8 + k * (altoFranja + 4);
    const t = el("text", { x: m.izquierda - 6, y: y + altoFranja - 2, "text-anchor": "end", class: "etiqueta-svg" }, svg);
    t.textContent = f.etiqueta;
    el("rect", { x: m.izquierda, y, width: w, height: altoFranja, fill: css("--superficie-2"), rx: 2 }, svg);
    // Semanas seguidas se dibujan como un solo bloque (sin rayas entre semanas).
    for (let i = 0; i < n; i++) {
      if (f.valores[i] !== 1) continue;
      let j = i;
      while (j + 1 < n && f.valores[j + 1] === 1) j++;
      el("rect", { x: sx(o.x[i]), y, width: Math.max(sx(o.x[j]) + paso - sx(o.x[i]), 1), height: altoFranja, fill: f.color }, svg);
      i = j;
    }
  });
  if (franjas.length) {
    // Las etiquetas del eje x pasan debajo de las franjas.
    svg.querySelectorAll(".eje text").forEach((t) => { if (t.getAttribute("y") === String(alto - 6)) t.setAttribute("y", alto - 4); });
  }

  // Lectura: línea vertical y puntos en la semana más cercana.
  const lector = el("g", { visibility: "hidden" }, svg);
  const linea = el("line", { y1: m.arriba, y2: m.arriba + h, stroke: css("--tinta-tenue"), "stroke-width": 1 }, lector);
  const puntos = o.series.filter((s) => s.tipo !== "columnas").map((s) =>
    el("circle", { r: 4, fill: s.color, stroke: css("--superficie"), "stroke-width": 2 }, lector));
  const zona = el("rect", { x: m.izquierda, y: 0, width: w, height: alto, fill: "transparent" }, svg);
  const indice = (evento) => {
    const caja = svg.getBoundingClientRect();
    const x = ((evento.clientX - caja.left) / caja.width) * ancho;
    return Math.min(n - 1, Math.max(0, Math.floor((x - m.izquierda) / paso)));
  };
  zona.addEventListener("pointermove", (e) => o.grupo.mostrar(indice(e), e));
  zona.addEventListener("pointerleave", () => o.grupo.ocultar());
  const grafico = {
    marcar(i) {
      if (i == null) { lector.setAttribute("visibility", "hidden"); return; }
      const x = sx(o.x[i]) + paso / 2;
      linea.setAttribute("x1", x); linea.setAttribute("x2", x);
      o.series.filter((s) => s.tipo !== "columnas").forEach((s, k) => {
        const v = s.valores[i];
        puntos[k].setAttribute("visibility", v == null ? "hidden" : "visible");
        if (v != null) { puntos[k].setAttribute("cx", x); puntos[k].setAttribute("cy", sy(v)); }
      });
      lector.setAttribute("visibility", "visible");
    },
  };
  o.grupo.graficos.push(grafico);
}

function recortar(serie, rango) {
  const n = serie.fecha.length;
  const desde = rango === "todo" ? 0 : Math.max(0, n - Math.round(Number(rango) * 52.18));
  const corte = {};
  for (const [k, v] of Object.entries(serie)) corte[k] = Array.isArray(v) && v.length === n ? v.slice(desde) : v;
  corte.x = corte.fecha.map((f) => Date.parse(`${f}T00:00:00Z`));
  return corte;
}

/* ---------- Secciones ---------- */
function encabezado(r) {
  const s = r.semana_actual;
  $("#meta-semana").textContent = `SE ${s.semana} · ${s.ano}`;
  $("#meta-semana").title = `${fmtFecha(s.fecha_inicio)} al ${fmtFecha(s.fecha_fin)}`;
  $("#meta-generado").textContent = new Date(r.generado_utc).toLocaleString("es-PE", { dateStyle: "medium", timeStyle: "short" });
  $("#meta-modelo").textContent = r.modelo.version;
  $("#nota-mapa").textContent = `Semana epidemiológica ${s.semana} de ${s.ano} (${fmtFecha(s.fecha_inicio)} al ${fmtFecha(s.fecha_fin)}), la más reciente que procesó el pipeline. Umbral de alerta: ${fmtPct(r.modelo.umbral)}.`;
}

function kpis(r) {
  const deps = r.departamentos;
  const enAlerta = deps.filter((d) => d.alerta);
  const enBrote = deps.filter((d) => d.brote_actual === 1);
  const casos = deps.reduce((a, d) => a + (d.casos || 0), 0);
  const top = deps[0];
  const lista = (xs) => xs.map((d) => nombre(d.cod_dep, d.departamento)).join(", ") || "Ninguno";
  $("#kpis").innerHTML = [
    ["Departamentos en alerta", `${enAlerta.length}<small> de ${deps.length}</small>`, lista(enAlerta)],
    ["Con brote vigente", `${enBrote.length}<small> de ${deps.length}</small>`, lista(enBrote)],
    ["Casos notificados en la semana", fmtEntero.format(casos), "Suma de los departamentos modelados"],
    ["Mayor probabilidad", fmtPct(top.probabilidad), nombre(top.cod_dep, top.departamento)],
  ].map(([e, v, d]) => `<div class="kpi"><div class="kpi__etiqueta">${e}</div><div class="kpi__valor">${v}</div><div class="kpi__detalle">${escapar(d)}</div></div>`).join("");
}

function mapa(r) {
  const porCod = Object.fromEntries(r.departamentos.map((d) => [d.cod_dep, d]));
  const cont = $("#mosaico");
  cont.innerHTML = "";
  for (const [cod, [abrev, col, fila, nom]] of Object.entries(MOSAICO)) {
    const d = porCod[cod];
    const cuadro = document.createElement(d ? "button" : "div");
    cuadro.style.gridColumn = col + 1;
    cuadro.style.gridRow = fila + 1;
    cuadro.setAttribute("role", "listitem");
    cuadro.className = "cuadro";
    if (d) {
      const rgb = colorProb(d.probabilidad);
      cuadro.type = "button";
      cuadro.dataset.dep = cod;
      cuadro.style.background = `rgb(${rgb.join(",")})`;
      cuadro.style.color = tintaSobre(rgb);
      if (d.alerta) cuadro.classList.add("cuadro--alerta");
      if (cod === estado.dep) cuadro.classList.add("cuadro--activo");
      cuadro.innerHTML = `${d.alerta ? '<span class="cuadro__icono" aria-hidden="true">▲</span>' : ""}<span class="cuadro__cod">${abrev}</span><span class="cuadro__val">${Math.round(d.probabilidad * 100)}%</span>`;
      cuadro.setAttribute("aria-label", `${nom}: probabilidad ${fmtPct(d.probabilidad)}${d.alerta ? ", en alerta" : ""}`);
      cuadro.addEventListener("click", () => seleccionar(cod, true));
      cuadro.addEventListener("pointermove", (e) => mostrarTooltip(
        `<div class="tooltip__titulo">${nom}</div>` +
        filaTip("", "Probabilidad", fmtPct(d.probabilidad, 1)) +
        filaTip("", "Casos en la semana", fmtEntero.format(d.casos)) +
        filaTip("", "Canal endémico", d.canal == null ? "—" : fmtEntero.format(d.canal)) +
        filaTip("", "Estado", [d.alerta ? "Alerta" : "", d.brote_actual ? "Brote vigente" : ""].filter(Boolean).join(" · ") || "Sin alerta"),
        e.clientX, e.clientY));
      cuadro.addEventListener("pointerleave", ocultarTooltip);
    } else {
      cuadro.classList.add("cuadro--sin");
      cuadro.innerHTML = `<span class="cuadro__cod">${abrev}</span>`;
      cuadro.setAttribute("aria-label", `${nom}: sin modelo`);
      cuadro.title = `${nom}: sin modelo (menos de 1 000 casos en el periodo)`;
    }
    cont.appendChild(cuadro);
  }
}

function ranking(r) {
  const umbral = r.modelo.umbral;
  $("#ranking tbody").innerHTML = r.departamentos.map((d) => `
    <tr data-dep="${d.cod_dep}" tabindex="0">
      <td>${escapar(nombre(d.cod_dep, d.departamento))}</td>
      <td><div class="medidor"><div class="medidor__pista"><div class="medidor__relleno" style="width:${(d.probabilidad * 100).toFixed(1)}%"></div>
        <div class="medidor__umbral" style="left:${umbral * 100}%" title="Umbral ${fmtPct(umbral)}"></div></div>
        <span class="medidor__valor">${fmtPct(d.probabilidad)}</span></div></td>
      <td class="num">${fmtEntero.format(d.casos)}</td>
      <td class="num">${d.canal == null ? "—" : fmtEntero.format(d.canal)}</td>
      <td>${d.alerta ? '<span class="pastilla pastilla--alerta">▲ Alerta</span>' : ""}${d.brote_actual ? '<span class="pastilla pastilla--brote">● Brote</span>' : ""}${!d.alerta && !d.brote_actual ? '<span class="tenue">—</span>' : ""}</td>
    </tr>`).join("");
  $("#ranking tbody").querySelectorAll("tr").forEach((tr) => {
    tr.addEventListener("click", () => seleccionar(tr.dataset.dep, true));
    tr.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); seleccionar(tr.dataset.dep, true); } });
  });
}

function selector(r) {
  const opciones = [...r.departamentos].sort((a, b) => nombre(a.cod_dep).localeCompare(nombre(b.cod_dep), "es"));
  const sel = $("#selector-dep");
  sel.innerHTML = opciones.map((d) => `<option value="${d.cod_dep}">${escapar(nombre(d.cod_dep, d.departamento))}</option>`).join("");
  sel.addEventListener("change", () => seleccionar(sel.value, false));
}

async function seleccionar(cod, desplazar) {
  estado.dep = cod;
  $("#selector-dep").value = cod;
  document.querySelectorAll(".cuadro--activo, #ranking tr.activa").forEach((n) => n.classList.remove("cuadro--activo", "activa"));
  document.querySelectorAll(`[data-dep="${cod}"]`).forEach((n) => n.classList.add(n.tagName === "TR" ? "activa" : "cuadro--activo"));
  if (desplazar) $("#t-detalle").scrollIntoView({ behavior: "smooth", block: "start" });
  try {
    if (!estado.cache.has(cod)) estado.cache.set(cod, await leer(`datos/departamentos/${cod}.json`));
    if (estado.dep !== cod) return;
    estado.serie = estado.cache.get(cod);
    detalle();
  } catch (error) {
    $("#g-casos").innerHTML = `<p class="nota">No se pudo leer la serie de este departamento (${escapar(error.message)}).</p>`;
  }
}

function estadisticasDep(s) {
  // Semanas fuera de entrenamiento con etiqueta conocida: lo que se puede evaluar honestamente.
  let evaluadas = 0, alertas = 0, aciertos = 0, falsas = 0, brotes = 0;
  s.ano.forEach((a, i) => {
    if (a <= s.entrenamiento_hasta || s.observado[i] == null || s.prob[i] == null) return;
    evaluadas++;
    brotes += s.observado[i];
    if (s.alerta[i]) { alertas++; if (s.observado[i]) aciertos++; else falsas++; }
  });
  return { evaluadas, alertas, aciertos, falsas, brotes, perdidos: brotes - aciertos };
}

function detalle() {
  const s = estado.serie;
  const e = estadisticasDep(s);
  const desde = s.entrenamiento_hasta + 1;
  const hasta = s.ano[s.ano.length - 1];
  $("#kpis-dep").innerHTML = [
    ["Semanas evaluadas", fmtEntero.format(e.evaluadas), `${desde}–${hasta}, fuera de entrenamiento`],
    ["Semanas previas a brote", fmtEntero.format(e.brotes), "Con brote en las 4 siguientes"],
    ["Alertas acertadas", fmtEntero.format(e.aciertos), e.brotes ? `${fmtPct(e.aciertos / e.brotes)} de esas semanas` : "—"],
    ["Falsas alarmas", fmtEntero.format(e.falsas), e.alertas ? `${fmtPct(e.falsas / e.alertas)} de ${e.alertas} alertas` : "Sin alertas"],
    ["Sin anticipar", fmtEntero.format(e.perdidos), "Semanas previas a brote sin alerta"],
  ].map(([et, v, d]) => `<div class="kpi"><div class="kpi__etiqueta">${et}</div><div class="kpi__valor">${v}</div><div class="kpi__detalle">${d}</div></div>`).join("");
  graficosDetalle();
  tablaDetalle(s);
}

function graficosDetalle() {
  const s = recortar(estado.serie, estado.rango.detalle);
  const nom = nombre(s.cod_dep, s.departamento);
  const grupo = crearGrupo((i) => {
    const estadoSemana = [s.alerta[i] ? "Alerta emitida" : "", s.brote[i] ? "Brote vigente" : ""].filter(Boolean).join(" · ");
    return `<div class="tooltip__titulo">SE ${s.semana[i]} · ${s.ano[i]} <span class="tenue">(${fmtFecha(s.fecha[i], { day: "numeric", month: "short" })})</span></div>` +
      filaTip('<span class="clave-linea clave-linea--s1"></span>', "Casos", fmtEntero.format(s.casos[i])) +
      filaTip('<span class="clave-linea clave-linea--ref"></span>', "Canal endémico", s.canal[i] == null ? "—" : fmtEntero.format(s.canal[i])) +
      filaTip('<span class="clave-linea clave-linea--s2"></span>', "Probabilidad", fmtPct(s.prob[i], 1)) +
      (estadoSemana ? filaTip("", "Estado", estadoSemana) : "") +
      (s.temp[i] != null ? filaTip("", "Temp. · lluvia", `${fmtDec(s.temp[i], 1)} °C · ${fmtEntero.format(s.precip[i])} mm`) : "");
  });
  const banda = { hasta: Date.UTC(s.entrenamiento_hasta + 1, 0, 1), etiqueta: `Años de entrenamiento (hasta ${s.entrenamiento_hasta})` };
  dibujar($("#g-casos"), {
    x: s.x, alto: 230, grupo, banda, descripcion: `Casos semanales de dengue en ${nom} y canal endémico`,
    series: [{ valores: s.casos, color: css("--serie-1"), tipo: "area" }],
    referencias: [{ valores: s.canal, color: css("--referencia"), ancho: 1.5 }],
  });
  dibujar($("#g-prob"), {
    x: s.x, alto: 230, grupo, banda, yMax: 1, formatoY: (v) => `${Math.round(v * 100)} %`,
    descripcion: `Probabilidad de brote estimada para ${nom}`,
    series: [{ valores: s.prob, color: css("--serie-2"), tipo: "linea" }],
    referencias: [{ valor: s.umbral, color: css("--tinta-2"), etiqueta: `Umbral ${fmtPct(s.umbral)}` }],
    franjas: [
      { valores: s.alerta, color: css("--critico"), etiqueta: "Alerta" },
      { valores: s.brote, color: css("--serio"), etiqueta: "Brote" },
    ],
  });
}

function tablaDetalle(s) {
  const n = s.fecha.length;
  const filas = [];
  for (let i = n - 1; i >= Math.max(0, n - 12); i--) {
    filas.push(`<tr><td>SE ${s.semana[i]} · ${s.ano[i]}</td><td>${fmtFecha(s.fecha[i])}</td>
      <td class="num">${fmtEntero.format(s.casos[i])}</td><td class="num">${s.canal[i] == null ? "—" : fmtEntero.format(s.canal[i])}</td>
      <td class="num">${fmtPct(s.prob[i], 1)}</td><td>${s.alerta[i] ? "Sí" : "No"}</td><td>${s.brote[i] ? "Sí" : "No"}</td>
      <td>${s.observado[i] == null ? '<span class="tenue">pendiente</span>' : s.observado[i] ? "Sí" : "No"}</td></tr>`);
  }
  $("#tabla-dep").innerHTML = `<thead><tr><th>Semana</th><th>Inicio</th><th class="num">Casos</th><th class="num">Canal</th>
    <th class="num">Probabilidad</th><th>Alerta</th><th>Brote vigente</th><th>Brote en 4 sem.</th></tr></thead><tbody>${filas.join("")}</tbody>`;
}

function nacional() {
  const r = estado.resumen;
  const s = recortar(r.nacional, estado.rango.nacional);
  const grupo = crearGrupo((i) => `<div class="tooltip__titulo">Semana del ${fmtFecha(s.fecha[i])}</div>` +
    filaTip('<span class="clave-linea clave-linea--s1"></span>', "Casos", fmtEntero.format(s.casos[i])) +
    filaTip('<span class="clave-bloque clave-bloque--alerta"></span>', "En alerta", s.en_alerta[i] == null ? "sin modelo" : `${s.en_alerta[i]} de ${s.evaluados[i]}`) +
    filaTip("", "Con brote vigente", s.en_brote[i] == null ? "—" : s.en_brote[i]));
  dibujar($("#g-nac-casos"), {
    x: s.x, alto: 210, grupo, descripcion: "Casos de dengue notificados por semana en los departamentos modelados",
    series: [{ valores: s.casos, color: css("--serie-1"), tipo: "area" }],
  });
  dibujar($("#g-nac-alerta"), {
    x: s.x, alto: 150, grupo, yMax: r.departamentos.length, formatoY: (v) => fmtEntero.format(v),
    descripcion: "Número de departamentos en alerta por semana",
    series: [{ valores: s.en_alerta, color: css("--critico"), tipo: "area" }],
  });
}

function desempeno(r) {
  const filas = r.desempeno.map((d) => {
    const mo = d.modelo;
    const pe = d.persistencia;
    return `<tr><td class="sin-corte">${d.periodo.replace("-", "–")}</td><td class="sin-corte">${d.subconjunto === "completo" ? "Todas" : "Sin brote vigente"}</td>
      <td class="num">${fmtEntero.format(mo.n)}</td><td class="num">${fmtEntero.format(mo.positivos)}</td>
      <td class="num"><b>${fmtDec(mo.auc, 3)}</b></td><td class="num">${fmtDec(pe.auc, 3)}</td>
      <td class="num">${fmtDec(mo.precision, 3)}</td><td class="num">${fmtDec(mo.recall, 3)}</td><td class="num">${mo.fp == null ? "—" : fmtEntero.format(mo.fp)}</td></tr>`;
  }).join("");
  $("#tabla-desempeno").innerHTML = `<thead><tr><th>Año</th><th>Semanas</th><th class="num">n</th><th class="num">Previas a brote</th>
    <th class="num">AUC modelo</th><th class="num">AUC persistencia</th><th class="num">Precisión</th><th class="num">Detección</th><th class="num">Falsas alarmas</th></tr></thead>
    <tbody>${filas || '<tr><td colspan="9" class="tenue">Aún no hay semanas cerradas fuera de entrenamiento.</td></tr>'}</tbody>`;
  const anios = [...new Set(r.desempeno.map((d) => d.periodo).filter((p) => !p.includes("-")))];
  $("#nota-desempeno").textContent = `Semanas que el modelo nunca vio al entrenar (${anios.join(" y ") || "—"}). Entrenado con ${r.modelo.entrenamiento.desde}–${r.modelo.entrenamiento.hasta}; umbral ${fmtDec(r.modelo.umbral, 2)}.`;

  const grupos = { completo: "Todas las semanas", sin_brote_actual: "Sin brote vigente" };
  let cuerpo = "";
  for (const [clave, titulo] of Object.entries(grupos)) {
    const sel = r.validacion.filter((v) => v.subconjunto === clave);
    if (!sel.length) continue;
    cuerpo += `<tr class="grupo"><td colspan="5">${titulo} · validación ${escapar(sel[0].anios_validacion || "")}</td></tr>`;
    cuerpo += sel.map((v) => `<tr><td>${v.elegido ? '<span class="estrella" title="Modelo elegido">★</span> ' : ""}${escapar(NOMBRES_MODELO[v.modelo] || v.modelo)}</td>
      <td class="num">${fmtDec(v.auc, 3)}</td><td class="num">${fmtDec(v.precision_promedio, 3)}</td>
      <td class="num">${fmtDec(v.precision, 3)}</td><td class="num">${fmtDec(v.recall, 3)}</td></tr>`).join("");
  }
  $("#tabla-validacion").innerHTML = `<thead><tr><th>Modelo</th><th class="num">AUC</th><th class="num">Precisión prom.</th><th class="num">Precisión</th><th class="num">Detección</th></tr></thead>
    <tbody>${cuerpo || '<tr><td colspan="5" class="tenue">Sin métricas de validación.</td></tr>'}</tbody>`;
}

function cargas(r) {
  const rango = (a) => (!a.length ? "—" : a.length === 1 ? a[0] : `${a[0]}–${a[a.length - 1]}`);
  $("#tabla-cargas").innerHTML = `<thead><tr><th>Fecha de carga</th><th>Fuentes</th><th>Años afectados</th><th class="num">Filas Gold</th><th>Procesada</th></tr></thead><tbody>` +
    (r.cargas.map((c) => `<tr><td>${c.fecha_carga}</td><td>${c.fuentes.map((f) => (f === "dengue" ? "MINSA" : f === "clima" ? "NASA POWER" : f)).join(" + ")}</td>
      <td>${rango(c.anios)}</td><td class="num">${fmtEntero.format(c.filas_gold)}</td><td>${c.procesada_utc ? fmtFecha(c.procesada_utc) : "—"}</td></tr>`).join("") ||
      '<tr><td colspan="5" class="tenue">Sin manifiesto de cargas.</td></tr>') + "</tbody>";
}

/* ---------- Controles de periodo ---------- */
function controlesRango() {
  document.querySelectorAll(".segmentado[data-rango]").forEach((grupo) => {
    const clave = grupo.dataset.rango;
    const marcar = () => grupo.querySelectorAll("button").forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.valor === estado.rango[clave])));
    marcar();
    grupo.addEventListener("click", (e) => {
      const b = e.target.closest("button");
      if (!b) return;
      estado.rango[clave] = b.dataset.valor;
      marcar();
      if (clave === "detalle" && estado.serie) graficosDetalle();
      if (clave === "nacional") nacional();
    });
  });
}

function redibujar() {
  if (!estado.resumen) return;
  if (estado.serie) graficosDetalle();
  nacional();
}

async function iniciar() {
  controlesRango();
  try {
    estado.resumen = await leer("datos/resumen.json");
  } catch (error) {
    const caja = $("#error");
    caja.hidden = false;
    caja.innerHTML = `<b>Todavía no hay datos publicados.</b> La web lee <code>datos/resumen.json</code>, que escribe
      <code>paso_06_web</code> al final de cada corrida del pipeline. Detalle: ${escapar(error.message)}`;
    $("#kpis").innerHTML = "";
    return;
  }
  const r = estado.resumen;
  encabezado(r);
  kpis(r);
  mapa(r);
  ranking(r);
  selector(r);
  desempeno(r);
  cargas(r);
  nacional();
  await seleccionar(r.departamentos[0].cod_dep, false);

  let espera;
  let anchoPrevio = $("#contenido").clientWidth;
  new ResizeObserver(() => {
    const ancho = $("#contenido").clientWidth;
    if (ancho === anchoPrevio) return;  // solo el ancho cambia la geometría de los gráficos
    anchoPrevio = ancho;
    clearTimeout(espera);
    espera = setTimeout(redibujar, 120);
  }).observe($("#contenido"));
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { mapa(r); redibujar(); });
}

iniciar();
