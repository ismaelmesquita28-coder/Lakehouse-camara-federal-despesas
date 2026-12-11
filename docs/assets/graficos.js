// Gráficos dos relatórios: SVG gerado no navegador, sem bibliotecas externas.
// Cada página traz os dados em <script type="application/json" id="dados">.
"use strict";

const SVGNS = "http://www.w3.org/2000/svg";

const fmt = {
  brl: v => v.toLocaleString("pt-BR", { style: "currency", currency: "BRL" }),
  brl0: v => v.toLocaleString("pt-BR", { style: "currency", currency: "BRL", maximumFractionDigits: 0 }),
  brlCompacto: v => {
    const a = Math.abs(v);
    if (a >= 1e6) return "R$ " + (v / 1e6).toLocaleString("pt-BR", { maximumFractionDigits: 1, minimumFractionDigits: 1 }) + " mi";
    if (a >= 1e3) return "R$ " + (v / 1e3).toLocaleString("pt-BR", { maximumFractionDigits: 1, minimumFractionDigits: 1 }) + " mil";
    return fmt.brl0(v);
  },
  int: v => Math.round(v).toLocaleString("pt-BR"),
  pct: v => v.toLocaleString("pt-BR", { maximumFractionDigits: 1, minimumFractionDigits: 1 }) + "%",
  texto: v => String(v),
};

function el(tag, attrs, pai) {
  const e = document.createElementNS(SVGNS, tag);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  if (pai) pai.appendChild(e);
  return e;
}

// ---------- dica (tooltip)
const dica = document.createElement("div");
dica.className = "dica";
dica.setAttribute("role", "tooltip");
document.addEventListener("DOMContentLoaded", () => document.body.appendChild(dica));

function mostrarDica(evento, titulo, linhas) {
  dica.replaceChildren();
  const t = document.createElement("div");
  t.className = "dica-titulo";
  t.textContent = titulo;
  dica.appendChild(t);
  for (const [valor, nome] of linhas) {
    const l = document.createElement("div");
    l.className = "dica-linha";
    const b = document.createElement("strong");
    b.textContent = valor;
    const s = document.createElement("span");
    s.textContent = nome;
    l.append(b, s);
    dica.appendChild(l);
  }
  dica.style.display = "block";
  let x, y;
  if (evento.clientX !== undefined && evento.type !== "focus") {
    x = evento.clientX; y = evento.clientY;
  } else {
    const r = evento.target.getBoundingClientRect();
    x = r.left + r.width / 2; y = r.top;
  }
  const w = dica.offsetWidth, h = dica.offsetHeight;
  dica.style.left = Math.min(window.innerWidth - w - 8, Math.max(8, x + 14)) + "px";
  dica.style.top = Math.max(8, y - h - 12) + "px";
}
function esconderDica() { dica.style.display = "none"; }

// ---------- medida de texto
const _canvas = document.createElement("canvas").getContext("2d");
function larguraTexto(texto, tamanho) {
  _canvas.font = `${tamanho}px system-ui, -apple-system, "Segoe UI", sans-serif`;
  return _canvas.measureText(texto).width;
}
function cortar(texto, max, tamanho) {
  if (larguraTexto(texto, tamanho) <= max) return texto;
  let t = texto;
  while (t.length > 1 && larguraTexto(t + "…", tamanho) > max) t = t.slice(0, -1);
  return t.trimEnd() + "…";
}

// caminho de barra com ponta arredondada (4px) e base reta
function caminhoBarraH(x0, y, comp, alt, r) {
  r = Math.min(r, comp, alt / 2);
  const x1 = x0 + comp;
  return `M${x0},${y}H${x1 - r}Q${x1},${y} ${x1},${y + r}V${y + alt - r}Q${x1},${y + alt} ${x1 - r},${y + alt}H${x0}Z`;
}
function caminhoColuna(x, yBase, larg, alt, r) {
  r = Math.min(r, alt, larg / 2);
  const yt = yBase - alt;
  return `M${x},${yBase}V${yt + r}Q${x},${yt} ${x + r},${yt}H${x + larg - r}Q${x + larg},${yt} ${x + larg},${yt + r}V${yBase}Z`;
}

function passoLimpo(max, alvo) {
  const bruto = max / alvo;
  const mag = Math.pow(10, Math.floor(Math.log10(bruto)));
  const n = bruto / mag;
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * mag;
}

// ---------- barras horizontais (ranking)
// itens: [{rotulo, valor, dica: [[valor, nome], ...]}]
function barrasH(alvo, itens, op) {
  op = Object.assign({ formato: fmt.brlCompacto, rotuloMax: 260, referencia: null, descricao: "" }, op);
  function tracar() {
    alvo.replaceChildren();
    const W = Math.max(320, alvo.clientWidth);
    const linha = 28, esp = 16, topo = op.referencia ? 26 : 6;
    const rotW = Math.min(op.rotuloMax, Math.max(...itens.map(i => larguraTexto(i.rotulo, 13))) + 12, W * 0.42);
    const valW = Math.max(...itens.map(i => larguraTexto(op.formato(i.valor), 12))) + 10;
    const x0 = rotW, plotW = W - rotW - valW - 4;
    const H = topo + itens.length * linha + 8;
    const max = Math.max(...itens.map(i => i.valor), op.referencia ? op.referencia.valor : 0);
    const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, width: W, height: H, role: "img", "aria-label": op.descricao }, alvo);
    el("line", { x1: x0, x2: x0, y1: topo - 4, y2: H - 4, class: "eixo" }, svg);
    if (op.referencia) {
      const xr = x0 + op.referencia.valor / max * plotW;
      el("line", { x1: xr, x2: xr, y1: topo - 6, y2: H - 4, class: "referencia" }, svg);
      const t = el("text", { x: xr, y: 12, class: "referencia-texto", "text-anchor": xr > W * 0.6 ? "end" : "start" }, svg);
      t.textContent = `${op.referencia.rotulo}: ${op.formato(op.referencia.valor)}`;
    }
    itens.forEach((it, i) => {
      const y = topo + i * linha;
      const comp = Math.max(0, it.valor / max * plotW);
      const g = el("g", { class: "marca", tabindex: 0, "aria-label": `${it.rotulo}: ${op.formato(it.valor)}` }, svg);
      el("rect", { x: 0, y, width: W, height: linha, class: "alvo" }, g);
      const t = el("text", { x: x0 - 8, y: y + linha / 2, class: "rotulo", "text-anchor": "end", "dominant-baseline": "central" }, g);
      t.textContent = cortar(it.rotulo, rotW - 12, 13);
      el("path", { d: caminhoBarraH(x0, y + (linha - esp) / 2, comp, esp, 4), class: "barra" }, g);
      const v = el("text", { x: x0 + comp + 6, y: y + linha / 2, class: "valor", "dominant-baseline": "central" }, g);
      v.textContent = op.formato(it.valor);
      const linhas = it.dica || [[op.formato(it.valor), ""]];
      g.addEventListener("pointermove", e => mostrarDica(e, it.rotulo, linhas));
      g.addEventListener("pointerleave", esconderDica);
      g.addEventListener("focus", e => mostrarDica(e, it.rotulo, linhas));
      g.addEventListener("blur", esconderDica);
    });
  }
  tracar();
  new ResizeObserver(() => tracar()).observe(alvo);
}

// ---------- colunas (série no tempo)
function colunas(alvo, itens, op) {
  op = Object.assign({ formato: fmt.brlCompacto, formatoEixo: fmt.brlCompacto, referencia: null, descricao: "", destaque: [] }, op);
  function tracar() {
    alvo.replaceChildren();
    const W = Math.max(320, alvo.clientWidth), H = 300;
    const maxV = Math.max(...itens.map(i => i.valor), op.referencia ? op.referencia.valor : 0);
    const passo = passoLimpo(maxV, 4), max = Math.ceil(maxV / passo) * passo;
    const tiques = [];
    for (let v = 0; v <= max + 1e-9; v += passo) tiques.push(v);
    const esq = Math.max(...tiques.map(v => larguraTexto(op.formatoEixo(v), 12))) + 14, dir = 12, topo = 24, base = 28;
    const plotW = W - esq - dir, plotH = H - topo - base;
    const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, width: W, height: H, role: "img", "aria-label": op.descricao }, alvo);
    for (const v of tiques) {
      const y = topo + plotH - v / max * plotH;
      el("line", { x1: esq, x2: W - dir, y1: y, y2: y, class: v === 0 ? "eixo" : "grade" }, svg);
      const t = el("text", { x: esq - 8, y, class: "tique", "text-anchor": "end", "dominant-baseline": "central" }, svg);
      t.textContent = op.formatoEixo(v);
    }
    const banda = plotW / itens.length, larg = Math.min(24, banda * 0.6);
    itens.forEach((it, i) => {
      const xc = esq + banda * i + banda / 2;
      const alt = it.valor / max * plotH;
      const g = el("g", { class: "marca", tabindex: 0, "aria-label": `${it.rotulo}: ${op.formato(it.valor)}` }, svg);
      el("rect", { x: esq + banda * i, y: topo, width: banda, height: plotH + base, class: "alvo" }, g);
      el("path", { d: caminhoColuna(xc - larg / 2, topo + plotH, larg, alt, 4), class: "barra" }, g);
      const t = el("text", { x: xc, y: H - 8, class: "tique", "text-anchor": "middle" }, g);
      t.textContent = it.rotulo;
      if (op.destaque.includes(i) && larguraTexto(op.formato(it.valor), 12) <= banda * 1.8) {
        const v = el("text", { x: xc, y: topo + plotH - alt - 6, class: "valor", "text-anchor": "middle" }, g);
        v.textContent = op.formato(it.valor);
      }
      const linhas = it.dica || [[op.formato(it.valor), ""]];
      g.addEventListener("pointermove", e => mostrarDica(e, it.rotuloLongo || it.rotulo, linhas));
      g.addEventListener("pointerleave", esconderDica);
      g.addEventListener("focus", e => mostrarDica(e, it.rotuloLongo || it.rotulo, linhas));
      g.addEventListener("blur", esconderDica);
    });
    if (op.referencia) {
      const yr = topo + plotH - op.referencia.valor / max * plotH;
      el("line", { x1: esq, x2: W - dir, y1: yr, y2: yr, class: "referencia" }, svg);
      const t = el("text", { x: esq + 6, y: yr - 6, class: "referencia-texto", "text-anchor": "start" }, svg);
      t.textContent = `${op.referencia.rotulo}: ${op.formato(op.referencia.valor)}`;
    }
  }
  tracar();
  new ResizeObserver(() => tracar()).observe(alvo);
}

// ---------- tabela com ordenação por coluna
// colunasDef: [{titulo, campo, formato, numero}]
function tabela(alvo, colunasDef, linhas) {
  let ordem = null, asc = true;
  const t = document.createElement("table");
  const cab = t.createTHead().insertRow();
  const corpo = t.createTBody();
  colunasDef.forEach((c, i) => {
    const th = document.createElement("th");
    const b = document.createElement("button");
    b.type = "button";
    b.textContent = c.titulo;
    b.addEventListener("click", () => {
      asc = ordem === i ? !asc : !c.numero;
      ordem = i;
      preencher();
    });
    th.appendChild(b);
    if (c.numero) th.className = "n";
    cab.appendChild(th);
  });
  function preencher() {
    let ls = linhas.slice();
    if (ordem !== null) {
      const c = colunasDef[ordem];
      ls.sort((a, b) => {
        const x = a[c.campo], y = b[c.campo];
        const r = typeof x === "number" ? x - y : String(x).localeCompare(String(y), "pt-BR");
        return asc ? r : -r;
      });
    }
    corpo.replaceChildren();
    for (const l of ls) {
      const tr = corpo.insertRow();
      for (const c of colunasDef) {
        const td = tr.insertCell();
        td.textContent = (c.formato || fmt.texto)(l[c.campo]);
        if (c.numero) td.className = "n";
      }
    }
  }
  preencher();
  alvo.replaceChildren(t);
}

function dados() { return JSON.parse(document.getElementById("dados").textContent); }
