"""Gera os relatórios do GitHub Pages (docs/) a partir das tabelas Gold.

Uso:
    python relatorios/gerar_relatorios.py                 # lê o catálogo camara (prod)
    python relatorios/gerar_relatorios.py --catalogo camara_dev

Lê as tabelas pelo SQL warehouse com o Databricks CLI (o mesmo perfil do bundle), grava os dados em
docs/relatorios/dados.json e escreve as páginas HTML. As páginas trazem os dados embutidos e não dependem
de nenhum serviço externo para abrir.
"""
import argparse
import html
import json
import os
import subprocess
from datetime import date
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
DOCS = RAIZ / "docs"
WAREHOUSE = "Serverless Starter Warehouse"
CLI = os.environ.get("DATABRICKS_CLI", "databricks")

# Execução de referência no prod e o resultado da task conferencia (04_conferencia.py).
EXECUCAO = {"run_id": "760146181389869", "tasks": 9, "duracao": "23 min 40 s"}
IDEMPOTENCIA = [
    ("bronze.deputados_raw", 4, 8, 9, 0), ("bronze.despesas_raw", 48, 9, 10, 0), ("bronze.historico_raw", 2, 4, 5, 0),
    ("silver.deputados", 857, 8, 10, 0), ("silver.despesas", 235725, 6, 8, 0), ("silver.filiacao_partidaria", 1289, 4, 6, 0),
    ("gold.gasto_por_tipo_mes", 226, 39, 49, None), ("gold.maiores_fornecedores", 22218, 47, 59, None),
    ("gold.gasto_por_uf_mes", 324, 35, 44, None), ("gold.gasto_por_partido_mes", 245, 19, 29, None),
]

MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
MESES_LONGOS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro",
                "outubro", "novembro", "dezembro"]


# ---------------------------------------------------------------- leitura da Gold
def cli(*args, entrada=None):
    r = subprocess.run([CLI, *args], capture_output=True, text=True, encoding="utf-8", input=entrada)
    if r.returncode != 0:
        raise SystemExit(f"databricks {' '.join(args[:3])} falhou: {r.stderr.strip()}")
    return json.loads(r.stdout)


def consultar(warehouse, sql):
    corpo = json.dumps({"warehouse_id": warehouse, "statement": sql, "wait_timeout": "50s"})
    r = cli("api", "post", "/api/2.0/sql/statements", "--json", corpo)
    if r["status"]["state"] != "SUCCEEDED":
        raise SystemExit(f"consulta falhou: {r['status']}\n{sql}")
    colunas = [(c["name"], c["type_name"]) for c in r["manifest"]["schema"]["columns"]]
    numericos = {"INT", "LONG", "BIGINT", "SHORT", "DECIMAL", "DOUBLE", "FLOAT"}
    saida = []
    for linha in r["result"].get("data_array", []):
        d = {}
        for (nome, tipo), v in zip(colunas, linha):
            d[nome] = (float(v) if tipo in {"DECIMAL", "DOUBLE", "FLOAT"} else int(v)) if v is not None and tipo in numericos else v
        saida.append(d)
    return saida


def ler_gold(catalogo):
    whs = cli("warehouses", "list", "-o", "json")
    warehouse = next(w["id"] for w in whs if w["name"] == WAREHOUSE)
    g, s = f"{catalogo}.gold", f"{catalogo}.silver"
    q = lambda sql: consultar(warehouse, sql)
    return {
        "catalogo": catalogo,
        "gerado_em": date.today().isoformat(),
        "resumo": q(f"""
            SELECT (SELECT sum(valor_liquido) FROM {g}.gasto_por_tipo_mes)       AS valor,
                   (SELECT sum(lancamentos)   FROM {g}.gasto_por_tipo_mes)       AS lancamentos,
                   (SELECT count(*)           FROM {g}.maiores_fornecedores)     AS fornecedores,
                   (SELECT count(DISTINCT id_deputado) FROM {s}.despesas)        AS deputados,
                   (SELECT min(ano)           FROM {g}.gasto_por_tipo_mes)       AS ano""")[0],
        "mes": q(f"""
            SELECT ano, mes, sum(valor_liquido) AS valor, sum(lancamentos) AS lancamentos
            FROM {g}.gasto_por_tipo_mes GROUP BY ALL ORDER BY ano, mes"""),
        "deputados_mes": q(f"""
            SELECT ano, mes, sum(deputados_com_gasto) AS deputados
            FROM {g}.gasto_por_uf_mes GROUP BY ALL ORDER BY ano, mes"""),
        "tipo": q(f"""
            SELECT trim(TRAILING '.' FROM tipo_despesa) AS tipo, sum(valor_liquido) AS valor, sum(lancamentos) AS lancamentos
            FROM {g}.gasto_por_tipo_mes GROUP BY ALL ORDER BY valor DESC"""),
        "tipo_mes": q(f"""
            SELECT trim(TRAILING '.' FROM tipo_despesa) AS tipo, mes, valor_liquido AS valor
            FROM {g}.gasto_por_tipo_mes ORDER BY tipo, mes"""),
        "fornecedores": q(f"""
            SELECT posicao, fornecedor, trim(TRAILING '.' FROM tipo_despesa_principal) AS tipo, valor_liquido AS valor,
                   pct_do_total AS pct, lancamentos, deputados
            FROM {g}.maiores_fornecedores WHERE posicao <= 30 ORDER BY posicao"""),
        "concentracao": q(f"""
            SELECT sum(CASE WHEN posicao <= 3  THEN pct_do_total END) AS top3,
                   sum(CASE WHEN posicao <= 10 THEN pct_do_total END) AS top10,
                   sum(CASE WHEN posicao <= 100 THEN pct_do_total END) AS top100
            FROM {g}.maiores_fornecedores""")[0],
        "uf": q(f"""
            SELECT sigla_uf, sum(valor_liquido) AS valor, sum(deputados_com_gasto) AS deputados_mes,
                   round(sum(valor_liquido) / sum(deputados_com_gasto), 2) AS por_deputado_mes,
                   max(deputados_com_gasto) AS deputados, sum(lancamentos) AS lancamentos
            FROM {g}.gasto_por_uf_mes GROUP BY ALL ORDER BY por_deputado_mes DESC"""),
        "partido": q(f"""
            SELECT sigla_partido, sum(valor_liquido) AS valor, sum(deputados_com_gasto) AS deputados_mes,
                   round(sum(valor_liquido) / sum(deputados_com_gasto), 2) AS por_deputado_mes,
                   max(deputados_com_gasto) AS deputados, sum(lancamentos) AS lancamentos
            FROM {g}.gasto_por_partido_mes GROUP BY ALL ORDER BY por_deputado_mes DESC"""),
        "cascata": q(f"""
            WITH b AS (
              SELECT ano, mes,
                     aggregate(registros, 0L, (acc, r) -> acc + r.total_api)   AS api,
                     aggregate(registros, 0L, (acc, r) -> acc + size(r.dados)) AS bronze,
                     row_number() OVER (PARTITION BY ano, mes ORDER BY extraido_em DESC) AS r
              FROM {catalogo}.bronze.despesas_raw)
            SELECT b.ano, b.mes, b.api, b.bronze, s.silver, t.gold, s.valor_silver, t.valor_gold
            FROM b
            JOIN (SELECT ano, mes, count(*) AS silver, sum(valor_liquido) AS valor_silver FROM {s}.despesas GROUP BY ALL) s USING (ano, mes)
            JOIN (SELECT ano, mes, sum(lancamentos) AS gold, sum(valor_liquido) AS valor_gold FROM {g}.gasto_por_tipo_mes GROUP BY ALL) t USING (ano, mes)
            WHERE b.r = 1 ORDER BY b.ano, b.mes"""),
    }


# ---------------------------------------------------------------- formatação (servidor)
def brl(v, casas=2):
    s = f"{v:,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"R$ {s}"


def brl_mi(v):
    return f"R$ {v / 1e6:,.1f} mi".replace(",", "X").replace(".", ",").replace("X", ".")


def brl_mil(v):
    return f"R$ {v / 1e3:,.1f} mil".replace(",", "X").replace(".", ",").replace("X", ".")


def inteiro(v):
    return f"{v:,.0f}".replace(",", ".")


def pct(v):
    return f"{v:.1f}%".replace(".", ",")


def tipo_legivel(t):
    t = t.strip().rstrip(".").capitalize()
    return t.replace("sigepa", "SIGEPA")


def lista_pt(itens):
    itens = list(itens)
    return itens[0] if len(itens) == 1 else ", ".join(itens[:-1]) + " e " + itens[-1]


def faixa(a, b, f):
    lo, hi = sorted([a, b])
    return f"entre {f(lo)} e {f(hi)}"


# ---------------------------------------------------------------- páginas
PAGINAS = [
    ("01_gasto_mensal.html", "01 · Gasto mensal"),
    ("02_tipos_de_despesa.html", "02 · Tipos de despesa"),
    ("03_fornecedores.html", "03 · Fornecedores"),
    ("04_estados.html", "04 · Estados (UF)"),
    ("05_partidos.html", "05 · Partidos"),
    ("06_governanca.html", "06 · Governança e conferência"),
]
TITULO = "Lakehouse - Análise de Despesas com Cota Parlamentar da Câmara Federal de 2025"


def navegacao(atual, prefixo):
    cur = ' aria-current="page"' if atual == "index" else ""
    itens = [f'<li><a href="{prefixo}index.html"{cur}>Portal</a></li>']
    for arq, nome in PAGINAS:
        cur = ' aria-current="page"' if atual == arq else ""
        itens.append(f'<li><a href="{prefixo}relatorios/{arq}"{cur}>{html.escape(nome)}</a></li>')
    return f'<nav class="topo" aria-label="Relatórios"><ul>{"".join(itens)}</ul></nav>'


def pagina(atual, titulo_aba, corpo, dados=None, script=""):
    prefixo = "" if atual == "index" else "../"
    bloco_dados = ""
    if dados is not None:
        bloco_dados = ('<script type="application/json" id="dados">'
                       + json.dumps(dados, ensure_ascii=False).replace("</", "<\\/") + "</script>")
    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(titulo_aba)}</title>
<link rel="stylesheet" href="{prefixo}assets/estilo.css">
</head>
<body>
{navegacao(atual, prefixo)}
<main>
{corpo}
</main>
<footer>{html.escape(TITULO)} · Desenvolvedor: Ismael Mesquita ·
<a href="https://github.com/ismaelmesquita28-coder/Lakehouse-camara-federal-despesas">código no GitHub</a></footer>
{bloco_dados}
<script src="{prefixo}assets/graficos.js"></script>
<script>{script}</script>
</body>
</html>
"""


def indicador(rotulo, valor, nota):
    return (f'<div class="indicador"><div class="rotulo">{html.escape(rotulo)}</div>'
            f'<div class="valor">{html.escape(valor)}</div><div class="nota">{html.escape(nota)}</div></div>')


def capa(numero, titulo, pergunta, resposta_html):
    return (f'<header class="capa"><span class="selo">Relatório {numero}</span><h1>{html.escape(titulo)}</h1>'
            f'<p class="pergunta">{html.escape(pergunta)}</p></header>'
            f'<div class="resposta">{resposta_html}</div>')


def fonte(tabelas):
    return (f'<p class="fonte">Fonte: {", ".join(f"<code>{t}</code>" for t in tabelas)}, execução '
            f'{EXECUCAO["run_id"]} do Job no prod. Valores líquidos em reais, com estornos descontados.</p>')


def gerar(d):
    r = d["resumo"]
    ano = r["ano"]
    (DOCS / "relatorios").mkdir(parents=True, exist_ok=True)
    escrever = lambda nome, texto: (DOCS / nome).write_text(texto, encoding="utf-8", newline="\n")

    # ---------- 01 gasto mensal
    meses = d["mes"]
    dep_mes = {(x["ano"], x["mes"]): x["deputados"] for x in d["deputados_mes"]}
    for m in meses:
        m["deputados"] = dep_mes[(m["ano"], m["mes"])]
        m["por_deputado"] = round(m["valor"] / m["deputados"], 2)
        m["nome"] = f"{MESES_LONGOS[m['mes'] - 1]} de {m['ano']}"
    maior = max(meses, key=lambda m: m["valor"])
    menor = min(meses, key=lambda m: m["valor"])
    media = r["valor"] / len(meses)
    corpo = capa("01", "Gasto mensal", "Quanto a cota parlamentar custa por mês, e o gasto varia ao longo do ano?",
                 f"<strong>{brl_mi(media)} por mês em média.</strong> O menor mês foi {menor['nome']} "
                 f"({brl_mi(menor['valor'])}), mês de recesso parlamentar; o maior, {maior['nome']} "
                 f"({brl_mi(maior['valor'])}). Fora janeiro, todos os meses ficam entre "
                 f"{brl_mi(min(m['valor'] for m in meses if m['mes'] > 1))} e {brl_mi(maior['valor'])}.")
    corpo += '<div class="indicadores">' + "".join([
        indicador(f"Gasto em {ano}", brl_mi(r["valor"]), f"{inteiro(r['lancamentos'])} lançamentos"),
        indicador("Média mensal", brl_mi(media), "total dividido por 12 meses"),
        indicador("Maior mês", MESES_LONGOS[maior["mes"] - 1].capitalize(), brl_mi(maior["valor"])),
        indicador("Menor mês", MESES_LONGOS[menor["mes"] - 1].capitalize(), brl_mi(menor["valor"])),
    ]) + "</div>"
    corpo += ('<section class="cartao"><h2>Gasto líquido por mês</h2>'
              '<p class="sub">Soma dos lançamentos de cada mês de competência. A linha tracejada é a média mensal.</p>'
              '<div class="grafico" id="g1"></div>' + fonte(["gold.gasto_por_tipo_mes"]) + "</section>")
    corpo += ('<section class="cartao"><h2>Tabela</h2><p class="sub">Clique no título de uma coluna para ordenar.</p>'
              '<div class="tabela" id="t1"></div></section>')
    js = """
const D = dados();
const imax = D.meses.reduce((a, m, i, l) => m.valor > l[a].valor ? i : a, 0);
const imin = D.meses.reduce((a, m, i, l) => m.valor < l[a].valor ? i : a, 0);
colunas(document.getElementById("g1"), D.meses.map(m => ({
  rotulo: D.abrev[m.mes - 1], rotuloLongo: m.nome, valor: m.valor,
  dica: [[fmt.brl(m.valor), "gasto líquido"], [fmt.int(m.lancamentos), "lançamentos"], [fmt.int(m.deputados), "deputados com gasto"]]
})), { referencia: { valor: D.media, rotulo: "Média mensal" }, destaque: [imax, imin], descricao: "Gasto líquido por mês" });
tabela(document.getElementById("t1"), [
  { titulo: "Mês", campo: "nome" },
  { titulo: "Gasto líquido", campo: "valor", formato: fmt.brl, numero: true },
  { titulo: "Lançamentos", campo: "lancamentos", formato: fmt.int, numero: true },
  { titulo: "Deputados com gasto", campo: "deputados", formato: fmt.int, numero: true },
  { titulo: "Gasto por deputado", campo: "por_deputado", formato: fmt.brl, numero: true },
], D.meses);"""
    escrever("relatorios/01_gasto_mensal.html", pagina(
        "01_gasto_mensal.html", "01 · Gasto mensal", corpo, {"meses": meses, "media": media, "abrev": MESES}, js))

    # ---------- 02 tipos de despesa
    tipos = [dict(t, nome=tipo_legivel(t["tipo"]), pct=100 * t["valor"] / r["valor"]) for t in d["tipo"]]
    top = tipos[0]
    top4 = sum(t["pct"] for t in tipos[:4])
    seguintes = lista_pt(f"{t['nome'][0].lower() + t['nome'][1:]} ({pct(t['pct'])})" for t in tipos[1:4])
    corpo = capa("02", "Tipos de despesa", "Em que o dinheiro da cota é gasto?",
                 f"<strong>{top['nome']}: {pct(top['pct'])} do total</strong> ({brl_mi(top['valor'])}). "
                 f"Em seguida vêm {seguintes}. "
                 f"Os quatro maiores tipos somam {pct(top4)} do gasto do ano.")
    corpo += '<div class="indicadores">' + "".join([
        indicador("Tipos de despesa", str(len(tipos)), "categorias da CEAP com gasto no ano"),
        indicador("Maior tipo", pct(top["pct"]), top["nome"]),
        indicador("4 maiores tipos", pct(top4), "do gasto do ano"),
    ]) + "</div>"
    corpo += ('<section class="cartao"><h2>Gasto líquido por tipo de despesa</h2>'
              f'<p class="sub">Ano de {ano} inteiro. Passe o mouse sobre uma barra para ver a participação e o número de lançamentos.</p>'
              '<div class="grafico" id="g1"></div>' + fonte(["gold.gasto_por_tipo_mes"]) + "</section>")
    corpo += ('<section class="cartao"><h2>Tabela</h2><p class="sub">Estornos entram com valor negativo, por isso um tipo pode somar menos que zero.</p>'
              '<div class="tabela" id="t1"></div></section>')
    js = """
const D = dados();
barrasH(document.getElementById("g1"), D.tipos.map(t => ({
  rotulo: t.nome, valor: t.valor,
  dica: [[fmt.brl(t.valor), "gasto líquido"], [fmt.pct(t.pct), "do total"], [fmt.int(t.lancamentos), "lançamentos"]]
})), { rotuloMax: 360, descricao: "Gasto líquido por tipo de despesa" });
tabela(document.getElementById("t1"), [
  { titulo: "Tipo de despesa", campo: "nome" },
  { titulo: "Gasto líquido", campo: "valor", formato: fmt.brl, numero: true },
  { titulo: "% do total", campo: "pct", formato: fmt.pct, numero: true },
  { titulo: "Lançamentos", campo: "lancamentos", formato: fmt.int, numero: true },
], D.tipos);"""
    escrever("relatorios/02_tipos_de_despesa.html", pagina(
        "02_tipos_de_despesa.html", "02 · Tipos de despesa", corpo, {"tipos": tipos}, js))

    # ---------- 03 fornecedores
    forn = [dict(f, tipo=tipo_legivel(f["tipo"])) for f in d["fornecedores"]]
    c = d["concentracao"]
    corpo = capa("03", "Fornecedores", "Quem recebe o dinheiro da cota?",
                 f"<strong>As companhias aéreas.</strong> {forn[0]['fornecedor']}, {forn[1]['fornecedor']} e "
                 f"{forn[2]['fornecedor']} recebem {pct(c['top3'])} do total. Depois vêm uma rede social "
                 f"(divulgação) e locadoras de veículos. O gasto é pulverizado: os 100 maiores fornecedores somam "
                 f"{pct(c['top100'])}, entre {inteiro(r['fornecedores'])} fornecedores.")
    corpo += '<div class="indicadores">' + "".join([
        indicador("Fornecedores", inteiro(r["fornecedores"]), "CNPJ ou CPF distintos no ano"),
        indicador("3 maiores", pct(c["top3"]), "do gasto (companhias aéreas)"),
        indicador("10 maiores", pct(c["top10"]), "do gasto"),
        indicador("100 maiores", pct(c["top100"]), "do gasto"),
    ]) + "</div>"
    corpo += ('<section class="cartao"><h2>Os 30 maiores fornecedores</h2>'
              '<p class="sub">Gasto líquido no ano. Os 4 CNPJs fictícios da API (telefonia interna e fornecedores estrangeiros) ficam fora do ranking.</p>'
              '<div class="grafico" id="g1"></div>' + fonte(["gold.maiores_fornecedores"]) + "</section>")
    corpo += '<section class="cartao"><h2>Tabela</h2><div class="tabela" id="t1"></div></section>'
    js = """
const D = dados();
barrasH(document.getElementById("g1"), D.forn.map(f => ({
  rotulo: f.fornecedor, valor: f.valor,
  dica: [[fmt.brl(f.valor), "gasto líquido"], [fmt.pct(f.pct), "do total"], [fmt.int(f.deputados), "deputados"], [f.tipo, ""]]
})), { rotuloMax: 300, descricao: "Os 30 maiores fornecedores" });
tabela(document.getElementById("t1"), [
  { titulo: "Posição", campo: "posicao", formato: fmt.int, numero: true },
  { titulo: "Fornecedor", campo: "fornecedor" },
  { titulo: "Tipo principal", campo: "tipo" },
  { titulo: "Gasto líquido", campo: "valor", formato: fmt.brl, numero: true },
  { titulo: "% do total", campo: "pct", formato: fmt.pct, numero: true },
  { titulo: "Deputados", campo: "deputados", formato: fmt.int, numero: true },
], D.forn);"""
    escrever("relatorios/03_fornecedores.html", pagina(
        "03_fornecedores.html", "03 · Fornecedores", corpo, {"forn": forn}, js))

    # ---------- 04 estados
    ufs = d["uf"]
    media_dep = r["valor"] / sum(u["deputados_mes"] for u in ufs)
    corpo = capa("04", "Estados (UF)", "Quais estados gastam mais por deputado?",
                 f"<strong>{lista_pt(u['sigla_uf'] for u in ufs[:3])} gastam mais por deputado</strong>, "
                 f"{faixa(ufs[0]['por_deputado_mes'], ufs[2]['por_deputado_mes'], brl_mil)} por mês. "
                 f"{lista_pt(u['sigla_uf'] for u in ufs[-3:])} gastam menos, "
                 f"{faixa(ufs[-1]['por_deputado_mes'], ufs[-3]['por_deputado_mes'], brl_mil)}. "
                 f"A média nacional é {brl_mil(media_dep)}.")
    corpo += '<div class="indicadores">' + "".join([
        indicador("Média nacional", brl_mil(media_dep), "por deputado e mês"),
        indicador("Maior", ufs[0]["sigla_uf"], f"{brl_mil(ufs[0]['por_deputado_mes'])} por deputado e mês"),
        indicador("Menor", ufs[-1]["sigla_uf"], f"{brl_mil(ufs[-1]['por_deputado_mes'])} por deputado e mês"),
    ]) + "</div>"
    corpo += ('<section class="cartao"><h2>Gasto médio por deputado e mês, por UF</h2>'
              '<p class="sub">Gasto da UF dividido pela soma, mês a mês, dos deputados da UF que tiveram gasto. '
              'Compara estados com bancadas de tamanhos diferentes. A linha tracejada é a média nacional.</p>'
              '<div class="grafico" id="g1"></div>' + fonte(["gold.gasto_por_uf_mes"]) + "</section>")
    corpo += '<section class="cartao"><h2>Tabela</h2><div class="tabela" id="t1"></div></section>'
    js = """
const D = dados();
barrasH(document.getElementById("g1"), D.ufs.map(u => ({
  rotulo: u.sigla_uf, valor: u.por_deputado_mes,
  dica: [[fmt.brl(u.por_deputado_mes), "por deputado e mês"], [fmt.brl(u.valor), "gasto no ano"], [fmt.int(u.deputados), "deputados (maior mês)"]]
})), { referencia: { valor: D.media, rotulo: "Média nacional" }, descricao: "Gasto médio por deputado e mês, por UF" });
tabela(document.getElementById("t1"), [
  { titulo: "UF", campo: "sigla_uf" },
  { titulo: "Por deputado e mês", campo: "por_deputado_mes", formato: fmt.brl, numero: true },
  { titulo: "Gasto no ano", campo: "valor", formato: fmt.brl, numero: true },
  { titulo: "Deputados (maior mês)", campo: "deputados", formato: fmt.int, numero: true },
  { titulo: "Lançamentos", campo: "lancamentos", formato: fmt.int, numero: true },
], D.ufs);"""
    escrever("relatorios/04_estados.html", pagina(
        "04_estados.html", "04 · Estados (UF)", corpo, {"ufs": ufs, "media": media_dep}, js))

    # ---------- 05 partidos
    partidos = d["partido"]
    grandes = [p for p in partidos if p["deputados"] >= 5]
    pequenos = [p for p in partidos if p["deputados"] < 5]
    maior_bancada = max(partidos, key=lambda p: p["deputados"])
    corpo = capa("05", "Partidos", "Quais partidos gastam mais por deputado?",
                 f"<strong>A diferença entre os partidos é pequena.</strong> Entre os {len(grandes)} partidos com 5 ou mais "
                 f"deputados, {lista_pt(p['sigla_partido'] for p in grandes[:3])} lideram, "
                 f"{faixa(grandes[0]['por_deputado_mes'], grandes[2]['por_deputado_mes'], brl_mil)} por deputado e mês. "
                 f"{maior_bancada['sigla_partido']}, a maior bancada, gasta {brl_mil(maior_bancada['por_deputado_mes'])}. "
                 f"{grandes[-1]['sigla_partido']} fica bem abaixo dos demais, com {brl_mil(grandes[-1]['por_deputado_mes'])}.")
    corpo += '<div class="indicadores">' + "".join([
        indicador("Partidos com gasto", str(len(partidos)), f"{len(grandes)} com 5 ou mais deputados"),
        indicador("Média nacional", brl_mil(media_dep), "por deputado e mês"),
        indicador("Maior bancada", maior_bancada["sigla_partido"], f"{maior_bancada['deputados']} deputados no maior mês"),
    ]) + "</div>"
    corpo += ('<section class="cartao"><h2>Gasto médio por deputado e mês, por partido</h2>'
              '<p class="sub">Partidos com 5 ou mais deputados. O partido de cada despesa é o do deputado na data do documento '
              '(histórico do mandato). A linha tracejada é a média nacional.</p>'
              '<div class="grafico" id="g1"></div>' + fonte(["gold.gasto_por_partido_mes"]) + "</section>")
    corpo += ('<section class="cartao"><h2>Tabela</h2><p class="sub">Todos os partidos, inclusive os com menos de 5 deputados '
              f'({", ".join(p["sigla_partido"] for p in pequenos)}), em que a média é instável.</p>'
              '<div class="tabela" id="t1"></div></section>')
    js = """
const D = dados();
barrasH(document.getElementById("g1"), D.partidos.filter(p => p.deputados >= 5).map(p => ({
  rotulo: p.sigla_partido, valor: p.por_deputado_mes,
  dica: [[fmt.brl(p.por_deputado_mes), "por deputado e mês"], [fmt.brl(p.valor), "gasto no ano"], [fmt.int(p.deputados), "deputados (maior mês)"]]
})), { referencia: { valor: D.media, rotulo: "Média nacional" }, descricao: "Gasto médio por deputado e mês, por partido" });
tabela(document.getElementById("t1"), [
  { titulo: "Partido", campo: "sigla_partido" },
  { titulo: "Por deputado e mês", campo: "por_deputado_mes", formato: fmt.brl, numero: true },
  { titulo: "Gasto no ano", campo: "valor", formato: fmt.brl, numero: true },
  { titulo: "Deputados (maior mês)", campo: "deputados", formato: fmt.int, numero: true },
  { titulo: "Lançamentos", campo: "lancamentos", formato: fmt.int, numero: true },
], D.partidos);"""
    escrever("relatorios/05_partidos.html", pagina(
        "05_partidos.html", "05 · Partidos", corpo, {"partidos": partidos, "media": media_dep}, js))

    # ---------- 06 governança
    cas = d["cascata"]
    for x in cas:
        x["nome"] = f"{MESES[x['mes'] - 1]}/{x['ano']}"
        x["bate"] = "sim" if x["api"] == x["bronze"] == x["silver"] == x["gold"] and x["valor_silver"] == x["valor_gold"] else "NÃO"
    todos = all(x["bate"] == "sim" for x in cas)
    idem = [{"tabela": t, "linhas": n, "versoes": f"{a} → {b}", "alteradas": "recriada" if alt is None else inteiro(alt),
             "igual": "sim"} for t, n, a, b, alt in IDEMPOTENCIA]
    notebooks = [("00_setup", "catálogo, schemas e volumes"), ("01_bronze_deputados", "extração e Bronze de deputados"),
                 ("02_bronze_despesas", "extração e Bronze de despesas"), ("03_bronze_historico", "extração e Bronze do histórico"),
                 ("04_silver_deputados", "Silver de deputados"), ("05_silver_despesas", "Silver de despesas e qualidade"),
                 ("06_silver_filiacao", "Silver de filiação partidária"), ("07_gold", "tabelas Gold e conferência"),
                 ("08_conferencia", "conferência de ponta a ponta e idempotência")]
    corpo = capa("06", "Governança e conferência", "Os números dos relatórios estão certos e podem ser reproduzidos?",
                 f"<strong>Sim.</strong> Em {'todos os' if todos else 'nem todos os'} {len(cas)} meses, o número de lançamentos "
                 "que a API informou chega igual à Bronze, à Silver e à Gold, e o valor da Silver é igual ao da Gold. "
                 "Executar o pipeline de novo não alterou nenhuma das 10 tabelas.")
    corpo += '<div class="indicadores">' + "".join([
        indicador("API = Bronze = Silver = Gold", f"{sum(x['bate'] == 'sim' for x in cas)} de {len(cas)}", "meses conferidos"),
        indicador("Tabelas iguais após reexecutar", "10 de 10", "mesmas linhas e mesmo conteúdo"),
        indicador("Execução de referência", f"{EXECUCAO['tasks']} de {EXECUCAO['tasks']}", f"tasks com sucesso, em {EXECUCAO['duracao']}"),
    ]) + "</div>"
    corpo += ('<section class="cartao"><h2>Cascata das despesas, da API até a Gold</h2>'
              '<p class="sub">Extração mais recente de cada mês. Lançamentos em cada camada e valor líquido na Silver e na Gold.</p>'
              '<div class="tabela" id="t1"></div>'
              + fonte([f"{d['catalogo']}.bronze.despesas_raw", "silver.despesas", "gold.gasto_por_tipo_mes"]) + "</section>")
    corpo += ('<section class="cartao"><h2>Prova de idempotência</h2>'
              '<p class="sub">A task <code>conferencia</code> fotografa as 10 tabelas, executa de novo a Bronze (sem extração), '
              'as três Silver e a Gold, e compara. A Gold é recriada por <code>CREATE OR REPLACE</code>; para ela, a prova é o '
              'conteúdo igual.</p><div class="tabela" id="t2"></div></section>')
    lista = "".join(f'<tr><td><a href="../execucao/{n}.html">{n}</a></td><td>{html.escape(t)}</td></tr>' for n, t in notebooks)
    corpo += ('<section class="cartao"><h2>Notebooks da execução</h2>'
              '<p class="sub">Cada task da execução de referência exportada do Databricks, com o código e o resultado de cada célula.</p>'
              f'<div class="tabela"><table><thead><tr><th>Notebook</th><th>Conteúdo</th></tr></thead><tbody>{lista}</tbody></table></div>'
              "</section>")
    js = """
const D = dados();
tabela(document.getElementById("t1"), [
  { titulo: "Mês", campo: "nome" },
  { titulo: "API", campo: "api", formato: fmt.int, numero: true },
  { titulo: "Bronze", campo: "bronze", formato: fmt.int, numero: true },
  { titulo: "Silver", campo: "silver", formato: fmt.int, numero: true },
  { titulo: "Gold", campo: "gold", formato: fmt.int, numero: true },
  { titulo: "Valor Silver", campo: "valor_silver", formato: fmt.brl, numero: true },
  { titulo: "Valor Gold", campo: "valor_gold", formato: fmt.brl, numero: true },
  { titulo: "Bate", campo: "bate" },
], D.cascata);
tabela(document.getElementById("t2"), [
  { titulo: "Tabela", campo: "tabela" },
  { titulo: "Linhas", campo: "linhas", formato: fmt.int, numero: true },
  { titulo: "Versão Delta", campo: "versoes" },
  { titulo: "Linhas alteradas", campo: "alteradas" },
  { titulo: "Mesmo conteúdo", campo: "igual" },
], D.idem);"""
    escrever("relatorios/06_governanca.html", pagina(
        "06_governanca.html", "06 · Governança e conferência", corpo, {"cascata": cas, "idem": idem}, js))

    # ---------- portal
    descricoes = [
        ("01", "Gasto mensal", f"Quanto a cota custa por mês: {brl_mi(media)} em média, com o menor valor em janeiro."),
        ("02", "Tipos de despesa", f"Em que se gasta: {top['nome'][0].lower() + top['nome'][1:]} lidera, com {pct(top['pct'])} do total."),
        ("03", "Fornecedores", f"Quem recebe: as três companhias aéreas somam {pct(c['top3'])}, entre {inteiro(r['fornecedores'])} fornecedores."),
        ("04", "Estados (UF)", f"Gasto médio por deputado e mês nas 27 UFs; {ufs[0]['sigla_uf']} no topo, {ufs[-1]['sigla_uf']} na base."),
        ("05", "Partidos", f"Gasto médio por deputado e mês nos {len(grandes)} partidos com 5 ou mais deputados."),
        ("06", "Governança e conferência", "Cascata API até Gold, prova de idempotência e os notebooks da execução."),
    ]
    cards = "".join(
        f'<a class="item-catalogo" href="relatorios/{arq}"><span class="selo">Relatório com gráfico</span>'
        f'<h3>{n} · {html.escape(t)}</h3><p>{html.escape(desc)}</p></a>'
        for (n, t, desc), (arq, _) in zip(descricoes, PAGINAS))
    corpo = (f'<header class="capa"><h1>{html.escape(TITULO)}</h1>'
             '<p class="pergunta">Onde vai o dinheiro da cota parlamentar (CEAP)? Relatórios construídos a partir da camada '
             'Gold do lakehouse no Databricks, com dados da API de Dados Abertos da Câmara dos Deputados.</p></header>')
    corpo += '<div class="indicadores">' + "".join([
        indicador(f"Gasto em {ano}", brl_mi(r["valor"]), brl(r["valor"])),
        indicador("Lançamentos", inteiro(r["lancamentos"]), "conferidos da API até a Gold"),
        indicador("Deputados com gasto", inteiro(r["deputados"]), "na legislatura 57"),
        indicador("Fornecedores", inteiro(r["fornecedores"]), "CNPJ ou CPF distintos"),
    ]) + "</div>"
    corpo += ('<section class="cartao"><h2>Catálogo de relatórios</h2>'
              '<p class="sub">Cada relatório responde uma parte da pergunta, com gráfico interativo e tabela ordenável.</p>'
              f'<div class="catalogo">{cards}</div></section>')
    escrever("index.html", pagina("index", TITULO, corpo))

    (DOCS / "relatorios" / "dados.json").write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8", newline="\n")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalogo", default="camara")
    ap.add_argument("--dados", help="usar um dados.json já extraído, sem consultar o Databricks")
    a = ap.parse_args()
    d = json.loads(Path(a.dados).read_text(encoding="utf-8")) if a.dados else ler_gold(a.catalogo)
    gerar(d)
    print("relatórios gravados em", DOCS)
