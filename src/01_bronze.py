# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_bronze · da API da Câmara até a Bronze
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `catalogo` · `topico` (`deputados` ou `despesas`) · `legislatura` · `ano` · `meses` (`1,2,3` ou `todos`) · `extrair` (`sim`/`nao`) |
# MAGIC | **Entra** | API de Dados Abertos da Câmara: `/deputados` e `/deputados/{id}/despesas` |
# MAGIC | **Sai** | `landing/<topico>/...json` e `<catalogo>.bronze.<topico>_raw` |
# MAGIC | **Memória** | `checkpoints/<topico>`: um checkpoint por tópico |
# MAGIC | **Regra** | **um notebook de Bronze para todos os tópicos.** Tudo o que muda de um tópico para outro mora **só** no dicionário `TOPICOS`. Tópico novo = entrada nova em `TOPICOS`, nunca um notebook copiado nem um `if` novo |
# MAGIC
# MAGIC A Bronze guarda **como veio**. Nome de campo, tipo, duplicata e sinal do valor são problema da Silver.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O contrato da API (testado em dez/2026)
# MAGIC
# MAGIC | | O que a API faz | O que a gente decide |
# MAGIC |---|---|---|
# MAGIC | Autenticação | nenhuma | — |
# MAGIC | Paginação | `itens` + `pagina`; o corpo traz `links` com `next` enquanto houver página, e o cabeçalho `X-Total-Count` diz o total. **Pegadinha:** com exatamente 100 itens vem um `next` para uma página vazia, que responde `X-Total-Count: 0` | seguir o `next` até uma página vazia ou sem `next`, e **conferir** o que veio contra o `X-Total-Count` **da primeira página** |
# MAGIC | `/deputados?idLegislatura=57` | 879 linhas, não 513: **o mesmo deputado aparece uma vez por partido** em que esteve | a Bronze guarda as 879; a Silver decide o que é "o partido do deputado" |
# MAGIC | `/deputados/{id}/despesas` sem `ano` | só os últimos meses | sempre pedir com `ano` **e** `mes` |
# MAGIC | Despesas **por deputado** | não existe "todas as despesas do mês" | um mês = 1 chamada por deputado (centenas). Paralelismo pequeno + nova tentativa em 429/5xx |
# MAGIC | `codDocumento` | **não é único**: telefonia vem com `"0"` e `dataDocumento` nulo | a Silver precisa de outra chave |
# MAGIC | `valorLiquido` | vem **negativo** na maior parte das linhas (jan/2025: ~80%), com `valorDocumento` positivo | a Bronze guarda como veio; a Silver investiga e decide |
# MAGIC | Despesas mudam depois | reembolso, glosa e correção chegam semanas depois | cada extração vira um **arquivo novo** (`<carimbo>.json`): a Bronze guarda todas as versões |

# COMMAND ----------

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import requests
from pyspark.sql import functions as F

API      = "https://dadosabertos.camara.leg.br/api/v2"
ITENS    = 100         # por página
PARALELO = 6           # chamadas simultâneas: educado com a API, rápido o bastante

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Funções de extração e de contagem
# MAGIC Genéricas (`chamar`, `paginar`, `gravar`) e uma de extrair + uma de contar **por tópico**. Elas leem
# MAGIC `LANDING`, `CARIMBO`, `LEGISLATURA`, `ANO` e `MESES` só quando são chamadas, depois dos widgets: nenhuma
# MAGIC monta caminho por conta própria.

# COMMAND ----------

def chamar(caminho, params, tentativas=6):
    """GET com nova tentativa em 429, 5xx e falha de rede. 4xx é pedido errado: falha na hora."""
    for i in range(tentativas):
        try:
            r = requests.get(f"{API}/{caminho}", params=params, timeout=60,
                             headers={"Accept": "application/json"})
        except requests.RequestException as erro:
            print(f"  rede ({erro.__class__.__name__}) em /{caminho}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  {r.status_code} em /{caminho}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        r.raise_for_status()
        return r
    raise Exception(f"/{caminho} {params}: desisti depois de {tentativas} tentativas")


def paginar(caminho, params):
    """Segue o link `next` até a última página e confere com o X-Total-Count.

    O total vale o da PRIMEIRA página. Com exatamente 100 itens, a API manda um `next` para uma
    página 2 vazia que responde X-Total-Count: 0 (visto em fev/2025, deputados 139285 e 141485).
    """
    dados, pagina, total = [], 1, None
    while True:
        r = chamar(caminho, {**params, "itens": ITENS, "pagina": pagina})
        corpo = r.json()
        if total is None:
            total = int(r.headers["X-Total-Count"])
        dados += corpo["dados"]
        tem_proxima = any(link["rel"] == "next" for link in corpo.get("links", []))
        if not corpo["dados"] or not tem_proxima:
            break
        pagina += 1
    if len(dados) != total:
        raise ValueError(f"/{caminho} {params}: X-Total-Count={total}, vieram {len(dados)}")
    return dados, total


def gravar(pasta, conteudo):
    """Grava em <LANDING>/<pasta>/<CARIMBO>.json. A pasta vem do TOPICOS, o resto do parâmetro."""
    destino = f"{LANDING}/{pasta}/{CARIMBO}.json"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "w", encoding="utf-8") as f:
        json.dump(conteudo, f, ensure_ascii=False)
    print(f"  gravado {destino}")


def deputados_da_legislatura():
    return paginar("deputados", {"idLegislatura": LEGISLATURA, "ordem": "ASC", "ordenarPor": "nome"})


# ---------- deputados

def extrair_deputados():
    dados, total = deputados_da_legislatura()
    print(f"✓ legislatura {LEGISLATURA}: {total} linhas, {len({d['id'] for d in dados})} deputados distintos")
    # legislatura/ano/mes ficam só no caminho: viram coluna de partição no Auto Loader
    gravar(pasta_de("deputados"), {"extraido_em": CARIMBO, "total_api": total, "dados": dados})


def contar_deputados(conteudo):
    """(diz_a_api, veio, bate) de um arquivo de deputados da landing."""
    diz, veio = conteudo["total_api"], len(conteudo["dados"])
    return diz, veio, diz == veio


# ---------- despesas

def extrair_despesas_mes(ids, mes):
    def de_um(id_deputado):
        dados, total = paginar(f"deputados/{id_deputado}/despesas", {"ano": ANO, "mes": mes})
        return {"idDeputado": id_deputado, "total_api": total, "dados": dados}

    registros, falhas = [], []
    with ThreadPoolExecutor(PARALELO) as pool:
        futuros = {pool.submit(de_um, i): i for i in ids}
        for futuro in as_completed(futuros):
            try:
                registros.append(futuro.result())
            except Exception as erro:
                falhas.append((futuros[futuro], str(erro)))

    # Mês incompleto não vai para a landing: um arquivo é a foto INTEIRA do mês, ou não existe.
    if falhas:
        raise Exception(f"{ANO}-{mes:02d}: {len(falhas)} deputado(s) falharam, mês não gravado: {falhas[:5]}")

    registros.sort(key=lambda r: r["idDeputado"])
    gravar(pasta_de("despesas", mes=mes), {"extraido_em": CARIMBO, "deputados": len(ids), "registros": registros})
    return sum(r["total_api"] for r in registros)


def extrair_despesas():
    dados, _ = deputados_da_legislatura()
    ids = sorted({d["id"] for d in dados})
    print(f"{len(ids)} deputados distintos na legislatura {LEGISLATURA}")
    falhas = []
    for mes in MESES:
        inicio = time.time()
        try:
            n = extrair_despesas_mes(ids, mes)
            print(f"✓ {ANO}-{mes:02d}  {n:>7,} despesas  ({time.time() - inicio:.0f}s)".replace(",", "."))
        except Exception as erro:
            falhas.append(f"{ANO}-{mes:02d}")
            print(f"✗ {ANO}-{mes:02d}  {erro}")
    if falhas:
        raise Exception(f"mês(es) com falha: {falhas}")


def contar_despesas(conteudo):
    """(diz_a_api, veio, bate) de um arquivo de despesas da landing: soma por deputado e confere cada um."""
    regs = conteudo["registros"]
    diz  = sum(r["total_api"] for r in regs)
    veio = sum(len(r["dados"]) for r in regs)
    cada_um_bate = conteudo["deputados"] == len(regs) and all(r["total_api"] == len(r["dados"]) for r in regs)
    return diz, veio, diz == veio and cada_um_bate

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · `TOPICOS`: o único lugar que sabe a diferença entre um tópico e outro
# MAGIC
# MAGIC | Chave | Para que serve |
# MAGIC |---|---|
# MAGIC | `descricao` | `COMMENT` da tabela Bronze |
# MAGIC | `endpoint` | documentação: o que é chamado na API |
# MAGIC | `pasta` | molde da subpasta da landing, preenchido com os parâmetros |
# MAGIC | `particao` | as chaves da `pasta`, que o Auto Loader vira coluna |
# MAGIC | `extrair` | função que chama a API e grava na landing |
# MAGIC | `contar` | função que lê um arquivo da landing e devolve `(diz_a_api, veio, bate)` |
# MAGIC | `conferir_bronze` | SQL que faz a mesma conta na tabela Bronze |

# COMMAND ----------

TOPICOS = {
    "deputados": {
        "descricao": "Bronze de deputados: 1 linha = 1 extração da lista /deputados de uma legislatura, JSON como veio (dados + total_api)",
        "endpoint": "/deputados?idLegislatura={legislatura}",
        "pasta":    "legislatura={legislatura}",
        "particao": "legislatura",
        "extrair":  extrair_deputados,
        "contar":   contar_deputados,
        "conferir_bronze": """
            SELECT legislatura, extraido_em,
                   total_api                 AS diz_a_api,
                   size(dados)               AS na_bronze,
                   total_api = size(dados)   AS bate
            FROM {tabela}
            ORDER BY legislatura, extraido_em""",
    },
    "despesas": {
        "descricao": "Bronze de despesas da cota parlamentar: 1 linha = 1 extração de 1 mês, JSON como veio (registros por deputado, com total_api)",
        "endpoint": "/deputados/{id}/despesas?ano={ano}&mes={mes}  (um por deputado da legislatura)",
        "pasta":    "ano={ano}/mes={mes:02d}",
        "particao": "ano,mes",
        "extrair":  extrair_despesas,
        "contar":   contar_despesas,
        "conferir_bronze": """
            SELECT ano, mes, extraido_em, deputados,
                   aggregate(registros, 0L, (acc, r) -> acc + r.total_api)     AS diz_a_api,
                   aggregate(registros, 0L, (acc, r) -> acc + size(r.dados))   AS na_bronze,
                   aggregate(registros, 0L, (acc, r) -> acc + r.total_api)
                     = aggregate(registros, 0L, (acc, r) -> acc + size(r.dados))
                   AND deputados = size(registros)                             AS bate
            FROM {tabela}
            ORDER BY ano, mes, extraido_em""",
    },
}


def pasta_de(topico, mes=None):
    """Subpasta da landing para os parâmetros desta execução, a partir do molde em TOPICOS."""
    return TOPICOS[topico]["pasta"].format(legislatura=LEGISLATURA, ano=ANO, mes=mes or 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Parâmetros: a fatia da API
# MAGIC
# MAGIC | Parâmetro | O que muda | Por que é parâmetro |
# MAGIC |---|---|---|
# MAGIC | `catalogo` | onde tudo é gravado | dev (`camara_dev`) e prod (`camara`) separados, decidido no `databricks.yml` |
# MAGIC | `topico` | endpoint, landing, checkpoint e tabela: **tudo sai dele** | o mesmo notebook roda duas vezes em paralelo no Job, uma por tópico |
# MAGIC | `legislatura` | de quais deputados (e de quem são as despesas) | a próxima legislatura é rodar com `58`, sem mexer no código |
# MAGIC | `ano`, `meses` | a janela das despesas | trazer outro período é rodar com outro valor |
# MAGIC | `extrair` | chamar a API ou só carregar a landing | reprocessar a Bronze sem baixar de novo, ou rodar com a API fora do ar |
# MAGIC
# MAGIC Quem vence: `parâmetro do Job` **>** `base_parameters` da task **>** default do widget.
# MAGIC
# MAGIC **Ninguém escolhe caminho nem tabela à mão:** `LANDING`, `CKPT` e `TABELA` são montados aqui, só a partir de
# MAGIC `catalogo` + `topico`, e a subpasta sai do molde `pasta` do `TOPICOS`. Parâmetro inválido para antes de chamar a API.

# COMMAND ----------

dbutils.widgets.text("catalogo", "camara")
dbutils.widgets.dropdown("topico", "deputados", list(TOPICOS))
dbutils.widgets.text("legislatura", "57")
dbutils.widgets.text("ano", "2025")
dbutils.widgets.text("meses", "1,2,3")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

CATALOGO    = dbutils.widgets.get("catalogo").strip()
TOPICO      = dbutils.widgets.get("topico")
LEGISLATURA = int(dbutils.widgets.get("legislatura"))
ANO         = int(dbutils.widgets.get("ano"))
_meses      = dbutils.widgets.get("meses").strip().lower()
MESES       = list(range(1, 13)) if _meses == "todos" else sorted({int(m) for m in _meses.split(",") if m.strip()})
EXTRAIR     = dbutils.widgets.get("extrair") == "sim"

# Parâmetro errado para aqui, e não no meio da extração
assert TOPICO in TOPICOS, f"topico '{TOPICO}' não existe em TOPICOS: {list(TOPICOS)}"
assert CATALOGO.replace("_", "").isalnum(), f"catalogo inválido: '{CATALOGO}'"
assert 1 <= LEGISLATURA <= 99, f"legislatura inválida: {LEGISLATURA}"
assert 2008 <= ANO <= datetime.now().year, f"ano fora do que a API tem: {ANO}"
assert MESES and all(1 <= m <= 12 for m in MESES), f"meses inválidos: '{_meses}'"

cfg     = TOPICOS[TOPICO]
LANDING = f"/Volumes/{CATALOGO}/bronze/landing/{TOPICO}"
CKPT    = f"/Volumes/{CATALOGO}/bronze/checkpoints/{TOPICO}"   # um checkpoint POR TÓPICO
TABELA  = f"{CATALOGO}.bronze.{TOPICO}_raw"
CARIMBO = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")  # nome do arquivo desta extração

display(spark.createDataFrame([
    ("API",      cfg["endpoint"]),
    ("landing",  f"{LANDING}/{cfg['pasta']}/<carimbo>.json"),
    ("tabela",   TABELA),
    ("ckpt",     CKPT),
    ("fatia",    f"legislatura={LEGISLATURA}  ano={ANO}  meses={MESES}  extrair={EXTRAIR}"),
], "o_que string, de_onde_sai string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Extração: API → landing

# COMMAND ----------

if EXTRAIR:
    cfg["extrair"]()
else:
    print("extrair=nao: usando o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5.1 · Conferência da landing: o arquivo gravado tem o que a API disse que tinha?
# MAGIC
# MAGIC A conferência em memória (`paginar`) prova que **vieram** todas as linhas. Esta prova que elas **foram
# MAGIC gravadas**: relê cada arquivo do volume e compara com o total que a API informou na hora da extração
# MAGIC (`X-Total-Count`, guardado no próprio arquivo como `total_api`).
# MAGIC
# MAGIC | Tópico | A API informa | A gente conta no arquivo |
# MAGIC |---|---|---|
# MAGIC | `deputados` | `X-Total-Count` de `/deputados` | `len(dados)` |
# MAGIC | `despesas` | `X-Total-Count` de **cada deputado**, somado no mês | `len(dados)` de cada deputado, somado; e quantos deputados vieram |
# MAGIC
# MAGIC Arquivo que não bate **para o Job aqui**, antes de chegar à Bronze.

# COMMAND ----------

def conferir_arquivo(caminho):
    with open(caminho, encoding="utf-8") as f:
        conteudo = json.load(f)
    diz_a_api, veio, bate = cfg["contar"](conteudo)
    pasta = os.path.relpath(os.path.dirname(caminho), LANDING).replace(os.sep, "/")
    return (pasta, os.path.basename(caminho), conteudo["extraido_em"], diz_a_api, veio, bate,
            os.path.getsize(caminho))


arquivos = sorted(os.path.join(raiz, nome)
                  for raiz, _, nomes in os.walk(LANDING) for nome in nomes if nome.endswith(".json"))
assert arquivos, f"nenhum arquivo em {LANDING}"

landing = spark.createDataFrame(
    [conferir_arquivo(a) for a in arquivos],
    "pasta string, arquivo string, extraido_em string, diz_a_api long, veio long, bate boolean, bytes long",
)
display(landing.orderBy("pasta", "extraido_em"))

desta_execucao = landing.filter(F.col("extraido_em") == CARIMBO).count()
print(f"{len(arquivos)} arquivo(s) na landing de {TOPICO}, {desta_execucao} desta execução")

nao_batem = [r.pasta + "/" + r.arquivo for r in landing.filter(~F.col("bate")).collect()]
assert not nao_batem, f"arquivo(s) da landing não batem com a API: {nao_batem}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Carga: landing → Bronze (Auto Loader)
# MAGIC Cada arquivo da landing vira **uma linha** na Bronze, com o JSON inteiro. O Auto Loader lembra, pelo
# MAGIC checkpoint, quais arquivos já leu: rodar de novo sem extração nova não grava nada. Como cada extração tem
# MAGIC nome próprio (`<carimbo>.json`), extrair o mesmo mês de novo **acrescenta** uma versão, não sobrescreve.

# COMMAND ----------

def carregar_bronze():
    antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
            .option("cloudFiles.partitionColumns", cfg["particao"])
            .load(LANDING + "/")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
            .option("checkpointLocation", CKPT)
            .trigger(availableNow=True)
            .toTable(TABELA)
    ).awaitTermination()
    depois = spark.table(TABELA).count()
    print(f"{TABELA}: +{depois - antes} arquivo(s) nesta execução, {depois} no total")


carregar_bronze()
spark.sql(f"COMMENT ON TABLE {TABELA} IS '{cfg['descricao']}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Conferência da Bronze: o que a API disse que tinha é o que está na tabela?

# COMMAND ----------

conferencia = spark.sql(cfg["conferir_bronze"].format(tabela=TABELA))
display(conferencia)

divergentes = conferencia.filter(~F.col("bate")).count()
assert divergentes == 0, f"{divergentes} arquivo(s) da Bronze não batem com a API"

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas")))
