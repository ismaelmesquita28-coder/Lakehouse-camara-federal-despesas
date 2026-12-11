# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_bronze: extração da API e carga na Bronze
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Parâmetros | `catalogo`, `topico` (`deputados`, `despesas` ou `historico`), `legislatura`, `ano`, `meses` (`1,2,3` ou `todos`), `extrair` (`sim`/`nao`) |
# MAGIC | Entrada | API de Dados Abertos da Câmara: `/deputados`, `/deputados/{id}/despesas` e `/deputados/{id}/historico` |
# MAGIC | Saída | `landing/<topico>/...json` e `<catalogo>.bronze.<topico>_raw` |
# MAGIC | Checkpoint | `checkpoints/<topico>`, um por tópico |
# MAGIC | Regra | um notebook para todos os tópicos. O que muda entre tópicos fica no dicionário `TOPICOS`; um tópico novo é uma entrada nova nele |
# MAGIC
# MAGIC A Bronze guarda o dado como veio. Nomes de campo, tipos, duplicatas e sinal de valor são tratados na Silver.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Comportamento da API (verificado em dez/2026)
# MAGIC
# MAGIC | | Comportamento | Tratamento |
# MAGIC |---|---|---|
# MAGIC | Autenticação | nenhuma | - |
# MAGIC | Paginação | parâmetros `itens` e `pagina`; o corpo traz o link `next` enquanto houver página e o cabeçalho `X-Total-Count` traz o total. Com exatamente 100 itens, o `next` aponta para uma página vazia que responde `X-Total-Count: 0` | seguir o `next` até uma página vazia ou sem `next` e conferir o total contra o `X-Total-Count` da primeira página |
# MAGIC | `/deputados?idLegislatura=57` | 879 linhas para 649 deputados: quem trocou de partido aparece uma vez por partido | a Bronze guarda as 879 linhas; a Silver define o grão |
# MAGIC | `/deputados/{id}/despesas` sem `ano` | só os últimos meses | sempre informar `ano` e `mes` |
# MAGIC | Despesas por deputado | não há endpoint com todas as despesas do mês | uma chamada por deputado e mês, 6 em paralelo, com nova tentativa em 429/5xx |
# MAGIC | `/deputados/{id}/historico` | linha do tempo do mandato (posse, licença, troca de partido), com data e hora; sem paginação: o parâmetro `itens` gera erro 400 | uma chamada por deputado, conferida contra o `X-Total-Count` |
# MAGIC | `codDocumento` | não é único: a telefonia vem com `"0"` e `dataDocumento` nulo | a Silver usa uma chave composta |
# MAGIC | `valorLiquido` | negativo na maior parte das linhas (jan/2025: cerca de 80%), com `valorDocumento` positivo | a Bronze guarda como veio; a Silver corrige o sinal |
# MAGIC | Correções posteriores | reembolso, glosa e correções chegam semanas depois | cada extração gera um arquivo novo (`<carimbo>.json`) e a Bronze guarda todas as versões |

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
PARALELO = 6           # chamadas simultâneas

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Funções de extração e contagem
# MAGIC Funções genéricas (`chamar`, `paginar`, `gravar`) e, para cada tópico, uma de extração e uma de contagem.
# MAGIC `LANDING`, `CARIMBO`, `LEGISLATURA`, `ANO` e `MESES` são definidos na seção 4, antes de qualquer chamada.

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
    raise Exception(f"/{caminho} {params}: falhou após {tentativas} tentativas")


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


def buscar_inteiro(caminho, params=None):
    """GET de um endpoint sem paginação, conferido com o X-Total-Count."""
    r = chamar(caminho, params or {})
    dados, total = r.json()["dados"], int(r.headers["X-Total-Count"])
    if len(dados) != total:
        raise ValueError(f"/{caminho}: X-Total-Count={total}, vieram {len(dados)}")
    return dados, total


def gravar(pasta, conteudo):
    """Grava em <LANDING>/<pasta>/<CARIMBO>.json."""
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
    print(f"legislatura {LEGISLATURA}: {total} linhas, {len({d['id'] for d in dados})} deputados distintos")
    # legislatura, ano e mes ficam no caminho e viram colunas de partição no Auto Loader
    gravar(pasta_de("deputados"), {"extraido_em": CARIMBO, "total_api": total, "dados": dados})


def contar_deputados(conteudo):
    """(diz_a_api, veio, bate) de um arquivo de deputados da landing."""
    diz, veio = conteudo["total_api"], len(conteudo["dados"])
    return diz, veio, diz == veio


# ---------- despesas

def por_deputado(ids, buscar, rotulo):
    """Chama buscar(id) para cada deputado, em paralelo. Se algum falhar, nada é devolvido."""
    def de_um(id_deputado):
        dados, total = buscar(id_deputado)
        return {"idDeputado": id_deputado, "total_api": total, "dados": dados}

    registros, falhas = [], []
    with ThreadPoolExecutor(PARALELO) as pool:
        futuros = {pool.submit(de_um, i): i for i in ids}
        for futuro in as_completed(futuros):
            try:
                registros.append(futuro.result())
            except Exception as erro:
                falhas.append((futuros[futuro], str(erro)))

    # Com falha, o arquivo não é gravado: cada arquivo é completo.
    if falhas:
        raise Exception(f"{rotulo}: {len(falhas)} deputado(s) falharam, arquivo não gravado: {falhas[:5]}")
    return sorted(registros, key=lambda r: r["idDeputado"])


def contar_por_deputado(conteudo):
    """(diz_a_api, veio, bate) de um arquivo com registros por deputado: soma e confere cada deputado."""
    regs = conteudo["registros"]
    diz  = sum(r["total_api"] for r in regs)
    veio = sum(len(r["dados"]) for r in regs)
    cada_um_bate = conteudo["deputados"] == len(regs) and all(r["total_api"] == len(r["dados"]) for r in regs)
    return diz, veio, diz == veio and cada_um_bate


def extrair_despesas_mes(ids, mes):
    registros = por_deputado(
        ids, lambda i: paginar(f"deputados/{i}/despesas", {"ano": ANO, "mes": mes}), f"{ANO}-{mes:02d}")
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
            print(f"{ANO}-{mes:02d}  {n:>7,} despesas  ({time.time() - inicio:.0f}s)".replace(",", "."))
        except Exception as erro:
            falhas.append(f"{ANO}-{mes:02d}")
            print(f"falha em {ANO}-{mes:02d}: {erro}")
    if falhas:
        raise Exception(f"mês(es) com falha: {falhas}")


# ---------- historico

def extrair_historico():
    dados, _ = deputados_da_legislatura()
    ids = sorted({d["id"] for d in dados})
    registros = por_deputado(ids, lambda i: buscar_inteiro(f"deputados/{i}/historico"), f"historico {LEGISLATURA}")
    n = sum(r["total_api"] for r in registros)
    print(f"legislatura {LEGISLATURA}: {len(ids)} deputados, {n} registros de histórico")
    gravar(pasta_de("historico"), {"extraido_em": CARIMBO, "deputados": len(ids), "registros": registros})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `TOPICOS`: configuração por tópico
# MAGIC
# MAGIC | Chave | Uso |
# MAGIC |---|---|
# MAGIC | `descricao` | `COMMENT` da tabela Bronze |
# MAGIC | `endpoint` | endpoint chamado (documentação) |
# MAGIC | `pasta` | modelo da subpasta da landing, preenchido com os parâmetros |
# MAGIC | `particao` | chaves da `pasta` que o Auto Loader transforma em coluna |
# MAGIC | `extrair` | função que chama a API e grava na landing |
# MAGIC | `contar` | função que lê um arquivo da landing e devolve `(diz_a_api, veio, bate)` |
# MAGIC | `conferir_bronze` | SQL que faz a mesma contagem na tabela Bronze |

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
        "contar":   contar_por_deputado,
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
    "historico": {
        "descricao": "Bronze do histórico dos deputados (posse, licença, troca de partido): 1 linha = 1 extração de uma legislatura, JSON como veio (registros por deputado, com total_api)",
        "endpoint": "/deputados/{id}/historico  (um por deputado da legislatura, sem paginação)",
        "pasta":    "legislatura={legislatura}",
        "particao": "legislatura",
        "extrair":  extrair_historico,
        "contar":   contar_por_deputado,
        "conferir_bronze": """
            SELECT legislatura, extraido_em, deputados,
                   aggregate(registros, 0L, (acc, r) -> acc + r.total_api)     AS diz_a_api,
                   aggregate(registros, 0L, (acc, r) -> acc + size(r.dados))   AS na_bronze,
                   aggregate(registros, 0L, (acc, r) -> acc + r.total_api)
                     = aggregate(registros, 0L, (acc, r) -> acc + size(r.dados))
                   AND deputados = size(registros)                             AS bate
            FROM {tabela}
            ORDER BY legislatura, extraido_em""",
    },
}


def pasta_de(topico, mes=None):
    """Subpasta da landing para os parâmetros desta execução."""
    return TOPICOS[topico]["pasta"].format(legislatura=LEGISLATURA, ano=ANO, mes=mes or 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Parâmetros
# MAGIC
# MAGIC | Parâmetro | Define | Uso |
# MAGIC |---|---|---|
# MAGIC | `catalogo` | catálogo de destino | `camara_dev` no dev e `camara` no prod, definido no `databricks.yml` |
# MAGIC | `topico` | endpoint, pasta da landing, checkpoint e tabela | o Job executa o notebook uma vez por tópico, em paralelo |
# MAGIC | `legislatura` | deputados extraídos | outra legislatura não exige mudança no código |
# MAGIC | `ano`, `meses` | período das despesas | idem |
# MAGIC | `extrair` | chamar a API ou só carregar a landing | reprocessar a Bronze sem nova extração |
# MAGIC
# MAGIC Precedência: parâmetro do Job > `base_parameters` da task > valor padrão do widget.
# MAGIC
# MAGIC `LANDING`, `CKPT` e `TABELA` são derivados de `catalogo` e `topico`; a subpasta vem do campo `pasta` do `TOPICOS`.
# MAGIC Parâmetros inválidos interrompem a execução antes da extração.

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

# Validação dos parâmetros antes da extração
assert TOPICO in TOPICOS, f"topico '{TOPICO}' não existe em TOPICOS: {list(TOPICOS)}"
assert CATALOGO.replace("_", "").isalnum(), f"catalogo inválido: '{CATALOGO}'"
assert 1 <= LEGISLATURA <= 99, f"legislatura inválida: {LEGISLATURA}"
assert 2008 <= ANO <= datetime.now().year, f"ano fora do que a API tem: {ANO}"
assert MESES and all(1 <= m <= 12 for m in MESES), f"meses inválidos: '{_meses}'"

cfg     = TOPICOS[TOPICO]
LANDING = f"/Volumes/{CATALOGO}/bronze/landing/{TOPICO}"
CKPT    = f"/Volumes/{CATALOGO}/bronze/checkpoints/{TOPICO}"   # um checkpoint por tópico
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
# MAGIC ## 5. Extração: API para landing

# COMMAND ----------

if EXTRAIR:
    cfg["extrair"]()
else:
    print("extrair=nao: usando o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5.1. Conferência da landing
# MAGIC
# MAGIC A função `paginar` confere o total durante a extração. Esta etapa relê cada arquivo gravado no volume e compara
# MAGIC com o total informado pela API (`X-Total-Count`, salvo no arquivo como `total_api`).
# MAGIC
# MAGIC | Tópico | Total da API | Contagem no arquivo |
# MAGIC |---|---|---|
# MAGIC | `deputados` | `X-Total-Count` de `/deputados` | `len(dados)` |
# MAGIC | `despesas`, `historico` | `X-Total-Count` de cada deputado, somado no arquivo | `len(dados)` de cada deputado, somado, e número de deputados |
# MAGIC
# MAGIC Se algum arquivo divergir, o Job falha nesta etapa.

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
# MAGIC ## 6. Carga: landing para Bronze (Auto Loader)
# MAGIC Cada arquivo da landing vira uma linha na Bronze, com o JSON completo. O checkpoint registra os arquivos já lidos,
# MAGIC então uma execução sem extração nova não grava nada. Como cada extração tem nome próprio (`<carimbo>.json`),
# MAGIC extrair o mesmo mês de novo acrescenta uma versão em vez de sobrescrever.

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
# MAGIC ## 7. Conferência da Bronze contra a API

# COMMAND ----------

conferencia = spark.sql(cfg["conferir_bronze"].format(tabela=TABELA))
display(conferencia)

divergentes = conferencia.filter(~F.col("bate")).count()
assert divergentes == 0, f"{divergentes} arquivo(s) da Bronze não batem com a API"

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas")))
