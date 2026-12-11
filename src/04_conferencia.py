# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_conferencia: conferência de ponta a ponta e prova de idempotência
# MAGIC
# MAGIC Cada notebook já confere a própria camada. Este reúne tudo numa visão única e prova que o pipeline inteiro pode
# MAGIC ser executado de novo sem alterar nenhum dado.
# MAGIC
# MAGIC | Seção | O que prova | Falha se |
# MAGIC |---|---|---|
# MAGIC | 1. Landing e Bronze | todo arquivo da landing virou exatamente uma linha na Bronze | sobra arquivo sem linha ou linha sem arquivo |
# MAGIC | 2. Cascata por camada | o número que a API informou chega igual à Bronze, à Silver e à Gold; o valor da Silver chega igual à Gold | algum número muda entre camadas |
# MAGIC | 3. Fotografia | linhas, checksum do conteúdo e versão Delta de cada tabela antes da reexecução | - |
# MAGIC | 4. Reexecução | Bronze (sem extração), as três Silver e a Gold executadas de novo | algum notebook falha |
# MAGIC | 5. Prova de idempotência | mesmas linhas e mesmo checksum em todas as tabelas; nenhuma linha inserida, atualizada ou apagada na Bronze e na Silver | qualquer diferença |
# MAGIC
# MAGIC | Parâmetro | Uso |
# MAGIC |---|---|
# MAGIC | `catalogo`, `legislatura`, `ano`, `meses` | os mesmos do Job |
# MAGIC | `reexecutar` | `sim` executa as seções 3 a 5; `nao` faz só a conferência |

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "camara")
dbutils.widgets.text("legislatura", "57")
dbutils.widgets.text("ano", "2025")
dbutils.widgets.text("meses", "1,2,3")
dbutils.widgets.dropdown("reexecutar", "sim", ["sim", "nao"])

CATALOGO    = dbutils.widgets.get("catalogo").strip()
LEGISLATURA = dbutils.widgets.get("legislatura").strip()
ANO         = dbutils.widgets.get("ano").strip()
MESES       = dbutils.widgets.get("meses").strip()
REEXECUTAR  = dbutils.widgets.get("reexecutar") == "sim"
assert CATALOGO.replace("_", "").isalnum(), f"catalogo inválido: '{CATALOGO}'"

TOPICOS = ["deputados", "despesas", "historico"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Landing e Bronze
# MAGIC Lista os arquivos JSON da landing de cada tópico e compara com a coluna `_source_file` da Bronze. O Auto Loader deve
# MAGIC ter carregado cada arquivo uma única vez.

# COMMAND ----------

def arquivos_json(pasta):
    """Arquivos .json abaixo de `pasta`, com caminho sem o prefixo dbfs:."""
    saida, fila = [], [pasta]
    while fila:
        for item in dbutils.fs.ls(fila.pop()):
            if item.isDir():
                fila.append(item.path)
            elif item.path.endswith(".json"):
                saida.append(item.path.removeprefix("dbfs:"))
    return set(saida)


linhas = []
for topico in TOPICOS:
    na_landing = arquivos_json(f"/Volumes/{CATALOGO}/bronze/landing/{topico}/")
    bronze = spark.table(f"{CATALOGO}.bronze.{topico}_raw").select(
        F.regexp_replace("_source_file", "^dbfs:", "").alias("f"))
    na_bronze = [r.f for r in bronze.collect()]
    linhas.append((topico, len(na_landing), len(na_bronze), len(set(na_bronze)),
                   len(na_landing - set(na_bronze)), len(set(na_bronze) - na_landing),
                   na_landing == set(na_bronze) and len(na_bronze) == len(set(na_bronze))))

landing_bronze = spark.createDataFrame(linhas,
    "topico STRING, arquivos_na_landing INT, linhas_na_bronze INT, arquivos_distintos_na_bronze INT, "
    "so_na_landing INT, so_na_bronze INT, bate BOOLEAN")
display(landing_bronze)
assert landing_bronze.filter("NOT bate").count() == 0, "landing e Bronze não batem"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Cascata por camada
# MAGIC Cada linha acompanha um número da API até a última camada. Só entra a extração mais recente de cada mês ou
# MAGIC legislatura, a mesma que a Silver usa.
# MAGIC
# MAGIC | Tópico | API | Bronze | Silver | Gold |
# MAGIC |---|---|---|---|---|
# MAGIC | despesas, por mês | soma do `X-Total-Count` de cada deputado | lançamentos nos arrays | linhas de `silver.despesas` | lançamentos em `gasto_por_tipo_mes`, `gasto_por_uf_mes` e `gasto_por_partido_mes`; valor líquido igual ao da Silver |
# MAGIC | deputados | `X-Total-Count` da lista | itens no array | linhas de `silver.deputados` = pares (deputado, partido) distintos da Bronze | - |
# MAGIC | histórico | soma do `X-Total-Count` de cada deputado | eventos nos arrays | soma de `eventos` em `silver.filiacao_partidaria` = eventos válidos da Bronze (com partido e data, sem os registros de início de legislatura) | - |

# COMMAND ----------

C = CATALOGO
despesas = spark.sql(f"""
    WITH bronze AS (
      SELECT ano, mes,
             aggregate(registros, 0L, (acc, r) -> acc + r.total_api)    AS api,
             aggregate(registros, 0L, (acc, r) -> acc + size(r.dados))  AS bronze,
             row_number() OVER (PARTITION BY ano, mes ORDER BY extraido_em DESC) AS r
      FROM {C}.bronze.despesas_raw
    ),
    silver AS (SELECT ano, mes, count(*) AS silver, sum(valor_liquido) AS valor_silver FROM {C}.silver.despesas GROUP BY ALL),
    tipo    AS (SELECT ano, mes, sum(lancamentos) AS gold_tipo,    sum(valor_liquido) AS valor_tipo    FROM {C}.gold.gasto_por_tipo_mes    GROUP BY ALL),
    uf      AS (SELECT ano, mes, sum(lancamentos) AS gold_uf,      sum(valor_liquido) AS valor_uf      FROM {C}.gold.gasto_por_uf_mes      GROUP BY ALL),
    partido AS (SELECT ano, mes, sum(lancamentos) AS gold_partido, sum(valor_liquido) AS valor_partido FROM {C}.gold.gasto_por_partido_mes GROUP BY ALL)
    SELECT b.ano, b.mes, b.api, b.bronze, s.silver, t.gold_tipo, u.gold_uf, p.gold_partido,
           s.valor_silver, t.valor_tipo AS valor_gold,
           b.api = b.bronze AND b.bronze = s.silver
             AND s.silver = t.gold_tipo AND s.silver = u.gold_uf AND s.silver = p.gold_partido
             AND s.valor_silver = t.valor_tipo AND s.valor_silver = u.valor_uf AND s.valor_silver = p.valor_partido AS bate
    FROM bronze b
    LEFT JOIN silver  s USING (ano, mes)
    LEFT JOIN tipo    t USING (ano, mes)
    LEFT JOIN uf      u USING (ano, mes)
    LEFT JOIN partido p USING (ano, mes)
    WHERE b.r = 1
    ORDER BY b.ano, b.mes
""")
display(despesas)

outros = spark.sql(f"""
    WITH dep AS (
      SELECT * FROM {C}.bronze.deputados_raw
      QUALIFY row_number() OVER (PARTITION BY legislatura ORDER BY extraido_em DESC) = 1
    ),
    hist AS (
      SELECT * FROM {C}.bronze.historico_raw
      QUALIFY row_number() OVER (PARTITION BY legislatura ORDER BY extraido_em DESC) = 1
    ),
    eventos AS (
      SELECT d.* FROM hist LATERAL VIEW explode(registros) x AS r LATERAL VIEW explode(r.dados) y AS d
    )
    SELECT 'deputados' AS topico,
           (SELECT sum(total_api) FROM dep)                                                         AS api,
           (SELECT sum(size(dados)) FROM dep)                                                       AS bronze,
           (SELECT count(*) FROM (SELECT DISTINCT legislatura, d.id, upper(trim(d.siglaPartido))
                                  FROM dep LATERAL VIEW explode(dados) x AS d))                     AS esperado_na_silver,
           (SELECT count(*) FROM {C}.silver.deputados)                                              AS silver
    UNION ALL
    SELECT 'historico',
           (SELECT sum(aggregate(registros, 0L, (acc, r) -> acc + r.total_api)) FROM hist),
           (SELECT count(*) FROM eventos),
           (SELECT count(*) FROM eventos
             WHERE nullif(trim(siglaPartido), '') IS NOT NULL
               AND to_timestamp(dataHora, "yyyy-MM-dd'T'HH:mm") IS NOT NULL
               AND NOT startswith(trim(descricaoStatus), 'Nome no início da legislatura')),
           (SELECT sum(eventos) FROM {C}.silver.filiacao_partidaria)
""").withColumn("bate", (F.col("api") == F.col("bronze")) & (F.col("esperado_na_silver") == F.col("silver")))
display(outros)

assert despesas.filter("bate IS NOT TRUE").count() == 0, "despesas: algum mês muda entre as camadas"
assert outros.filter("bate IS NOT TRUE").count() == 0, "deputados ou histórico: algum número muda entre as camadas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Fotografia antes da reexecução
# MAGIC Para cada tabela de `bronze`, `silver` e `gold`: número de linhas, checksum do conteúdo (soma do `xxhash64` de
# MAGIC cada linha inteira, que não depende da ordem) e versão Delta atual.

# COMMAND ----------

TABELAS = [f"{C}.{r.table_schema}.{r.table_name}" for r in spark.sql(f"""
    SELECT table_schema, table_name FROM {C}.information_schema.tables
    WHERE table_schema IN ('bronze', 'silver', 'gold') AND table_type <> 'VIEW'
    ORDER BY table_schema, table_name""").collect()]


def fotografar():
    linhas = []
    for t in TABELAS:
        r = spark.sql(f"""
            SELECT count(*) AS linhas,
                   coalesce(sum(CAST(xxhash64(to_json(struct(*))) AS DECIMAL(38, 0))), 0) AS checksum
            FROM {t}""").first()
        versao = spark.sql(f"DESCRIBE HISTORY {t} LIMIT 1").first().version
        linhas.append((t, r.linhas, str(r.checksum), versao))
    return spark.createDataFrame(linhas, "tabela STRING, linhas BIGINT, checksum STRING, versao BIGINT")


if REEXECUTAR:
    antes = fotografar()
    display(antes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Reexecução
# MAGIC Executa de novo, na ordem do Job, os notebooks que gravam dados. A Bronze roda com `extrair=nao`: o Auto Loader só
# MAGIC lê arquivos novos, e não há nenhum. Cada Silver aplica o `MERGE` de novo e a Gold é recriada.

# COMMAND ----------

JOB = {"catalogo": CATALOGO, "legislatura": LEGISLATURA, "ano": ANO, "meses": MESES}
REEXECUCAO = (
    [("01_bronze", {**JOB, "topico": t, "extrair": "nao"}) for t in TOPICOS]
    + [(n, {"catalogo": CATALOGO}) for n in ["02_silver_deputados", "02_silver_despesas", "02_silver_filiacao", "03_gold"]]
)

if REEXECUTAR:
    for notebook, parametros in REEXECUCAO:
        print(f"{notebook} {parametros.get('topico', '')}")
        dbutils.notebook.run(f"./{notebook}", 1800, parametros)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Prova de idempotência
# MAGIC Compara a fotografia de antes com a de depois. Na Bronze e na Silver também soma, no histórico Delta, as linhas
# MAGIC inseridas, atualizadas e apagadas pelas versões criadas na reexecução: deve dar zero. A Gold é recriada por
# MAGIC `CREATE OR REPLACE`, então ganha versão nova; para ela a prova é o conteúdo igual.

# COMMAND ----------

def alteradas_desde(tabela, versao):
    return spark.sql(f"DESCRIBE HISTORY {tabela}").where(F.col("version") > versao).select(
        F.coalesce(F.sum(
            F.coalesce(F.col("operationMetrics")["numTargetRowsInserted"].cast("long"), F.lit(0))
            + F.coalesce(F.col("operationMetrics")["numTargetRowsUpdated"].cast("long"), F.lit(0))
            + F.coalesce(F.col("operationMetrics")["numTargetRowsDeleted"].cast("long"), F.lit(0))
            + F.when(F.col("operation") == "STREAMING UPDATE",
                     F.coalesce(F.col("operationMetrics")["numOutputRows"].cast("long"), F.lit(0))).otherwise(0)
        ), F.lit(0)).alias("n")).first().n


if REEXECUTAR:
    depois = fotografar()
    comparacao = (antes.alias("a").join(depois.alias("d"), "tabela")
        .select("tabela",
                F.col("a.linhas").alias("linhas_antes"), F.col("d.linhas").alias("linhas_depois"),
                (F.col("a.checksum") == F.col("d.checksum")).alias("mesmo_conteudo"),
                F.col("a.versao").alias("versao_antes"), F.col("d.versao").alias("versao_depois")))
    versoes = {r.tabela: r.versao_antes for r in comparacao.collect()}
    alteradas = spark.createDataFrame(
        [(t, 0 if ".gold." in t else alteradas_desde(t, v)) for t, v in versoes.items()],
        "tabela STRING, linhas_alteradas BIGINT")
    prova = (comparacao.join(alteradas, "tabela")
        .withColumn("idempotente", (F.col("linhas_antes") == F.col("linhas_depois"))
                                   & F.col("mesmo_conteudo") & (F.col("linhas_alteradas") == 0))
        .orderBy("tabela"))
    display(prova)
    falhas = [r.tabela for r in prova.collect() if not r.idempotente]
    assert not falhas, f"reexecução alterou dados: {falhas}"
    assert prova.count() == len(TABELAS), "faltou tabela na comparação"
    print(f"{len(TABELAS)} tabelas: mesmo conteúdo depois da reexecução completa")
