# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver_filiacao: Bronze para Silver
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Parâmetro | `catalogo` |
# MAGIC | Entrada | `<catalogo>.bronze.historico_raw`: 1 linha = 1 extração do histórico dos deputados de uma legislatura |
# MAGIC | Saída | `<catalogo>.silver.filiacao_partidaria`: 1 linha = 1 período de um deputado em um partido |
# MAGIC | Chave | `(id_deputado, inicio)` |
# MAGIC | Versão | `_extraido_em` + `_hash_atributos` |
# MAGIC | Regra | `MERGE` por chave com condição de versão; o segundo `MERGE` não altera nenhuma linha |
# MAGIC
# MAGIC `silver.deputados` diz em quais partidos cada deputado esteve, mas não quando. O histórico traz cada evento do
# MAGIC mandato (posse, licença, troca de partido) com data e hora e o partido naquele momento. Esta tabela transforma
# MAGIC os eventos em períodos, para que a Gold saiba o partido de cada despesa na data dela.

# COMMAND ----------

dbutils.widgets.text("catalogo", "camara")
CATALOGO  = dbutils.widgets.get("catalogo").strip()
BRONZE    = f"{CATALOGO}.bronze.historico_raw"
DEPUTADOS = f"{CATALOGO}.silver.deputados"
SILVER    = f"{CATALOGO}.silver.filiacao_partidaria"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  id_deputado           BIGINT    NOT NULL COMMENT 'Id do deputado na API da Câmara. Liga com silver.deputados e silver.despesas',
  inicio                TIMESTAMP NOT NULL COMMENT 'Início do período no partido: data e hora do primeiro evento do histórico com esse partido',
  fim                   TIMESTAMP          COMMENT 'Fim do período (exclusivo): início do período seguinte. Nulo = período atual',
  sigla_partido         STRING    NOT NULL COMMENT 'Partido no período',
  eventos               INT       NOT NULL COMMENT 'Eventos do histórico dentro do período (posse, licença, reassunção...)',
  primeiro_evento       STRING             COMMENT 'Descrição do evento que abriu o período (ex.: Alteração de partido)',
  _hash_atributos       STRING    NOT NULL COMMENT 'SHA-256 de partido, fim, eventos e primeiro_evento. Decide se o MERGE atualiza',
  _extraido_em          TIMESTAMP NOT NULL COMMENT 'Quando a extração que trouxe esta versão rodou (UTC). É a versão do MERGE',
  _arquivo_origem       STRING    NOT NULL COMMENT 'Arquivo da landing de onde esta versão veio',
  _atualizado_na_silver TIMESTAMP NOT NULL COMMENT 'Quando o MERGE gravou esta versão',
  CONSTRAINT filiacao_pk PRIMARY KEY (id_deputado, inicio)
)
COMMENT 'Períodos de filiação partidária de cada deputado, montados a partir do histórico do mandato. Fonte: API de Dados Abertos da Câmara'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
COLUNAS = spark.table(SILVER).columns

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Versão e eventos
# MAGIC Usa a extração mais recente de cada legislatura. O histórico de um deputado é o mesmo em qualquer legislatura
# MAGIC extraída, então, se ele aparecer em mais de uma, vale a extração mais recente.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.table(BRONZE)
fotos = (bronze
    .withColumn("_r", F.row_number().over(Window.partitionBy("legislatura").orderBy(F.col("extraido_em").desc())))
    .where("_r = 1").drop("_r"))

d = F.col("d")
eventos_todos = (fotos
    .select("extraido_em", "_source_file", F.explode("registros").alias("r"))
    .select("extraido_em", "_source_file", F.col("r.idDeputado").alias("id_deputado"), F.explode("r.dados").alias("d"))
    .select(
        F.col("id_deputado").cast("bigint").alias("id_deputado"),
        F.to_timestamp(d.dataHora, "yyyy-MM-dd'T'HH:mm").alias("data_hora"),
        F.upper(F.trim(d.siglaPartido)).alias("sigla_partido"),
        F.trim(d.descricaoStatus).alias("descricao_status"),
        F.to_timestamp("extraido_em", "yyyyMMdd'T'HHmmss'Z'").alias("_extraido_em"),
        F.col("_source_file").alias("_arquivo_origem"),
    ))

# um deputado em mais de uma legislatura extraída: vale a extração mais recente
eventos = (eventos_todos
    .withColumn("_mais_recente", F.max("_extraido_em").over(Window.partitionBy("id_deputado")))
    .where(F.col("_extraido_em") == F.col("_mais_recente")).drop("_mais_recente"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Eventos para períodos
# MAGIC Os eventos são ordenados por data e hora. Um período começa no primeiro evento e a cada mudança de partido; termina
# MAGIC onde o seguinte começa. Eventos sem partido ou sem data não abrem nem fecham período (ver escopo).
# MAGIC
# MAGIC Os registros "Nome no início da legislatura / Partido no início da legislatura" ficam de fora. A API grava um por
# MAGIC legislatura do deputado (inclusive a 58, que ainda não começou), todos com a data 2023-02-01 00:00. Um deputado com
# MAGIC mandatos desde 1995 recebe assim até 8 partidos na mesma hora, e na primeira execução esses registros geraram 132
# MAGIC chaves repetidas. Os eventos com data real (posse, alteração de partido, licença) bastam para montar os períodos.

# COMMAND ----------

INICIO_LEGISLATURA = "Nome no início da legislatura"   # registro com data fixa, ver acima
fotos_de_legislatura = F.col("descricao_status").startswith(INICIO_LEGISLATURA)
validos = eventos.where(F.col("sigla_partido").isNotNull() & (F.col("sigla_partido") != "")
                        & F.col("data_hora").isNotNull() & ~fotos_de_legislatura)

ordem = Window.partitionBy("id_deputado").orderBy("data_hora", "descricao_status")
marcados = (validos
    .withColumn("_anterior", F.lag("sigla_partido").over(ordem))
    .withColumn("_muda", F.when(F.col("_anterior").isNull() | (F.col("_anterior") != F.col("sigla_partido")), 1).otherwise(0))
    .withColumn("_periodo", F.sum("_muda").over(ordem.rowsBetween(Window.unboundedPreceding, Window.currentRow))))

periodos = (marcados
    .groupBy("id_deputado", "_periodo")
    .agg(F.min("data_hora").alias("inicio"),
         F.first("sigla_partido").alias("sigla_partido"),
         F.count("*").cast("int").alias("eventos"),
         F.min_by("descricao_status", F.struct("data_hora", "descricao_status")).alias("primeiro_evento"),
         F.max("_extraido_em").alias("_extraido_em"),
         F.max("_arquivo_origem").alias("_arquivo_origem"))
    .withColumn("fim", F.lead("inicio").over(Window.partitionBy("id_deputado").orderBy("inicio"))))

ATRIBUTOS = ["sigla_partido", "fim", "eventos", "primeiro_evento"]
origem = (periodos
    .withColumn("_hash_atributos", F.sha2(F.to_json(F.struct(*ATRIBUTOS)), 256))
    .withColumn("_atualizado_na_silver", F.current_timestamp())
    .select(*COLUNAS))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Escopo

# COMMAND ----------

n_eventos   = eventos.count()
n_validos   = validos.count()
n_fotos     = eventos.where(fotos_de_legislatura).count()
n_deps      = eventos.select("id_deputado").distinct().count()
n_periodos  = origem.count()
n_trocaram  = origem.groupBy("id_deputado").agg(F.countDistinct("sigla_partido").alias("p")).where("p > 1").count()
n_empates   = validos.groupBy("id_deputado", "data_hora").agg(F.countDistinct("sigla_partido").alias("p")).where("p > 1").count()

display(spark.createDataFrame([
    ("eventos do histórico (extração mais recente)",              n_eventos,              "lidos"),
    ("extrações antigas ignoradas",                               bronze.count() - fotos.count(), "ignoradas na Silver; continuam na Bronze"),
    ("registros de início de legislatura (data fixa 2023-02-01)", n_fotos,                "excluídos: a data não é a do evento"),
    ("eventos sem partido ou sem data",                           n_eventos - n_validos - n_fotos, "não abrem nem fecham período"),
    ("deputados",                                                 n_deps,                 "ao menos um período cada"),
    ("períodos de filiação",                                      n_periodos,             "uma linha cada"),
    ("deputados com mais de um partido no histórico",             n_trocaram,             "um período por partido, em ordem"),
    ("mesmo deputado e hora com partidos diferentes",             n_empates,              "desempate pela descrição do evento"),
], "decisao string, linhas long, o_que_a_silver_faz string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Qualidade
# MAGIC
# MAGIC | Regra | Decisão |
# MAGIC |---|---|
# MAGIC | chave `(id_deputado, inicio)` nula ou repetida | FALHA |
# MAGIC | deputado de `silver.deputados` sem nenhum período | FALHA: a Gold não teria partido para as despesas dele |
# MAGIC | período com `fim` anterior ao `inicio` | FALHA: a ordenação dos eventos está errada |
# MAGIC | partido de `silver.deputados` que não aparece no histórico do deputado | apenas mostrado: as duas fontes usam o partido atual da sigla, e uma sigla renomeada aparece com o nome novo em uma e o antigo na outra |

# COMMAND ----------

origem.createOrReplaceTempView("origem_filiacao")
qualidade = spark.sql(f"""
    SELECT
      (SELECT count(*) FROM (SELECT id_deputado, inicio FROM origem_filiacao GROUP BY ALL HAVING count(*) > 1))
        + (SELECT count_if(id_deputado IS NULL OR inicio IS NULL) FROM origem_filiacao)        AS chave_nula_ou_repetida,
      (SELECT count(DISTINCT d.id_deputado) FROM {DEPUTADOS} d
        LEFT ANTI JOIN origem_filiacao f ON f.id_deputado = d.id_deputado)                    AS deputado_sem_periodo,
      (SELECT count_if(fim < inicio) FROM origem_filiacao)                                    AS fim_antes_do_inicio,
      (SELECT count(*) FROM (SELECT DISTINCT id_deputado, sigla_partido FROM {DEPUTADOS}) d
        LEFT ANTI JOIN origem_filiacao f ON f.id_deputado = d.id_deputado AND f.sigla_partido = d.sigla_partido)
                                                                                             AS partido_fora_do_historico
""")
display(qualidade)
q = qualidade.first()
assert q.chave_nula_ou_repetida == 0 and q.deputado_sem_periodo == 0 and q.fim_antes_do_inicio == 0, \
    f"regras de qualidade do tipo FALHA violadas: {q.asDict()}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. MERGE por chave com condição de versão (executado duas vezes)

# COMMAND ----------

def merge_filiacao(df):
    df.createOrReplaceTempView("origem_filiacao")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem_filiacao AS s
        ON t.id_deputado = s.id_deputado AND t.inicio = s.inicio
        WHEN MATCHED AND s._extraido_em > t._extraido_em
                     AND s._hash_atributos <> t._hash_atributos THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE
    """).first()


primeiro = merge_filiacao(origem)
segundo  = merge_filiacao(origem)
display(spark.createDataFrame([("1º MERGE", *primeiro), ("2º MERGE", *segundo)],
                              ["merge"] + list(primeiro.asDict().keys())))
assert segundo.num_affected_rows == 0, f"o 2º MERGE alterou {segundo.num_affected_rows} linha(s): não é idempotente"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Conferência

# COMMAND ----------

conferencia = spark.sql(f"""
    SELECT count(*)                             AS periodos,
           count(DISTINCT id_deputado, inicio)  AS chaves,
           count(DISTINCT id_deputado)          AS deputados,
           count_if(fim IS NULL)                AS periodos_atuais
    FROM {SILVER}
""")
display(conferencia)
r = conferencia.first()
assert r.periodos == r.chaves == n_periodos and r.periodos_atuais == r.deputados, \
    "Silver de filiação não confere: cada deputado deve ter exatamente um período atual"
