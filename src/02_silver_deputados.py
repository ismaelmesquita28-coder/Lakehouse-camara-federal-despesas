# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver_deputados · da Bronze para a Silver, com contrato
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetro** | `catalogo` |
# MAGIC | **Entra** | `<catalogo>.bronze.deputados_raw` · 1 linha = 1 extração de 1 legislatura |
# MAGIC | **Sai** | `<catalogo>.silver.deputados` · **1 linha = 1 deputado em 1 partido, numa legislatura** |
# MAGIC | **Chave** | `(legislatura, id_deputado, sigla_partido)` |
# MAGIC | **Versão** | `_extraido_em` |
# MAGIC | **Regra** | `MERGE` por chave com condição de versão; o segundo `MERGE` mexe em **0 linhas** |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · O contrato
# MAGIC
# MAGIC **Por que o grão não é "1 linha por deputado":** a lista `/deputados?idLegislatura=57` traz 879 linhas para 648
# MAGIC deputados, porque quem trocou de partido aparece uma vez **por partido**, e a lista não diz quando a troca
# MAGIC aconteceu. Escolher um partido aqui seria inventar um dado. A Silver guarda o que a API sabe; a Gold decide como
# MAGIC atribuir o gasto a partido (e escreve a decisão).

# COMMAND ----------

dbutils.widgets.text("catalogo", "camara")
CATALOGO = dbutils.widgets.get("catalogo").strip()
BRONZE   = f"{CATALOGO}.bronze.deputados_raw"
SILVER   = f"{CATALOGO}.silver.deputados"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  legislatura           INT       NOT NULL COMMENT 'Número da legislatura (57 = 2023-2027)',
  id_deputado           BIGINT    NOT NULL COMMENT 'Id do deputado na API da Câmara. Liga com silver.despesas',
  sigla_partido         STRING    NOT NULL COMMENT 'Partido. Um deputado que trocou de partido tem uma linha por partido; a API não diz quando trocou',
  nome                  STRING    NOT NULL COMMENT 'Nome parlamentar',
  sigla_uf              STRING    NOT NULL COMMENT 'UF pela qual foi eleito, 2 letras',
  email                 STRING             COMMENT 'Email do gabinete. Nulo para quem não está mais no mandato',
  url_foto              STRING             COMMENT 'Foto oficial',
  partidos_na_legislatura INT     NOT NULL COMMENT 'Em quantos partidos o deputado aparece nesta legislatura. 1 = nunca trocou',
  _hash_atributos       STRING    NOT NULL COMMENT 'SHA-256 de nome, uf, email, foto e partidos_na_legislatura. Decide se o MERGE atualiza',
  _extraido_em          TIMESTAMP NOT NULL COMMENT 'Quando a extração que trouxe esta versão rodou (UTC). É a VERSÃO do MERGE',
  _arquivo_origem       STRING    NOT NULL COMMENT 'Arquivo da landing de onde esta versão veio',
  _atualizado_na_silver TIMESTAMP NOT NULL COMMENT 'Quando o MERGE gravou esta versão',
  CONSTRAINT deputados_pk PRIMARY KEY (legislatura, id_deputado, sigla_partido)
)
COMMENT 'Deputados de cada legislatura, uma linha por partido em que estiveram. Fonte: API de Dados Abertos da Câmara'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
COLUNAS = spark.table(SILVER).columns

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Versão, grão e tipo
# MAGIC A foto mais nova de cada legislatura, explodida em uma linha por deputado-partido.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.table(BRONZE)
fotos = (bronze
    .withColumn("_r", F.row_number().over(Window.partitionBy("legislatura").orderBy(F.col("extraido_em").desc())))
    .where("_r = 1"))

d = F.col("d")
linhas = (fotos
    .select("legislatura", "extraido_em", "_source_file", F.explode("dados").alias("d"))
    .select(
        F.col("legislatura").cast("int").alias("legislatura"),
        d.id.cast("bigint").alias("id_deputado"),
        F.upper(F.trim(d.siglaPartido)).alias("sigla_partido"),
        F.trim(d.nome).alias("nome"),
        F.upper(F.trim(d.siglaUf)).alias("sigla_uf"),
        F.when(F.trim(d.email) == "", None).otherwise(F.lower(F.trim(d.email))).alias("email"),
        d.urlFoto.alias("url_foto"),
        F.to_timestamp("extraido_em", "yyyyMMdd'T'HHmmss'Z'").alias("_extraido_em"),
        F.col("_source_file").alias("_arquivo_origem"),
    ))

# Linha repetida idêntica (mesmo deputado, mesmo partido, duas vezes): fica uma
chave = ["legislatura", "id_deputado", "sigla_partido"]
unicas = (linhas
    .withColumn("_r", F.row_number().over(Window.partitionBy(*chave).orderBy("nome", "sigla_uf")))
    .where("_r = 1").drop("_r")
    .withColumn("partidos_na_legislatura",
                F.count("*").over(Window.partitionBy("legislatura", "id_deputado")).cast("int")))

ATRIBUTOS = ["nome", "sigla_uf", "email", "url_foto", "partidos_na_legislatura"]
origem = (unicas
    .withColumn("_hash_atributos", F.sha2(F.to_json(F.struct(*ATRIBUTOS)), 256))
    .withColumn("_atualizado_na_silver", F.current_timestamp())
    .select(*COLUNAS))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Escopo, com a contagem

# COMMAND ----------

n_linhas = linhas.count()
n_unicas = origem.count()
n_deps   = origem.select("legislatura", "id_deputado").distinct().count()
n_troca  = origem.where("partidos_na_legislatura > 1").select("id_deputado").distinct().count()

display(spark.createDataFrame([
    ("linhas na foto mais nova",                      n_linhas,             "ficam todas"),
    ("extrações antigas da mesma legislatura",       bronze.count() - fotos.count(), "ignoradas: vale a mais nova. Ficam na Bronze"),
    ("linhas repetidas idênticas (mesmo partido)",   n_linhas - n_unicas,  "fica uma"),
    ("deputados distintos",                          n_deps,               "uma linha por partido de cada um"),
    ("deputados que trocaram de partido",            n_troca,              "uma linha por partido, partidos_na_legislatura > 1"),
], "decisao string, linhas long, o_que_a_silver_faz string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · MERGE por chave com condição de versão, duas vezes

# COMMAND ----------

def merge_deputados(df):
    df.createOrReplaceTempView("origem_deputados")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem_deputados AS s
        ON t.legislatura = s.legislatura AND t.id_deputado = s.id_deputado AND t.sigla_partido = s.sigla_partido
        WHEN MATCHED AND s._extraido_em > t._extraido_em
                     AND s._hash_atributos <> t._hash_atributos THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE
    """).first()


primeiro = merge_deputados(origem)
segundo  = merge_deputados(origem)
display(spark.createDataFrame([("1º MERGE", *primeiro), ("2º MERGE", *segundo)],
                              ["merge"] + list(primeiro.asDict().keys())))
assert segundo.num_affected_rows == 0, f"o 2º MERGE mexeu em {segundo.num_affected_rows} linha(s): não é idempotente"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferência

# COMMAND ----------

conferencia = spark.sql(f"""
    SELECT count(*)                                                AS linhas,
           count(DISTINCT legislatura, id_deputado, sigla_partido) AS chaves,
           count(DISTINCT id_deputado)                             AS deputados,
           count_if(nome IS NULL OR sigla_uf IS NULL)              AS obrigatorios_nulos
    FROM {SILVER}
""")
display(conferencia)
r = conferencia.first()
assert r.linhas == r.chaves == n_unicas and r.obrigatorios_nulos == 0, "Silver de deputados não confere"
