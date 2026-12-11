# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00_setup · catálogo, camadas e volumes
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetro** | `catalogo` (`camara_dev` no target dev, `camara` no prod) |
# MAGIC | **Cria** | o catálogo, os schemas `bronze` · `silver` · `gold` e os volumes `bronze.landing` e `bronze.checkpoints`, todos com `COMMENT` |
# MAGIC | **Regra** | só `IF NOT EXISTS`: rodar de novo não muda nada. No fim, confere que tudo existe, ou falha o Job |
# MAGIC
# MAGIC O catálogo é parâmetro para que **dev e prod nunca escrevam nas mesmas tabelas**: quem decide é o `databricks.yml`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "camara")
CATALOGO = dbutils.widgets.get("catalogo").strip()
assert CATALOGO, "widget catalogo vazio"

CATALOGO_COMMENT = "Lakehouse das despesas da cota parlamentar (CEAP), API de Dados Abertos da Câmara dos Deputados"

SCHEMAS = {
    "bronze": "Como veio da API: JSON bruto + metadados de ingestão",
    "silver": "Uma linha por despesa / deputado, tipado, limpo e sem duplicata",
    "gold":   "Respostas à pergunta de negócio",
}

VOLUMES = {
    "landing":     "Arquivos JSON da API, um por extração, nunca sobrescritos: <topico>/<particao>/<carimbo UTC>.json",
    "checkpoints": "Estado do Auto Loader, um checkpoint por tópico. Apagar faz a Bronze reler toda a landing",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Criar
# MAGIC `CREATE ... IF NOT EXISTS ... COMMENT` não muda o comentário de um objeto que já existe, então o `COMMENT ON` vem
# MAGIC depois: o texto do notebook é sempre o que vale.

# COMMAND ----------

comandos = [
    f"CREATE CATALOG IF NOT EXISTS {CATALOGO}",
    f"COMMENT ON CATALOG {CATALOGO} IS '{CATALOGO_COMMENT}'",
]
for schema, texto in SCHEMAS.items():
    comandos += [f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{schema}",
                 f"COMMENT ON SCHEMA {CATALOGO}.{schema} IS '{texto}'"]
for volume, texto in VOLUMES.items():
    comandos += [f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.bronze.{volume}",
                 f"COMMENT ON VOLUME {CATALOGO}.bronze.{volume} IS '{texto}'"]

for comando in comandos:
    print(comando)
    spark.sql(comando)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Conferência
# MAGIC Lê o `information_schema` do catálogo: cada schema e volume tem que existir e ter o comentário esperado.

# COMMAND ----------

esperado = (
    [("catalogo", CATALOGO, CATALOGO_COMMENT)]
    + [("schema", s, t) for s, t in SCHEMAS.items()]
    + [("volume", f"bronze.{v}", t) for v, t in VOLUMES.items()]
)

encontrado = {("catalogo", r.catalog_name): r.comment for r in spark.sql(
    f"SELECT catalog_name, comment FROM system.information_schema.catalogs WHERE catalog_name = '{CATALOGO}'").collect()}
encontrado |= {("schema", r.schema_name): r.comment for r in spark.sql(
    f"SELECT schema_name, comment FROM {CATALOGO}.information_schema.schemata").collect()}
encontrado |= {("volume", f"{r.volume_schema}.{r.volume_name}"): r.comment for r in spark.sql(
    f"SELECT volume_schema, volume_name, comment FROM {CATALOGO}.information_schema.volumes").collect()}

conferencia = spark.createDataFrame(
    [(tipo, nome, (tipo, nome) in encontrado, encontrado.get((tipo, nome)) == texto)
     for tipo, nome, texto in esperado],
    "tipo STRING, objeto STRING, existe BOOLEAN, comment_ok BOOLEAN",
)
display(conferencia)

falhas = [f"{r.tipo} {r.objeto}" for r in conferencia.collect() if not (r.existe and r.comment_ok)]
assert not falhas, f"setup incompleto em {CATALOGO}: {falhas}"
print(f"{CATALOGO}: catálogo, 3 schemas e 2 volumes conferidos")
