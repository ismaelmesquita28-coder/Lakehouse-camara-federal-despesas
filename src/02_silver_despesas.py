# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver_despesas · da Bronze para a Silver, com contrato
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetro** | `catalogo` |
# MAGIC | **Entra** | `<catalogo>.bronze.despesas_raw` · 1 linha = 1 extração de 1 mês (o JSON inteiro) |
# MAGIC | **Sai** | `<catalogo>.silver.despesas` · **1 linha = 1 lançamento da cota parlamentar**, na versão mais nova |
# MAGIC | **Chave** | `id_despesa` (composta, ver seção 3) |
# MAGIC | **Versão** | `_extraido_em`: o carimbo da extração que trouxe a linha |
# MAGIC | **Regra** | `MERGE` por chave com condição de versão. O **segundo** `MERGE`, logo em seguida, mexe em **0 linhas**, e o notebook prova isso |
# MAGIC
# MAGIC As promessas da Silver:
# MAGIC 1. **Contrato.** Schema explícito no `CREATE TABLE`, com `COMMENT` em cada coluna.
# MAGIC 2. **Grão.** Uma linha por lançamento: os arrays da Bronze viram linhas.
# MAGIC 3. **Tipo.** Dinheiro em `DECIMAL`, data em `DATE`, código em número, vazio vira nulo.
# MAGIC 4. **Escopo.** A decisão de o que fica, escrita **com a contagem** de linhas que cada decisão afeta.
# MAGIC 5. **Versão.** `MERGE`: lançamento novo entra, atributo revisado atualiza, versão velha não sobrescreve a nova.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · O contrato
# MAGIC Schema **explícito**, e não inferido: quem consome sabe nome, tipo e significado de cada coluna (os `COMMENT`
# MAGIC aparecem no Catalog Explorer).
# MAGIC
# MAGIC - `PRIMARY KEY` no Unity Catalog é **informativa**: documenta a chave, quem impede duplicata é o `MERGE`.
# MAGIC - `delta.enableChangeDataFeed`: o Delta guarda o antes e o depois de cada linha alterada. É ele que vai mostrar
# MAGIC   quais despesas a Câmara corrigiu entre uma extração e outra.

# COMMAND ----------

dbutils.widgets.text("catalogo", "camara")
CATALOGO = dbutils.widgets.get("catalogo").strip()
BRONZE   = f"{CATALOGO}.bronze.despesas_raw"
SILVER   = f"{CATALOGO}.silver.despesas"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER} (
  id_despesa            STRING        NOT NULL COMMENT 'Chave do lançamento: hash SHA-256 da chave natural (id_deputado, ano, mes, tipo_despesa, cnpj_cpf_fornecedor, cod_documento, num_documento, parcela, data_documento, valor_documento) + seq',
  id_deputado           BIGINT        NOT NULL COMMENT 'Id do deputado na API da Câmara. Liga com silver.deputados',
  ano                   INT           NOT NULL COMMENT 'Ano de competência da despesa (o mês em que a cota foi usada)',
  mes                   INT           NOT NULL COMMENT 'Mês de competência, 1 a 12. Pode ser diferente do mês de data_documento',
  tipo_despesa          STRING        NOT NULL COMMENT 'Categoria da cota, como veio da API (ex.: COMBUSTÍVEIS E LUBRIFICANTES.)',
  tipo_documento        STRING                 COMMENT 'Nota Fiscal, DANFE/DACTE, Recibos/Outros, Despesa no Exterior...',
  cod_documento         BIGINT                 COMMENT 'Código do documento na Câmara. Nulo quando a API manda 0: despesa sem documento próprio (telefonia)',
  num_documento         STRING                 COMMENT 'Número do documento fiscal, texto livre (ex.: S.Nº)',
  data_documento        DATE                   COMMENT 'Data de emissão do documento. Nula em telefonia',
  fornecedor            STRING                 COMMENT 'Nome do fornecedor, sem espaços nas pontas',
  cnpj_cpf_fornecedor   STRING                 COMMENT 'Só dígitos, com zeros à esquerda. Nulo se vazio',
  tipo_fornecedor       STRING                 COMMENT 'CNPJ (14 dígitos), CPF (11) ou OUTRO',
  valor_documento       DECIMAL(12,2) NOT NULL COMMENT 'Valor do documento, em R$. Negativo = estorno (bilhete de passagem cancelado)',
  valor_glosa           DECIMAL(12,2)          COMMENT 'Parte do documento que a Câmara não reembolsou, em R$. Nula quando a API não informa (complementação do auxílio-moradia)',
  valor_liquido         DECIMAL(12,2) NOT NULL COMMENT 'Valor que pesou na cota, em R$, com o MESMO SINAL do valor_documento. É a medida da Gold',
  valor_liquido_api     DECIMAL(12,2) NOT NULL COMMENT 'valorLiquido como a API mandou: vem negativo em despesas reembolsadas em lote (cod_lote preenchido)',
  estorno               BOOLEAN       NOT NULL COMMENT 'true quando valor_documento < 0',
  parcela               INT                    COMMENT 'Número da parcela. 0 = sem parcelamento',
  cod_lote              BIGINT                 COMMENT 'Lote de reembolso. Nulo quando a API manda 0 (passagens SIGEPA, pagas direto pela Câmara)',
  num_ressarcimento     STRING                 COMMENT 'Número do ressarcimento. Nulo quando vazio ou 0',
  url_documento         STRING                 COMMENT 'PDF do documento no site da Câmara',
  seq                   INT           NOT NULL COMMENT 'Desempate para lançamentos com a mesma chave natural. Quase sempre 1',
  _hash_atributos       STRING        NOT NULL COMMENT 'SHA-256 dos atributos que a Câmara corrige depois (glosa, líquido, lote, ressarcimento, url, fornecedor). Decide se o MERGE atualiza',
  _extraido_em          TIMESTAMP     NOT NULL COMMENT 'Quando a extração que trouxe esta versão rodou (UTC). É a VERSÃO do MERGE',
  _arquivo_origem       STRING        NOT NULL COMMENT 'Arquivo da landing de onde esta versão veio',
  _atualizado_na_silver TIMESTAMP     NOT NULL COMMENT 'Quando o MERGE gravou esta versão',
  CONSTRAINT despesas_pk PRIMARY KEY (id_despesa)
)
COMMENT 'Um lançamento da cota parlamentar (CEAP) por linha, na versão mais nova. Fonte: API de Dados Abertos da Câmara'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

COLUNAS = spark.table(SILVER).columns     # o contrato, lido da própria tabela
print(f"{BRONZE} -> {SILVER}  ({len(COLUNAS)} colunas)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Versão: a foto mais nova de cada mês
# MAGIC A Bronze guarda **toda** extração: o mesmo mês pode estar lá várias vezes. Cada extração é a foto inteira do mês
# MAGIC (a Bronze nunca grava mês pela metade), então a Silver usa **só a mais nova** de cada `(ano, mes)`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.table(BRONZE)
mais_nova = Window.partitionBy("ano", "mes").orderBy(F.col("extraido_em").desc())
fotos = bronze.withColumn("_r", F.row_number().over(mais_nova)).where("_r = 1").drop("_r")

display(bronze.groupBy("ano", "mes")
              .agg(F.count("*").alias("extracoes_na_bronze"), F.max("extraido_em").alias("usada_na_silver"))
              .orderBy("ano", "mes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Grão e tipo: um lançamento por linha
# MAGIC Na Bronze, um mês é **uma** linha com um array de deputados, e cada deputado tem um array de despesas. Dois
# MAGIC `explode` chegam a uma linha por lançamento.
# MAGIC
# MAGIC | Coluna da Silver | Vem de | Decisão |
# MAGIC |---|---|---|
# MAGIC | `valor_*` | `double` na API | `DECIMAL(12,2)`: dinheiro não é ponto flutuante |
# MAGIC | `data_documento` | texto `2025-03-10T00:00:00` (passagens: `T12:00:00`) | `DATE`: a hora não quer dizer nada |
# MAGIC | `cod_documento`, `cod_lote` | `"0"` / `0` quando não existe | `BIGINT`, e **0 vira nulo** |
# MAGIC | `num_ressarcimento` | `""` ou `"0"` quando não existe | nulo |
# MAGIC | `cnpj_cpf_fornecedor` | texto, às vezes vazio | só dígitos, vazio vira nulo; `tipo_fornecedor` pelo tamanho |
# MAGIC | `valor_liquido` | `valorLiquido` | **sinal corrigido**: ver a seção 4 |

# COMMAND ----------

def nulo_se(col, *vazios):
    return F.when(col.isin(*vazios), None).otherwise(col)


d = F.col("d")
linhas = (fotos
    .select("extraido_em", "_source_file", F.explode("registros").alias("r"))
    .select("extraido_em", "_source_file", F.col("r.idDeputado").alias("id_deputado"), F.explode("r.dados").alias("d")))

doc   = d.valorDocumento.cast("decimal(12,2)")
liq   = d.valorLiquido.cast("decimal(12,2)")
cnpj  = nulo_se(F.regexp_replace(d.cnpjCpfFornecedor.cast("string"), r"\D", ""), "")

despesas = linhas.select(
    F.col("id_deputado").cast("bigint").alias("id_deputado"),
    d.ano.cast("int").alias("ano"),
    d.mes.cast("int").alias("mes"),
    F.trim(d.tipoDespesa).alias("tipo_despesa"),
    F.trim(d.tipoDocumento).alias("tipo_documento"),
    nulo_se(d.codDocumento.cast("bigint"), 0).alias("cod_documento"),
    nulo_se(F.trim(d.numDocumento.cast("string")), "").alias("num_documento"),
    F.to_date(d.dataDocumento.cast("string").substr(1, 10)).alias("data_documento"),
    F.trim(d.nomeFornecedor).alias("fornecedor"),
    cnpj.alias("cnpj_cpf_fornecedor"),
    F.when(F.length(cnpj) == 14, "CNPJ").when(F.length(cnpj) == 11, "CPF").otherwise("OUTRO").alias("tipo_fornecedor"),
    doc.alias("valor_documento"),
    d.valorGlosa.cast("decimal(12,2)").alias("valor_glosa"),
    F.when(doc < 0, -F.abs(liq)).otherwise(F.abs(liq)).cast("decimal(12,2)").alias("valor_liquido"),
    liq.alias("valor_liquido_api"),
    (doc < 0).alias("estorno"),
    d.parcela.cast("int").alias("parcela"),
    nulo_se(d.codLote.cast("bigint"), 0).alias("cod_lote"),
    nulo_se(F.trim(d.numRessarcimento.cast("string")), "", "0").alias("num_ressarcimento"),
    d.urlDocumento.alias("url_documento"),
    F.to_timestamp("extraido_em", "yyyyMMdd'T'HHmmss'Z'").alias("_extraido_em"),
    F.col("_source_file").alias("_arquivo_origem"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · A chave: a API não tem id de lançamento
# MAGIC Testado em jan-mar/2025 (54.573 lançamentos):
# MAGIC
# MAGIC | Candidata | Problema |
# MAGIC |---|---|
# MAGIC | `codDocumento` | `0` em 2.766 linhas (telefonia). E nas passagens (SIGEPA) o mesmo código aparece na **emissão** e no **estorno** do bilhete |
# MAGIC | `(deputado, codDocumento)` | idem: emissão e estorno são dois lançamentos com o mesmo documento |
# MAGIC
# MAGIC **Decisão:** chave natural composta = `id_deputado, ano, mes, tipo_despesa, cnpj_cpf_fornecedor, cod_documento,
# MAGIC num_documento, parcela, data_documento, valor_documento`. Ela separa emissão de estorno (o valor muda de sinal) e
# MAGIC telefonia sem documento (o valor e o número mudam). Sobram **9 pares** que empatam em tudo isso: a API divide um
# MAGIC documento em duas linhas (ex.: uma com o líquido, outra com zero ou com a glosa) e há 1 bilhete repetido idêntico.
# MAGIC Para eles, `seq` = 1, 2... na ordem dos atributos. `id_despesa` = SHA-256 da chave natural + `seq`.
# MAGIC
# MAGIC Os campos que **não** estão na chave são os que a Câmara corrige depois: glosa, líquido, lote, ressarcimento, url
# MAGIC e nome do fornecedor. Viram o `_hash_atributos`, que decide o `UPDATE`. Se a Câmara corrigir um campo **da chave**
# MAGIC (o valor do documento, por exemplo), a linha velha some da foto nova e o `MERGE` apaga (`NOT MATCHED BY SOURCE`).

# COMMAND ----------

CHAVE = ["id_deputado", "ano", "mes", "tipo_despesa", "cnpj_cpf_fornecedor", "cod_documento",
         "num_documento", "parcela", "data_documento", "valor_documento"]
ATRIBUTOS = ["tipo_documento", "fornecedor", "valor_glosa", "valor_liquido_api", "cod_lote",
             "num_ressarcimento", "url_documento"]

hash_atributos = F.sha2(F.to_json(F.struct(*ATRIBUTOS)), 256)
mesma_chave = Window.partitionBy(*CHAVE).orderBy(hash_atributos)

origem = (despesas
    .withColumn("_hash_atributos", hash_atributos)
    .withColumn("seq", F.row_number().over(mesma_chave))
    .withColumn("id_despesa", F.sha2(F.to_json(F.struct(*CHAVE, "seq")), 256))
    .withColumn("_atualizado_na_silver", F.current_timestamp())
    .select(*COLUNAS))                       # mesmos nomes e ordem do contrato, ou erro aqui
# Sem .cache(): o serverless não suporta. A origem é determinística, então recalcular dá o mesmo resultado.

n_origem = origem.count()
assert origem.select("id_despesa").distinct().count() == n_origem, "id_despesa repetido na origem: o MERGE falharia"
print(f"{n_origem:,} lançamentos, {n_origem:,} id_despesa distintos".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Escopo: o que fica, e quantas linhas cada decisão toca
# MAGIC **Nada é descartado.** A Silver é o registro limpo do que a Câmara publicou: estorno, telefonia sem documento e
# MAGIC data fora do mês ficam, com coluna ou comentário dizendo o que são. Quem precisa filtrar é a Gold, que conhece a
# MAGIC pergunta. A tabela abaixo é calculada a cada execução: a decisão vem **com a contagem**.
# MAGIC
# MAGIC O sinal do `valorLiquido` foi a descoberta mais importante: a API manda **negativo** o líquido de quase toda
# MAGIC despesa reembolsada em lote (`cod_lote` preenchido), com o `valorDocumento` positivo. Somar o que veio daria
# MAGIC um gasto **negativo** de milhões no mês. Não é estorno: estorno de verdade (bilhete cancelado) tem o próprio
# MAGIC `valorDocumento` negativo. A Silver guarda o valor da API em `valor_liquido_api` e põe em `valor_liquido` o
# MAGIC mesmo número com o sinal do documento.

# COMMAND ----------

escopo = origem.agg(
    F.count("*").alias("total"),
    F.count_if("estorno").alias("estorno"),
    F.count_if((F.col("valor_documento") >= 0) & (F.col("valor_liquido_api") < 0)).alias("sinal"),
    F.count_if(F.col("cod_documento").isNull()).alias("sem_doc"),
    F.count_if(F.col("data_documento").isNull()).alias("sem_data"),
    F.count_if(F.col("data_documento").isNotNull()
               & ((F.year("data_documento") != F.col("ano")) | (F.month("data_documento") != F.col("mes")))).alias("fora_mes"),
    F.count_if(F.col("seq") > 1).alias("seq"),
    F.count_if(F.col("valor_liquido") == 0).alias("zero"),
    F.count_if(F.col("tipo_fornecedor") == "OUTRO").alias("forn_outro"),
    F.count_if(F.col("valor_glosa").isNull()).alias("sem_glosa"),
).first()
extracoes_ignoradas = bronze.count() - fotos.count()

decisoes = [
    ("lançamentos na foto mais nova de cada mês",              escopo.total,        "ficam todos: a Silver não filtra"),
    ("extrações antigas de um mês já re-extraído",             extracoes_ignoradas, "ignoradas: vale a mais nova (seção 1). Ficam na Bronze"),
    ("estornos (valor_documento < 0)",                         escopo.estorno,      "ficam, com estorno = true: cancelar um bilhete devolve dinheiro à cota"),
    ("valorLiquido < 0 com documento positivo",                escopo.sinal,        "sinal corrigido em valor_liquido; o original fica em valor_liquido_api"),
    ("sem documento próprio (codDocumento = 0)",               escopo.sem_doc,      "ficam, com cod_documento nulo (telefonia)"),
    ("sem data do documento",                                  escopo.sem_data,     "ficam, com data_documento nula"),
    ("data do documento fora do mês de competência",           escopo.fora_mes,     "ficam: ano/mes é a competência da cota; a data é a do papel"),
    ("empate na chave natural (seq > 1)",                      escopo.seq,          "ficam, separados pelo seq"),
    ("valor líquido zero",                                     escopo.zero,         "ficam: documento lançado e não reembolsado"),
    ("fornecedor sem CNPJ/CPF válido",                         escopo.forn_outro,   "ficam, com tipo_fornecedor = OUTRO"),
    ("glosa não informada (auxílio-moradia)",                  escopo.sem_glosa,    "ficam, com valor_glosa nula: zero seria inventar o dado"),
]
display(spark.createDataFrame(decisoes, "decisao string, linhas long, o_que_a_silver_faz string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · MERGE por chave, com condição de versão
# MAGIC
# MAGIC | A origem traz | A Silver tem | O que acontece |
# MAGIC |---|---|---|
# MAGIC | um `id_despesa` novo | nada | `WHEN NOT MATCHED` → **INSERT** |
# MAGIC | o `id_despesa`, de extração **mais nova** e com atributo **diferente** | a versão anterior | **UPDATE** |
# MAGIC | o `id_despesa`, mesma extração, ou mais nova sem mudança | o mesmo | casa, condição falsa → **nada** |
# MAGIC | — | um `id_despesa` que sumiu da foto mais nova do seu mês | `WHEN NOT MATCHED BY SOURCE` → **DELETE** |
# MAGIC
# MAGIC Sem a condição de versão, toda execução reescreveria todas as linhas, e uma extração velha relida da Bronze
# MAGIC apagaria uma correção nova. Sem o `_hash_atributos`, toda re-extração do mesmo mês reescreveria o mês inteiro
# MAGIC mesmo sem a Câmara ter mudado nada.

# COMMAND ----------

def merge_despesas(df):
    df.createOrReplaceTempView("origem_despesas")
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem_despesas AS s
        ON t.id_despesa = s.id_despesa
        WHEN MATCHED AND s._extraido_em > t._extraido_em
                     AND s._hash_atributos <> t._hash_atributos THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE
    """).first()


primeiro = merge_despesas(origem)
print("1º MERGE:", primeiro.asDict())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · O segundo MERGE mexe em 0 linhas
# MAGIC A mesma origem, de novo. Todo `id_despesa` casa, nenhum chega com versão mais nova, nenhum sumiu: nada é
# MAGIC inserido, atualizado nem apagado. Se mexer em alguma linha, o `MERGE` não é idempotente e o Job para aqui.

# COMMAND ----------

segundo = merge_despesas(origem)
display(spark.createDataFrame([("1º MERGE", *primeiro), ("2º MERGE", *segundo)],
                              ["merge"] + list(primeiro.asDict().keys())))
assert segundo.num_affected_rows == 0, f"o 2º MERGE mexeu em {segundo.num_affected_rows} linha(s): não é idempotente"

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numTargetRowsInserted"].alias("inseridas"),
                F.col("operationMetrics")["numTargetRowsUpdated"].alias("atualizadas"),
                F.col("operationMetrics")["numTargetRowsDeleted"].alias("apagadas"))
        .limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Conferências: a Silver concorda com a Bronze?

# COMMAND ----------

conferencia = spark.sql(f"""
    WITH bronze AS (
      SELECT ano, mes,
             aggregate(registros, 0L, (acc, r) -> acc + size(r.dados)) AS lancamentos,
             row_number() OVER (PARTITION BY ano, mes ORDER BY extraido_em DESC) AS r
      FROM {BRONZE}
    ),
    silver AS (
      SELECT ano, mes, count(*) AS lancamentos, count(DISTINCT id_despesa) AS ids,
             count_if(id_despesa IS NULL OR id_deputado IS NULL) AS chaves_nulas,
             sum(valor_liquido) AS valor_liquido,
             sum(valor_documento - coalesce(valor_glosa, 0)) AS documento_menos_glosa
      FROM {SILVER} GROUP BY ano, mes
    )
    SELECT b.ano, b.mes, b.lancamentos AS na_bronze, s.lancamentos AS na_silver, s.ids, s.chaves_nulas,
           s.valor_liquido, s.documento_menos_glosa,
           b.lancamentos = s.lancamentos AND s.ids = s.lancamentos AND s.chaves_nulas = 0 AS bate
    FROM bronze b JOIN silver s USING (ano, mes)
    WHERE b.r = 1
    ORDER BY b.ano, b.mes
""")
display(conferencia)
assert conferencia.filter("NOT bate").count() == 0, "Silver e Bronze não batem"

# COMMAND ----------

display(spark.sql(f"""
    SELECT tipo_despesa, count(*) AS lancamentos, sum(valor_liquido) AS valor_liquido
    FROM {SILVER} GROUP BY ALL ORDER BY valor_liquido DESC
"""))
