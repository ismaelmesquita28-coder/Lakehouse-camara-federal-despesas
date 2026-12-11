# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver_despesas: Bronze para Silver
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Parâmetro | `catalogo` |
# MAGIC | Entrada | `<catalogo>.bronze.despesas_raw`: 1 linha = 1 extração de 1 mês (JSON completo) |
# MAGIC | Saída | `<catalogo>.silver.despesas`: 1 linha = 1 lançamento da cota parlamentar, na versão mais recente |
# MAGIC | Chave | `id_despesa` (composta, ver seção 3) |
# MAGIC | Versão | `_extraido_em`: data e hora da extração que trouxe a linha |
# MAGIC | Regra | `MERGE` por chave com condição de versão; um segundo `MERGE` com a mesma origem não altera nenhuma linha |
# MAGIC
# MAGIC Etapas:
# MAGIC 1. Contrato: schema explícito no `CREATE TABLE`, com `COMMENT` em cada coluna.
# MAGIC 2. Grão: uma linha por lançamento; os arrays da Bronze viram linhas.
# MAGIC 3. Tipos: valores em `DECIMAL`, datas em `DATE`, códigos vazios ou `0` como nulo.
# MAGIC 4. Escopo: o que fica na tabela, com a contagem de linhas de cada decisão.
# MAGIC 5. Versão: `MERGE` insere lançamentos novos, atualiza os revisados e não deixa uma versão antiga sobrescrever a nova.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Contrato
# MAGIC Schema explícito, não inferido. Os `COMMENT` aparecem no Catalog Explorer.
# MAGIC
# MAGIC - A `PRIMARY KEY` no Unity Catalog é informativa: documenta a chave; quem impede duplicatas é o `MERGE`.
# MAGIC - `delta.enableChangeDataFeed` registra o antes e o depois de cada linha alterada, o que permite ver quais
# MAGIC   despesas a Câmara corrigiu entre duas extrações.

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
  cod_documento         STRING                 COMMENT 'Código do documento na Câmara: número até jul/2025, GUID nas passagens SIGEPA a partir de ago/2025. Nulo quando a API manda 0: despesa sem documento próprio (telefonia)',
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
  dq_alertas            ARRAY<STRING> NOT NULL COMMENT 'Regras de qualidade (do tipo MARCA) que a linha viola. Vazio = nenhuma. Ver seção 4.1 do notebook',
  _hash_atributos       STRING        NOT NULL COMMENT 'SHA-256 dos atributos que a Câmara corrige depois (glosa, líquido, lote, ressarcimento, url, fornecedor). Decide se o MERGE atualiza',
  _extraido_em          TIMESTAMP     NOT NULL COMMENT 'Quando a extração que trouxe esta versão rodou (UTC). É a VERSÃO do MERGE',
  _arquivo_origem       STRING        NOT NULL COMMENT 'Arquivo da landing de onde esta versão veio',
  _atualizado_na_silver TIMESTAMP     NOT NULL COMMENT 'Quando o MERGE gravou esta versão',
  CONSTRAINT despesas_pk PRIMARY KEY (id_despesa)
)
COMMENT 'Um lançamento da cota parlamentar (CEAP) por linha, na versão mais nova. Fonte: API de Dados Abertos da Câmara'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

COLUNAS = spark.table(SILVER).columns     # colunas do contrato, lidas da tabela
print(f"{BRONZE} -> {SILVER}  ({len(COLUNAS)} colunas)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Versão: extração mais recente de cada mês
# MAGIC A Bronze guarda todas as extrações, então o mesmo mês pode aparecer várias vezes. Cada extração contém o mês
# MAGIC completo, e a Silver usa apenas a mais recente de cada `(ano, mes)`.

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
# MAGIC ## 2. Grão e tipos
# MAGIC Na Bronze, cada mês é uma linha com um array de deputados, e cada deputado tem um array de despesas. Dois
# MAGIC `explode` levam a uma linha por lançamento.
# MAGIC
# MAGIC | Coluna da Silver | Vem de | Decisão |
# MAGIC |---|---|---|
# MAGIC | `valor_*` | `double` na API | `DECIMAL(12,2)`, para evitar erro de arredondamento |
# MAGIC | `data_documento` | texto `2025-03-10T00:00:00` (passagens: `T12:00:00`) | `DATE`; a hora não tem significado |
# MAGIC | `cod_documento` | número até jul/2025; GUID nas passagens SIGEPA a partir de ago/2025; `"0"` quando não existe | `STRING` (ver abaixo); `0` vira nulo |
# MAGIC | `cod_lote` | `0` quando não existe | `BIGINT`; `0` vira nulo |
# MAGIC | `num_ressarcimento` | `""` ou `"0"` quando não existe | nulo |
# MAGIC | `cnpj_cpf_fornecedor` | texto, às vezes vazio | só dígitos, vazio vira nulo; `tipo_fornecedor` pelo tamanho |
# MAGIC | `valor_liquido` | `valorLiquido` | sinal corrigido (seção 4) |
# MAGIC
# MAGIC `cod_documento` é `STRING`. Em jan-mar o campo era sempre numérico e a coluna era `BIGINT`. A primeira execução do
# MAGIC ano inteiro (prod) falhou na conversão: a partir de ago/2025 as passagens SIGEPA vêm com um GUID
# MAGIC (`0018F4FF-D38B-470F-B030-54D8B463F48E`), cerca de 27 mil lançamentos de ago a dez. Com `try_cast` esses códigos
# MAGIC ficariam nulos e sairiam da chave natural. Como o `id_despesa` é o hash do JSON da chave, `2412345` e `"2412345"`
# MAGIC geram hashes diferentes, e a mudança de tipo exigiu reconstruir a Silver a partir da Bronze (`DROP TABLE` + Job).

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
    nulo_se(F.trim(d.codDocumento.cast("string")), "", "0").alias("cod_documento"),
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
# MAGIC ## 3. Chave
# MAGIC A API não tem id de lançamento. Testes em jan-mar/2025 (54.573 lançamentos):
# MAGIC
# MAGIC | Candidata | Problema |
# MAGIC |---|---|
# MAGIC | `codDocumento` | `0` em 2.766 linhas (telefonia); nas passagens (SIGEPA) o mesmo código aparece na emissão e no estorno do bilhete |
# MAGIC | `(deputado, codDocumento)` | idem: emissão e estorno são dois lançamentos com o mesmo documento |
# MAGIC
# MAGIC Chave natural composta: `id_deputado, ano, mes, tipo_despesa, cnpj_cpf_fornecedor, cod_documento, num_documento,
# MAGIC parcela, data_documento, valor_documento`. Ela separa emissão de estorno (o valor muda de sinal) e a telefonia sem
# MAGIC documento (valor e número mudam). Em jan-mar restaram 9 pares com empate em todos esses campos (no ano, 94 linhas):
# MAGIC documentos divididos em duas linhas pela API e um bilhete repetido. Nesses casos, `seq` numera as linhas na ordem dos
# MAGIC atributos. `id_despesa` = SHA-256 da chave natural + `seq`.
# MAGIC
# MAGIC Os campos fora da chave são os que a Câmara corrige depois: glosa, líquido, lote, ressarcimento, url e nome do
# MAGIC fornecedor. Eles formam o `_hash_atributos`, que decide o `UPDATE`. Se a Câmara corrigir um campo da chave (o valor
# MAGIC do documento, por exemplo), a linha antiga deixa de existir na extração nova e o `MERGE` a apaga (`NOT MATCHED BY SOURCE`).

# COMMAND ----------

CHAVE = ["id_deputado", "ano", "mes", "tipo_despesa", "cnpj_cpf_fornecedor", "cod_documento",
         "num_documento", "parcela", "data_documento", "valor_documento"]
ATRIBUTOS = ["tipo_documento", "fornecedor", "valor_glosa", "valor_liquido_api", "cod_lote",
             "num_ressarcimento", "url_documento"]

hash_atributos = F.sha2(F.to_json(F.struct(*ATRIBUTOS)), 256)
mesma_chave = Window.partitionBy(*CHAVE).orderBy(hash_atributos)

candidatas = (despesas
    .withColumn("_hash_atributos", hash_atributos)
    .withColumn("seq", F.row_number().over(mesma_chave))
    .withColumn("id_despesa", F.sha2(F.to_json(F.struct(*CHAVE, "seq")), 256)))
# Sem .cache(): não é suportado no serverless. A origem é determinística, então o recálculo dá o mesmo resultado.
# Chave nula ou repetida é verificada na regra chave_nula_ou_repetida (seção 4.1).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Escopo
# MAGIC Nenhuma linha é descartada. A Silver mantém tudo o que a Câmara publicou: estornos, telefonia sem documento e datas
# MAGIC fora do mês ficam, identificados por coluna. Filtros ficam para a Gold. A tabela abaixo é recalculada a cada
# MAGIC execução, com a contagem de linhas de cada decisão.
# MAGIC
# MAGIC Sinal do `valorLiquido`: a API manda negativo o líquido de quase toda despesa reembolsada em lote (`cod_lote`
# MAGIC preenchido), com `valorDocumento` positivo. A soma direta daria um gasto negativo de milhões no mês. Não se trata
# MAGIC de estorno: o estorno (bilhete cancelado) tem o `valorDocumento` negativo. O valor original fica em
# MAGIC `valor_liquido_api`, e `valor_liquido` recebe o mesmo número com o sinal do documento.

# COMMAND ----------

escopo = candidatas.agg(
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
    ("lançamentos na extração mais recente de cada mês",       escopo.total,        "mantidos: a Silver não filtra"),
    ("extrações antigas de um mês já re-extraído",             extracoes_ignoradas, "ignoradas na Silver (seção 1); continuam na Bronze"),
    ("estornos (valor_documento < 0)",                         escopo.estorno,      "mantidos, com estorno = true: o cancelamento devolve o valor à cota"),
    ("valorLiquido < 0 com documento positivo",                escopo.sinal,        "sinal corrigido em valor_liquido; o original fica em valor_liquido_api"),
    ("sem documento próprio (codDocumento = 0)",               escopo.sem_doc,      "mantidos, com cod_documento nulo (telefonia)"),
    ("sem data do documento",                                  escopo.sem_data,     "mantidos, com data_documento nula"),
    ("data do documento fora do mês de competência",           escopo.fora_mes,     "mantidos: ano/mes é a competência da cota; a data é a do documento"),
    ("empate na chave natural (seq > 1)",                      escopo.seq,          "mantidos, separados pelo seq"),
    ("valor líquido zero",                                     escopo.zero,         "mantidos: documento lançado e não reembolsado"),
    ("fornecedor sem 11 nem 14 dígitos",                       escopo.forn_outro,   "mantidos, com tipo_fornecedor = OUTRO (dígito verificador: regra cnpj_cpf_invalido, seção 4.1)"),
    ("glosa não informada (auxílio-moradia)",                  escopo.sem_glosa,    "mantidos, com valor_glosa nula, sem preencher com zero"),
]
display(spark.createDataFrame(decisoes, "decisao string, linhas long, o_que_a_silver_faz string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.1. Qualidade de dados
# MAGIC
# MAGIC Cada regra mostra quantas linhas a violam e tem uma das decisões:
# MAGIC - FALHA: o Job para antes do `MERGE`. Usada quando a violação indica erro no pipeline (chave quebrada,
# MAGIC   conversão errada), e não um dado incomum publicado pela Câmara.
# MAGIC - MARCA: a linha entra na Silver com o nome da regra em `dq_alertas`. Usada quando o dado é incomum mas pode estar
# MAGIC   correto; a Gold decide se usa a linha.
# MAGIC - SAI: nenhuma regra remove linhas. Os casos incomuns encontrados eram lançamentos publicados pela Câmara.
# MAGIC
# MAGIC Análise do dado que embasou cada regra (jan-mar/2025, 54.573 lançamentos):
# MAGIC
# MAGIC | Regra | Observado no dado | Decisão |
# MAGIC |---|---|---|
# MAGIC | `chave_nula_ou_repetida` | a API não tem id e a chave é construída aqui (seção 3). Chave repetida faz o `MERGE` falhar ou duplicar | FALHA |
# MAGIC | `deputado_sem_cadastro` | toda despesa vem de um deputado da lista da legislatura; despesa sem deputado indica erro na extração | FALHA |
# MAGIC | `liquido_maior_que_documento` | 0 linhas: o reembolso não passa do valor do documento; se passar, a conversão de valor está errada | FALHA |
# MAGIC | `data_no_futuro` | 0 linhas: a data mais recente é 2025-06-26, anterior à extração; data futura indica data errada | FALHA |
# MAGIC | `valor_fora_da_faixa` | menor valor -3.912,52 (estorno de passagem), maior 70.000,00 (fretamento de aeronave). Faixa de cerca de 2 vezes os extremos: -10 mil a 150 mil, diferente de zero | MARCA |
# MAGIC | `data_longe_da_competencia` | a data do documento vai de 349 dias antes a 89 dias depois do mês da cota. Datas no mês seguinte são comuns (faturas); acima de 90 dias de distância é marcado | MARCA |
# MAGIC | `cnpj_cpf_invalido` | 4 "CNPJs" fictícios que não passam no dígito verificador (2.908 linhas em jan-mar; 8.503 no ano): `00000000000001`/`02`/`06` são telefonia interna da Câmara ("CELULAR FUNCIONAL", "LINHA DIRETA", "RAMAL"), e `00000000000010` agrupa fornecedores estrangeiros sem CNPJ (Adobe, Zoom, ChatGPT). Gasto real, sem fornecedor identificável. Ficam na Silver e não entram no ranking de fornecedores da Gold | MARCA |
# MAGIC | `liquido_diferente_de_documento_menos_glosa` | 24 linhas em que o reembolso difere de documento menos glosa, sem glosa que explique (ex.: documento de 11.500,00, líquido de 5.750,00, glosa 0). A causa não aparece no dado | MARCA |
# MAGIC
# MAGIC Regras descartadas após análise do dado:
# MAGIC - "O gasto do deputado no mês não passa da cota mensal": 242 meses de deputado passam. O saldo não usado da cota
# MAGIC   acumula ao longo do ano, então a regra marcaria gasto legítimo.
# MAGIC - "A data do documento está no mês da despesa": 4.189 lançamentos não estão. `ano`/`mes` é a competência da cota e
# MAGIC   a data é a do documento; por isso a regra acima só considera distâncias acima de 90 dias.

# COMMAND ----------

inicio_mes = F.make_date("ano", "mes", F.lit(1))
cadastro = (spark.table(f"{CATALOGO}.silver.deputados")
                 .select("id_deputado").distinct().withColumn("_tem_cadastro", F.lit(True)))

# CNPJ (14 dígitos) e CPF (11): confere os dois dígitos verificadores
CNPJ_CPF_VALIDO = """
CASE
  WHEN cnpj_cpf_fornecedor IS NULL THEN false
  WHEN length(cnpj_cpf_fornecedor) = 14 THEN
       pmod(11 - pmod(aggregate(sequence(0, 11), 0, (a, i) -> a + _dig[i] * array(5,4,3,2,9,8,7,6,5,4,3,2)[i]), 11), 11) % 10 = _dig[12]
   AND pmod(11 - pmod(aggregate(sequence(0, 12), 0, (a, i) -> a + _dig[i] * array(6,5,4,3,2,9,8,7,6,5,4,3,2)[i]), 11), 11) % 10 = _dig[13]
  WHEN length(cnpj_cpf_fornecedor) = 11 THEN
       pmod(aggregate(sequence(0, 8), 0, (a, i) -> a + _dig[i] * (10 - i)) * 10, 11) % 10 = _dig[9]
   AND pmod(aggregate(sequence(0, 9), 0, (a, i) -> a + _dig[i] * (11 - i)) * 10, 11) % 10 = _dig[10]
  ELSE false
END"""

dq = (candidatas
    .withColumn("_repeticoes", F.count("*").over(Window.partitionBy("id_despesa")))
    .withColumn("_dig", F.expr("transform(slice(split(cnpj_cpf_fornecedor, ''), 1, length(cnpj_cpf_fornecedor)), x -> cast(x AS int))"))
    .join(cadastro, "id_deputado", "left"))

# (nome, decisão, expressão verdadeira quando a linha viola a regra)
REGRAS = [
    ("chave_nula_ou_repetida",      "FALHA", F.col("id_despesa").isNull() | (F.col("_repeticoes") > 1)),
    ("deputado_sem_cadastro",       "FALHA", F.col("_tem_cadastro").isNull()),
    ("liquido_maior_que_documento", "FALHA", F.abs("valor_liquido") > F.abs("valor_documento")),
    ("data_no_futuro",              "FALHA", F.col("data_documento") > F.to_date("_extraido_em")),
    ("valor_fora_da_faixa",         "MARCA", (F.col("valor_documento") == 0)
                                             | ~F.col("valor_documento").between(-10000, 150000)),
    ("data_longe_da_competencia",   "MARCA", (F.col("data_documento") < F.date_sub(inicio_mes, 90))
                                             | (F.col("data_documento") > F.date_add(F.last_day(inicio_mes), 90))),
    ("cnpj_cpf_invalido",           "MARCA", ~F.expr(CNPJ_CPF_VALIDO)),
    ("liquido_diferente_de_documento_menos_glosa", "MARCA",
        F.abs(F.abs("valor_liquido") - (F.abs("valor_documento") - F.coalesce("valor_glosa", F.lit(0)))) > 0.005),
]
viola = {nome: F.coalesce(expr, F.lit(False)) for nome, _, expr in REGRAS}   # campo nulo não viola a regra; nulos são tratados no contrato

contagem = dq.agg(*[F.count_if(viola[nome]).alias(nome) for nome, _, _ in REGRAS]).first()
total = candidatas.count()
resultado = [(nome, decisao, contagem[nome], round(100 * contagem[nome] / total, 3)) for nome, decisao, _ in REGRAS]
display(spark.createDataFrame(resultado, "regra string, decisao string, linhas_que_violam long, pct double"))

# COMMAND ----------

# MAGIC %md
# MAGIC As regras FALHA interrompem o Job antes do `MERGE`. As regras MARCA preenchem a coluna `dq_alertas`. Exemplos de
# MAGIC cada regra marcada:

# COMMAND ----------

falhas = [(nome, n) for nome, decisao, n, _ in resultado if decisao == "FALHA" and n > 0]
assert not falhas, f"regras de qualidade do tipo FALHA violadas: {falhas}"

marcas = [nome for nome, decisao, _ in REGRAS if decisao == "MARCA"]
origem = (dq
    .withColumn("dq_alertas", F.array_compact(F.array(*[F.when(viola[n], F.lit(n)) for n in marcas])))
    .withColumn("_atualizado_na_silver", F.current_timestamp())
    .select(*COLUNAS))                       # mesmos nomes e ordem do contrato

display(origem.where(F.size("dq_alertas") > 0)
              .withColumn("alerta", F.explode("dq_alertas"))
              .withColumn("_n", F.row_number().over(Window.partitionBy("alerta").orderBy("id_despesa")))
              .where("_n <= 3")
              .select("alerta", "tipo_despesa", "fornecedor", "cnpj_cpf_fornecedor", "ano", "mes",
                      "data_documento", "valor_documento", "valor_glosa", "valor_liquido"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. MERGE por chave com condição de versão
# MAGIC
# MAGIC | Origem | Silver | Resultado |
# MAGIC |---|---|---|
# MAGIC | `id_despesa` novo | não existe | `WHEN NOT MATCHED`: INSERT |
# MAGIC | `id_despesa` existente, de extração mais recente e com atributos diferentes | versão anterior | UPDATE |
# MAGIC | `id_despesa` existente, da mesma extração ou sem mudança | mesma versão | nenhuma alteração |
# MAGIC | - | `id_despesa` ausente da extração mais recente do mês | `WHEN NOT MATCHED BY SOURCE`: DELETE |
# MAGIC
# MAGIC Sem a condição de versão, cada execução reescreveria todas as linhas, e uma extração antiga relida da Bronze
# MAGIC poderia desfazer uma correção. Sem o `_hash_atributos`, cada nova extração de um mês sem mudanças reescreveria o
# MAGIC mês inteiro.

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
# MAGIC ## 6. Segundo MERGE
# MAGIC A mesma origem é aplicada de novo. Nenhuma linha deve ser inserida, atualizada ou apagada; se alguma for, o `MERGE`
# MAGIC não é idempotente e o Job falha.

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
# MAGIC ## 7. Conferência da Silver contra a Bronze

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

# COMMAND ----------

# MAGIC %md
# MAGIC Resumo dos alertas de qualidade na Silver.

# COMMAND ----------

display(spark.sql(f"""
    SELECT coalesce(alerta, '(nenhum)') AS alerta, count(*) AS lancamentos, sum(valor_liquido) AS valor_liquido
    FROM {SILVER} LATERAL VIEW OUTER explode(dq_alertas) e AS alerta
    GROUP BY ALL ORDER BY lancamentos DESC
"""))
