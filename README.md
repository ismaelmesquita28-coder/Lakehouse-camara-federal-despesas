# Lakehouse - Análise de Despesas com Cota Parlamentar da Câmara Federal de 2025

Pipeline medalhão no Databricks Free Edition com a API de Dados Abertos da Câmara dos Deputados: da API até
a Gold, com conferência em cada camada, `MERGE` idempotente e um Job descrito em `databricks.yml`.

## 1. 🎯 Objetivo

Transformar os dados públicos da cota parlamentar (CEAP), publicados lançamento a lançamento pela Câmara dos
Deputados, em tabelas confiáveis que mostram para onde vai esse dinheiro: em que é gasto, quem recebe e como o gasto
se distribui por estado e por partido.

Para isso, o projeto constrói um pipeline de dados com estas metas:

| Meta | Como é atendida |
|---|---|
| Guardar o dado como a API entregou | landing e Bronze mantêm cada extração completa, sem sobrescrever |
| Entregar dados limpos e com regras claras | Silver com schema explícito, chave, versão, escopo e regras de qualidade |
| Responder a pergunta de negócio | quatro tabelas Gold e um dashboard |
| Provar que os números estão certos | conferência em cada camada e de ponta a ponta, da API até a Gold |
| Poder rodar de novo sem duplicar nem perder dados | `MERGE` por chave com versão e prova de idempotência do pipeline inteiro |
| Rodar em qualquer workspace, sem passos manuais | Databricks Asset Bundle com Job, dashboard e targets `dev` e `prod` |

Fora do escopo: anos anteriores a 2025, outras legislaturas além da 57 (o código aceita, mas não foi executado) e
análise de irregularidades. As regras de qualidade marcam dados suspeitos; não julgam a despesa.

## 2. ❓ A pergunta

Onde vai o dinheiro da cota parlamentar (CEAP)?

Cada deputado tem uma cota mensal para despesas do mandato (passagens, divulgação, aluguel de carro, escritório...).
A Câmara publica cada lançamento. A pergunta foi dividida em quatro, uma por tabela Gold:

| Pergunta | Tabela Gold | Resposta em 2025 (ano inteiro, prod) |
|---|---|---|
| Em que se gasta, mês a mês? | `gold.gasto_por_tipo_mes` | Divulgação da atividade parlamentar: 38,6% do total. Depois: passagens SIGEPA (18,3%), locação de veículos (15,8%), escritório (12,6%) |
| Quem recebe? | `gold.maiores_fornecedores` | TAM (11,8%), GOL (4,2%), AZUL (2,8%), Facebook (1,2%) e uma locadora de veículos (1,2%), entre 22.218 fornecedores |
| Quais estados gastam mais por deputado? | `gold.gasto_por_uf_mes` | RR, AC e RO gastam mais por deputado (cerca de R$ 600 mil no ano); SP, GO e DF, menos (R$ 430 mil a 470 mil) |
| Quais partidos gastam mais por deputado? | `gold.gasto_por_partido_mes` | Entre os 18 partidos com 5 ou mais deputados, a diferença é pequena: PSB (R$ 46,2 mil por deputado e mês), PDT e Republicanos no topo; PL, a maior bancada, R$ 40,9 mil; NOVO, R$ 26,2 mil, bem abaixo dos demais |

Total de 2025: R$ 264.147.764,85 em 235.725 lançamentos.

As respostas estão em gráficos no [portal de relatórios](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/), publicado no GitHub Pages e aberto a qualquer pessoa, e no dashboard `Cota parlamentar (CEAP)` do workspace, publicado pelo bundle (ver [Dashboard e relatórios](#10--dashboard-e-relatórios)).

## 3. 🔌 A API

`https://dadosabertos.camara.leg.br/api/v2`: pública, sem autenticação, JSON, paginada.

| Endpoint | O que traz | Como é chamado |
|---|---|---|
| `/deputados?idLegislatura=57` | lista de deputados da legislatura (2023–2027) | uma vez por execução |
| `/deputados/{id}/despesas?ano=&mes=` | lançamentos da cota de um deputado num mês | uma chamada paginada por deputado e por mês: 649 por mês (todos os deputados da legislatura), 6 em paralelo |
| `/deputados/{id}/historico` | eventos do mandato (posse, licença, troca de partido) com data e o partido no momento | uma chamada por deputado, sem paginação |

Motivo da escolha: dados públicos, sem chave de acesso, com problemas comuns em dados reais: não há id de
lançamento, o sinal do valor varia com o tipo de reembolso, o formato de um campo mudou no meio do ano e há CNPJs
fictícios. Cada um gerou uma decisão documentada abaixo.

Extração: páginas de 100 itens seguindo o link `next`; até 6 tentativas com espera crescente (1, 2, 4... segundos)
em erro 429, 5xx ou de rede; o total de cada chamada (`X-Total-Count`) é salvo junto com o dado para conferência.

## 4. 🧱 Desenho das camadas

```mermaid
flowchart TB
    subgraph API["API da Câmara"]
        A1["/deputados"]
        A2["/deputados/{id}/despesas"]
        A3["/deputados/{id}/historico"]
    end

    subgraph LAND["Landing: volume bronze.landing"]
        L1["deputados/legislatura=57/*.json"]
        L2["despesas/ano=/mes=/*.json"]
        L3["historico/legislatura=57/*.json"]
    end

    subgraph BRZ["Bronze: o JSON como veio + total da API"]
        B1[("deputados_raw")]
        B2[("despesas_raw")]
        B3[("historico_raw")]
    end

    subgraph SLV["Silver: tipada, com contrato e qualidade"]
        S1[("deputados")]
        S2[("despesas")]
        S3[("filiacao_partidaria")]
    end

    subgraph GLD["Gold: respostas"]
        G1[("gasto_por_tipo_mes")]
        G2[("maiores_fornecedores")]
        G3[("gasto_por_uf_mes")]
        G4[("gasto_por_partido_mes")]
    end

    D["Dashboard<br/>Cota parlamentar (CEAP)"]
    R["Relatórios<br/>GitHub Pages"]

    A1 -- "01_bronze.py extrai" --> L1
    A2 -- "01_bronze.py extrai" --> L2
    A3 -- "01_bronze.py extrai" --> L3
    L1 -- "Auto Loader" --> B1
    L2 -- "Auto Loader" --> B2
    L3 -- "Auto Loader" --> B3
    B1 -- "MERGE" --> S1
    B2 -- "MERGE" --> S2
    B3 -- "MERGE" --> S3
    S1 -. "qualidade: deputado existe" .-> S2
    S1 -. "qualidade: deputado tem período" .-> S3
    S2 --> G1 & G2 & G3 & G4
    S1 -- "UF" --> G3
    S3 -- "partido na data" --> G4
    G1 & G2 & G3 & G4 --> D
    G1 & G2 & G3 & G4 -- "gerar_relatorios.py" --> R
```

| Etapa | Como |
|---|---|
| API para landing | `01_bronze.py` extrai e grava um arquivo JSON por extração, nunca sobrescrito |
| Landing para Bronze | Auto Loader com `availableNow` e um checkpoint por tópico |
| Bronze para Silver | `02_silver_*.py`: `MERGE` por chave com versão |
| Silver para Gold | `03_gold.py`: `CREATE OR REPLACE`, conferida contra a Silver |
| Gold para dashboard | `dashboards/cota_parlamentar.lvdash.json`, publicado pelo bundle |
| Gold para relatórios | `relatorios/gerar_relatorios.py` lê a Gold e grava as páginas em `docs/`, publicadas pelo GitHub Pages |

| Camada | Notebook | Garante |
|---|---|---|
| setup | `src/00_setup.py` | catálogo, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints`; só `IF NOT EXISTS` |
| Landing + Bronze | `src/01_bronze.py`: um notebook; o widget `topico` define endpoint, pasta e tabela | mês gravado inteiro ou não gravado; cada arquivo relido e conferido contra o `X-Total-Count` da API; Bronze conferida contra a landing |
| Silver | `src/02_silver_deputados.py`, `src/02_silver_despesas.py`, `src/02_silver_filiacao.py` | `CREATE TABLE` com schema explícito e `COMMENT` em toda coluna; escopo escrito com contagens; regras de qualidade; `MERGE` executado duas vezes, e o 2º não altera nenhuma linha; Silver conferida contra a Bronze |
| Gold | `src/03_gold.py` | `CREATE OR REPLACE`; `COMMENT` na tabela e em toda coluna; soma e número de lançamentos conferidos contra a Silver, no total e mês a mês, com diferença zero |
| Conferência | `src/04_conferencia.py` | conferência de ponta a ponta (API até Gold) e prova de idempotência do pipeline inteiro (ver [Conferência e idempotência](#6--conferência-e-idempotência)) |

## 5. 🔑 Grão, chave, versão e escopo

| Tabela | Grão (1 linha =) | Chave | Versão | Escopo |
|---|---|---|---|---|
| `bronze.deputados_raw` | 1 extração da lista de uma legislatura | `_source_file` | `extraido_em` (carimbo UTC no nome do arquivo) | toda extração fica, inclusive as repetidas: a Bronze é o histórico |
| `bronze.despesas_raw` | 1 extração de 1 mês, com o array de deputados e o de despesas | `_source_file` | `extraido_em` | idem; o Auto Loader só lê arquivo novo |
| `bronze.historico_raw` | 1 extração do histórico dos deputados de uma legislatura | `_source_file` | `extraido_em` | idem |
| `silver.deputados` | 1 deputado em 1 partido, numa legislatura | `(legislatura, id_deputado, sigla_partido)` | `_extraido_em`; atualiza só se a extração é mais recente e o `_hash_atributos` mudou | só a extração mais nova de cada legislatura; 22 linhas idênticas da API (879 para 857) removidas; 649 deputados, 185 com mais de um partido |
| `silver.despesas` | 1 lançamento da cota | `id_despesa` = SHA-256 de `(id_deputado, ano, mes, tipo_despesa, cnpj_cpf_fornecedor, cod_documento, num_documento, parcela, data_documento, valor_documento)` + `seq` | `_extraido_em` + `_hash_atributos`, como acima; lançamento ausente da extração mais recente é apagado (`WHEN NOT MATCHED BY SOURCE`) | só a extração mais recente de cada `(ano, mes)`. Nenhuma linha é filtrada: estornos, telefonia sem documento, glosa nula e alertas de qualidade ficam, marcados (`estorno`, `dq_alertas`) |
| `silver.filiacao_partidaria` | 1 período de um deputado em um partido | `(id_deputado, inicio)` | `_extraido_em` + `_hash_atributos` | eventos do histórico ordenados por data; um período novo a cada troca de partido; sem os registros de início de legislatura (data fixa, ver seção 7) |
| `gold.gasto_por_tipo_mes` | 1 mês × 1 tipo de despesa | `(ano, mes, tipo_despesa)` | recalculada a cada execução | todos os lançamentos da Silver |
| `gold.maiores_fornecedores` | 1 fornecedor (CNPJ/CPF) no período | `cnpj_cpf_fornecedor` | recalculada | sem os 4 CNPJs fictícios (ver abaixo); a conferência soma esse valor de volta |
| `gold.gasto_por_uf_mes` | 1 mês × 1 UF | `(ano, mes, sigla_uf)` | recalculada | todos os lançamentos; UF tirada uma vez por deputado, para não repetir o gasto de quem trocou de partido |
| `gold.gasto_por_partido_mes` | 1 mês × 1 partido | `(ano, mes, sigla_partido)` | recalculada | todos os lançamentos; partido do deputado na data do documento (sem data: último dia do mês de competência) |

Chave da despesa: a API não tem id de lançamento. `codDocumento` vem `0` na telefonia e se repete na emissão e no
estorno de uma passagem. Com os 10 campos acima ainda restam empates exatos (94 linhas no ano), separados pelo `seq`,
numerado pela ordem de `hash_atributos` para que a mesma extração gere sempre o mesmo id.

Versão: a Câmara republica meses passados. Extrair de novo um mês sem mudanças não altera nenhuma linha; um
lançamento corrigido pela Câmara é atualizado e um excluído é apagado.

Qualidade (`silver.despesas`): 4 regras interrompem o Job (chave nula ou repetida, deputado sem cadastro, líquido
maior que o documento, data no futuro), todas com 0 linhas. Outras 4 marcam a linha em `dq_alertas` (valor fora da
faixa, data longe da competência, CNPJ/CPF inválido, líquido diferente de documento menos glosa). A contagem e a
justificativa de cada regra estão na seção 4.1 do notebook.

## 6. ✅ Conferência e idempotência

### 6.1. 🔍 Conferência em cada camada

| Camada | Onde | O que confere | Resultado no prod (ano de 2025) |
|---|---|---|---|
| setup | `00_setup.py`, seção 2 | catálogo, 3 schemas e 2 volumes existem, com o `COMMENT` esperado (`information_schema`) | 6 de 6 objetos |
| Landing | `01_bronze.py`, seção 5.1 | cada arquivo relido tem o número de itens que o `X-Total-Count` da API informou | todos batem |
| Bronze | `01_bronze.py`, seção 7; `04_conferencia.py`, seção 1 | o total da API bate com os itens de cada linha; todo arquivo da landing virou exatamente uma linha | 54 arquivos, 54 linhas, nenhum sobrando |
| Silver | `02_silver_*.py`, última seção | linhas e chaves únicas batem com a extração mais recente da Bronze; regras de qualidade | despesas: 235.725 = Bronze; deputados: 857 pares (deputado, partido); filiação: 5.104 eventos em 1.289 períodos |
| Gold | `03_gold.py`, seção 5 | soma e lançamentos de cada tabela batem com a Silver, no total e mês a mês | diferença zero nas 4 tabelas |
| Ponta a ponta | `04_conferencia.py`, seção 2 | o número da API chega igual à Bronze, à Silver e às 3 tabelas Gold mensais; o valor da Silver chega igual à Gold | os 12 meses e os 3 tópicos batem |

Cascata das despesas no prod (`04_conferencia.py`, seção 2):

| Mês | API | Bronze | Silver | Gold tipo | Gold UF | Gold partido | Valor Silver | Valor Gold |
|---|---|---|---|---|---|---|---|---|
| 2025-01 | 13.948 | 13.948 | 13.948 | 13.948 | 13.948 | 13.948 | 17.901.508,94 | 17.901.508,94 |
| 2025-02 | 20.398 | 20.398 | 20.398 | 20.398 | 20.398 | 20.398 | 21.640.116,52 | 21.640.116,52 |
| 2025-03 | 20.227 | 20.227 | 20.227 | 20.227 | 20.227 | 20.227 | 21.590.719,69 | 21.590.719,69 |
| 2025-04 | 21.664 | 21.664 | 21.664 | 21.664 | 21.664 | 21.664 | 22.476.574,32 | 22.476.574,32 |
| 2025-05 | 21.474 | 21.474 | 21.474 | 21.474 | 21.474 | 21.474 | 22.280.462,00 | 22.280.462,00 |
| 2025-06 | 19.608 | 19.608 | 19.608 | 19.608 | 19.608 | 19.608 | 21.919.813,48 | 21.919.813,48 |
| 2025-07 | 20.377 | 20.377 | 20.377 | 20.377 | 20.377 | 20.377 | 23.141.598,95 | 23.141.598,95 |
| 2025-08 | 21.554 | 21.554 | 21.554 | 21.554 | 21.554 | 21.554 | 22.686.181,74 | 22.686.181,74 |
| 2025-09 | 21.346 | 21.346 | 21.346 | 21.346 | 21.346 | 21.346 | 22.544.514,23 | 22.544.514,23 |
| 2025-10 | 21.935 | 21.935 | 21.935 | 21.935 | 21.935 | 21.935 | 23.757.687,27 | 23.757.687,27 |
| 2025-11 | 18.183 | 18.183 | 18.183 | 18.183 | 18.183 | 18.183 | 22.252.409,80 | 22.252.409,80 |
| 2025-12 | 15.011 | 15.011 | 15.011 | 15.011 | 15.011 | 15.011 | 21.956.177,91 | 21.956.177,91 |
| Ano | 235.725 | 235.725 | 235.725 | 235.725 | 235.725 | 235.725 | 264.147.764,85 | 264.147.764,85 |

Deputados: a API informa 879 itens, a Bronze tem 879, e a Silver tem 857, igual ao número de pares (deputado, partido)
distintos da Bronze. Histórico: a API informa 6.906 eventos, a Bronze tem 6.906, e a Silver soma 5.104, igual aos
eventos com partido e data, sem os registros de início de legislatura.

### 6.2. 🔁 Prova de idempotência

A idempotência é provada em três níveis. Todos interrompem o Job se falharem.

| Nível | Como | Esperado | Resultado |
|---|---|---|---|
| `MERGE` | cada Silver aplica o mesmo `MERGE` duas vezes seguidas | o 2º não insere, atualiza nem apaga nenhuma linha | 0 linhas nas 3 Silver |
| Nova extração | cada execução do Job extrai de novo e grava um arquivo novo na landing | a Bronze ganha uma versão; a Silver só muda se a Câmara mudou o dado | prod: o 1º `MERGE` de despesas alterou 0 das 235.725 linhas, nas duas últimas execuções |
| Pipeline inteiro | `04_conferencia.py` fotografa as 10 tabelas, executa de novo a Bronze (sem extração), as 3 Silver e a Gold, e fotografa outra vez | mesmas linhas e mesmo checksum do conteúdo em todas; 0 linhas inseridas, atualizadas ou apagadas na Bronze e na Silver | 10 de 10 tabelas iguais |

O checksum é a soma do `xxhash64` de cada linha inteira, então não depende da ordem das linhas. A Gold é recriada
por `CREATE OR REPLACE` e ganha uma versão Delta nova; por isso, para ela, a prova é o conteúdo igual. Para isso a
Gold precisa ser determinística: o nome do fornecedor usa `mode(fornecedor, true)` e o tipo principal usa
`max_by` com desempate pelo nome, para que um empate dê sempre o mesmo resultado.

Prova do pipeline inteiro no prod (execução 760146181389869, [relatório da task `conferencia`](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/execucao/08_conferencia.html)):

| Tabela | Linhas antes | Linhas depois | Mesmo conteúdo | Versão Delta antes, depois | Linhas alteradas |
|---|---|---|---|---|---|
| `bronze.deputados_raw` | 4 | 4 | sim | 8, 9 | 0 |
| `bronze.despesas_raw` | 48 | 48 | sim | 9, 10 | 0 |
| `bronze.historico_raw` | 2 | 2 | sim | 4, 5 | 0 |
| `silver.deputados` | 857 | 857 | sim | 8, 10 | 0 |
| `silver.despesas` | 235.725 | 235.725 | sim | 6, 8 | 0 |
| `silver.filiacao_partidaria` | 1.289 | 1.289 | sim | 4, 6 | 0 |
| `gold.gasto_por_tipo_mes` | 226 | 226 | sim | 39, 49 | recriada |
| `gold.maiores_fornecedores` | 22.218 | 22.218 | sim | 47, 59 | recriada |
| `gold.gasto_por_uf_mes` | 324 | 324 | sim | 35, 44 | recriada |
| `gold.gasto_por_partido_mes` | 245 | 245 | sim | 19, 29 | recriada |

As versões novas vêm do `COMMENT ON TABLE` da Bronze e dos dois `MERGE` de cada Silver: o histórico Delta registra
a operação mesmo quando nenhuma linha é gravada.

## 7. 🧭 Decisões

| Achado | Decisão |
|---|---|
| Com exatamente 100 itens, a API aponta para uma página 2 vazia com `X-Total-Count: 0` | o total usado é o da primeira página; o problema foi detectado pela conferência da landing |
| A API não tem id de lançamento: `codDocumento` vem `0` na telefonia e se repete na emissão e no estorno de passagem | chave composta + `seq` (acima) |
| `valorLiquido` vem negativo em despesas reembolsadas em lote (`cod_lote` preenchido) | `valor_liquido` com o sinal do documento; o original fica em `valor_liquido_api`. Sem isso, jan/2025 somaria -12,9 milhões |
| A partir de ago/2025 as passagens SIGEPA vêm com `codDocumento` em GUID, não número | `cod_documento` é `STRING`. Achado na 1ª execução do ano inteiro (prod), que falhou no cast; a Silver foi reconstruída a partir da Bronze |
| Auxílio-moradia vem sem glosa | `valor_glosa` aceita nulo, sem preencher com zero |
| 4 "CNPJs" fictícios (`00000000000001`/`02`/`06`: telefonia interna; `00000000000010`: fornecedores estrangeiros de software sem CNPJ) | regra de qualidade marca (`dq_alertas`); a Gold tira do ranking de fornecedores, porque sem CNPJ não há fornecedor identificável, mas mantém o gasto nas outras tabelas |
| 242 meses de deputado passam da cota mensal | não virou regra: o saldo da cota acumula ao longo do ano |
| Quem trocou de partido aparece uma vez por partido na lista `/deputados`, sem data | `silver.deputados` tem uma linha por deputado e partido |
| Os deputados que trocaram de partido somam 31% do gasto | o partido de cada despesa vem do histórico do mandato (`/deputados/{id}/historico`), pela data do documento |
| No histórico, os registros "Partido no início da legislatura" vêm todos com a data 2023-02-01 00:00, um por legislatura do deputado (inclusive a 58) | excluídos dos períodos; na primeira execução geraram 132 chaves repetidas, detectadas pela regra de qualidade |

## 8. 🚀 Rodar

O projeto é um Databricks Asset Bundle. O target `dev` grava no catálogo `camara_dev` com 3 meses; o `prod`
grava em `camara` com o ano inteiro. Nenhum endereço de workspace fica no repositório: o bundle usa o perfil do
Databricks CLI. Para rodar em outro workspace, basta fazer login nele antes.

```powershell
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev lakehouse_camara_federal_despesas
databricks bundle deploy -t prod
databricks bundle run -t prod lakehouse_camara_federal_despesas
```

Cada execução extrai de novo os meses pedidos e a lista de deputados: a landing guarda todas as versões, e a Silver
usa a mais nova de cada mês. Um mês leva cerca de 2 minutos (uma chamada por deputado); o ano inteiro, cerca de 17.

## 9. 🔄 Job (`resources/lakehouse_camara_federal_despesas.job.yml`)

```mermaid
flowchart LR
    setup --> bronze_deputados --> silver_deputados
    setup --> bronze_despesas --> silver_despesas
    setup --> bronze_historico --> silver_filiacao
    silver_deputados --> silver_despesas
    silver_deputados --> silver_filiacao
    silver_deputados --> gold
    silver_despesas --> gold
    silver_filiacao --> gold
    gold --> conferencia
```

| Onde | Parâmetro | Para quê |
|---|---|---|
| Job | `catalogo`, `legislatura`, `ano`, `meses` | valem para todas as tasks; vêm das variáveis do bundle (dev usa `camara_dev` e `1,2,3`, prod usa `camara` e `todos`) |
| Task `bronze_*` | `topico` (`deputados` / `despesas` / `historico`), `extrair` | o mesmo notebook `01_bronze.py` vira três tasks |
| Task `conferencia` | `reexecutar` (`sim` / `nao`) | `nao` faz só a conferência, sem a prova de idempotência |

`silver_despesas` e `silver_filiacao` esperam também `silver_deputados`, porque as regras de qualidade conferem que
todo deputado da despesa tem cadastro e que todo deputado tem ao menos um período de filiação. As tasks de Bronze
tentam de novo até 2 vezes (a API às vezes oscila, e tentar de novo é seguro); o Job tem limite de 2 h.
`conferencia` roda por último e executa de novo Bronze, Silver e Gold para provar a idempotência; leva cerca de
5 minutos, no dev e no prod.

### 9.1. 🏁 Execução de referência

Execução 760146181389869 no prod (ano de 2025), a partir da `main`: 9 de 9 tasks com sucesso na 1ª
tentativa, em 23 min 40 s, sendo 5 min 23 s da task `conferencia`. A Gold soma R$ 264.147.764,85 nas quatro tabelas,
igual à Silver, nos 12 meses. O ano inteiro foi extraído de novo, e o 1º `MERGE` da Silver de despesas não alterou
nenhuma linha: a Câmara não mudou nada desde a extração anterior. A conferência de ponta a ponta e a prova de
idempotência estão em [Conferência e idempotência](#6--conferência-e-idempotência).

## 10. 📊 Dashboard e relatórios

`resources/dashboard.yml` publica o dashboard AI/BI `Cota parlamentar (CEAP)`, definido em
`dashboards/cota_parlamentar.lvdash.json`. As consultas usam o catálogo do target (`camara_dev` ou `camara`) e o
schema `gold`, e o SQL warehouse é encontrado pelo nome (`Serverless Starter Warehouse`, variável `warehouse_id`).

| Visual | Fonte |
|---|---|
| Gasto total, lançamentos e fornecedores | `gold.gasto_por_tipo_mes`, `gold.maiores_fornecedores` |
| Gasto por mês | `gold.gasto_por_tipo_mes` |
| Em que se gasta | `gold.gasto_por_tipo_mes` |
| Quem recebe (15 maiores) | `gold.maiores_fornecedores` |
| Gasto médio por deputado e mês, por UF | `gold.gasto_por_uf_mes` |
| Gasto médio por deputado e mês, por partido (5 ou mais deputados) | `gold.gasto_por_partido_mes` |

### 10.1. 📈 Relatórios no GitHub Pages

O dashboard só abre para quem tem acesso ao workspace. Para quem não tem, as mesmas respostas estão no
[portal de relatórios](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/), com gráficos interativos (valor de cada barra ao passar o mouse), tabelas ordenáveis
e modo claro e escuro. As páginas trazem os dados embutidos e não dependem de nenhum serviço externo.

| Relatório | Pergunta | Fonte |
|---|---|---|
| [01 · Gasto mensal](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/relatorios/01_gasto_mensal.html) | Quanto a cota custa por mês? | `gold.gasto_por_tipo_mes` |
| [02 · Tipos de despesa](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/relatorios/02_tipos_de_despesa.html) | Em que se gasta? | `gold.gasto_por_tipo_mes` |
| [03 · Fornecedores](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/relatorios/03_fornecedores.html) | Quem recebe? | `gold.maiores_fornecedores` |
| [04 · Estados (UF)](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/relatorios/04_estados.html) | Quais estados gastam mais por deputado? | `gold.gasto_por_uf_mes` |
| [05 · Partidos](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/relatorios/05_partidos.html) | Quais partidos gastam mais por deputado? | `gold.gasto_por_partido_mes` |
| [06 · Governança e conferência](https://ismaelmesquita28-coder.github.io/Lakehouse-camara-federal-despesas/relatorios/06_governanca.html) | Os números estão certos e podem ser reproduzidos? | Bronze, Silver, Gold e a task `conferencia` |

O relatório 06 também traz os notebooks da execução de referência, exportados do Databricks com o resultado de cada
célula (`docs/execucao/`).

Para gerar de novo, depois de uma nova execução do Job:

```powershell
python relatorios/gerar_relatorios.py --catalogo camara
```

O script consulta a Gold pelo SQL warehouse com o Databricks CLI (o mesmo login do bundle), grava os dados em
`docs/relatorios/dados.json` e reescreve as páginas. O texto de cada resposta é calculado a partir dos dados. Os
gráficos são SVG desenhados por `docs/assets/graficos.js`, sem bibliotecas externas.

## 11. 🔐 Chaves e credenciais

A API da Câmara não usa chave: é pública, e o código não manda nenhum cabeçalho de autenticação (`chamar()` em
`src/01_bronze.py` só envia `Accept: application/json`). A única credencial do projeto é a do Databricks CLI,
que fica no perfil do usuário (`~/.databrickscfg`, criado por `databricks auth login`) e nunca dentro do
repositório. O `databricks.yml` não tem endereço de workspace.

Conferência nos arquivos atuais e em todas as versões de todos os commits (uma chave apagada de um arquivo continua
no histórico):

```bash
P='dapi[0-9a-f]{20,}|ghp_|github_pat_|sk-[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN|password|senha|secret|token|api[_-]?key|authorization|bearer'
F=(-- . ':!README.md' ':!.gitignore' ':!docs/relatorios')
git grep -n -i -E "$P" "${F[@]}"                          # arquivos atuais: nenhum resultado
git log --all -p "${F[@]}" | grep -i -E "^[+-].*($P)"     # histórico inteiro: nenhum resultado
```

O README e o `.gitignore` ficam fora da busca porque citam essas palavras. `docs/relatorios/` também fica, porque traz os
dados da API, e um dos tipos de despesa se chama "Aquisição de tokens e certificados digitais". O `.gitignore` bloqueia `.databrickscfg`, `.env`, chaves (`*.pem`, `*.key`) e a pasta `.databricks/` do CLI.

## 12. 📁 Repositório e Git folder

- GitHub: https://github.com/ismaelmesquita28-coder/Lakehouse-camara-federal-despesas
- Git folder no Databricks: `/Workspace/Users/<seu usuário>/Lakehouse-camara-federal-despesas`, ligado a este
  repositório pela conta do GitHub vinculada ao workspace (Settings > Linked accounts).

O nome do projeto aparece no título deste README e no nome do Job. O repositório, a pasta do Git folder, o nome do
bundle (`lakehouse-camara-federal-despesas`) e a chave do Job (`lakehouse_camara_federal_despesas`) mantêm o nome
técnico: mudar o nome do bundle muda a pasta de deploy no workspace e criaria um Job novo ao lado do antigo.

O histórico tem um commit por etapa do projeto (estrutura, landing, Bronze, Silver, qualidade, Gold). Para
atualizar o workspace com o que foi enviado ao GitHub, use Pull no Git folder.

## 13. 👤 Autor

| | |
|---|---|
| Desenvolvedor | Ismael Mesquita |
| GitHub | [ismaelmesquita28-coder](https://github.com/ismaelmesquita28-coder) |
| Trilha | Desafio Engenheiro de Dados Pleno (API, Databricks, Medalhão, Unity Catalog, Delta Lake, Bundle) |
