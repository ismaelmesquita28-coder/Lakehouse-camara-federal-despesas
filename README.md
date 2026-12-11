# Lakehouse-camara-federal-despesas

Pipeline medalhão no Databricks Free Edition com a API de Dados Abertos da Câmara dos Deputados: da API até
a Gold, com conferência em cada camada, `MERGE` idempotente e um Job descrito em `databricks.yml`.

## A pergunta

Onde vai o dinheiro da cota parlamentar (CEAP)?

Cada deputado tem uma cota mensal para despesas do mandato (passagens, divulgação, aluguel de carro, escritório...).
A Câmara publica cada lançamento. A pergunta foi dividida em quatro, uma por tabela Gold:

| Pergunta | Tabela Gold | Resposta em 2025 (ano inteiro, prod) |
|---|---|---|
| Em que se gasta, mês a mês? | `gold.gasto_por_tipo_mes` | Divulgação da atividade parlamentar: 38,6% do total. Depois: passagens SIGEPA (18,3%), locação de veículos (15,8%), escritório (12,6%) |
| Quem recebe? | `gold.maiores_fornecedores` | TAM (11,8%), GOL (4,2%), AZUL (2,8%), Facebook (1,2%) e uma locadora de veículos (1,2%), entre 22.218 fornecedores |
| Quais estados gastam mais por deputado? | `gold.gasto_por_uf_mes` | RR, AC e RO gastam mais por deputado (cerca de R$ 600 mil no ano); SP, GO e DF, menos (R$ 430 mil a 470 mil) |
| Quais partidos gastam mais por deputado? | `gold.gasto_por_partido_mes` | Entre os 18 partidos com 5 ou mais deputados, a diferença é pequena: PSB (R$ 46,2 mil por deputado e mês), PDT e Republicanos no topo; PL, a maior bancada, R$ 40,9 mil; NOVO, R$ 26,2 mil, bem abaixo dos demais |

Total de 2025: R$ 264.147.764,15 em 235.725 lançamentos.

As respostas também estão no dashboard `Cota parlamentar (CEAP)`, publicado pelo bundle (ver [Dashboard](#dashboard)).

## A API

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

## Desenho das camadas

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
```

| Etapa | Como |
|---|---|
| API para landing | `01_bronze.py` extrai e grava um arquivo JSON por extração, nunca sobrescrito |
| Landing para Bronze | Auto Loader com `availableNow` e um checkpoint por tópico |
| Bronze para Silver | `02_silver_*.py`: `MERGE` por chave com versão |
| Silver para Gold | `03_gold.py`: `CREATE OR REPLACE`, conferida contra a Silver |
| Gold para dashboard | `dashboards/cota_parlamentar.lvdash.json`, publicado pelo bundle |

| Camada | Notebook | Garante |
|---|---|---|
| setup | `src/00_setup.py` | catálogo, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints`; só `IF NOT EXISTS` |
| Landing + Bronze | `src/01_bronze.py`: um notebook; o widget `topico` define endpoint, pasta e tabela | mês gravado inteiro ou não gravado; cada arquivo relido e conferido contra o `X-Total-Count` da API; Bronze conferida contra a landing |
| Silver | `src/02_silver_deputados.py`, `src/02_silver_despesas.py`, `src/02_silver_filiacao.py` | `CREATE TABLE` com schema explícito e `COMMENT` em toda coluna; escopo escrito com contagens; regras de qualidade; `MERGE` executado duas vezes, e o 2º não altera nenhuma linha; Silver conferida contra a Bronze |
| Gold | `src/03_gold.py` | `CREATE OR REPLACE`; `COMMENT` na tabela e em toda coluna; soma e número de lançamentos conferidos contra a Silver, no total e mês a mês, com diferença zero |

## Grão, chave, versão e escopo

| Tabela | Grão (1 linha =) | Chave | Versão | Escopo |
|---|---|---|---|---|
| `bronze.deputados_raw` | 1 extração da lista de uma legislatura | `_source_file` | `extraido_em` (carimbo UTC no nome do arquivo) | toda extração fica, inclusive as repetidas: a Bronze é o histórico |
| `bronze.despesas_raw` | 1 extração de 1 mês, com o array de deputados e o de despesas | `_source_file` | `extraido_em` | idem; o Auto Loader só lê arquivo novo |
| `bronze.historico_raw` | 1 extração do histórico dos deputados de uma legislatura | `_source_file` | `extraido_em` | idem |
| `silver.deputados` | 1 deputado em 1 partido, numa legislatura | `(legislatura, id_deputado, sigla_partido)` | `_extraido_em`; atualiza só se a extração é mais recente e o `_hash_atributos` mudou | só a extração mais nova de cada legislatura; 22 linhas idênticas da API (879 para 857) removidas; 649 deputados, 185 com mais de um partido |
| `silver.despesas` | 1 lançamento da cota | `id_despesa` = SHA-256 de `(id_deputado, ano, mes, tipo_despesa, cnpj_cpf_fornecedor, cod_documento, num_documento, parcela, data_documento, valor_documento)` + `seq` | `_extraido_em` + `_hash_atributos`, como acima; lançamento ausente da extração mais recente é apagado (`WHEN NOT MATCHED BY SOURCE`) | só a extração mais recente de cada `(ano, mes)`. Nenhuma linha é filtrada: estornos, telefonia sem documento, glosa nula e alertas de qualidade ficam, marcados (`estorno`, `dq_alertas`) |
| `silver.filiacao_partidaria` | 1 período de um deputado em um partido | `(id_deputado, inicio)` | `_extraido_em` + `_hash_atributos` | eventos do histórico ordenados por data; um período novo a cada troca de partido; sem os registros de início de legislatura (data fixa, ver Decisões) |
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

## Decisões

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

## Rodar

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

## Job (`resources/lakehouse_camara_federal_despesas.job.yml`)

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
```

| Onde | Parâmetro | Para quê |
|---|---|---|
| Job | `catalogo`, `legislatura`, `ano`, `meses` | valem para todas as tasks; vêm das variáveis do bundle (dev usa `camara_dev` e `1,2,3`, prod usa `camara` e `todos`) |
| Task `bronze_*` | `topico` (`deputados` / `despesas` / `historico`), `extrair` | o mesmo notebook `01_bronze.py` vira três tasks |

`silver_despesas` e `silver_filiacao` esperam também `silver_deputados`, porque as regras de qualidade conferem que
todo deputado da despesa tem cadastro e que todo deputado tem ao menos um período de filiação. As tasks de Bronze
tentam de novo até 2 vezes (a API às vezes oscila, e tentar de novo é seguro); o Job tem limite de 2 h.

### Execução de referência

[Run 366374241533499](https://dbc-b8936182-5138.cloud.databricks.com/jobs/34184031709909/runs/366374241533499) no
prod (ano de 2025): 8 de 8 tasks com sucesso na 1ª tentativa, em 18 min 23 s. A Gold soma R$ 264.147.764,15 nas
quatro tabelas, igual à Silver, nos 12 meses. Como o ano já tinha sido extraído antes, o 1º `MERGE` da Silver de
despesas não alterou nenhuma linha: a Câmara não mudou nada entre as duas extrações. O link abre só para quem tem
acesso ao workspace do autor.

## Dashboard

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

## Chaves e credenciais

A API da Câmara não usa chave: é pública, e o código não manda nenhum cabeçalho de autenticação (`chamar()` em
`src/01_bronze.py` só envia `Accept: application/json`). A única credencial do projeto é a do Databricks CLI,
que fica no perfil do usuário (`~/.databrickscfg`, criado por `databricks auth login`) e nunca dentro do
repositório. O `databricks.yml` não tem endereço de workspace.

Conferência nos arquivos atuais e em todas as versões de todos os commits (uma chave apagada de um arquivo continua
no histórico):

```bash
P='dapi[0-9a-f]{20,}|ghp_|github_pat_|sk-[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN|password|senha|secret|token|api[_-]?key|authorization|bearer'
git grep -n -i -E "$P" -- . ':!README.md' ':!.gitignore'                    # arquivos atuais: nenhum resultado
git log --all -p -- . ':!README.md' ':!.gitignore' | grep -i -E "^[+-].*($P)"  # histórico inteiro: nenhum resultado
```

O README e o `.gitignore` ficam fora da busca porque citam essas palavras. O `.gitignore` bloqueia `.databrickscfg`, `.env`, chaves (`*.pem`, `*.key`) e a pasta `.databricks/` do CLI.

## Repositório e Git folder

- GitHub: https://github.com/ismaelmesquita28-coder/Lakehouse-camara-federal-despesas
- Git folder no Databricks: `/Workspace/Users/<seu usuário>/Lakehouse-camara-federal-despesas`, ligado a este
  repositório pela conta do GitHub vinculada ao workspace (Settings > Linked accounts).

O histórico tem um commit por etapa do projeto (estrutura, landing, Bronze, Silver, qualidade, Gold). Para
atualizar o workspace com o que foi enviado ao GitHub, use Pull no Git folder.
