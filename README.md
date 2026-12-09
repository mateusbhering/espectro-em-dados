# Espectro em Dados

**Análise da prevalência do Transtorno do Espectro Autista (TEA) no Brasil com os dados do Censo Demográfico 2022 do IBGE, construída como um pipeline medalhão (Bronze → Silver → Gold) no Databricks Free Edition.**

![SQL](https://img.shields.io/badge/SQL-first-1f6feb)
![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-governan%C3%A7a-0b7285)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-tabelas-00ADD4)
![Python](https://img.shields.io/badge/Python-extra%C3%A7%C3%A3o-3776AB?logo=python&logoColor=white)
![Status](https://img.shields.io/badge/status-em%20andamento-f59e0b)
[![Licença: MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-green)](LICENSE)

<p align="center">
  <img src="docs/img/arquitetura.svg" alt="Arquitetura do projeto Espectro em Dados: APIs do IBGE, extração em Python, Volume no Unity Catalog, camadas Bronze, Silver e Gold, e próximas etapas" width="100%">
</p>

---

## Sumário

- [Objetivo](#objetivo)
- [Fonte dos dados](#fonte-dos-dados)
- [Arquitetura](#arquitetura)
- [Status das etapas](#status-das-etapas)
- [O que foi feito em cada etapa](#o-que-foi-feito-em-cada-etapa)
- [Modelo de dados (Gold)](#modelo-de-dados-gold)
- [Dashboard](#dashboard)
- [Principais achados](#principais-achados)
- [Qualidade de dados](#qualidade-de-dados)
- [Limitações](#limitações)
- [Como reproduzir](#como-reproduzir)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Tópicos da certificação Databricks Data Analyst Associate](#tópicos-da-certificação-databricks-data-analyst-associate)
- [O que aprendi](#o-que-aprendi)
- [Próximos passos](#próximos-passos)

---

## Objetivo

Responder, com dados oficiais, perguntas como:

- Qual é a prevalência de pessoas **diagnosticadas com TEA** no Brasil, nas regiões, nas UFs e nos municípios?
- Como ela varia por **sexo** e **faixa etária**?
- Há diferenças por **cor ou raça**?
- A população com TEA **frequenta a escola** e **conclui etapas de ensino** na mesma proporção que a população geral?

O projeto também é um **laboratório de estudo** para a certificação **Databricks Certified Data Analyst Associate**. Por isso o trabalho é feito em SQL sempre que possível, e cada notebook explica as decisões técnicas em comentários.

---

## Fonte dos dados

**IBGE: Censo Demográfico 2022. Pessoas com Deficiência e Pessoas Diagnosticadas com Transtorno do Espectro Autista: resultados preliminares da amostra.** Os dados são obtidos pela API do [SIDRA](https://apisidra.ibge.gov.br/).

| Tabela | Conteúdo | Níveis usados |
|---|---|---|
| [10145](https://sidra.ibge.gov.br/tabela/10145) | População residente, total e com TEA, por sexo e grupo de idade | Brasil, Regiões, UFs e municípios |
| [10146](https://sidra.ibge.gov.br/tabela/10146) | Estudantes (6+ anos), total e com TEA, por curso que frequentavam e idade | Brasil, Regiões e UFs |
| [10147](https://sidra.ibge.gov.br/tabela/10147) | População residente, total e com TEA, por cor ou raça | Brasil, Regiões, UFs e municípios |
| [10148](https://sidra.ibge.gov.br/tabela/10148) | Estudantes (6+ anos), total e com TEA, por sexo e idade | Brasil, Regiões e UFs |
| [10149](https://sidra.ibge.gov.br/tabela/10149) | Estudantes (6+ anos), total e com TEA, por cor ou raça e idade | Brasil, Regiões e UFs |
| [10150](https://sidra.ibge.gov.br/tabela/10150) | Taxa de escolarização (6+ anos), geral e com TEA, por sexo e idade | Brasil, Regiões e UFs |
| [10151](https://sidra.ibge.gov.br/tabela/10151) | Taxa de escolarização (6+ anos), geral e com TEA, por cor ou raça e idade | Brasil, Regiões e UFs |
| [10153](https://sidra.ibge.gov.br/tabela/10153) | Pessoas de 25+ anos, total e com TEA, por sexo e nível de instrução | Brasil, Regiões e UFs |

A **dimensão de municípios** (código IBGE, nome, UF, região) vem da [API de Localidades do IBGE](https://servicodados.ibge.gov.br/api/docs/localidades).

> A **população total por município** vem da própria tabela 10145 (variável 93). Assim, numerador e denominador da prevalência saem da mesma fonte.

---

## Arquitetura

Arquitetura **medalhão** no Unity Catalog, no catálogo `espectro`:

```mermaid
flowchart LR
    subgraph IBGE["🌐 IBGE"]
        SIDRA["API SIDRA<br/>8 tabelas do Censo 2022"]
        LOC["API de Localidades<br/>5.571 municípios"]
    end

    subgraph LOCAL["💻 Local · Etapa 1"]
        PY["extract/extrair_sidra.py<br/>Python (biblioteca padrão)"]
        RAW[("data/raw/<br/>11 CSV")]
    end

    subgraph DBX["Databricks Free Edition · Unity Catalog · catálogo espectro"]
        VOL[("Volume<br/>bronze.raw_files")]
        BRZ["🥉 Bronze · Etapa 2<br/>11 tabelas STRING<br/>read_files / COPY INTO"]
        SLV["🥈 Silver · Etapa 3<br/>2 dimensões + 10 fatos<br/>UDFs · dedup · COMMENT · PK"]
        GLD["🥇 Gold · Etapa 4<br/>11 tabelas analíticas<br/>prevalência · rankings"]
    end

    subgraph USO["📊 Consumo"]
        DASH["📊 AI/BI Dashboard · Etapa 7<br/>3 páginas · 7 datasets<br/>medidas · filtros globais"]
        README["README / portfólio<br/>Etapa 8"]
    end

    SIDRA --> PY
    LOC --> PY
    PY --> RAW
    RAW -- "upload (CLI)" --> VOL
    VOL --> BRZ --> SLV --> GLD
    GLD --> DASH
    GLD --> README

    SLV -- "clone → espectro.lab" --> DELTA["⏱️ Delta · Etapa 5<br/>history · time travel<br/>restore · clone"]
    GOV["🔐 Governança · Etapa 6<br/>tags · views · grants"] -.-> GLD

    classDef bronze fill:#7a4a24,stroke:#e09a5b,color:#fff
    classDef silver fill:#4b5563,stroke:#dde3ea,color:#fff
    classDef gold fill:#7a5c0a,stroke:#f5cf5b,color:#fff
    classDef plan fill:#111827,stroke:#64748b,color:#cbd5e1,stroke-dasharray: 5 5
    class BRZ bronze
    class SLV silver
    class GLD gold
    classDef delta fill:#0e4f5c,stroke:#00ADD4,color:#fff
    class DELTA delta
    classDef dash fill:#4a2a52,stroke:#CC79A7,color:#fff
    class DASH dash
    class GOV plan
```

| Camada | Papel | Princípio |
|---|---|---|
| **Bronze** | Cópia fiel dos arquivos da fonte | Nenhum tratamento: tudo `STRING`, com duplicatas e símbolos do IBGE, mais colunas de linhagem |
| **Silver** | Dado limpo e confiável | Nomes em snake_case, tipos corretos, símbolos tratados, deduplicação, documentação e testes |
| **Gold** | Dado pronto para responder perguntas | Uma tabela por pergunta de negócio, com métricas calculadas e comentadas |

---

## Status das etapas

| # | Etapa | Entregável | Status |
|---|---|---|---|
| 1 | Extração | [`extract/extrair_sidra.py`](extract/extrair_sidra.py) | ✅ Concluída |
| 2 | Bronze | [`notebooks/01_bronze.sql`](notebooks/01_bronze.sql) | ✅ Concluída |
| 3 | Silver | [`notebooks/02_silver.sql`](notebooks/02_silver.sql) | ✅ Concluída |
| 4 | Gold | [`notebooks/03_gold.sql`](notebooks/03_gold.sql) | ✅ Concluída |
| 5 | Delta na prática | [`notebooks/04_delta.sql`](notebooks/04_delta.sql) | ✅ Concluída |
| 6 | Governança | `notebooks/05_governanca.sql` | ⏳ Planejada |
| 7 | AI/BI Dashboard | [`dashboard/espectro_em_dados.lvdash.json`](dashboard/espectro_em_dados.lvdash.json) | ✅ Concluída (feita antes da 6) |
| 8 | README de portfólio | este arquivo | 🚧 Em andamento |

---

## O que foi feito em cada etapa

### 1. Extração (local, Python)

- Descoberta das tabelas pelo catálogo de agregados do IBGE: 12 tabelas sobre autismo, das quais 8 foram selecionadas.
- Download pela API do SIDRA com **fatiamento por Grande Região**, porque a API devolve no máximo 100 mil valores por chamada.
- Os CSVs são salvos **sem nenhum tratamento**. Os metadados oficiais e o dicionário de colunas ficam em `data/raw/sidra/_metadados/`.
- Novas tentativas com espera crescente (*backoff*) em erros de rede ou 5xx. Erros 4xx falham na hora.

### 2. Bronze

- Catálogo `espectro`, schemas `bronze`, `silver` e `gold`, e um **Volume** (`raw_files`) para os CSVs.
- **`read_files` + CTAS** nas 10 tabelas do SIDRA e **`COPY INTO`** na dimensão de municípios, para comparar as duas abordagens:

  | | `read_files` + CTAS | `COPY INTO` |
  |---|---|---|
  | Natureza | Função que lê arquivos como tabela | Comando de carga incremental |
  | Reexecução | Recria tudo | Idempotente: pula arquivos já carregados (e nem cria versão nova) |
  | Uso típico | Carga completa e exploração | Pasta que recebe arquivos novos |

- `inferSchema => false`: tudo `STRING`, para que o símbolo `-` do IBGE não vire `NULL` em silêncio.
- Colunas de linhagem: `_source_file` (via `_metadata.file_path`) e `_ingested_at`.

### 3. Silver

- **3 SQL UDFs**: `fn_valor_ibge` (convenção de símbolos do IBGE), `fn_nivel_territorial` e `fn_idade_inicial`.
- Tratamento dos símbolos do IBGE:

  | Símbolo | Significado | Tratamento |
  |---|---|---|
  | `-` | Zero absoluto | `0`. Mas um percentual com denominador zero vira `NULL` (0 ÷ 0 é indefinido) |
  | `0`, `0.0` | Zero por arredondamento | Mantido |
  | `..`, `...`, `X` | Não se aplica, indisponível, sigilo | `NULL` |
  | Desconhecido | — | **Erro** (*fail fast*) |

- Pivot do formato longo para o largo (`MAX(CASE WHEN ...)` com `GROUP BY ALL`, e a cláusula `PIVOT`).
- Deduplicação com `QUALIFY ROW_NUMBER()`: a API devolveu 1.134 linhas repetidas na tabela 10147.
- Dimensões `dim_municipio` e `dim_uf` com **PRIMARY KEY informativa**.
- `COMMENT ON` em **todas** as tabelas e colunas.

### 4. Gold

- 11 tabelas analíticas (ver [modelo de dados](#modelo-de-dados-gold)).
- Prevalência recalculada a partir das contagens, com 2 casas decimais.
- **Window functions**: `RANK`, `DENSE_RANK`, `ROW_NUMBER` (com desempate determinístico), `NTILE`, `PERCENT_RANK`, `SUM() OVER` e `MAX() OVER` para participações.
- `try_divide`, `max_by`/`min_by`, `QUALIFY`, `UNION ALL`, subconsultas escalares.
- Ranking de municípios **por porte populacional**, para comparações justas.
- Doze consultas (A1 a A12) que sustentam os [principais achados](#principais-achados).

### 5. Delta na prática

- Laboratório isolado: `DEEP CLONE` da `silver.pop_tea_municipio_sexo` no schema `espectro.lab`. Nenhuma tabela do pipeline é alterada.
- Erros simulados (`UPDATE` em MG, `DELETE` de um sexo inteiro, `INSERT` de linha de teste), investigados com `DESCRIBE HISTORY` (`operationParameters`, `operationMetrics`) e **time travel** (`VERSION AS OF`, `@v`, `TIMESTAMP AS OF`).
- `EXCEPT` entre versões para achar exatamente as linhas que entraram e saíram.
- Duas formas de recuperar dados:

  | | Time travel + `MERGE INTO` | `RESTORE TABLE` |
  |---|---|---|
  | Alcance | Só as linhas escolhidas | A tabela inteira |
  | Quando usar | Houve escritas corretas depois do erro | Tudo depois do erro pode ser descartado |
  | Histórico | Nova versão (`MERGE`) | Nova versão (`RESTORE`); as versões antigas continuam lá |

- `DEEP CLONE` vs `SHALLOW CLONE`: o deep copiou os arquivos (1 arquivo, ~148 KB), o shallow copiou **0**. Apagar dados no clone não afetou a origem.
- `VACUUM ... DRY RUN` e as retenções (`deletedFileRetentionDuration` 7 dias, `logRetentionDuration` 30 dias), que limitam o time travel.
- Comportamentos descobertos na prática, no serverless:
  - **Auto compaction:** o Databricks rodou `OPTIMIZE` sozinho (`auto: true`) depois do `UPDATE` e do `DELETE`, ocupando números de versão, mesmo com `delta.autoOptimize.autoCompact = false`. Lição: **conferir o histórico antes de usar um número de versão**.
  - **Deletion vectors:** o `DELETE` de 5.570 linhas não reescreveu nenhum arquivo; as linhas foram apenas marcadas como apagadas.
  - `TIMESTAMP AS OF` não aceita variáveis e falha com um horário posterior à última versão.

### 7. AI/BI Dashboard

> Feita antes da Etapa 6: o dashboard lê as tabelas Gold diretamente e não depende da governança.

- Dashboard com 3 páginas (*Panorama*, *Perfil*, *Educação*) e filtros globais de Região e UF ([prints](#dashboard)). Definição versionada em [`dashboard/espectro_em_dados.lvdash.json`](dashboard/espectro_em_dados.lvdash.json) e criada pela CLI (`databricks lakeview create`/`update`).
- 7 datasets SQL com nomes de tabela sem catálogo (`FROM prevalencia_uf`); catálogo e schema entram na criação (`--dataset-catalog espectro --dataset-schema gold`).
- **Medidas no dataset** (`MEASURE(Prevalencia)` = `SUM(populacao_tea) / SUM(populacao_residente)`): a prevalência é recalculada para qualquer recorte, em vez de tirar a média de percentuais.
- Dados no nível de **UF** (a soma das UFs bate com o Brasil), para que os filtros de Região e UF funcionem sem dupla contagem. A página *Educação* mostra só o Brasil, porque as tabelas trazem taxas prontas, que não podem ser somadas.
- Publicado com **Share data permission** (credenciais de quem publicou embutidas, cache compartilhado), sem materialização: os dados são uma foto do Censo.
- Aprendizados de ferramenta:
  - O mapa coroplético não reconheceu as UFs do Brasil; a solução foi um **mapa de bolhas** com o centro aproximado de cada UF.
  - A barra 100% empilhada é `"layout": "percent-stack"`. A chave certa foi descoberta alterando o gráfico na interface e lendo o JSON com `databricks lakeview get`.

---

## Modelo de dados (Gold)

| Tabela | Grão | Pergunta que responde |
|---|---|---|
| `kpis_brasil` | 1 linha | Números-chave do país |
| `prevalencia_regiao` | Brasil + 5 regiões | Variação regional |
| `prevalencia_uf` | 27 UFs | Ranking de UFs, razão homem/mulher, diferença para o Brasil |
| `prevalencia_municipio` | 5.570 municípios | Prevalência local, porte e diferença para a UF |
| `ranking_municipios` | 5.570 municípios | Posição nacional, na UF e no porte; decil e percentil |
| `piramide_etaria_tea` | território × sexo × idade | Pirâmide etária da população com TEA |
| `prevalencia_sexo_idade` | território × idade | Pico de prevalência por idade, razão homem/mulher |
| `prevalencia_cor_raca` | território × cor ou raça | Prevalência e índice de representatividade |
| `escolarizacao_tea_vs_geral` | território × (sexo ou cor) × idade | Frequência escolar: TEA vs geral |
| `instrucao_tea_vs_geral` | território × sexo × nível | Nível de instrução (25+): TEA vs geral |
| `estudantes_tea_curso` | território × curso | Etapas de ensino dos estudantes com TEA |

Todas as colunas têm comentário no Unity Catalog (`DESCRIBE TABLE EXTENDED` ou Catalog Explorer).

---

## Dashboard

AI/BI Dashboard publicado no Databricks a partir das tabelas Gold, com três páginas. Os gráficos de *Panorama* e *Perfil* respondem aos filtros globais de Região e UF. Os prints abaixo mostram o Brasil inteiro, sem filtro.

### Panorama

**Números-chave**

![KPIs: 2,41 milhões de pessoas com TEA, prevalência de 1,18%, razão homem/mulher de 1,59 e prevalência de 2,55% entre 5 e 9 anos](docs/img/dash_panorama_kpis.png)

Cerca de **2,4 milhões** de pessoas declararam diagnóstico de TEA (**1,18%** da população). Entre homens, a prevalência é **1,59 vez** a das mulheres, e a faixa de **5 a 9 anos** concentra a maior prevalência (**2,55%**). Os quatro números são **medidas** recalculadas a cada filtro (soma de pessoas com TEA ÷ soma da população), e não médias de percentuais.

**Mapa por UF**

![Mapa de bolhas do Brasil: cor indica a prevalência e tamanho indica o número de pessoas com TEA em cada UF](docs/img/dash_panorama_mapa.png)

O mapa separa duas perguntas diferentes. O **tamanho** da bolha responde "onde estão mais pessoas com TEA" (São Paulo, pela população). A **cor** responde "onde a proporção é maior": as bolhas mais alaranjadas estão no Norte e no Nordeste (Acre, Amapá, Ceará), mesmo sendo pequenas.

**Prevalência por Grande Região**

![Barras de prevalência por Grande Região, do Sudeste ao Centro-Oeste](docs/img/dash_panorama_regiao.png)

Entre as regiões, a variação é pequena: de **1,10%** (Centro-Oeste) a **1,23%** (Sudeste). Sul, Norte e Nordeste empatam em 1,16%.

**Prevalência por porte do município**

![Barras de prevalência por porte do município, de até 5 mil a mais de 500 mil habitantes](docs/img/dash_panorama_porte.png)

O porte faz mais diferença que a região: a prevalência agregada sobe de **0,76%** nos municípios com até 5 mil habitantes para **1,40%** nos com mais de 500 mil. Uma hipótese é o acesso a diagnóstico, que tende a ser maior nas cidades grandes.

**Ranking das UFs**

![Ranking das 27 UFs por prevalência, com uma linha marcando a prevalência do Brasil](docs/img/dash_panorama_ranking_uf.png)

As 27 UFs ordenadas da maior para a menor prevalência, do **Acre (1,59%)** ao **Tocantins (0,97%)**. A linha horizontal marca o Brasil (1,18%) e mostra de imediato quais UFs estão acima ou abaixo da média nacional.

**Municípios**

![Tabela de municípios ordenados por prevalência, com população, pessoas com TEA e posições no ranking](docs/img/dash_panorama_municipios.png)

O topo do ranking nacional é dominado por municípios **pequenos** (todos com menos de 20 mil habitantes no top 11): em uma população pequena, poucos casos mudam muito o percentual. Por isso, no dashboard, a tabela vem acompanhada de um filtro de **porte** e das colunas de posição na UF e no porte, para comparar municípios de tamanho parecido.

### Perfil

**Pirâmide etária**

![Pirâmide etária da população com TEA, com homens à esquerda e mulheres à direita](docs/img/dash_perfil_piramide.png)

Ao contrário da pirâmide da população geral, a da população com TEA tem a base **muito larga do lado masculino**: a faixa de 5 a 9 anos tem cerca de 265 mil meninos, mais que o triplo das meninas. Nas faixas adultas, os dois lados ficam parecidos. (Os homens aparecem com valores negativos só para desenhar a pirâmide.)

**Prevalência por idade e sexo**

![Linhas de prevalência por grupo de idade para homens e mulheres](docs/img/dash_perfil_idade_sexo.png)

Este é o gráfico mais revelador do dashboard. Entre meninos de 5 a 9 anos, a prevalência chega a **3,77%**, contra **1,28%** entre meninas. A partir dos 25 anos, as duas linhas ficam juntas, perto de **1%**. A queda acentuada com a idade sugere que o diagnóstico é muito mais frequente nas gerações mais novas. Não é possível concluir que o TEA "diminui" com a idade.

**Prevalência por cor ou raça**

![Barras de prevalência por cor ou raça](docs/img/dash_perfil_cor_prevalencia.png)

A prevalência vai de **1,26%** (branca) a **0,91%** (indígena). Diferenças entre grupos podem refletir **acesso ao diagnóstico**, e não apenas a ocorrência do transtorno.

**Composição por cor ou raça**

![Barras 100% comparando a composição por cor ou raça da população geral e das pessoas com TEA](docs/img/dash_perfil_cor_composicao.png)

Outra forma de ver a mesma diferença: se todos os grupos tivessem a mesma prevalência, as duas barras seriam iguais. Pessoas brancas são **43,3%** da população, mas **45,9%** das pessoas com TEA. Pessoas pretas são **10,3%** da população e **9,2%** das pessoas com TEA.

### Educação

> Esta página mostra só o Brasil: as tabelas de educação trazem taxas já calculadas, e taxas de UFs diferentes não podem ser somadas.

**Indicadores**

![KPIs de educação: escolarização de 6 a 14 anos, de 15 a 17 anos e superior completo entre pessoas com TEA](docs/img/dash_educacao_kpis.png)

Cada KPI mostra o valor das pessoas com TEA e, no subtítulo, o da população geral. A maior distância está entre **15 e 17 anos**: 77,3% das pessoas com TEA frequentam escola, contra 85,3% da população geral.

**Taxa de escolarização por idade**

![Barras agrupadas da taxa de escolarização por idade: população geral × pessoas com TEA](docs/img/dash_educacao_escolarizacao.png)

Até os 17 anos, pessoas com TEA frequentam **menos** a escola que a população geral. A partir dos 18 anos, a relação se inverte (30,4% contra 27,7%), possivelmente por permanência mais longa na educação básica ou em programas como a EJA. A comparação é feita por faixa etária porque a linha "Total" sofre efeito de composição: a população com TEA é mais jovem.

**Nível de instrução (25 anos ou mais)**

![Barras horizontais do nível de instrução: população geral × pessoas com TEA](docs/img/dash_educacao_instrucao.png)

Entre adultos com TEA, **46,1%** não têm instrução ou não completaram o ensino fundamental, contra **35,2%** na população geral. Em todos os outros níveis, a participação de quem tem TEA é menor.

**Em que etapa de ensino estão os estudantes**

![Barras horizontais da distribuição dos estudantes por curso: com TEA × em geral](docs/img/dash_educacao_cursos.png)

Dois terços dos estudantes com TEA (**66,8%**) estão no ensino fundamental regular, contra 56,1% dos estudantes em geral. A proporção cai no ensino médio (12,3% contra 20,0%) e na graduação (6,6% contra 13,9%), sinal de que a trajetória escolar se estreita nas etapas seguintes.

---

## Principais achados

Cada achado indica a consulta da **seção 11 do notebook [`03_gold.sql`](notebooks/03_gold.sql)** que o comprova (A1 a A12).

1. **Panorama nacional** (A1): **2.405.337** pessoas declararam diagnóstico de TEA, o que corresponde a **1,18%** da população residente (203,1 milhões).
2. **Sexo** (A1, A4): a prevalência é de **1,46%** entre homens e **0,92%** entre mulheres, uma razão de **1,59**. A razão é muito maior na infância (**2,95** entre 5 e 9 anos) e fica perto de **1** a partir dos 40 anos.
3. **Idade** (A4): o pico de prevalência está entre **5 e 9 anos (2,55%)**, seguido de 0 a 4 anos (2,07%) e 10 a 14 anos (1,86%). Dos 25 anos em diante, a prevalência fica entre 0,77% e 1,00%. O padrão é compatível com um diagnóstico muito mais frequente nas gerações mais novas, e não com uma "redução" do TEA com a idade.
4. **Regiões e UFs** (A2, A3): a maior prevalência é a do **Acre (1,59%)** e a menor, a do **Tocantins (0,97%)**. Entre as regiões a variação é pequena: de 1,10% (Centro-Oeste) a 1,23% (Sudeste).
5. **Municípios** (A8, A9): entre os municípios com mais de 100 mil habitantes, lideram **Rio Branco (AC, 2,00%)**, **Itajaí (SC, 1,95%)** e **Ribeirão Pires (SP, 1,84%)**. A dispersão **diminui com o porte**: o desvio padrão da prevalência cai de 0,43 p.p. nos municípios com até 5 mil habitantes para 0,17 p.p. nos com mais de 500 mil. Nos municípios pequenos, poucos casos mudam muito o percentual, e os extremos (de 0,00% a 2,98%) estão todos entre eles.
6. **Cor ou raça** (A5): o índice de representatividade (participação entre pessoas com TEA ÷ participação na população) vai de **1,06** (branca) a **0,77** (indígena), com preta em 0,90. Essas diferenças podem refletir desigualdade de **acesso ao diagnóstico**, e não apenas a ocorrência do transtorno.
7. **Escolarização** (A6): entre 6 e 14 anos, **94,36%** das pessoas com TEA frequentam escola, contra **98,26%** na população geral. A distância é maior entre 15 e 17 anos (77,28% contra 85,25%) e se inverte a partir dos 18 anos (30,41% contra 27,68%). Na linha "Total", as pessoas com TEA parecem estudar mais (36,85% contra 24,34%), mas isso é **efeito de composição**: a população com TEA é mais jovem, e jovens frequentam mais a escola.
8. **Instrução** (A7): entre adultos de 25 anos ou mais com TEA, **46,05%** estão em "sem instrução e fundamental incompleto", contra **35,24%** na população geral. Com superior completo, são 15,69% contra 18,39%.
9. **Diferença entre os sexos ao longo da idade** (A4): a queda da prevalência com a idade é quase toda **masculina**. Entre homens, ela vai de **3,77%** (5 a 9 anos) para cerca de **0,9%** nos adultos. Entre mulheres, fica entre **0,7% e 1,3%** em todas as faixas. Por isso, a razão homem/mulher cai de **2,95** (5 a 9 anos) para **1,47** (20 a 24) e **1,14** (35 a 39), e oscila em torno de **1** a partir dos 40 anos. O padrão coincide com o que a literatura descreve:
   - Uma meta-análise com 54 estudos estimou a razão homem/mulher em cerca de **3:1**, e não 4:1. Ela foi menor nos estudos que rastreiam toda a população do que nos que contam só os casos já diagnosticados, sinal de que parte das meninas autistas não chega ao diagnóstico ([Loomes, Hull e Mandy, 2017](#referências)).
   - Numa amostra holandesa de 2.275 pessoas, as mulheres foram identificadas **mais tarde** que os homens em alguns subtipos de TEA ([Begeer et al., 2013](#referências)).
   - Uma revisão sistemática apontou as barreiras ao diagnóstico de meninas: comportamentos compensatórios (*camouflaging*), a visão do autismo como condição "masculina" e o viés de profissionais ([Lockwood Estrin et al., 2021](#referências)).
   - No Reino Unido, entre 1998 e 2018, os diagnósticos cresceram mais rápido justamente entre **mulheres e adultos**, grupos que antes raramente eram avaliados ([Russell et al., 2022](#referências)).
   - Um estudo que acompanhou **2,7 milhões** de nascidos na Suécia mostrou que os meninos são diagnosticados mais na infância, mas as meninas "alcançam" os meninos na adolescência, e a razão chega perto de **1:1 aos 20 anos** ([Fyfe et al., 2026](#referências)).

   **O Censo não prova que mulheres são diagnosticadas mais tarde.** Ele não informa a idade do diagnóstico e mostra gerações diferentes numa única foto. A razão perto de 1 nos adultos é compatível com diagnóstico tardio nas mulheres, mas também com um **efeito de geração**: os adultos de hoje, homens e mulheres, cresceram numa época em que o TEA quase não era diagnosticado. O estudo sueco, que acompanha as mesmas pessoas ao longo do tempo, é o que sustenta a primeira explicação.
10. **Porte do município, mais que região** (A9, A10): a prevalência sobe de **0,76%** nos municípios com até 5 mil habitantes para **1,40%** nos com mais de 500 mil. Entre as regiões, a variação é bem menor (de 1,10% a 1,23%). Cruzando região e porte, o padrão por porte se repete em **todas** as regiões:

    | Região | Total | Até 20 mil | 20 a 100 mil | Mais de 100 mil | População em municípios com mais de 100 mil |
    |---|---|---|---|---|---|
    | Norte | 1,16% | 0,91% | 0,99% | 1,36% | 50% |
    | Nordeste | 1,16% | 0,87% | 1,09% | 1,37% | 42% |
    | Sudeste | 1,23% | 0,86% | 1,09% | 1,32% | 70% |
    | Sul | 1,16% | 0,84% | 1,09% | 1,34% | 50% |
    | Centro-Oeste | 1,10% | 0,85% | 1,01% | 1,20% | 61% |

    Na mesma faixa de porte, as regiões são parecidas: cerca de 0,85% nos municípios pequenos e cerca de 1,35% nos grandes. A prevalência de uma região é uma mistura dessas faixas, e as misturas acabam ficando próximas. O Sudeste lidera não porque suas cidades tenham prevalência maior (nos municípios grandes, ele fica abaixo do Norte e do Nordeste), mas porque **70%** da sua população vive em municípios com mais de 100 mil habitantes. É um **efeito de composição**.

    A explicação mais provável para o gradiente por porte é o **acesso ao diagnóstico**. O Censo mede quem *já foi diagnosticado*, e o diagnóstico depende de neurologistas, psiquiatras e equipes multiprofissionais, que se concentram nas cidades maiores. A literatura descreve o mesmo padrão:
    - Nos Estados Unidos, crianças de áreas rurais receberam o diagnóstico em média **0,4 ano mais tarde** que as de áreas urbanas, e famílias de renda mais baixa também tiveram diagnóstico mais tardio ([Mandell, Novak e Zubritsky, 2005](#referências)).
    - Uma revisão sobre áreas rurais aponta a distância até os serviços, a menor oferta de especialistas e fatores culturais como causas de atraso no rastreio e no diagnóstico. Ela também cita levantamentos em que a prevalência rural e a urbana são parecidas (0,9% e 1,0%) e sugere que taxas urbanas maiores em amostras clínicas podem refletir a concentração de recursos ([Antezana et al., 2017](#referências)).
    - Na Dinamarca, o risco de diagnóstico cresce com o grau de urbanização, o diagnóstico acontece mais cedo nas áreas urbanas, e crianças que se mudam para áreas mais urbanas após o nascimento também têm risco maior. Os autores interpretam esse último resultado como sinal de que fatores de **identificação** e de acesso a serviços contribuem para a diferença ([Lauritsen et al., 2014](#referências)).

    **O Censo não prova que a diferença seja só de acesso.** O porte do município também acompanha renda, escolaridade e outros fatores, e o próprio estudo dinamarquês não descarta que parte da associação com a urbanização seja real (por exemplo, por fatores ambientais). Os dados mostram a associação, não a causa.
11. **Cor ou raça dentro do mesmo porte** (A11): depois do achado 10, era preciso testar se a menor prevalência entre pessoas pretas e indígenas vem só de onde elas moram. A tabela compara cada grupo com a população branca **dentro da mesma faixa de porte** (razão = prevalência do grupo ÷ prevalência da população branca):

    | Grupo | Brasil | Até 20 mil | 20 a 100 mil | Mais de 100 mil |
    |---|---|---|---|---|
    | Branca | 1,26% (1,00) | 0,89% (1,00) | 1,15% (1,00) | 1,39% (1,00) |
    | Parda | 1,15% (0,91) | 0,85% (0,96) | 1,04% (0,90) | 1,30% (0,94) |
    | Preta | 1,06% (0,85) | 0,80% (0,89) | 0,97% (0,84) | 1,16% (0,83) |
    | Indígena | 0,91% (0,73) | 0,78% (0,87) | 0,85% (0,74) | 1,21% (0,87) |

    - **Pessoas pretas:** a razão dentro das faixas (0,83 a 0,89) é igual à nacional (0,85). A diferença **não** é efeito de composição e até aumenta um pouco nas cidades grandes, onde há mais oferta de diagnóstico.
    - **Indígenas:** uma **parte** da diferença é geográfica. Eles são 1,3% da população dos municípios com até 20 mil habitantes e 0,2% dos com mais de 100 mil, e a razão sobe de 0,73 (Brasil) para cerca de 0,8 dentro das faixas. Mas a diferença continua grande mesmo nas cidades grandes.
    - **Pessoas pardas:** a diferença é menor e também se mantém dentro das faixas.

    O padrão é compatível com **desigualdade de acesso ao diagnóstico** que não se resume à geografia: morar numa cidade grande não basta se o acesso aos serviços dentro dela também é desigual. A literatura descreve situações parecidas:
    - Nos Estados Unidos, entre crianças de 8 anos que cumpriam os critérios de TEA em registros médicos e escolares, crianças pretas e hispânicas tinham **menos chance** que as brancas de ter o diagnóstico registrado ([Mandell et al., 2009](#referências)). Num estudo com 584 crianças afro-americanas, o diagnóstico veio em média perto dos **5 anos e meio**, anos depois das primeiras preocupações dos pais ([Constantino et al., 2020](#referências)).
    - Na Austrália, uma revisão concluiu que a prevalência entre indígenas e não indígenas parece semelhante, mas que parte das pessoas indígenas com TEA fica sem diagnóstico ou recebe um diagnóstico errado ([Bailey e Arciuli, 2020](#referências)).
    - A diferença pode mudar com o tempo. Nos Estados Unidos, a prevalência entre crianças pretas, hispânicas e asiáticas de 8 anos passou a ser **maior** que entre as brancas em 2020, invertendo o padrão histórico. O CDC interpreta essa mudança como sinal de mais conscientização e acesso nessas comunidades ([Maenner et al., 2023](#referências)).

    **O Censo não mede a causa da diferença.** Cor ou raça acompanha renda e escolaridade, que o recorte por porte não controla. Grupos pequenos em algumas faixas (indígenas nas cidades grandes, amarelos em geral) têm estimativas menos precisas, por isso a população amarela fica fora da tabela.
12. **A razão homem/mulher não muda com o porte** (A12): a prevalência sobe com o porte para os dois sexos quase na mesma proporção, e a razão fica perto de **1,6** em todas as faixas:

    | Porte | Homens | Mulheres | Razão |
    |---|---|---|---|
    | Até 5 mil | 0,93% | 0,58% | 1,61 |
    | 5 a 20 mil | 1,08% | 0,68% | 1,58 |
    | 20 a 100 mil | 1,32% | 0,84% | 1,58 |
    | 100 a 500 mil | 1,59% | 0,94% | 1,68 |
    | Mais de 500 mil | 1,72% | 1,11% | 1,55 |

    Se a diferença entre os sexos viesse só da falta de acesso, as cidades grandes deveriam ter razões mais próximas de 1. Não é o que acontece. Uma interpretação possível é que mais acesso aumenta os diagnósticos em geral, mas não corrige o viés de sexo, que estaria nos critérios e na forma de avaliar: o camuflamento e a visão do autismo como condição "masculina" descritos por [Lockwood Estrin et al. (2021)](#referências) existem também onde há especialistas. É uma **hipótese**: não encontramos estudos que testem diretamente a razão entre os sexos por grau de urbanização, e o Censo não traz idade por município para verificar se as meninas são diagnosticadas mais tarde nas cidades grandes.

### Referências

- Antezana, L. et al. (2017). Rural trends in diagnosis and services for autism spectrum disorder. *Frontiers in Psychology*, 8, 590. [doi:10.3389/fpsyg.2017.00590](https://doi.org/10.3389/fpsyg.2017.00590)
- Bailey, B. e Arciuli, J. (2020). Indigenous Australians with autism: a scoping review. *Autism*, 24(5), 1031–1046. [doi:10.1177/1362361319894829](https://doi.org/10.1177/1362361319894829)
- Begeer, S. et al. (2013). Sex differences in the timing of identification among children and adults with autism spectrum disorders. *Journal of Autism and Developmental Disorders*, 43. [doi:10.1007/s10803-012-1656-z](https://doi.org/10.1007/s10803-012-1656-z)
- Constantino, J. N. et al. (2020). Timing of the diagnosis of autism in African American children. *Pediatrics*, 146(3), e20193629. [doi:10.1542/peds.2019-3629](https://doi.org/10.1542/peds.2019-3629)
- Fyfe, C. et al. (2026). Time trends in the male to female ratio for autism incidence: population based, prospectively collected, birth cohort study. *The BMJ*, 392, e084164. [doi:10.1136/bmj-2025-084164](https://doi.org/10.1136/bmj-2025-084164)
- Lauritsen, M. B. et al. (2014). Urbanicity and autism spectrum disorders. *Journal of Autism and Developmental Disorders*, 44. [doi:10.1007/s10803-013-1875-y](https://doi.org/10.1007/s10803-013-1875-y)
- Lockwood Estrin, G. et al. (2021). Barriers to autism spectrum disorder diagnosis for young women and girls: a systematic review. *Review Journal of Autism and Developmental Disorders*, 8(4), 454–470. [doi:10.1007/s40489-020-00225-8](https://doi.org/10.1007/s40489-020-00225-8)
- Loomes, R., Hull, L. e Mandy, W. P. L. (2017). What is the male-to-female ratio in autism spectrum disorder? A systematic review and meta-analysis. *Journal of the American Academy of Child & Adolescent Psychiatry*, 56(6). [PubMed 28545751](https://pubmed.ncbi.nlm.nih.gov/28545751/)
- Maenner, M. J. et al. (2023). Prevalence and characteristics of autism spectrum disorder among children aged 8 years — Autism and Developmental Disabilities Monitoring Network, 11 sites, United States, 2020. *MMWR Surveillance Summaries*, 72(SS-2). [CDC](https://www.cdc.gov/mmwr/volumes/72/ss/ss7202a1.htm)
- Mandell, D. S. et al. (2009). Racial/ethnic disparities in the identification of children with autism spectrum disorders. *American Journal of Public Health*, 99(3), 493–498. [doi:10.2105/AJPH.2007.131243](https://doi.org/10.2105/AJPH.2007.131243)
- Mandell, D. S., Novak, M. M. e Zubritsky, C. D. (2005). Factors associated with age of diagnosis among children with autism spectrum disorders. *Pediatrics*, 116(6). [PubMed 16322174](https://pubmed.ncbi.nlm.nih.gov/16322174/)
- Russell, G. et al. (2022). Time trends in autism diagnosis over 20 years: a UK population-based cohort study. *Journal of Child Psychology and Psychiatry*, 63(6), 674–682. [doi:10.1111/jcpp.13505](https://doi.org/10.1111/jcpp.13505)

---

## Qualidade de dados

Testes automatizados em SQL nos notebooks Silver e Gold:

| Teste | O que verifica |
|---|---|
| Contagem de linhas | Cada tabela tem exatamente territórios × categorias |
| Unicidade de chave | A PK é informativa no Unity Catalog, então a unicidade é verificada por teste |
| Nulos inesperados | Contagens de pessoas nunca nulas; percentuais nulos só com denominador zero |
| Consistência entre arquivos | A soma dos municípios bate com o total do Brasil (exata para a população do universo; ±1 para a estimativa de TEA da amostra) |
| Órfãos | Todo município do Censo existe na dimensão. Boa Esperança do Norte (MT), instalado após 2022, está na dimensão mas não no Censo. |
| Percentual oficial vs recalculado | Diferenças de no máximo ±0,1 ponto, por arredondamento |
| Distribuições | Participações somam 100% por território |

---

## Limitações

- **Diagnóstico autodeclarado.** O Censo pergunta se a pessoa já foi **diagnosticada** com autismo por profissional de saúde. Ele mede diagnóstico declarado, não a ocorrência real do TEA. Diferenças entre grupos podem refletir **acesso ao diagnóstico**.
- **Resultados preliminares da amostra.** Os números de TEA são **estimativas** de uma amostra expandida e podem ser revisados pelo IBGE. Em **municípios pequenos**, a incerteza é maior.
- **Sem idade do diagnóstico.** O Censo informa a idade atual da pessoa, não a idade em que ela foi diagnosticada. Diferenças entre faixas etárias misturam o efeito da idade com o da geração.
- **Sem série histórica.** A pergunta sobre autismo apareceu pela primeira vez em 2022. Não há como comparar com censos anteriores.
- **Somas não fecham exatamente.** As estimativas são arredondadas em cada recorte (ex.: homens + mulheres pode diferir do total em ±1).
- **Efeito de composição.** A população com TEA é mais jovem que a geral. Comparações agregadas (ex.: taxa de escolarização "Total") podem enganar; compare dentro da mesma faixa etária.
- **Taxas sem denominador.** Nas tabelas de taxa de escolarização (10150 e 10151), o símbolo `-` foi tratado como 0, porque não é possível distinguir "taxa zero" de "grupo vazio".

---

## Como reproduzir

**Pré-requisitos:** Python 3.9+, uma conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition) e, opcionalmente, a [Databricks CLI](https://docs.databricks.com/dev-tools/cli/).

```bash
# 1. Extração (gera data/raw/, ~25 MB, sem dependências externas)
python extract/extrair_sidra.py

# 2. Upload dos CSVs para o Volume (ou pela interface: Catalog > Volume > Upload)
databricks fs mkdir dbfs:/Volumes/espectro/bronze/raw_files/sidra       --profile <perfil>
databricks fs mkdir dbfs:/Volumes/espectro/bronze/raw_files/localidades --profile <perfil>
databricks fs cp -r data/raw/sidra       dbfs:/Volumes/espectro/bronze/raw_files/sidra       --overwrite --profile <perfil>
databricks fs cp -r data/raw/localidades dbfs:/Volumes/espectro/bronze/raw_files/localidades --overwrite --profile <perfil>

# 3. Importar os notebooks
databricks workspace import /Users/<seu-usuario>/espectro-em-dados/01_bronze \
  --file notebooks/01_bronze.sql --language SQL --format SOURCE --profile <perfil>
# (repita para 02_silver, 03_gold e 04_delta)

# 4. Criar o dashboard (depois de rodar o 03_gold)
databricks lakeview create --display-name "Espectro em Dados" --warehouse-id <id-do-warehouse> \
  --dataset-catalog espectro --dataset-schema gold \
  --serialized-dashboard "$(cat dashboard/espectro_em_dados.lvdash.json)" --profile <perfil>
```

Depois, execute os notebooks **em ordem** (`01_bronze` → `02_silver` → `03_gold`) num **SQL Warehouse** ou em **Serverless**. O `04_delta` é independente e só usa o schema de testes `espectro.lab`.

> **Windows:** o JSON do dashboard passa do limite de tamanho da linha de comando. Monte um arquivo de requisição com `display_name`, `warehouse_id` e `serialized_dashboard` (o JSON como texto) e use `--json @arquivo.json`, mantendo `--dataset-catalog` e `--dataset-schema` como flags.

> O `01_bronze` cria o catálogo e o Volume. Se você fizer o upload pela interface, rode as primeiras células antes de enviar os arquivos.

---

## Estrutura do repositório

```
espectro-em-dados/
├── extract/
│   └── extrair_sidra.py          # Etapa 1: download das APIs do IBGE
├── data/raw/                     # CSVs gerados (fora do git) + metadados versionados
│   ├── sidra/_metadados/
│   └── localidades/
├── notebooks/
│   ├── 01_bronze.sql             # Etapa 2
│   ├── 02_silver.sql             # Etapa 3
│   ├── 03_gold.sql               # Etapa 4
│   ├── 04_delta.sql              # Etapa 5
│   └── 05_governanca.sql         # Etapa 6 (planejada)
├── dashboard/
│   └── espectro_em_dados.lvdash.json  # Etapa 7: definição do AI/BI Dashboard
├── docs/img/
│   ├── arquitetura.svg           # diagrama do projeto
│   └── dash_*.png                # prints do dashboard
└── README.md
```

Os notebooks estão no formato *source* do Databricks (`-- Databricks notebook source`). Ao importar, as células e a formatação Markdown são preservadas.

---

## Tópicos da certificação Databricks Data Analyst Associate

| Tópico | Onde aparece |
|---|---|
| Unity Catalog: namespace de 3 níveis, objetos managed, Volumes | Bronze |
| Ingestão: `read_files`, `COPY INTO`, upload de arquivos, CTAS | Bronze |
| Delta Lake: `DESCRIBE HISTORY` / `DETAIL`, versões | Bronze, Etapa 5 |
| SQL: CTEs, `CASE`, `PIVOT`, `GROUP BY ALL`, joins (incluindo `LEFT ANTI`) | Silver, Gold |
| Window functions e `QUALIFY` | Silver, Gold |
| SQL UDFs | Silver |
| Documentação: `COMMENT ON`, `information_schema`, PK/FK informativas | Silver, Gold |
| Qualidade de dados e boas práticas analíticas | Silver, Gold |
| Time travel, `RESTORE`, `CLONE`, `MERGE INTO`, `VACUUM` | Etapa 5 |
| Governança: tags, views, dynamic views, `GRANT` | Etapa 6 |
| AI/BI Dashboards: datasets, medidas, visualizações, filtros globais, publicação e permissões | Etapa 7 |

---

## O que aprendi

- **Separar ingestão de tratamento** vale a pena: com a Bronze fiel à fonte, mudar uma regra da Silver não exige baixar tudo de novo.
- **Nem todo `-` é zero.** Conhecer a convenção de símbolos da fonte, e o caso do denominador zero, muda o resultado das análises.
- **Fail fast > silêncio.** Usar `CAST` em vez de `try_cast` na limpeza faz o pipeline quebrar diante de um valor inesperado, em vez de produzir números errados.
- **Constraints no Unity Catalog são informativas.** PK documenta e ajuda o otimizador, mas quem garante a unicidade são os testes.
- **Ordem de execução do SQL** explica por que o `WHERE` não filtra window functions, e quando usar `QUALIFY` ou uma CTE.
- **Universo vs amostra:** totais do universo fecham exatamente; estimativas da amostra têm arredondamento e incerteza, maior em recortes pequenos.
- **A escolha do JOIN é uma decisão analítica**, não só técnica (ex.: incluir ou não um município sem dados).
- **Time travel é rede de segurança, não backup.** `RESTORE` não apaga o histórico, mas o `VACUUM` apaga os arquivos que tornam as versões antigas consultáveis.
- **Nunca assuma o número de uma versão.** A plataforma pode inserir versões por conta própria (`OPTIMIZE` automático); o `DESCRIBE HISTORY` é a fonte da verdade.
- **Média de percentuais não é percentual agregado.** No dashboard, a prevalência é uma medida (`SUM ÷ SUM`) recalculada a cada filtro; a média das prevalências daria o mesmo peso ao Acre e a São Paulo.
- **A interface é a fonte da verdade do formato do dashboard.** Quando a documentação diverge, alterar o gráfico na interface e ler o JSON gerado (`lakeview get`) resolve a dúvida.

---

## Próximos passos

- [x] **Etapa 5: Delta na prática.** `DESCRIBE HISTORY`, time travel (`VERSION AS OF` / `TIMESTAMP AS OF`), `RESTORE` e `CLONE` (deep vs shallow) numa cópia de uma tabela Silver.
- [ ] **Etapa 6: Governança.** Tags do Unity Catalog, view agregada para compartilhamento, dynamic view com `is_account_group_member()` e exemplos de `GRANT`/`SHOW GRANTS`.
- [x] **Etapa 7: AI/BI Dashboard.** Páginas *Panorama* (KPIs, mapa por UF, ranking), *Perfil* (pirâmide etária, sexo, cor ou raça) e *Educação*, com filtros globais.
- [ ] **Etapa 8: README.** Revisão final depois da Etapa 6 (governança).
- [ ] *Opcionais:* Job no Lakeflow encadeando os notebooks, metric view para "prevalência", alerta SQL nos testes de qualidade.

---

<sub>Código sob a [licença MIT](LICENSE). Dados: IBGE, Censo Demográfico 2022 (dados públicos). Projeto de estudo e portfólio, sem vínculo com o IBGE ou com a Databricks.</sub>
