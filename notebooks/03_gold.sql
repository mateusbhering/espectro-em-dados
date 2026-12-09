-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Gold — tabelas analíticas
-- MAGIC
-- MAGIC A Gold responde **perguntas de negócio**. Cada tabela é pensada para um uso: um gráfico do dashboard ou um achado do README.
-- MAGIC
-- MAGIC | Tabela | Pergunta que responde |
-- MAGIC |---|---|
-- MAGIC | `kpis_brasil` | Quais são os números-chave do país? (1 linha, para os KPIs) |
-- MAGIC | `prevalencia_regiao` | Como a prevalência varia entre as Grandes Regiões? |
-- MAGIC | `prevalencia_uf` | Quais UFs têm maior ou menor prevalência? Qual a razão homem/mulher? |
-- MAGIC | `prevalencia_municipio` | Qual a prevalência em cada município, comparada com a da sua UF? |
-- MAGIC | `ranking_municipios` | Quais municípios lideram, no país, na UF e no seu porte? |
-- MAGIC | `piramide_etaria_tea` | Como a população com TEA se distribui por idade e sexo? |
-- MAGIC | `prevalencia_sexo_idade` | Em que idades a prevalência é maior? Quanto maior em homens? |
-- MAGIC | `prevalencia_cor_raca` | Algum grupo de cor ou raça está sub ou super-representado? |
-- MAGIC | `escolarizacao_tea_vs_geral` | Pessoas com TEA frequentam escola tanto quanto a população geral? |
-- MAGIC | `instrucao_tea_vs_geral` | Qual o nível de instrução de adultos com TEA comparado ao geral? |
-- MAGIC | `estudantes_tea_curso` | Em quais etapas de ensino estão os estudantes com TEA? |
-- MAGIC
-- MAGIC **Pré-requisito:** `02_silver` executado. **Compute:** Serverless ou SQL Warehouse.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Conceitos usados neste notebook
-- MAGIC
-- MAGIC **Prevalência** = pessoas diagnosticadas com TEA ÷ população × 100. Recalculamos a partir das contagens, com 2 casas decimais, em vez de usar o percentual do IBGE (1 casa). Assim os rankings têm menos empates.
-- MAGIC
-- MAGIC **`try_divide(a, b)`**: divisão que devolve `NULL` quando `b = 0`. Com o modo ANSI (padrão no Databricks SQL), `a / 0` gera **erro**.
-- MAGIC
-- MAGIC **Window functions** calculam um valor para cada linha olhando um conjunto de linhas relacionadas (a "janela"), **sem agrupar** o resultado:
-- MAGIC ```sql
-- MAGIC funcao() OVER (PARTITION BY <grupos> ORDER BY <ordem>)
-- MAGIC ```
-- MAGIC | Função | O que faz | Empates (ex.: 2 municípios com 1,50%) |
-- MAGIC |---|---|---|
-- MAGIC | `ROW_NUMBER()` | numera 1, 2, 3, 4... | números diferentes (escolha arbitrária sem desempate) |
-- MAGIC | `RANK()` | posição com "buracos" | 1, 2, **2**, 4 |
-- MAGIC | `DENSE_RANK()` | posição sem "buracos" | 1, 2, **2**, 3 |
-- MAGIC | `NTILE(n)` | divide em n grupos de tamanho igual (ex.: decis) | — |
-- MAGIC | `PERCENT_RANK()` | posição relativa de 0 a 1 | — |
-- MAGIC | `SUM(x) OVER (PARTITION BY ...)` | total do grupo repetido em cada linha (para calcular participação %) | — |
-- MAGIC
-- MAGIC **Ordem de execução do SQL:** `FROM/JOIN → WHERE → GROUP BY → HAVING → window functions → QUALIFY → SELECT → ORDER BY`. Por isso o `WHERE` **não enxerga** o resultado de uma window function, e às vezes precisamos de uma CTE ou de `QUALIFY`. Isso aparece na tabela `instrucao_tea_vs_geral`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Prevalência por UF

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.prevalencia_uf
COMMENT 'Prevalência de TEA (autismo) por Unidade da Federação, Censo 2022: total, por sexo, razão homem/mulher, diferença para o Brasil e ranking. 27 linhas (1 por UF).'
AS
WITH uf AS (
  -- pivot de sexo: uma linha por UF com as contagens de Total, Homens e Mulheres
  SELECT
    cod_territorio AS cod_uf,
    MAX(CASE WHEN sexo = 'Total'    THEN populacao_residente END) AS populacao_residente,
    MAX(CASE WHEN sexo = 'Total'    THEN populacao_tea       END) AS populacao_tea,
    MAX(CASE WHEN sexo = 'Homens'   THEN populacao_residente END) AS populacao_homens,
    MAX(CASE WHEN sexo = 'Homens'   THEN populacao_tea       END) AS populacao_tea_homens,
    MAX(CASE WHEN sexo = 'Mulheres' THEN populacao_residente END) AS populacao_mulheres,
    MAX(CASE WHEN sexo = 'Mulheres' THEN populacao_tea       END) AS populacao_tea_mulheres
  FROM espectro.silver.pop_tea_territorio_sexo_idade
  WHERE nivel_territorial = 'UF' AND grupo_idade = 'Total'
  GROUP BY cod_territorio
),
calc AS (
  SELECT
    *,
    try_divide(populacao_tea,          populacao_residente) * 100 AS prev,
    try_divide(populacao_tea_homens,   populacao_homens)    * 100 AS prev_h,
    try_divide(populacao_tea_mulheres, populacao_mulheres)  * 100 AS prev_m
  FROM uf
),
brasil AS (
  SELECT try_divide(populacao_tea, populacao_residente) * 100 AS prev_brasil
  FROM espectro.silver.pop_tea_territorio_sexo_idade
  WHERE nivel_territorial = 'Brasil' AND sexo = 'Total' AND grupo_idade = 'Total'
)
SELECT
  d.cod_uf,
  d.sigla_uf,
  d.nome_uf,
  d.sigla_regiao,
  d.nome_regiao,
  c.populacao_residente,
  c.populacao_tea,
  c.populacao_tea_homens,
  c.populacao_tea_mulheres,
  CAST(round(c.prev, 2)                   AS DECIMAL(5, 2)) AS prevalencia_pct,
  CAST(round(c.prev_h, 2)                 AS DECIMAL(5, 2)) AS prevalencia_homens_pct,
  CAST(round(c.prev_m, 2)                 AS DECIMAL(5, 2)) AS prevalencia_mulheres_pct,
  CAST(round(c.prev_h / c.prev_m, 2)      AS DECIMAL(5, 2)) AS razao_prevalencia_homem_mulher,
  CAST(round(c.prev - b.prev_brasil, 2)   AS DECIMAL(5, 2)) AS diferenca_vs_brasil_pp,
  RANK() OVER (ORDER BY c.prev DESC)                        AS rank_prevalencia
FROM calc c
JOIN espectro.silver.dim_uf d ON d.cod_uf = c.cod_uf
CROSS JOIN brasil b;      -- brasil tem 1 linha: CROSS JOIN "cola" o valor em todas as UFs

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Prevalência por Grande Região (e Brasil)
-- MAGIC Atenção à armadilha dos códigos: **Brasil e região Norte têm o mesmo código (`1`)**. Por isso o filtro e a partição usam sempre `nivel_territorial` junto com o código.

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.prevalencia_regiao
COMMENT 'Prevalência de TEA (autismo) no Brasil e nas 5 Grandes Regiões, Censo 2022: total, por sexo e razão homem/mulher. 6 linhas (Brasil + 5 regiões).'
AS
WITH base AS (
  SELECT
    nivel_territorial,
    cod_territorio,
    nome_territorio,
    MAX(CASE WHEN sexo = 'Total'    THEN populacao_residente END) AS populacao_residente,
    MAX(CASE WHEN sexo = 'Total'    THEN populacao_tea       END) AS populacao_tea,
    MAX(CASE WHEN sexo = 'Homens'   THEN populacao_residente END) AS populacao_homens,
    MAX(CASE WHEN sexo = 'Homens'   THEN populacao_tea       END) AS populacao_tea_homens,
    MAX(CASE WHEN sexo = 'Mulheres' THEN populacao_residente END) AS populacao_mulheres,
    MAX(CASE WHEN sexo = 'Mulheres' THEN populacao_tea       END) AS populacao_tea_mulheres
  FROM espectro.silver.pop_tea_territorio_sexo_idade
  WHERE nivel_territorial IN ('Brasil', 'Grande Região') AND grupo_idade = 'Total'
  GROUP BY ALL
),
calc AS (
  SELECT
    *,
    try_divide(populacao_tea,          populacao_residente) * 100 AS prev,
    try_divide(populacao_tea_homens,   populacao_homens)    * 100 AS prev_h,
    try_divide(populacao_tea_mulheres, populacao_mulheres)  * 100 AS prev_m
  FROM base
)
SELECT
  nivel_territorial,
  cod_territorio,
  nome_territorio,
  populacao_residente,
  populacao_tea,
  CAST(round(prev, 2)          AS DECIMAL(5, 2)) AS prevalencia_pct,
  CAST(round(prev_h, 2)        AS DECIMAL(5, 2)) AS prevalencia_homens_pct,
  CAST(round(prev_m, 2)        AS DECIMAL(5, 2)) AS prevalencia_mulheres_pct,
  CAST(round(prev_h / prev_m, 2) AS DECIMAL(5, 2)) AS razao_prevalencia_homem_mulher,
  -- ranking só entre as regiões: o Brasil fica sozinho na sua partição (rank 1)
  RANK() OVER (PARTITION BY nivel_territorial ORDER BY prev DESC) AS rank_prevalencia
FROM calc;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Prevalência por município
-- MAGIC
-- MAGIC **Porte do município.** As estimativas de TEA vêm da **amostra**. Em municípios pequenos, poucas pessoas na amostra representam muitas, então a prevalência oscila mais por acaso. Por isso classificamos o porte e fazemos rankings **dentro de cada porte**: comparar uma cidade de 3 mil habitantes com São Paulo seria injusto.
-- MAGIC
-- MAGIC **Qual JOIN usar?** A tabela de fatos (5.570 municípios do Censo) é o ponto de partida, com `INNER JOIN` na dimensão. Com `LEFT JOIN` partindo da dimensão (5.571), Boa Esperança do Norte apareceria com prevalência `NULL`, o que atrapalharia médias e mapas. A escolha do JOIN é uma **decisão analítica**.
-- MAGIC
-- MAGIC **`municipio_uf`**: existem nomes repetidos em UFs diferentes (ex.: "Bom Jesus"). Para rótulos de gráfico, use "Nome (UF)".

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.prevalencia_municipio
COMMENT 'Prevalência de TEA (autismo) por município, Censo 2022, com porte populacional e comparação com a UF. 5.570 linhas (municípios existentes no Censo 2022).'
AS
WITH f AS (
  SELECT
    cod_municipio,
    MAX(CASE WHEN sexo = 'Total'    THEN populacao_residente END) AS populacao_residente,
    MAX(CASE WHEN sexo = 'Total'    THEN populacao_tea       END) AS populacao_tea,
    MAX(CASE WHEN sexo = 'Homens'   THEN populacao_residente END) AS populacao_homens,
    MAX(CASE WHEN sexo = 'Homens'   THEN populacao_tea       END) AS populacao_tea_homens,
    MAX(CASE WHEN sexo = 'Mulheres' THEN populacao_residente END) AS populacao_mulheres,
    MAX(CASE WHEN sexo = 'Mulheres' THEN populacao_tea       END) AS populacao_tea_mulheres
  FROM espectro.silver.pop_tea_municipio_sexo
  GROUP BY cod_municipio
)
SELECT
  d.cod_municipio,
  d.cod_municipio_6,
  d.nome_municipio,
  d.nome_municipio || ' (' || d.sigla_uf || ')'               AS municipio_uf,
  d.cod_uf,
  d.sigla_uf,
  d.nome_uf,
  d.nome_regiao,
  CASE
    WHEN f.populacao_residente <=   5000 THEN 'Até 5 mil'
    WHEN f.populacao_residente <=  20000 THEN '5 a 20 mil'
    WHEN f.populacao_residente <= 100000 THEN '20 a 100 mil'
    WHEN f.populacao_residente <= 500000 THEN '100 a 500 mil'
    ELSE 'Mais de 500 mil'
  END                                                         AS porte_municipio,
  CASE
    WHEN f.populacao_residente <=   5000 THEN 1
    WHEN f.populacao_residente <=  20000 THEN 2
    WHEN f.populacao_residente <= 100000 THEN 3
    WHEN f.populacao_residente <= 500000 THEN 4
    ELSE 5
  END                                                         AS ordem_porte,
  f.populacao_residente,
  f.populacao_tea,
  f.populacao_tea_homens,
  f.populacao_tea_mulheres,
  CAST(round(try_divide(f.populacao_tea,          f.populacao_residente) * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_pct,
  CAST(round(try_divide(f.populacao_tea_homens,   f.populacao_homens)    * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_homens_pct,
  CAST(round(try_divide(f.populacao_tea_mulheres, f.populacao_mulheres)  * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_mulheres_pct,
  u.prevalencia_pct                                                                                AS prevalencia_uf_pct,
  CAST(round(try_divide(f.populacao_tea, f.populacao_residente) * 100 - u.prevalencia_pct, 2) AS DECIMAL(5, 2)) AS diferenca_vs_uf_pp
FROM f
INNER JOIN espectro.silver.dim_municipio d ON d.cod_municipio = f.cod_municipio
INNER JOIN espectro.gold.prevalencia_uf  u ON u.cod_uf        = d.cod_uf;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Ranking de municípios (window functions)
-- MAGIC
-- MAGIC Usamos a prevalência **arredondada em 2 casas** de propósito: aparecem empates, e dá para ver a diferença entre `RANK`, `DENSE_RANK` e `ROW_NUMBER`.
-- MAGIC
-- MAGIC No `ROW_NUMBER` incluímos um **critério de desempate** (maior população, depois código). Sem isso, o resultado entre linhas empatadas é **não determinístico**: pode mudar a cada execução.

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.ranking_municipios
COMMENT 'Rankings de prevalência de TEA por município (Censo 2022): nacional (RANK e DENSE_RANK), dentro da UF (ROW_NUMBER), dentro do porte populacional, decil e percentil. Para comparações justas, prefira rank_no_porte.'
AS
SELECT
  cod_municipio,
  municipio_uf,
  nome_municipio,
  sigla_uf,
  nome_regiao,
  porte_municipio,
  ordem_porte,
  populacao_residente,
  populacao_tea,
  prevalencia_pct,
  RANK()       OVER (ORDER BY prevalencia_pct DESC)                          AS rank_nacional,
  DENSE_RANK() OVER (ORDER BY prevalencia_pct DESC)                          AS dense_rank_nacional,
  ROW_NUMBER() OVER (PARTITION BY sigla_uf
                     ORDER BY prevalencia_pct DESC, populacao_residente DESC, cod_municipio) AS posicao_na_uf,
  RANK()       OVER (PARTITION BY ordem_porte ORDER BY prevalencia_pct DESC) AS rank_no_porte,
  NTILE(10)    OVER (ORDER BY prevalencia_pct)                               AS decil_nacional,
  CAST(round(PERCENT_RANK() OVER (ORDER BY prevalencia_pct) * 100, 1) AS DECIMAL(4, 1)) AS percentil_nacional
FROM espectro.gold.prevalencia_municipio;

-- COMMAND ----------

-- 🧪 Veja os empates: compare as três colunas de posição no topo do ranking
SELECT municipio_uf, porte_municipio, prevalencia_pct, rank_nacional, dense_rank_nacional,
       ROW_NUMBER() OVER (ORDER BY prevalencia_pct DESC, populacao_residente DESC) AS row_number_nacional
FROM espectro.gold.ranking_municipios
ORDER BY prevalencia_pct DESC, populacao_residente DESC
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Idade e sexo
-- MAGIC
-- MAGIC ### Pirâmide etária
-- MAGIC O truque da pirâmide: um gráfico de **barras horizontais empilhadas** em que os homens têm valor **negativo** (barra para a esquerda) e as mulheres positivo (para a direita). A coluna `populacao_tea_piramide` já vem pronta para isso.
-- MAGIC
-- MAGIC `pct_do_total_tea` usa `SUM(...) OVER (PARTITION BY território)`: o total do território é repetido em cada linha, sem `GROUP BY`, e a divisão dá a participação de cada faixa e sexo.

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.piramide_etaria_tea
COMMENT 'Pirâmide etária da população com TEA (Censo 2022): pessoas com TEA e prevalência por sexo (Homens, Mulheres) e grupo de idade quinquenal, para Brasil, Grandes Regiões e UFs. Para o gráfico de pirâmide, use populacao_tea_piramide (homens negativos).'
AS
WITH base AS (
  SELECT
    s.nivel_territorial,
    s.cod_territorio,
    s.nome_territorio,
    u.sigla_uf,                       -- preenchida só para nível UF (ver condição do JOIN)
    s.sexo,
    s.grupo_idade,
    s.idade_inicial,
    s.populacao_residente,
    s.populacao_tea
  FROM espectro.silver.pop_tea_territorio_sexo_idade s
  LEFT JOIN espectro.silver.dim_uf u
    ON s.nivel_territorial = 'UF' AND u.cod_uf = s.cod_territorio
  WHERE s.sexo IN ('Homens', 'Mulheres')   -- sem 'Total' para não contar em dobro
    AND s.grupo_idade <> 'Total'
)
SELECT
  nivel_territorial,
  cod_territorio,
  nome_territorio,
  sigla_uf,
  sexo,
  grupo_idade,
  idade_inicial,
  CASE
    WHEN idade_inicial < 10 THEN '0 a 9 anos'
    WHEN idade_inicial < 20 THEN '10 a 19 anos'
    WHEN idade_inicial < 40 THEN '20 a 39 anos'
    WHEN idade_inicial < 60 THEN '40 a 59 anos'
    ELSE '60 anos ou mais'
  END                                                                       AS faixa_etaria_ampla,
  populacao_residente,
  populacao_tea,
  CAST(round(try_divide(populacao_tea, populacao_residente) * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_pct,
  CAST(round(try_divide(populacao_tea,
             SUM(populacao_tea) OVER (PARTITION BY nivel_territorial, cod_territorio)) * 100, 2)
       AS DECIMAL(5, 2))                                                    AS pct_do_total_tea,
  CASE WHEN sexo = 'Homens' THEN -populacao_tea ELSE populacao_tea END      AS populacao_tea_piramide
FROM base;

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.prevalencia_sexo_idade
COMMENT 'Prevalência de TEA por grupo de idade, total e por sexo, com razão homem/mulher (Censo 2022), para Brasil, Grandes Regiões e UFs. Inclui grupo_idade = Total.'
AS
WITH base AS (
  SELECT
    s.nivel_territorial,
    s.cod_territorio,
    s.nome_territorio,
    u.sigla_uf,
    s.grupo_idade,
    s.idade_inicial,
    MAX(CASE WHEN s.sexo = 'Total'    THEN s.populacao_residente END) AS populacao_residente,
    MAX(CASE WHEN s.sexo = 'Total'    THEN s.populacao_tea       END) AS populacao_tea,
    MAX(CASE WHEN s.sexo = 'Homens'   THEN s.populacao_residente END) AS populacao_homens,
    MAX(CASE WHEN s.sexo = 'Homens'   THEN s.populacao_tea       END) AS populacao_tea_homens,
    MAX(CASE WHEN s.sexo = 'Mulheres' THEN s.populacao_residente END) AS populacao_mulheres,
    MAX(CASE WHEN s.sexo = 'Mulheres' THEN s.populacao_tea       END) AS populacao_tea_mulheres
  FROM espectro.silver.pop_tea_territorio_sexo_idade s
  LEFT JOIN espectro.silver.dim_uf u
    ON s.nivel_territorial = 'UF' AND u.cod_uf = s.cod_territorio
  GROUP BY ALL
),
calc AS (
  SELECT
    *,
    try_divide(populacao_tea,          populacao_residente) * 100 AS prev,
    try_divide(populacao_tea_homens,   populacao_homens)    * 100 AS prev_h,
    try_divide(populacao_tea_mulheres, populacao_mulheres)  * 100 AS prev_m
  FROM base
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, sigla_uf,
  grupo_idade, idade_inicial,
  populacao_residente, populacao_tea, populacao_tea_homens, populacao_tea_mulheres,
  CAST(round(prev, 2)                       AS DECIMAL(5, 2)) AS prevalencia_pct,
  CAST(round(prev_h, 2)                     AS DECIMAL(5, 2)) AS prevalencia_homens_pct,
  CAST(round(prev_m, 2)                     AS DECIMAL(5, 2)) AS prevalencia_mulheres_pct,
  CAST(round(try_divide(prev_h, prev_m), 2) AS DECIMAL(6, 2)) AS razao_prevalencia_homem_mulher
FROM calc;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Cor ou raça
-- MAGIC
-- MAGIC **Índice de representatividade** = participação do grupo entre as pessoas com TEA ÷ participação do grupo na população.
-- MAGIC - **= 1** → o grupo aparece entre as pessoas com TEA na mesma proporção em que aparece na população;
-- MAGIC - **> 1** → super-representado; **< 1** → sub-representado.
-- MAGIC
-- MAGIC Cuidado na interpretação: o dado é de **diagnóstico declarado**. Diferenças podem refletir **acesso ao diagnóstico**, não só diferenças reais de ocorrência.
-- MAGIC
-- MAGIC A soma das 5 categorias é um pouco menor que o Total (algumas pessoas não estão em nenhuma categoria). Por isso as participações são calculadas sobre o Total oficial e somam um pouco menos de 100%.

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.prevalencia_cor_raca
COMMENT 'Prevalência de TEA por cor ou raça (Censo 2022), com participação na população, participação entre pessoas com TEA e índice de representatividade, para Brasil, Grandes Regiões e UFs.'
AS
WITH base AS (
  SELECT s.*, u.sigla_uf
  FROM espectro.silver.pop_tea_territorio_cor_raca s
  LEFT JOIN espectro.silver.dim_uf u
    ON s.nivel_territorial = 'UF' AND u.cod_uf = s.cod_territorio
),
total AS (
  SELECT nivel_territorial, cod_territorio,
         populacao_residente AS populacao_total, populacao_tea AS tea_total
  FROM base
  WHERE cor_raca = 'Total'
),
calc AS (
  SELECT
    b.nivel_territorial, b.cod_territorio, b.nome_territorio, b.sigla_uf, b.cor_raca,
    b.populacao_residente, b.populacao_tea,
    try_divide(b.populacao_tea, b.populacao_residente) * 100 AS prev,
    try_divide(b.populacao_residente, t.populacao_total) * 100 AS part_pop,
    try_divide(b.populacao_tea, t.tea_total) * 100             AS part_tea
  FROM base b
  JOIN total t USING (nivel_territorial, cod_territorio)
  WHERE b.cor_raca <> 'Total'
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, sigla_uf, cor_raca,
  populacao_residente, populacao_tea,
  CAST(round(prev, 2)                         AS DECIMAL(5, 2)) AS prevalencia_pct,
  CAST(round(part_pop, 2)                     AS DECIMAL(5, 2)) AS participacao_populacao_pct,
  CAST(round(part_tea, 2)                     AS DECIMAL(5, 2)) AS participacao_tea_pct,
  CAST(round(try_divide(part_tea, part_pop), 2) AS DECIMAL(6, 2)) AS indice_representatividade
FROM calc;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Educação
-- MAGIC
-- MAGIC ### 7.1 Escolarização: TEA vs. população geral
-- MAGIC Juntamos os recortes por **sexo** e por **cor ou raça** numa só tabela "longa" com `UNION ALL`, usando as colunas `dimensao` e `categoria`. No dashboard, um único gráfico com filtro de `dimensao` atende os dois casos.
-- MAGIC
-- MAGIC `UNION ALL` mantém todas as linhas; `UNION` removeria duplicatas, o que custa mais e aqui não é o que queremos.
-- MAGIC
-- MAGIC > ⚠️ **Armadilha analítica: efeito de composição.** Compare a linha `grupo_idade = 'Total'` com as faixas etárias. A população com TEA é **muito mais jovem** que a população geral (o pico de prevalência está na infância), então tem mais gente em idade escolar. Por isso a taxa **Total** pode favorecer o grupo TEA mesmo que, **dentro de cada faixa**, ele frequente menos a escola. É o mesmo mecanismo do *paradoxo de Simpson*. **Compare sempre dentro da mesma faixa etária.**

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.escolarizacao_tea_vs_geral
COMMENT 'Taxa de escolarização (% de pessoas de 6+ anos que frequentam escola) da população com TEA vs. população geral, por sexo OU por cor ou raça (coluna dimensao) e grupo de idade, para Brasil, Grandes Regiões e UFs.'
AS
WITH unido AS (
  SELECT nivel_territorial, cod_territorio, nome_territorio,
         'Sexo' AS dimensao, sexo AS categoria,
         grupo_idade, idade_inicial, taxa_escolarizacao_geral, taxa_escolarizacao_tea
  FROM espectro.silver.escolarizacao_tea_territorio_sexo_idade
  UNION ALL
  SELECT nivel_territorial, cod_territorio, nome_territorio,
         'Cor ou raça', cor_raca,
         grupo_idade, idade_inicial, taxa_escolarizacao_geral, taxa_escolarizacao_tea
  FROM espectro.silver.escolarizacao_tea_territorio_cor_raca_idade
)
SELECT
  x.nivel_territorial, x.cod_territorio, x.nome_territorio, u.sigla_uf,
  x.dimensao, x.categoria, x.grupo_idade, x.idade_inicial,
  x.taxa_escolarizacao_geral,
  x.taxa_escolarizacao_tea,
  CAST(x.taxa_escolarizacao_tea - x.taxa_escolarizacao_geral AS DECIMAL(6, 2))          AS diferenca_pp,
  CAST(round(try_divide(x.taxa_escolarizacao_tea, x.taxa_escolarizacao_geral), 2) AS DECIMAL(6, 2)) AS razao_tea_geral
FROM unido x
LEFT JOIN espectro.silver.dim_uf u
  ON x.nivel_territorial = 'UF' AND u.cod_uf = x.cod_territorio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 7.2 Nível de instrução (25 anos ou mais)
-- MAGIC Queremos a **distribuição** (% em cada nível) e precisamos dividir cada nível pelo Total do mesmo território e sexo. A linha Total está na própria tabela, então usamos uma window function que "espalha" o Total em todas as linhas do grupo:
-- MAGIC ```sql
-- MAGIC MAX(CASE WHEN nivel_instrucao = 'Total' THEN pessoas_25_mais END)
-- MAGIC   OVER (PARTITION BY nivel_territorial, cod_territorio, sexo)
-- MAGIC ```
-- MAGIC Só depois removemos a linha Total. Se o `WHERE nivel_instrucao <> 'Total'` estivesse na mesma consulta, ele rodaria **antes** da window function e o Total sumiria antes de ser usado. Daí a CTE.

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.instrucao_tea_vs_geral
COMMENT 'Distribuição das pessoas de 25+ anos por nível de instrução: população com TEA vs. população geral, por sexo (Censo 2022), para Brasil, Grandes Regiões e UFs. As distribuições somam 100% por território e sexo.'
AS
WITH com_total AS (
  SELECT
    *,
    MAX(CASE WHEN nivel_instrucao = 'Total' THEN pessoas_25_mais END)
      OVER (PARTITION BY nivel_territorial, cod_territorio, sexo)     AS total_geral,
    MAX(CASE WHEN nivel_instrucao = 'Total' THEN pessoas_25_mais_tea END)
      OVER (PARTITION BY nivel_territorial, cod_territorio, sexo)     AS total_tea
  FROM espectro.silver.instrucao_tea_territorio_sexo
),
calc AS (
  SELECT
    *,
    try_divide(pessoas_25_mais,     total_geral) * 100 AS dist_geral,
    try_divide(pessoas_25_mais_tea, total_tea)   * 100 AS dist_tea
  FROM com_total
  WHERE nivel_instrucao <> 'Total'       -- agora sim: o total já foi capturado pela janela
)
SELECT
  c.nivel_territorial, c.cod_territorio, c.nome_territorio, u.sigla_uf,
  c.sexo, c.nivel_instrucao, c.ordem_instrucao,
  c.pessoas_25_mais, c.pessoas_25_mais_tea,
  CAST(round(c.dist_geral, 2)              AS DECIMAL(5, 2)) AS distribuicao_geral_pct,
  CAST(round(c.dist_tea, 2)                AS DECIMAL(5, 2)) AS distribuicao_tea_pct,
  CAST(round(c.dist_tea - c.dist_geral, 2) AS DECIMAL(6, 2)) AS diferenca_pp
FROM calc c
LEFT JOIN espectro.silver.dim_uf u
  ON c.nivel_territorial = 'UF' AND u.cod_uf = c.cod_territorio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 7.3 Estudantes por curso
-- MAGIC Mesma técnica, agora usando `QUALIFY`, que filtra **depois** das window functions. É uma alternativa à CTE da célula anterior: as duas formas estão corretas.

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.estudantes_tea_curso
COMMENT 'Estudantes de 6+ anos por curso que frequentavam (Censo 2022): percentual de estudantes com TEA em cada curso e distribuição dos estudantes com TEA vs. todos os estudantes entre os cursos, para Brasil, Grandes Regiões e UFs.'
AS
SELECT
  s.nivel_territorial, s.cod_territorio, s.nome_territorio, u.sigla_uf,
  s.curso, s.ordem_curso,
  s.estudantes,
  s.estudantes_tea,
  CAST(round(try_divide(s.estudantes_tea, s.estudantes) * 100, 2) AS DECIMAL(5, 2)) AS pct_tea_entre_estudantes,
  CAST(round(try_divide(s.estudantes,
        MAX(CASE WHEN s.curso = 'Total' THEN s.estudantes END)
          OVER (PARTITION BY s.nivel_territorial, s.cod_territorio)) * 100, 2) AS DECIMAL(5, 2)) AS distribuicao_geral_pct,
  CAST(round(try_divide(s.estudantes_tea,
        MAX(CASE WHEN s.curso = 'Total' THEN s.estudantes_tea END)
          OVER (PARTITION BY s.nivel_territorial, s.cod_territorio)) * 100, 2) AS DECIMAL(5, 2)) AS distribuicao_tea_pct
FROM espectro.silver.estudantes_tea_territorio_curso_idade s
LEFT JOIN espectro.silver.dim_uf u
  ON s.nivel_territorial = 'UF' AND u.cod_uf = s.cod_territorio
WHERE s.grupo_idade = 'Total'          -- este filtro pode ficar no WHERE: não depende da janela
QUALIFY s.curso <> 'Total';            -- este precisa vir DEPOIS da janela

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 8. KPIs do Brasil (1 linha)
-- MAGIC
-- MAGIC Uma tabela de uma linha só com os números de destaque. Alimenta os contadores (KPIs) do dashboard.
-- MAGIC
-- MAGIC Funções novas:
-- MAGIC - **`max_by(x, y)` / `min_by(x, y)`**: devolvem o valor de `x` na linha em que `y` é máximo ou mínimo. Exemplo: "qual UF tem a maior prevalência?" sem precisar de `ORDER BY ... LIMIT 1`.
-- MAGIC - **Subconsulta escalar** `(SELECT ...)`: uma consulta que devolve 1 valor, usada como coluna.

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.gold.kpis_brasil
COMMENT 'Indicadores-chave de TEA no Brasil (Censo 2022) em uma única linha: população, pessoas com TEA, prevalência total e por sexo, UFs extremas, grupo de idade de maior prevalência e escolarização de 6 a 14 anos.'
AS
SELECT
  r.populacao_residente,
  r.populacao_tea,
  r.prevalencia_pct,
  r.prevalencia_homens_pct,
  r.prevalencia_mulheres_pct,
  r.razao_prevalencia_homem_mulher,
  (SELECT max_by(sigla_uf, prevalencia_pct) FROM espectro.gold.prevalencia_uf) AS uf_maior_prevalencia,
  (SELECT max(prevalencia_pct)              FROM espectro.gold.prevalencia_uf) AS maior_prevalencia_uf_pct,
  (SELECT min_by(sigla_uf, prevalencia_pct) FROM espectro.gold.prevalencia_uf) AS uf_menor_prevalencia,
  (SELECT min(prevalencia_pct)              FROM espectro.gold.prevalencia_uf) AS menor_prevalencia_uf_pct,
  (SELECT max_by(grupo_idade, prevalencia_pct)
     FROM espectro.gold.prevalencia_sexo_idade
     WHERE nivel_territorial = 'Brasil' AND grupo_idade <> 'Total')            AS grupo_idade_maior_prevalencia,
  (SELECT max(prevalencia_pct)
     FROM espectro.gold.prevalencia_sexo_idade
     WHERE nivel_territorial = 'Brasil' AND grupo_idade <> 'Total')            AS maior_prevalencia_idade_pct,
  (SELECT taxa_escolarizacao_geral
     FROM espectro.gold.escolarizacao_tea_vs_geral
     WHERE nivel_territorial = 'Brasil' AND dimensao = 'Sexo'
       AND categoria = 'Total' AND grupo_idade = '6 a 14 anos')                AS taxa_escolarizacao_6_14_geral,
  (SELECT taxa_escolarizacao_tea
     FROM espectro.gold.escolarizacao_tea_vs_geral
     WHERE nivel_territorial = 'Brasil' AND dimensao = 'Sexo'
       AND categoria = 'Total' AND grupo_idade = '6 a 14 anos')                AS taxa_escolarizacao_6_14_tea,
  (SELECT count(*) FROM espectro.gold.prevalencia_municipio)                   AS municipios_analisados
FROM espectro.gold.prevalencia_regiao r
WHERE r.nivel_territorial = 'Brasil';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 9. Documentação das colunas (`COMMENT ON`)
-- MAGIC Na Gold isso importa ainda mais: são estas tabelas que o **dashboard** consome, e que ferramentas de IA como o **Genie** leem para entender os dados. Cada comentário diz **o que é**, **a unidade** e **como usar** (ex.: "filtre por nivel_territorial").
-- MAGIC
-- MAGIC > O comentário da tabela foi definido no próprio `CREATE ... COMMENT '...' AS`. Já os de coluna precisam de `COMMENT ON` depois, porque o `CREATE OR REPLACE TABLE ... AS SELECT` não aceita lista de colunas.

-- COMMAND ----------

-- prevalencia_uf
COMMENT ON COLUMN espectro.gold.prevalencia_uf.cod_uf                         IS 'Código IBGE da UF (2 dígitos).';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.sigla_uf                       IS 'Sigla da UF (ex.: MG).';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.nome_uf                        IS 'Nome da UF.';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.sigla_regiao                   IS 'Sigla da Grande Região (N, NE, SE, S, CO).';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.nome_regiao                    IS 'Nome da Grande Região.';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.populacao_residente            IS 'População residente total (pessoas).';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.populacao_tea                  IS 'Pessoas diagnosticadas com TEA (estimativa da amostra).';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.populacao_tea_homens           IS 'Homens diagnosticados com TEA.';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.populacao_tea_mulheres         IS 'Mulheres diagnosticadas com TEA.';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.prevalencia_pct                IS 'Prevalência de TEA: pessoas com TEA / população x 100 (%, 2 casas).';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.prevalencia_homens_pct         IS 'Prevalência de TEA entre homens (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.prevalencia_mulheres_pct       IS 'Prevalência de TEA entre mulheres (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.razao_prevalencia_homem_mulher IS 'Prevalência entre homens dividida pela prevalência entre mulheres. 2 = o dobro.';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.diferenca_vs_brasil_pp         IS 'Prevalência da UF menos a do Brasil, em pontos percentuais. Positivo = acima da média nacional.';
COMMENT ON COLUMN espectro.gold.prevalencia_uf.rank_prevalencia               IS 'Posição da UF no ranking de prevalência (1 = maior).';

-- COMMAND ----------

-- prevalencia_regiao
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.nivel_territorial              IS 'Brasil ou Grande Região. Filtre por ele: o código 1 é Brasil e também região Norte.';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.cod_territorio                 IS 'Código do território (Brasil = 1; regiões = 1 a 5).';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.nome_territorio                IS 'Brasil ou nome da Grande Região.';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.populacao_residente            IS 'População residente total (pessoas).';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.populacao_tea                  IS 'Pessoas diagnosticadas com TEA (estimativa da amostra).';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.prevalencia_pct                IS 'Prevalência de TEA (%, 2 casas).';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.prevalencia_homens_pct         IS 'Prevalência de TEA entre homens (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.prevalencia_mulheres_pct       IS 'Prevalência de TEA entre mulheres (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.razao_prevalencia_homem_mulher IS 'Prevalência entre homens dividida pela prevalência entre mulheres.';
COMMENT ON COLUMN espectro.gold.prevalencia_regiao.rank_prevalencia               IS 'Posição entre as Grandes Regiões (1 = maior). Para Brasil é sempre 1.';

-- COMMAND ----------

-- prevalencia_municipio
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.cod_municipio            IS 'Código IBGE do município (7 dígitos).';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.cod_municipio_6          IS 'Código IBGE do município sem dígito verificador (6 dígitos).';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.nome_municipio           IS 'Nome do município. Há nomes repetidos entre UFs: use municipio_uf em rótulos.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.municipio_uf             IS 'Rótulo "Município (UF)", único no país.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.cod_uf                   IS 'Código IBGE da UF.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.sigla_uf                 IS 'Sigla da UF.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.nome_uf                  IS 'Nome da UF.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.nome_regiao              IS 'Nome da Grande Região.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.porte_municipio          IS 'Faixa de população: Até 5 mil, 5 a 20 mil, 20 a 100 mil, 100 a 500 mil, Mais de 500 mil.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.ordem_porte              IS 'Ordem do porte (1 = Até 5 mil ... 5 = Mais de 500 mil). Use para ordenar.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.populacao_residente      IS 'População residente total (pessoas).';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.populacao_tea            IS 'Pessoas diagnosticadas com TEA (estimativa da amostra; menos precisa em municípios pequenos).';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.populacao_tea_homens     IS 'Homens diagnosticados com TEA.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.populacao_tea_mulheres   IS 'Mulheres diagnosticadas com TEA.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.prevalencia_pct          IS 'Prevalência de TEA no município (%, 2 casas).';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.prevalencia_homens_pct   IS 'Prevalência de TEA entre homens (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.prevalencia_mulheres_pct IS 'Prevalência de TEA entre mulheres (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.prevalencia_uf_pct       IS 'Prevalência da UF do município (%), para comparação.';
COMMENT ON COLUMN espectro.gold.prevalencia_municipio.diferenca_vs_uf_pp       IS 'Prevalência do município menos a da UF, em pontos percentuais.';

-- COMMAND ----------

-- ranking_municipios
COMMENT ON COLUMN espectro.gold.ranking_municipios.cod_municipio       IS 'Código IBGE do município (7 dígitos).';
COMMENT ON COLUMN espectro.gold.ranking_municipios.municipio_uf        IS 'Rótulo "Município (UF)".';
COMMENT ON COLUMN espectro.gold.ranking_municipios.nome_municipio      IS 'Nome do município.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.sigla_uf            IS 'Sigla da UF.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.nome_regiao         IS 'Nome da Grande Região.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.porte_municipio     IS 'Faixa de população do município.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.ordem_porte         IS 'Ordem do porte (1 = menor ... 5 = maior).';
COMMENT ON COLUMN espectro.gold.ranking_municipios.populacao_residente IS 'População residente total (pessoas).';
COMMENT ON COLUMN espectro.gold.ranking_municipios.populacao_tea       IS 'Pessoas diagnosticadas com TEA.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.prevalencia_pct     IS 'Prevalência de TEA (%, 2 casas). Base de todos os rankings.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.rank_nacional       IS 'Posição nacional com RANK (empates recebem a mesma posição e pulam as seguintes). 1 = maior prevalência.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.dense_rank_nacional IS 'Posição nacional com DENSE_RANK (empates recebem a mesma posição, sem pular).';
COMMENT ON COLUMN espectro.gold.ranking_municipios.posicao_na_uf       IS 'Posição dentro da UF com ROW_NUMBER (sem empates; desempate por maior população). 1 = maior prevalência da UF.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.rank_no_porte       IS 'Posição entre municípios do mesmo porte (RANK). Recomendado para comparações justas.';
COMMENT ON COLUMN espectro.gold.ranking_municipios.decil_nacional      IS 'Decil da prevalência no país (1 = 10% menores, 10 = 10% maiores).';
COMMENT ON COLUMN espectro.gold.ranking_municipios.percentil_nacional  IS 'Percentil da prevalência no país (0 a 100).';

-- COMMAND ----------

-- piramide_etaria_tea
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.nivel_territorial      IS 'Brasil, Grande Região ou UF. Sempre filtre por ele.';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.cod_territorio         IS 'Código do território (Brasil = 1; regiões = 1 a 5; UFs = 11 a 53).';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.nome_territorio        IS 'Nome do território.';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.sigla_uf               IS 'Sigla da UF (só no nível UF).';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.sexo                   IS 'Homens ou Mulheres.';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.grupo_idade            IS 'Grupo de idade quinquenal (0 a 4 anos ... 100 anos ou mais).';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.idade_inicial          IS 'Idade inicial do grupo. Use para ordenar as barras.';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.faixa_etaria_ampla     IS 'Faixa ampla: 0 a 9, 10 a 19, 20 a 39, 40 a 59, 60 anos ou mais.';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.populacao_residente    IS 'População residente do grupo (pessoas).';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.populacao_tea          IS 'Pessoas com TEA no grupo.';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.prevalencia_pct        IS 'Prevalência de TEA no grupo de idade e sexo (%).';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.pct_do_total_tea       IS 'Participação do grupo (idade x sexo) no total de pessoas com TEA do território (%). Soma 100 por território.';
COMMENT ON COLUMN espectro.gold.piramide_etaria_tea.populacao_tea_piramide IS 'Pessoas com TEA com sinal: negativo para Homens, positivo para Mulheres. Use em barras horizontais para desenhar a pirâmide.';

-- COMMAND ----------

-- prevalencia_sexo_idade
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.nivel_territorial              IS 'Brasil, Grande Região ou UF. Sempre filtre por ele.';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.cod_territorio                 IS 'Código do território.';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.nome_territorio                IS 'Nome do território.';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.sigla_uf                       IS 'Sigla da UF (só no nível UF).';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.grupo_idade                    IS 'Grupo de idade quinquenal ou Total.';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.idade_inicial                  IS 'Idade inicial do grupo (NULL para Total).';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.populacao_residente            IS 'População residente do grupo.';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.populacao_tea                  IS 'Pessoas com TEA no grupo.';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.populacao_tea_homens           IS 'Homens com TEA no grupo.';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.populacao_tea_mulheres         IS 'Mulheres com TEA no grupo.';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.prevalencia_pct                IS 'Prevalência de TEA no grupo (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.prevalencia_homens_pct         IS 'Prevalência de TEA entre homens do grupo (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.prevalencia_mulheres_pct       IS 'Prevalência de TEA entre mulheres do grupo (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_sexo_idade.razao_prevalencia_homem_mulher IS 'Prevalência entre homens dividida pela prevalência entre mulheres.';

-- COMMAND ----------

-- prevalencia_cor_raca
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.nivel_territorial          IS 'Brasil, Grande Região ou UF. Sempre filtre por ele.';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.cod_territorio             IS 'Código do território.';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.nome_territorio            IS 'Nome do território.';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.sigla_uf                   IS 'Sigla da UF (só no nível UF).';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.cor_raca                   IS 'Cor ou raça: Branca, Preta, Amarela, Parda ou Indígena.';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.populacao_residente        IS 'População residente do grupo.';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.populacao_tea              IS 'Pessoas com TEA no grupo.';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.prevalencia_pct            IS 'Prevalência de TEA no grupo (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.participacao_populacao_pct IS 'Participação do grupo na população total do território (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.participacao_tea_pct       IS 'Participação do grupo entre as pessoas com TEA do território (%).';
COMMENT ON COLUMN espectro.gold.prevalencia_cor_raca.indice_representatividade  IS 'participacao_tea_pct / participacao_populacao_pct. 1 = proporcional; >1 super-representado; <1 sub-representado.';

-- COMMAND ----------

-- escolarizacao_tea_vs_geral
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.nivel_territorial        IS 'Brasil, Grande Região ou UF. Sempre filtre por ele.';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.cod_territorio           IS 'Código do território.';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.nome_territorio          IS 'Nome do território.';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.sigla_uf                 IS 'Sigla da UF (só no nível UF).';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.dimensao                 IS 'Tipo de recorte: Sexo ou Cor ou raça. Sempre filtre por uma dimensão para não duplicar a categoria Total.';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.categoria                IS 'Categoria da dimensão (Total, Homens, Mulheres; ou Total, Branca, Preta, Amarela, Parda, Indígena).';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.grupo_idade              IS 'Grupo de idade: 6 a 14, 15 a 17, 18 a 24, 25 anos ou mais, ou Total.';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.idade_inicial            IS 'Idade inicial do grupo (NULL para Total).';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.taxa_escolarizacao_geral IS 'Taxa de escolarização da população geral (% que frequenta escola).';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.taxa_escolarizacao_tea   IS 'Taxa de escolarização da população com TEA (% que frequenta escola).';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.diferenca_pp             IS 'Taxa TEA menos taxa geral, em pontos percentuais. Negativo = pessoas com TEA frequentam menos.';
COMMENT ON COLUMN espectro.gold.escolarizacao_tea_vs_geral.razao_tea_geral          IS 'Taxa TEA dividida pela taxa geral.';

-- COMMAND ----------

-- instrucao_tea_vs_geral
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.nivel_territorial      IS 'Brasil, Grande Região ou UF. Sempre filtre por ele.';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.cod_territorio         IS 'Código do território.';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.nome_territorio        IS 'Nome do território.';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.sigla_uf               IS 'Sigla da UF (só no nível UF).';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.sexo                   IS 'Sexo: Total, Homens ou Mulheres.';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.nivel_instrucao        IS 'Nível de instrução mais alto concluído (pessoas de 25+ anos).';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.ordem_instrucao        IS 'Ordem do nível (1 = Sem instrução ... 4 = Superior completo).';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.pessoas_25_mais        IS 'Pessoas de 25+ anos no nível.';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.pessoas_25_mais_tea    IS 'Pessoas de 25+ anos com TEA no nível.';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.distribuicao_geral_pct IS '% das pessoas de 25+ anos (geral) neste nível. Soma 100 por território e sexo.';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.distribuicao_tea_pct   IS '% das pessoas de 25+ anos com TEA neste nível. Soma 100 por território e sexo.';
COMMENT ON COLUMN espectro.gold.instrucao_tea_vs_geral.diferenca_pp           IS 'distribuicao_tea_pct menos distribuicao_geral_pct, em pontos percentuais.';

-- COMMAND ----------

-- estudantes_tea_curso
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.nivel_territorial        IS 'Brasil, Grande Região ou UF. Sempre filtre por ele.';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.cod_territorio           IS 'Código do território.';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.nome_territorio          IS 'Nome do território.';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.sigla_uf                 IS 'Sigla da UF (só no nível UF).';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.curso                    IS 'Curso que o estudante frequentava (creche ... doutorado).';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.ordem_curso              IS 'Ordem lógica do curso (1 = Creche ... 11 = Doutorado).';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.estudantes               IS 'Estudantes de 6+ anos no curso (todas as idades somadas).';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.estudantes_tea           IS 'Estudantes de 6+ anos com TEA no curso.';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.pct_tea_entre_estudantes IS '% dos estudantes do curso que têm TEA.';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.distribuicao_geral_pct   IS '% de todos os estudantes que estão neste curso.';
COMMENT ON COLUMN espectro.gold.estudantes_tea_curso.distribuicao_tea_pct     IS '% dos estudantes com TEA que estão neste curso.';

-- COMMAND ----------

-- kpis_brasil
COMMENT ON COLUMN espectro.gold.kpis_brasil.populacao_residente            IS 'População residente do Brasil (pessoas).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.populacao_tea                  IS 'Pessoas diagnosticadas com TEA no Brasil.';
COMMENT ON COLUMN espectro.gold.kpis_brasil.prevalencia_pct                IS 'Prevalência de TEA no Brasil (%).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.prevalencia_homens_pct         IS 'Prevalência de TEA entre homens no Brasil (%).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.prevalencia_mulheres_pct       IS 'Prevalência de TEA entre mulheres no Brasil (%).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.razao_prevalencia_homem_mulher IS 'Prevalência entre homens dividida pela prevalência entre mulheres.';
COMMENT ON COLUMN espectro.gold.kpis_brasil.uf_maior_prevalencia           IS 'Sigla da UF com maior prevalência.';
COMMENT ON COLUMN espectro.gold.kpis_brasil.maior_prevalencia_uf_pct       IS 'Prevalência da UF com maior prevalência (%).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.uf_menor_prevalencia           IS 'Sigla da UF com menor prevalência.';
COMMENT ON COLUMN espectro.gold.kpis_brasil.menor_prevalencia_uf_pct       IS 'Prevalência da UF com menor prevalência (%).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.grupo_idade_maior_prevalencia  IS 'Grupo de idade quinquenal com maior prevalência no Brasil.';
COMMENT ON COLUMN espectro.gold.kpis_brasil.maior_prevalencia_idade_pct    IS 'Prevalência no grupo de idade de maior prevalência (%).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.taxa_escolarizacao_6_14_geral  IS 'Taxa de escolarização de 6 a 14 anos na população geral (%).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.taxa_escolarizacao_6_14_tea    IS 'Taxa de escolarização de 6 a 14 anos na população com TEA (%).';
COMMENT ON COLUMN espectro.gold.kpis_brasil.municipios_analisados          IS 'Número de municípios com dados no Censo 2022.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 10. Validação da Gold

-- COMMAND ----------

-- 10.1 Contagem de linhas
SELECT tabela, linhas, esperado, IF(linhas = esperado, 'OK', 'ERRO') AS status FROM (
            SELECT 'kpis_brasil' AS tabela, COUNT(*) AS linhas, 1 AS esperado FROM espectro.gold.kpis_brasil
  UNION ALL SELECT 'prevalencia_regiao',        COUNT(*),    6 FROM espectro.gold.prevalencia_regiao
  UNION ALL SELECT 'prevalencia_uf',            COUNT(*),   27 FROM espectro.gold.prevalencia_uf
  UNION ALL SELECT 'prevalencia_municipio',     COUNT(*), 5570 FROM espectro.gold.prevalencia_municipio
  UNION ALL SELECT 'ranking_municipios',        COUNT(*), 5570 FROM espectro.gold.ranking_municipios
  UNION ALL SELECT 'piramide_etaria_tea',       COUNT(*), 1386 FROM espectro.gold.piramide_etaria_tea         -- 33 x 2 sexos x 21 idades
  UNION ALL SELECT 'prevalencia_sexo_idade',    COUNT(*),  726 FROM espectro.gold.prevalencia_sexo_idade      -- 33 x 22
  UNION ALL SELECT 'prevalencia_cor_raca',      COUNT(*),  165 FROM espectro.gold.prevalencia_cor_raca        -- 33 x 5
  UNION ALL SELECT 'escolarizacao_tea_vs_geral',COUNT(*), 1485 FROM espectro.gold.escolarizacao_tea_vs_geral  -- 495 + 990
  UNION ALL SELECT 'instrucao_tea_vs_geral',    COUNT(*),  396 FROM espectro.gold.instrucao_tea_vs_geral      -- 33 x 3 x 4
  UNION ALL SELECT 'estudantes_tea_curso',      COUNT(*),  363 FROM espectro.gold.estudantes_tea_curso        -- 33 x 11
)
ORDER BY tabela;

-- COMMAND ----------

-- 10.2 Somas que devem fechar
SELECT
  -- população das 27 UFs = população do Brasil (dado do universo: exato)
  IF((SELECT SUM(populacao_residente) FROM espectro.gold.prevalencia_uf)
     = (SELECT populacao_residente FROM espectro.gold.kpis_brasil), 'OK', 'ERRO')      AS pop_ufs_igual_brasil,
  -- participações da pirâmide somam ~100% em cada território (tolerância de arredondamento)
  IF((SELECT max(abs(s - 100)) FROM (SELECT SUM(pct_do_total_tea) AS s
        FROM espectro.gold.piramide_etaria_tea GROUP BY nivel_territorial, cod_territorio)) <= 0.2,
     'OK', 'ERRO')                                                                      AS piramide_soma_100,
  -- distribuição por instrução soma ~100% por território e sexo
  IF((SELECT max(abs(s - 100)) FROM (SELECT SUM(distribuicao_tea_pct) AS s
        FROM espectro.gold.instrucao_tea_vs_geral GROUP BY nivel_territorial, cod_territorio, sexo)) <= 0.2,
     'OK', 'ERRO')                                                                      AS instrucao_soma_100,
  -- ranking: exatamente um 1º lugar por UF
  IF((SELECT count(*) FROM espectro.gold.ranking_municipios WHERE posicao_na_uf = 1) = 27, 'OK', 'ERRO') AS um_lider_por_uf;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 11. Consultas para os "Principais achados" do README
-- MAGIC
-- MAGIC Regra do projeto: **nenhum número no README sem uma consulta que o comprove.** Rode cada consulta e anote o resultado.

-- COMMAND ----------

-- A1. Números-chave do Brasil
SELECT * FROM espectro.gold.kpis_brasil;

-- COMMAND ----------

-- A2. Grandes Regiões, da maior para a menor prevalência
SELECT nome_territorio, populacao_tea, prevalencia_pct, razao_prevalencia_homem_mulher
FROM espectro.gold.prevalencia_regiao
ORDER BY nivel_territorial, rank_prevalencia;

-- COMMAND ----------

-- A3. As 5 UFs com maior e as 5 com menor prevalência
(SELECT 'maiores' AS grupo, rank_prevalencia, sigla_uf, prevalencia_pct, diferenca_vs_brasil_pp
 FROM espectro.gold.prevalencia_uf ORDER BY rank_prevalencia LIMIT 5)
UNION ALL
(SELECT 'menores', rank_prevalencia, sigla_uf, prevalencia_pct, diferenca_vs_brasil_pp
 FROM espectro.gold.prevalencia_uf ORDER BY rank_prevalencia DESC LIMIT 5)
ORDER BY rank_prevalencia;

-- COMMAND ----------

-- A4. Prevalência por grupo de idade no Brasil (onde está o pico?)
SELECT grupo_idade, prevalencia_pct, prevalencia_homens_pct, prevalencia_mulheres_pct, razao_prevalencia_homem_mulher
FROM espectro.gold.prevalencia_sexo_idade
WHERE nivel_territorial = 'Brasil' AND grupo_idade <> 'Total'
ORDER BY idade_inicial;

-- COMMAND ----------

-- A5. Cor ou raça no Brasil: prevalência e representatividade
SELECT cor_raca, prevalencia_pct, participacao_populacao_pct, participacao_tea_pct, indice_representatividade
FROM espectro.gold.prevalencia_cor_raca
WHERE nivel_territorial = 'Brasil'
ORDER BY prevalencia_pct DESC;

-- COMMAND ----------

-- A6. Escolarização no Brasil: TEA vs. geral por grupo de idade
-- Atenção: a linha Total sofre efeito de composição (ver seção 7.1). Use as faixas etárias nos achados.
SELECT grupo_idade, taxa_escolarizacao_geral, taxa_escolarizacao_tea, diferenca_pp
FROM espectro.gold.escolarizacao_tea_vs_geral
WHERE nivel_territorial = 'Brasil' AND dimensao = 'Sexo' AND categoria = 'Total'
ORDER BY idade_inicial NULLS FIRST;

-- COMMAND ----------

-- A7. Instrução (25+ anos) no Brasil: TEA vs. geral
SELECT nivel_instrucao, distribuicao_geral_pct, distribuicao_tea_pct, diferenca_pp
FROM espectro.gold.instrucao_tea_vs_geral
WHERE nivel_territorial = 'Brasil' AND sexo = 'Total'
ORDER BY ordem_instrucao;

-- COMMAND ----------

-- A8. Top 10 municípios com mais de 100 mil habitantes (comparação mais estável)
SELECT rank_no_porte, municipio_uf, porte_municipio, populacao_residente, populacao_tea, prevalencia_pct
FROM espectro.gold.ranking_municipios
WHERE ordem_porte >= 4
ORDER BY prevalencia_pct DESC, populacao_residente DESC
LIMIT 10;

-- COMMAND ----------

-- A9. Prevalência média por porte (a variação é maior nos pequenos?)
-- Média simples vs. prevalência agregada (ponderada pela população): elas são diferentes. Por quê?
SELECT
  porte_municipio,
  count(*)                                                        AS municipios,
  CAST(round(avg(prevalencia_pct), 2) AS DECIMAL(5, 2))           AS media_simples_pct,
  CAST(round(sum(populacao_tea) / sum(populacao_residente) * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_agregada_pct,
  CAST(round(stddev(prevalencia_pct), 2) AS DECIMAL(5, 2))        AS desvio_padrao_pp,
  min(prevalencia_pct)                                            AS minima_pct,
  max(prevalencia_pct)                                            AS maxima_pct
FROM espectro.gold.prevalencia_municipio
GROUP BY porte_municipio, ordem_porte
ORDER BY ordem_porte;

-- COMMAND ----------

-- A10. Região × porte: a diferença entre regiões vem das cidades ou da composição?
-- Os 5 portes viram 3 faixas para cada célula ter municípios suficientes.
-- Leia na vertical (mesma faixa, regiões diferentes) e na horizontal (mesma região, faixas diferentes).
WITH municipios_por_faixa AS (
  SELECT
    nome_regiao,
    CASE
      WHEN ordem_porte <= 2 THEN 'Até 20 mil'
      WHEN ordem_porte = 3 THEN '20 a 100 mil'
      ELSE 'Mais de 100 mil'
    END AS faixa_porte,
    CASE
      WHEN ordem_porte <= 2 THEN 1
      WHEN ordem_porte = 3 THEN 2
      ELSE 3
    END AS ordem_faixa,
    populacao_residente,
    populacao_tea
  FROM espectro.gold.prevalencia_municipio
)
SELECT
  nome_regiao,
  faixa_porte,
  CAST(ROUND(SUM(populacao_tea) / SUM(populacao_residente) * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_pct,
  CAST(ROUND(SUM(populacao_residente) / SUM(SUM(populacao_residente)) OVER (PARTITION BY nome_regiao) * 100, 1) AS DECIMAL(4, 1)) AS participacao_populacao_regiao_pct
FROM municipios_por_faixa
GROUP BY nome_regiao, faixa_porte, ordem_faixa
ORDER BY nome_regiao, ordem_faixa;

-- COMMAND ----------

-- A11. Cor ou raça × porte: a diferença entre grupos sobrevive dentro da mesma faixa de porte?
-- A Gold não tem cor ou raça por município, então a consulta lê a Silver e pega o porte da Gold.
-- razao_vs_branca = prevalência do grupo ÷ prevalência da população branca na mesma faixa.
WITH faixa_municipio AS (
  SELECT
    cod_municipio,
    CASE
      WHEN ordem_porte <= 2 THEN 'Até 20 mil'
      WHEN ordem_porte = 3 THEN '20 a 100 mil'
      ELSE 'Mais de 100 mil'
    END AS faixa_porte,
    CASE
      WHEN ordem_porte <= 2 THEN 1
      WHEN ordem_porte = 3 THEN 2
      ELSE 3
    END AS ordem_faixa
  FROM espectro.gold.prevalencia_municipio
),
cor_raca_por_faixa AS (
  SELECT
    f.faixa_porte,
    f.ordem_faixa,
    c.cor_raca,
    SUM(c.populacao_residente) AS populacao_residente,
    SUM(c.populacao_tea)       AS populacao_tea
  FROM espectro.silver.pop_tea_municipio_cor_raca AS c
  INNER JOIN faixa_municipio AS f
    ON c.cod_municipio = f.cod_municipio
  WHERE c.cor_raca <> 'Total'
  GROUP BY ALL
)
SELECT
  faixa_porte,
  cor_raca,
  CAST(ROUND(populacao_tea / populacao_residente * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_pct,
  CAST(ROUND(populacao_residente / SUM(populacao_residente) OVER (PARTITION BY faixa_porte) * 100, 1) AS DECIMAL(4, 1)) AS participacao_populacao_faixa_pct,
  CAST(ROUND(
    (populacao_tea / populacao_residente)
    / MAX(CASE WHEN cor_raca = 'Branca' THEN populacao_tea / populacao_residente END) OVER (PARTITION BY faixa_porte)
  , 2) AS DECIMAL(4, 2)) AS razao_vs_branca
FROM cor_raca_por_faixa
ORDER BY ordem_faixa, prevalencia_pct DESC;

-- COMMAND ----------

-- A12. Razão homem/mulher por porte: mais acesso ao diagnóstico aproxima os sexos?
-- A Gold guarda só as pessoas com TEA por sexo; a população por sexo (o denominador) vem da Silver.
WITH sexo_por_porte AS (
  SELECT
    m.porte_municipio,
    m.ordem_porte,
    SUM(CASE WHEN s.sexo = 'Homens'   THEN s.populacao_tea       END) AS tea_homens,
    SUM(CASE WHEN s.sexo = 'Homens'   THEN s.populacao_residente END) AS populacao_homens,
    SUM(CASE WHEN s.sexo = 'Mulheres' THEN s.populacao_tea       END) AS tea_mulheres,
    SUM(CASE WHEN s.sexo = 'Mulheres' THEN s.populacao_residente END) AS populacao_mulheres
  FROM espectro.silver.pop_tea_municipio_sexo AS s
  INNER JOIN espectro.gold.prevalencia_municipio AS m
    ON s.cod_municipio = m.cod_municipio
  GROUP BY m.porte_municipio, m.ordem_porte
)
SELECT
  porte_municipio,
  CAST(ROUND(tea_homens   / populacao_homens   * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_homens_pct,
  CAST(ROUND(tea_mulheres / populacao_mulheres * 100, 2) AS DECIMAL(5, 2)) AS prevalencia_mulheres_pct,
  CAST(ROUND((tea_homens / populacao_homens) / (tea_mulheres / populacao_mulheres), 2) AS DECIMAL(4, 2)) AS razao_homem_mulher
FROM sexo_por_porte
ORDER BY ordem_porte;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ✅ Fim da Gold
-- MAGIC 11 tabelas analíticas documentadas, prontas para o **dashboard** (Etapa 7) e para os achados do **README** (Etapa 8).
-- MAGIC
-- MAGIC Próximo notebook: **04_delta.sql** (DESCRIBE HISTORY, time travel e RESTORE).
