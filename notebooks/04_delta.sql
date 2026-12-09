-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Delta na prática — histórico, time travel, RESTORE e CLONE
-- MAGIC
-- MAGIC Toda tabela que criamos até agora é uma **tabela Delta**. Além dos arquivos Parquet com os dados, o Delta mantém um **log de transações** (`_delta_log`). Cada escrita vira uma **versão** numerada, e isso permite:
-- MAGIC
-- MAGIC | Recurso | Para que serve | Comando |
-- MAGIC |---|---|---|
-- MAGIC | Histórico | Auditar quem mudou o quê, quando e como | `DESCRIBE HISTORY` |
-- MAGIC | Time travel | Consultar a tabela como ela era no passado | `VERSION AS OF`, `TIMESTAMP AS OF`, `@v` |
-- MAGIC | Restore | Voltar a tabela inteira para uma versão anterior | `RESTORE TABLE ... TO VERSION AS OF` |
-- MAGIC | Clone | Copiar uma tabela (com ou sem copiar os arquivos) | `DEEP CLONE`, `SHALLOW CLONE` |
-- MAGIC | Vacuum | Apagar arquivos antigos (e limitar o time travel) | `VACUUM` |
-- MAGIC
-- MAGIC **A história deste notebook:** fazemos um clone da `silver.pop_tea_municipio_sexo` num schema de testes (`espectro.lab`), "quebramos" a cópia com erros de propósito, descobrimos o que mudou usando time travel e recuperamos os dados de duas formas: parcial (`MERGE`) e total (`RESTORE`).
-- MAGIC
-- MAGIC > ⚠️ Nenhuma tabela das camadas bronze, silver ou gold é alterada aqui. Todas as escritas acontecem em `espectro.lab`.
-- MAGIC
-- MAGIC **Pré-requisito:** `02_silver` executado. **Compute:** Serverless ou SQL Warehouse.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. O histórico que já existe
-- MAGIC
-- MAGIC Antes de criar qualquer coisa, olhe o histórico da tabela silver. Cada vez que o notebook `02_silver` foi rodado, o `CREATE OR REPLACE TABLE` gerou **uma nova versão**, e as anteriores continuam no log.
-- MAGIC
-- MAGIC Essa é uma diferença importante para a prova:
-- MAGIC - `CREATE OR REPLACE TABLE` → **mantém** o histórico (é uma nova versão da mesma tabela).
-- MAGIC - `DROP TABLE` + `CREATE TABLE` → o histórico **recomeça do zero** (é outra tabela).

-- COMMAND ----------

DESCRIBE HISTORY espectro.silver.pop_tea_municipio_sexo;

-- COMMAND ----------

-- DESCRIBE HISTORY também funciona como subconsulta, então dá para filtrar e escolher colunas.
-- operationMetrics traz números da operação (linhas escritas, arquivos adicionados etc.).
SELECT
  version,
  timestamp,
  userName,
  operation,
  operationMetrics.numOutputRows AS linhas_escritas
FROM (DESCRIBE HISTORY espectro.silver.pop_tea_municipio_sexo)
ORDER BY version;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Preparando o laboratório: schema `lab` e DEEP CLONE
-- MAGIC
-- MAGIC **`DEEP CLONE`** cria uma tabela nova e **copia os arquivos de dados** da origem. Depois do clone, as duas tabelas são independentes: mudar uma não afeta a outra.
-- MAGIC
-- MAGIC Detalhe importante: o clone **não herda o histórico** da origem. Ele começa na versão 0, com a operação `CLONE`.
-- MAGIC
-- MAGIC Por que **`DROP TABLE` antes do clone**: se usássemos só `CREATE OR REPLACE`, rodar o notebook de novo **continuaria** o histórico da execução anterior (é a regra da seção 1). Com o `DROP`, cada execução recomeça na versão 0.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS espectro.lab
COMMENT 'Laboratório de testes do Delta (etapa 5). Pode ser apagado sem afetar o projeto.';

-- COMMAND ----------

-- Apaga só a tabela do laboratório (nunca a silver), para o histórico recomeçar do zero.
DROP TABLE IF EXISTS espectro.lab.pop_tea_municipio_sexo;

-- COMMAND ----------

CREATE TABLE espectro.lab.pop_tea_municipio_sexo
DEEP CLONE espectro.silver.pop_tea_municipio_sexo;

-- COMMAND ----------

-- Esperado: uma única linha, versão 0, operação CLONE.
-- Em operationParameters aparece a origem e a versão dela que foi copiada (sourceVersion).
DESCRIBE HISTORY espectro.lab.pop_tea_municipio_sexo;

-- COMMAND ----------

-- "Foto" da versão 0, para comparar depois.
-- Esperado: 16.710 linhas (5.570 municípios × 3 categorias de sexo).
SELECT
  count(*)                                              AS linhas,
  sum(CASE WHEN sexo = 'Total' THEN populacao_tea END)  AS populacao_tea_brasil,
  sum(CASE WHEN sexo = 'Total' AND cod_uf = '31' THEN populacao_tea END) AS populacao_tea_mg
FROM espectro.lab.pop_tea_municipio_sexo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Simulando erros
-- MAGIC
-- MAGIC Três operações "acidentais", uma por célula. Cada uma gera uma nova versão:
-- MAGIC
-- MAGIC | Ordem | Operação no histórico | O "erro" |
-- MAGIC |---|---|---|
-- MAGIC | 1º | `UPDATE` | Um bug multiplicou por 10 a população com TEA de Minas Gerais (UF 31) |
-- MAGIC | 2º | `DELETE` | Alguém apagou todas as linhas de `sexo = 'Mulheres'` |
-- MAGIC | 3º | `WRITE` (é assim que o `INSERT` aparece) | Uma linha de teste entrou na tabela |
-- MAGIC
-- MAGIC Repare que a tabela fala em **ordem**, não em número de versão. Na seção 4 você vai ver por quê.

-- COMMAND ----------

-- UPDATE com erro (será sempre a versão 1: é a primeira escrita depois do clone)
UPDATE espectro.lab.pop_tea_municipio_sexo
SET populacao_tea = populacao_tea * 10
WHERE cod_uf = '31';

-- COMMAND ----------

-- DELETE acidental
DELETE FROM espectro.lab.pop_tea_municipio_sexo
WHERE sexo = 'Mulheres';

-- COMMAND ----------

-- INSERT de uma linha de teste
INSERT INTO espectro.lab.pop_tea_municipio_sexo
  (cod_municipio, cod_uf, sexo, populacao_residente, populacao_tea, pct_tea_ibge)
VALUES
  ('9999999', '99', 'Total', 100, 100, 100.0);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Investigando com o histórico e o time travel
-- MAGIC
-- MAGIC O histórico mostra **o que** aconteceu. O time travel mostra **como os dados eram** em cada versão.

-- COMMAND ----------

-- Repare em operation, operationParameters (o predicado do UPDATE/DELETE)
-- e operationMetrics (numUpdatedRows, numDeletedRows, numOutputRows).
SELECT
  version,
  timestamp,
  operation,
  operationParameters,
  operationMetrics
FROM (DESCRIBE HISTORY espectro.lab.pop_tea_municipio_sexo)
ORDER BY version;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Repare no `OPTIMIZE` que você não rodou.** Provavelmente há versões com `operation = OPTIMIZE` e `auto: true` entre o UPDATE e o DELETE, e entre o DELETE e o INSERT. É a **auto compaction**: depois de escritas que deixam arquivos pequenos, o Databricks junta esses arquivos sozinho. Os **dados não mudam**, mas cada OPTIMIZE ocupa um número de versão.
-- MAGIC
-- MAGIC Testamos desligar com `delta.autoOptimize.autoCompact = false` e o serverless rodou o OPTIMIZE mesmo assim: a tabela tem `clusterByAuto = true`, e a plataforma gerencia o layout dos arquivos. Por isso o notebook não depende do número de versão do DELETE ou do INSERT.
-- MAGIC
-- MAGIC > 💡 Lição prática: **nunca assuma o número de uma versão.** Confira o `DESCRIBE HISTORY` antes de usar `VERSION AS OF` ou `RESTORE`.
-- MAGIC
-- MAGIC **Repare também no DELETE:** `numRemovedFiles` e `numAddedFiles` estão em **0**, mesmo com 5.570 linhas apagadas. É o efeito dos **deletion vectors** (`delta.enableDeletionVectors = true`, padrão nas tabelas novas).
-- MAGIC
-- MAGIC Sem deletion vectors, apagar uma linha obriga o Delta a **reescrever o arquivo Parquet inteiro** sem ela. Com eles, o Delta só grava um arquivinho que **marca** quais linhas daquele Parquet estão apagadas. As linhas somem das consultas na hora, e a limpeza física fica para um `OPTIMIZE` futuro (como os automáticos acima). Resultado: `DELETE`, `UPDATE` e `MERGE` bem mais rápidos.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 4.1 Três formas de escrever time travel
-- MAGIC
-- MAGIC ```sql
-- MAGIC SELECT * FROM tabela VERSION AS OF 0;                       -- pela versão
-- MAGIC SELECT * FROM tabela@v0;                                    -- atalho da versão
-- MAGIC SELECT * FROM tabela TIMESTAMP AS OF '2026-12-09 10:00:00'; -- pelo horário
-- MAGIC ```
-- MAGIC
-- MAGIC A consulta abaixo compara a mesma métrica em três momentos: o clone (versão 0), logo depois do UPDATE (versão 1) e o estado atual (sem time travel). Usamos só as versões 0 e 1 porque são as únicas com número garantido.
-- MAGIC
-- MAGIC **Exercício:** no histórico, encontre o número da versão do DELETE e acrescente uma linha `SELECT 'versão do DELETE', * FROM ...@vN`.

-- COMMAND ----------

WITH versoes AS (
  SELECT '0 · clone'        AS versao, * FROM espectro.lab.pop_tea_municipio_sexo VERSION AS OF 0
  UNION ALL
  SELECT '1 · após UPDATE'  AS versao, * FROM espectro.lab.pop_tea_municipio_sexo@v1
  UNION ALL
  SELECT 'atual'            AS versao, * FROM espectro.lab.pop_tea_municipio_sexo
)
SELECT
  versao,
  count(*)                                                                AS linhas,
  count_if(sexo = 'Mulheres')                                             AS linhas_mulheres,
  sum(CASE WHEN sexo = 'Total' AND cod_uf = '31' THEN populacao_tea END)  AS populacao_tea_mg
FROM versoes
GROUP BY versao
ORDER BY versao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 4.2 Quais linhas mudaram? `EXCEPT` entre versões
-- MAGIC
-- MAGIC `A EXCEPT B` devolve as linhas que estão em A e **não** estão em B. Comparando a versão atual com a versão 0, nos dois sentidos, encontramos exatamente o que entrou e o que saiu.

-- COMMAND ----------

-- Linhas que existem AGORA mas não existiam na versão 0
-- Esperado: as linhas de MG alteradas pelo UPDATE (Total e Homens) + a linha de teste 9999999.
SELECT 'entrou' AS situacao, * FROM (
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo
  EXCEPT
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo VERSION AS OF 0
)
ORDER BY cod_municipio, sexo
LIMIT 20;

-- COMMAND ----------

-- Resumo das diferenças, nos dois sentidos
WITH entrou AS (
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo
  EXCEPT
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo VERSION AS OF 0
),
saiu AS (
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo VERSION AS OF 0
  EXCEPT
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo
)
SELECT 'entrou' AS situacao, sexo, count(*) AS linhas FROM entrou GROUP BY sexo
UNION ALL
SELECT 'saiu'   AS situacao, sexo, count(*) AS linhas FROM saiu   GROUP BY sexo
ORDER BY situacao, sexo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 4.3 Time travel por horário (`TIMESTAMP AS OF`)
-- MAGIC
-- MAGIC 1. Copie o `timestamp` da **versão 1** do histórico (seção 4).
-- MAGIC 2. Na célula abaixo, cole no lugar de `COLE-O-TIMESTAMP-AQUI`, tire os `--` da consulta e rode.
-- MAGIC
-- MAGIC Esperado: o mesmo resultado da versão 1 (MG multiplicado por 10, mulheres ainda presentes).
-- MAGIC
-- MAGIC Pegadinhas que testamos no workspace:
-- MAGIC - **Não aceita variável nem coluna**, só uma constante ou expressão constante (`'2026-12-09'`, `current_date()`...).
-- MAGIC - Um horário **posterior** à última versão dá erro `DELTA_TIMESTAMP_GREATER_THAN_COMMIT`.
-- MAGIC - Um horário **entre** duas versões devolve a versão mais recente **até** aquele horário.

-- COMMAND ----------

-- Comentada para não interromper o "Run all". Cole o timestamp, tire os "--" das 5 linhas e rode só esta célula.
-- SELECT
--   count(*)                                                                AS linhas,
--   count_if(sexo = 'Mulheres')                                             AS linhas_mulheres,
--   sum(CASE WHEN sexo = 'Total' AND cod_uf = '31' THEN populacao_tea END)  AS populacao_tea_mg
-- FROM espectro.lab.pop_tea_municipio_sexo TIMESTAMP AS OF 'COLE-O-TIMESTAMP-AQUI';
SELECT 'Edite esta célula: cole o timestamp da versão 1 e descomente a consulta acima' AS instrucao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Recuperação parcial: time travel + `MERGE`
-- MAGIC
-- MAGIC Às vezes você **não quer** voltar a tabela inteira. Imagine que, depois do DELETE, outras cargas corretas tivessem acontecido. Um `RESTORE` desfaria tudo isso também.
-- MAGIC
-- MAGIC A saída é usar a versão antiga **como fonte** de um `MERGE` e recuperar só o que se perdeu. Aqui: devolver as linhas de `Mulheres`, sem mexer no resto.
-- MAGIC
-- MAGIC `MERGE INTO` compara a tabela de destino com uma fonte usando uma condição (`ON`) e decide, linha a linha:
-- MAGIC - `WHEN MATCHED` → a linha já existe no destino (pode `UPDATE` ou `DELETE`);
-- MAGIC - `WHEN NOT MATCHED` → a linha só existe na fonte (pode `INSERT`).

-- COMMAND ----------

-- Nova versão (MERGE): devolve as linhas de Mulheres a partir da versão 0
MERGE INTO espectro.lab.pop_tea_municipio_sexo AS destino
USING (
  SELECT *
  FROM espectro.lab.pop_tea_municipio_sexo VERSION AS OF 0
  WHERE sexo = 'Mulheres'
) AS origem
ON  destino.cod_municipio = origem.cod_municipio
AND destino.sexo          = origem.sexo
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

-- Esperado: 5.570 linhas de Mulheres de volta. MG continua errado (×10) e a linha de teste continua lá.
SELECT
  count(*)                                                                AS linhas,
  count_if(sexo = 'Mulheres')                                             AS linhas_mulheres,
  sum(CASE WHEN sexo = 'Total' AND cod_uf = '31' THEN populacao_tea END)  AS populacao_tea_mg
FROM espectro.lab.pop_tea_municipio_sexo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Recuperação total: `RESTORE`
-- MAGIC
-- MAGIC `RESTORE TABLE ... TO VERSION AS OF n` (ou `TO TIMESTAMP AS OF`) faz a tabela voltar a ser **exatamente** como era na versão `n`.
-- MAGIC
-- MAGIC O ponto que mais cai em prova: o RESTORE **não apaga o histórico**. Ele cria uma **nova versão** (operação `RESTORE`) cujo conteúdo é igual ao da versão antiga. As versões "erradas" (UPDATE, DELETE, INSERT, MERGE) continuam consultáveis por time travel.

-- COMMAND ----------

-- Nova versão (RESTORE): volta ao conteúdo da versão 0
RESTORE TABLE espectro.lab.pop_tea_municipio_sexo TO VERSION AS OF 0;

-- COMMAND ----------

-- Prova de que a tabela atual é idêntica à versão 0: as duas diferenças devem ter 0 linhas.
WITH entrou AS (
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo
  EXCEPT
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo VERSION AS OF 0
),
saiu AS (
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo VERSION AS OF 0
  EXCEPT
  SELECT * FROM espectro.lab.pop_tea_municipio_sexo
)
SELECT
  (SELECT count(*) FROM entrou) AS linhas_a_mais,
  (SELECT count(*) FROM saiu)   AS linhas_a_menos;

-- COMMAND ----------

-- O histórico continua com todas as versões, e a última é o RESTORE.
SELECT
  version,
  operation,
  operationParameters
FROM (DESCRIBE HISTORY espectro.lab.pop_tea_municipio_sexo)
ORDER BY version;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. `DEEP CLONE` vs. `SHALLOW CLONE`
-- MAGIC
-- MAGIC | | `DEEP CLONE` | `SHALLOW CLONE` |
-- MAGIC |---|---|---|
-- MAGIC | Copia os arquivos de dados? | **Sim** | **Não**, só os metadados. Aponta para os arquivos da origem |
-- MAGIC | Velocidade / custo de storage | Mais lento, ocupa espaço | Quase instantâneo, quase sem espaço |
-- MAGIC | Independente da origem? | Totalmente | Escritas no clone geram arquivos próprios, mas a leitura depende dos arquivos da origem |
-- MAGIC | Risco | Nenhum em relação à origem | Se um `VACUUM` na origem apagar arquivos que o clone usa, o clone **quebra** |
-- MAGIC | Uso típico | Backup, migração, cópia de produção para outro ambiente | Testes rápidos, experimentos, validar um ajuste antes de aplicar |
-- MAGIC
-- MAGIC Nos dois casos, **alterar o clone nunca altera a origem**.
-- MAGIC
-- MAGIC Também dá para clonar uma versão antiga: `DEEP CLONE origem VERSION AS OF 3`.

-- COMMAND ----------

-- Mesmo motivo da seção 2: DROP antes, para o histórico do shallow clone recomeçar a cada execução.
DROP TABLE IF EXISTS espectro.lab.pop_tea_municipio_sexo_shallow;

-- COMMAND ----------

CREATE TABLE espectro.lab.pop_tea_municipio_sexo_shallow
SHALLOW CLONE espectro.silver.pop_tea_municipio_sexo;

-- COMMAND ----------

-- A diferença aparece nas métricas da operação CLONE:
-- deep    → numCopiedFiles e copiedFilesSize > 0 (os arquivos foram copiados)
-- shallow → numCopiedFiles = 0 e copiedFilesSize = 0 (nada foi copiado)
WITH historico AS (
  SELECT 'deep' AS tipo_clone, * FROM (DESCRIBE HISTORY espectro.lab.pop_tea_municipio_sexo)
  UNION ALL
  SELECT 'shallow' AS tipo_clone, * FROM (DESCRIBE HISTORY espectro.lab.pop_tea_municipio_sexo_shallow)
)
SELECT
  tipo_clone,
  version,
  operation,
  operationMetrics.sourceNumOfFiles AS arquivos_na_origem,
  operationMetrics.numCopiedFiles   AS arquivos_copiados,
  operationMetrics.copiedFilesSize  AS bytes_copiados
FROM historico
WHERE operation = 'CLONE';

-- COMMAND ----------

-- Teste de independência: apagamos todas as linhas de SP (UF 35) no shallow clone...
DELETE FROM espectro.lab.pop_tea_municipio_sexo_shallow
WHERE cod_uf = '35';

-- COMMAND ----------

-- ...e a origem na silver continua intacta. Esperado: shallow sem SP (0), silver com 1.935 linhas de SP (645 × 3).
SELECT 'shallow (lab)' AS tabela, count_if(cod_uf = '35') AS linhas_sp FROM espectro.lab.pop_tea_municipio_sexo_shallow
UNION ALL
SELECT 'origem (silver)' AS tabela, count_if(cod_uf = '35') AS linhas_sp FROM espectro.silver.pop_tea_municipio_sexo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 8. `VACUUM`: o limite do time travel
-- MAGIC
-- MAGIC Um `UPDATE` ou `DELETE` não apaga os arquivos antigos. Ele grava arquivos novos e marca os antigos como "removidos" no log. É por isso que o time travel funciona: os arquivos das versões antigas ainda estão lá.
-- MAGIC
-- MAGIC O `VACUUM` apaga **fisicamente** os arquivos que não fazem parte da versão atual e são mais antigos que o período de retenção:
-- MAGIC
-- MAGIC | Propriedade | Padrão | Controla |
-- MAGIC |---|---|---|
-- MAGIC | `delta.deletedFileRetentionDuration` | 7 dias | Idade mínima de um arquivo para o `VACUUM` poder apagá-lo |
-- MAGIC | `delta.logRetentionDuration` | 30 dias | Por quanto tempo o **histórico** (log) é mantido |
-- MAGIC
-- MAGIC Depois de um `VACUUM`, o time travel para versões cujos arquivos foram apagados **falha**. O histórico ainda lista a versão, mas os dados dela não existem mais.
-- MAGIC
-- MAGIC > No Unity Catalog, tabelas gerenciadas podem ter **Predictive Optimization**, que roda `VACUUM` e `OPTIMIZE` automaticamente. Ou seja: o time travel é uma rede de segurança **de curto prazo**, não um backup.
-- MAGIC
-- MAGIC O `DRY RUN` abaixo **só lista** o que seria apagado, sem apagar nada. Como os arquivos acabaram de ser criados (menos de 7 dias), o esperado é uma lista vazia.

-- COMMAND ----------

VACUUM espectro.lab.pop_tea_municipio_sexo DRY RUN;

-- COMMAND ----------

-- As propriedades da tabela mostram se alguma retenção foi alterada (se não aparecer, vale o padrão).
SHOW TBLPROPERTIES espectro.lab.pop_tea_municipio_sexo;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 9. Limpeza (opcional)
-- MAGIC
-- MAGIC O schema `lab` não é usado pelas próximas etapas. Para apagá-lo, **tire o comentário** da linha abaixo e rode.
-- MAGIC `CASCADE` apaga o schema **e todas as tabelas dentro dele**. Confira o nome antes de rodar!

-- COMMAND ----------

-- DROP SCHEMA IF EXISTS espectro.lab CASCADE;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ✅ Fim da etapa Delta
-- MAGIC - Todo `CREATE OR REPLACE`, `UPDATE`, `DELETE`, `INSERT`, `MERGE` e `RESTORE` gera uma **versão** registrada em `DESCRIBE HISTORY`.
-- MAGIC - **Time travel** (`VERSION AS OF`, `@v`, `TIMESTAMP AS OF`) consulta versões antigas. Com `EXCEPT` dá para encontrar exatamente as linhas que mudaram.
-- MAGIC - **Recuperação parcial**: time travel como fonte de `MERGE`/`INSERT`. **Recuperação total**: `RESTORE`, que cria uma nova versão e não apaga o histórico.
-- MAGIC - **Deep clone** copia os arquivos e é independente. **Shallow clone** só copia metadados e depende dos arquivos da origem.
-- MAGIC - **`VACUUM`** apaga arquivos antigos e encerra o time travel para essas versões.
-- MAGIC
-- MAGIC Próximo notebook: **05_governanca.sql** (tags, views, dynamic views e `GRANT`).
