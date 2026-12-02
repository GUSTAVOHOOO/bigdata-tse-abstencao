# Plano de testes do benchmark (E1 a E12)

Este plano segue o protocolo experimental do enunciado da Parte 2 e a lista de experimentos fechada em `docs/superpowers/specs/2026-12-01-etapa2-decisoes.md`. Todos os resultados vão para `benchmarks/resultados.csv`, uma linha por execução.

## Regras que valem para todos os experimentos

- Cada configuração roda uma vez como execução **fria** (`fria = True`, `repeticao = 0`) e depois cinco vezes **quentes** (`repeticao` de 1 a 5). A fria é analisada à parte; a mediana e o desvio-padrão usam só as quentes.
- O tempo vem de `time.perf_counter` ao redor da função medida. A memória é o pico de RSS da árvore de processos (psutil) e a CPU é o tempo de processador dividido pelo tempo de relógio, em porcentagem (passa de 100 quando há mais de um núcleo em uso).
- No Spark, toda medição termina numa ação (`count`, `collect` ou escrita), porque as transformações são preguiçosas. `shuffle_mb` e `n_tarefas` vêm da REST API do driver (`/api/v1/applications/<id>/stages`): é a soma dos estágios concluídos naquela execução. O Spark não usa UDF de Python.
- Entre as execuções o cache do Spark é limpo (`spark.catalog.clearCache()`), exceto no E8, que é justamente sobre cache. Quando muda o número de executores (E3), cria-se uma sessão nova.
- Cada execução tem limite de 30 minutos. Estourar o tempo, a memória ou a cota é resultado, não erro: a coluna `tempo_s` recebe `falha_timeout`, `falha_memoria` ou `falha_cota`. Duas falhas de tempo seguidas encerram a configuração, porque cada uma custa meia hora; a falta de repetições fica registrada no relatório.
- A coluna `hardware` descreve o ambiente de cada linha. A coluna `consulta` guarda a consulta (C1 a C10) ou, quando o experimento compara variantes, o nome da variante.
- Os serviços Spark, YARN e HDFS ficam parados durante as medições de pandas e DuckDB no host, porque a soma dos limites de memória dos contêineres passa dos 10 GB da máquina virtual do Docker. Antes de medir, o cache de páginas da VM é descartado, para que ela devolva memória ao Windows.
- No host, o teto de memória de pandas e DuckDB é 90% da RAM disponível no início de cada configuração (no máximo 10 GB), gravado na coluna `observacao`. Passar desse teto vira `falha_memoria`: sem o teto, o Windows empurraria a execução para o swap e ela acabaria como estouro de tempo.
- A coluna `memoria_mb` das execuções que rodam numa thread do processo principal (todo o Spark e todos os experimentos de nuvem) é o pico de RSS **acumulado** do processo (Python e, no Spark, a JVM do driver) ao longo da ordem das execuções: ela só sobe, mesmo que a carga de trabalho seja a mesma, e a memória dos executores no YARN não entra nela. Por isso não se compara `memoria_mb` entre tecnologias nem entre configurações; ela só é comparável dentro de uma série de execuções isoladas (pandas e DuckDB do E1, em que cada repetição é um subprocesso novo).
- No E1, o DuckDB usa todos os núcleos lógicos do host mesmo com `executores = 1`: a coluna conta executores do Spark, e o DuckDB e o pandas não têm essa configuração.
- A coluna `inicio_iso` mistura fusos: as linhas gravadas no host trazem `-0300` e as gravadas no contêiner trazem `+0000`. Para ordenar ou calcular janelas, converta tudo para UTC.
- Se o processo medido morrer sem responder, a medição só vira `falha_memoria` quando o código de saída é o de falta de memória (SIGKILL do OOM killer, `STATUS_NO_MEMORY` ou `STATUS_COMMITMENT_LIMIT` do Windows) ou quando o RSS já estava a 90% do teto. Em qualquer outro caso o experimento para com erro, porque isso é defeito, não resultado.
- Credenciais nunca aparecem no arquivo de resultados, nos logs nem no relatório.

## Ambientes

| Ambiente | Onde roda | Configuração |
|---|---|---|
| pandas e DuckDB | host Windows 11 | AMD Ryzen 5 5600H, 12 núcleos lógicos, 15 GB de RAM, ambiente virtual da Parte 1 |
| Spark local | contêiner `jupyter` | `local[4]`, driver com 3 GB, dados lidos do HDFS |
| Spark cluster | YARN no Docker | 4 executores de 1 núcleo, 1 GB + 256 MB de overhead, driver com 1500 MB |
| Supabase e MongoDB Atlas | host, pela internet | os dois em `sa-east-1`; as consultas usam os usuários de leitura |

## E1: da Bronze ao agregado, por fração dos dados

- **Hipótese:** o pandas, que lê tudo como texto e agrega na memória, perde para as demais tecnologias já nas frações pequenas e estoura a memória na fração 1,0. O DuckDB e o Spark crescem de forma aproximadamente linear com o volume.
- **Variável independente:** a fração dos arquivos CSV da Bronze (0,1; 0,25; 0,5; 1,0) e a tecnologia (pandas, DuckDB, Spark local, Spark cluster).
- **Métrica:** tempo total, memória máxima, CPU e, no Spark, tarefas e shuffle.
- **Configuração:** a carga de referência é a mesma nas quatro tecnologias: ler o CSV, tipar `qt_aptos` e `qt_abstencao`, filtrar o 1º turno, somar por ano × UF × faixa etária e gravar em Parquet. A lista de arquivos de cada fração é fixa (semente 42, por bytes) e aninhada, então a fração 0,1 está dentro da 0,25, e assim por diante. Uma verificação à parte confere que as três implementações dão o mesmo resultado numa fração pequena.
- **Repetições:** 1 fria + 5 quentes por tecnologia e fração.

## E2: schema explícito ou inferência

- **Hipótese:** com o schema explícito a leitura do CSV é mais rápida, porque a inferência exige uma passada a mais sobre os dados.
- **Variável independente:** `schema_explicito` ou `inferencia`.
- **Métrica:** tempo total, tarefas e shuffle.
- **Configuração:** Spark no YARN, 4 executores, CSV da Bronze na fração 0,25 (lido do HDFS). A ação lê, filtra o 1º turno, soma por ano × UF e conta as linhas do resultado.
- **Repetições:** 1 fria + 5 quentes por variante.

## E3: ganho de velocidade com 1 a 4 executores

- **Hipótese:** o tempo cai quando se acrescentam executores, mas o ganho fica abaixo do ideal (speedup menor que o número de executores), por causa do shuffle e do custo de coordenação.
- **Variável independente:** número de executores (1, 2, 3, 4), cada um com 1 núcleo.
- **Métrica:** tempo total e o speedup calculado depois (mediana com 1 executor dividida pela mediana com n).
- **Configuração:** a carga de referência em Spark sobre a fração 0,25 do CSV da Bronze. Cada número de executores usa uma sessão nova.
- **Repetições:** 1 fria + 5 quentes por número de executores.

## E4: CSV, Parquet com snappy e Parquet com zstd

- **Hipótese:** o Parquet ocupa muito menos espaço que o CSV e lê bem mais rápido. O zstd comprime mais que o snappy, com escrita um pouco mais lenta.
- **Variável independente:** formato de gravação (`csv`, `parquet_snappy`, `parquet_zstd`).
- **Métrica:** tempo de escrita, tamanho em disco (`tamanho_mb`, uma réplica) e tempo de leitura com agregação.
- **Configuração:** a tabela `dw.fato_comparecimento` (43,4 milhões de linhas) é gravada em cada formato no HDFS e depois lida para somar aptos e abstenção por ano. A coluna `consulta` distingue `escrita` de `leitura_agregada`.
- **Repetições:** 1 fria + 5 quentes por formato e operação.

## E5: particionado ou não particionado

- **Hipótese:** com a fato particionada por ano, a consulta que filtra um ano lê só uma fração dos arquivos e roda mais rápido. Sem filtro, a diferença some.
- **Variável independente:** layout da fato (`parquet_particionado_ano` ou `parquet_nao_particionado`) e consulta (`ano_2022` ou `sem_filtro`).
- **Métrica:** tempo, tarefas e bytes lidos (`entrada_mb` na observação).
- **Configuração:** as duas cópias têm o mesmo conteúdo e a mesma compressão (zstd). A cópia não particionada espalha as linhas de todos os anos entre 8 arquivos, para que as estatísticas do Parquet não façam a poda no lugar do particionamento.
- **Repetições:** 1 fria + 5 quentes por combinação.

## E6: Silver, Gold e agregadas

- **Hipótese:** a mesma pergunta (taxa de abstenção por UF e ano no 1º turno) fica mais rápida a cada camada: a Silver lê o dado largo, a Gold lê a fato com junções e a tabela agregada lê só 355 linhas.
- **Variável independente:** camada de origem (`silver`, `gold`, `agregada`).
- **Métrica:** tempo, tarefas, shuffle e tamanho da fonte lida.
- **Configuração:** Spark no YARN. Antes de medir, confere-se que as três camadas dão os mesmos totais.
- **Repetições:** 1 fria + 5 quentes por camada.

## E7: junção por broadcast ou sort-merge

- **Hipótese:** o broadcast da dimensão pequena (`dim_local`, 5.766 linhas) evita o shuffle da fato e é bem mais rápido que o sort-merge.
- **Variável independente:** estratégia de junção (`broadcast_hash` ou `sort_merge`).
- **Métrica:** tempo, volume de shuffle e tarefas.
- **Configuração:** `dw.fato_comparecimento` com `dw.dim_local`, somando por região × ano. O `spark.sql.autoBroadcastJoinThreshold` é 10 MB no broadcast e -1 no sort-merge, com a execução adaptativa (AQE) desligada nos dois casos, para que o Spark não troque a estratégia no meio. O plano físico é conferido antes de cada medição.
- **Repetições:** 1 fria + 5 quentes por estratégia.

## E8: efeito do cache

- **Hipótese:** depois que o cache está cheio, as consultas repetidas ficam muito mais rápidas que a releitura do HDFS; a execução fria com cache custa mais, porque também materializa o cache.
- **Variável independente:** `sem_cache` ou `com_cache` (`persist` em memória e disco).
- **Métrica:** tempo de cada repetição.
- **Configuração:** soma por ano de quatro colunas da fato (`ano`, `sk_local`, `qt_aptos`, `qt_abstencao`). Este é o único experimento em que o cache não é limpo entre as execuções.
- **Repetições:** 1 fria + 5 quentes por variante.

## E9: C1 a C10 em Spark SQL, Supabase e MongoDB

- **Hipótese:** as consultas curtas ficam dominadas pela latência de rede nos serviços em nuvem; o Postgres bem indexado vence o Mongo nas consultas relacionais, e o Spark SQL paga o custo de agendar jobs mesmo sobre o recorte pequeno.
- **Variável independente:** tecnologia (`spark_sql`, `supabase`, `mongodb_atlas`) e consulta (C1 a C10).
- **Métrica:** tempo total, linhas devolvidas e latência de rede, medida a cada repetição com `SELECT 1` no Postgres e o comando `ping` no MongoDB.
- **Configuração:** as mesmas consultas que a validação cruzada comparou (`warehouse/consultas.sql`, `supabase/consultas.sql` e os pipelines de `mongodb/pipelines.py`), sobre o recorte estratificado de 434.717 linhas da fato. Spark SQL roda sobre `dw.fato_recorte` no YARN. Cada consulta abre uma conexão nova, aquecida com um `ping` ou `SELECT 1` antes da primeira execução; a execução fria é a primeira consulta dessa conexão (plano e cache do servidor ainda frios).
- **Janela de horário e região:** E9, E10 e E11 rodam em sequência, na mesma faixa de horário. A região (`sa-east-1`, nos dois serviços) vai na coluna `observacao` de cada linha.
- **Repetições:** 1 fria + 5 quentes por tecnologia e consulta.

## E10: tempo do servidor

- **Hipótese:** o tempo que o servidor gasta processando é uma fração pequena do tempo total medido no cliente; a diferença é rede, serialização e transferência.
- **Variável independente:** tecnologia (`supabase`, `mongodb_atlas`) e consulta.
- **Métrica:** `tempo_servidor_ms` (`Execution Time` do `EXPLAIN (ANALYZE)` e `executionStats.executionTimeMillis` do `explain`) contra o tempo do cliente (`tempo_s`) e a latência de rede.
- **Configuração:** o `EXPLAIN ANALYZE` e o `explain("executionStats")` executam a consulta de verdade. `tempo_s` é o tempo do comando de explicação no cliente.
- **Repetições:** 1 fria + 5 quentes por tecnologia e consulta.

## E11: com e sem índices

- **Hipótese:** sem os índices, as consultas que filtram poucas linhas (um município, um ano, um ano numa UF) ficam mais lentas nos dois bancos. As consultas de C1 a C10 agregam quase toda a fato, então o planejador as resolve por varredura completa com ou sem índice, e para elas o efeito esperado é nenhum.
- **Variável independente:** `com_indices` ou `sem_indices`, e o tipo da consulta: agregadas (C1 a C10) ou seletivas (S1 a S4).
- **Métrica:** tempo total e tempo do servidor.
- **Consultas seletivas:** S1 = taxa por faixa etária em 2022 na UF de SP; S2 = soma por zona só no ano de 2012 (o filtro de ano do painel); S3 = soma por UF em 2022 numa faixa etária (`55 A 59 ANOS`); S4 = série por ano de um município (Santos), só no Supabase, porque o Mongo não tem índice por município. Antes de medir, o plano é conferido: com índices o Postgres precisa mostrar `Index Scan` ou `Bitmap Index Scan` num índice da fato e o Mongo precisa ter `IXSCAN` no plano vencedor; sem índices nenhum dos dois pode ter. Se a conferência falhar, o experimento para.
- **Configuração:** no Supabase, os sete índices de `supabase/indices.sql` saem e voltam; no Mongo, saem e voltam os índices de `fato_celulas` e de `municipios`. A recriação é exata e conferida (nomes, chaves e opções) antes de qualquer outra coisa, porque o painel depende deles. As definições são salvas em disco antes de apagar.
- **Repetições:** 1 fria + 5 quentes por estado e consulta.

## E12: carga no Supabase e no MongoDB

- **Hipótese:** o `COPY` é o método mais rápido para o Postgres. O JDBC do Spark com lotes de 10.000 fica entre o `COPY` e as inserções linha a linha. No Mongo, lotes maiores reduzem o tempo total, até o limite de tamanho da mensagem.
- **Variável independente:** método (`copy`, `jdbc_batch10000`) no Postgres; tamanho do lote (1.000, 5.000, 20.000) no `insert_many` do Mongo.
- **Métrica:** tempo de carga de um subconjunto fixo e, no Mongo, o `dbStats` antes e depois.
- **Configuração:** as primeiras 100.000 linhas da fato do recorte, ordenadas pela chave natural, são as mesmas nos três métodos. A carga vai para tabelas e coleções descartáveis (`dw._bench_carga` e `_bench_carga`), que são apagadas depois de cada repetição. As tabelas reais nunca são tocadas. Se a cota do Atlas estourar, a linha recebe `falha_cota`.
- **Repetições:** 1 fria + 5 quentes por método e tamanho de lote.
