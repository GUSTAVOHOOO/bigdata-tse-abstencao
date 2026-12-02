---
title: "Abstenção eleitoral no Brasil, 2012 a 2024"
subtitle: "Projeto de Big Data, Partes 1 e 2: do CSV ao data warehouse em nuvem, com Spark, Hadoop, Supabase e MongoDB Atlas (TSE + IBGE)"
lang: pt-BR
---

Repositório: <https://github.com/GUSTAVOHOOO/bigdata-tse-abstencao>. Os notebooks `notebooks/etapa1.ipynb` e `01_ingestao` a `06_visualizacoes` reproduzem os números deste relatório. Painel publicado: `<a preencher no deploy>`.

# 1. Resumo

O trabalho pergunta quando vale a pena usar processamento distribuído e qual modelo de armazenamento, relacional ou de documentos, serve melhor ao consumo analítico. A base é o perfil de comparecimento e abstenção do TSE nas eleições de 2012 a 2024, com população e PIB municipal do IBGE: 57.668.683 linhas brutas, 14,27 GiB de CSV. A Parte 1 tratou 2018 a 2024 com pandas e DuckDB. A Parte 2 levou a série inteira para um cluster Hadoop e Spark em Docker, em camadas Bronze, Silver e Gold (esquema estrela com 43.404.730 células de perfil), publicou uma amostra de 1% da fato e as tabelas agregadas no Supabase e no MongoDB Atlas e montou um painel Streamlit. Doze experimentos medem o desempenho.

Três conclusões. Primeira, a abstenção no 1º turno subiu de 16,4% (2012) para 21,7% (2024), com pico de 23,1% em 2020, e é maior aos 70 anos ou mais (51,1% em 2024). Segunda, o processamento distribuído não foi mais rápido: com 13,5 GB de CSV, o DuckDB levou 21 s numa máquina, o Spark 51 a 54 s e o pandas ficou sem memória neste host. O Spark só mostrou ganho ao passar de 1 para 4 executores (2,3 vezes). Terceira, o Supabase respondeu às dez consultas analíticas em 0,09 a 0,36 s e o MongoDB em 0,62 a 11,1 s, com os mesmos resultados e 89 MB contra 304 MB. A recomendação é Spark com Parquet para construir a Gold e o Supabase para servir o painel.

# 2. Contexto e perguntas de pesquisa

De cada cinco eleitores aptos, cerca de um não foi votar no 1º turno das eleições de 2012 a 2024. O TSE publica, por município, zona, turno e perfil do eleitor (gênero, estado civil, faixa etária e escolaridade), quantos estavam aptos, quantos compareceram e quantos se abstiveram. A Parte 1 respondeu cinco perguntas definidas na ficha de proposta:

1. A abstenção cresceu? Como se comparam eleições gerais e municipais, e 1º e 2º turno?
2. Quais faixas etárias se abstêm mais, e quanto pesam os grupos de voto facultativo?
3. Existe gradiente de abstenção por escolaridade?
4. Quais UFs e regiões têm as maiores taxas, e 2020 (pandemia) foi um ponto fora da curva?
5. Municípios mais populosos ou com maior PIB per capita se abstêm mais ou menos?

A Parte 1 cobria 2018 a 2024 e tinha quatro pontos e não separava o tipo de eleição de choques como a pandemia. A Parte 2 refaz as perguntas com sete eleições (três gerais e quatro municipais) e acrescenta duas, de método: quanto custa processar a base em pandas, DuckDB, Spark local e Spark no cluster, e quanto custa servi-la ao painel pelo Supabase, pelo MongoDB Atlas e pelo Spark SQL. Toda taxa é a razão das somas (abstenções ÷ aptos) dentro de um turno, sem o exterior, salvo quando dito. Os aptos do 1º turno voltam no 2º, então somar turnos dobraria o denominador.

# 3. Parte 1 resumida

A Parte 1 usou o conjunto "Perfil de comparecimento e abstenção" do Portal de Dados Abertos do TSE (CC-BY), um ZIP por eleição, e três tabelas do IBGE: população (SIDRA 6579 e 4709), PIB municipal (SIDRA 5938) e a lista de municípios. Cobriu 2018, 2020, 2022 e 2024: 108 CSVs, 31.633.820 linhas e 8.311,75 MB (`reports/metadados_coleta.csv`). Cada linha é uma célula de perfil, a contagem de eleitores de um turno, município, zona e perfil, e não um eleitor.

A EDA terminou com 13 problemas de qualidade, cada um com decisão, justificativa e efeito medido em `reports/log_limpeza.csv`. Os mais pesados foram estes. A chave não é única: 1.979 linhas parecem duplicadas, mas são pedaços de uma mesma célula, então as quantidades foram somadas pela chave completa (−129.113 linhas, totais idênticos). O eleitorado do exterior (141.100 linhas) tem abstenção de 59,1% e 51,7%; ele fica no total nacional e sai das análises por município e UF. As colunas de cor/raça, quilombola e afins só têm valor em 2024, e saíram da silver (−5.194.525 linhas na reagregação de 2024). Sentinelas (código 0, faixa −3) viraram nulo em 520.652 células. Taxas de 88% a 99% acima dos 90 anos foram mantidas e marcadas, assim como os 1.605 registros de 16 e 17 anos com superior completo e os municípios de abstenção extrema (`outlier_iqr`). A silver da Parte 1 tem 26.310.182 linhas e 46 colunas, e a bronze em Parquet com zstd ocupa 217,49 MB, 97,4% menos que os CSVs.

Os achados da EDA, no 1º turno: a abstenção foi de 20,2% (2018), 23,1% (2020), 20,8% (2022) e 21,7% (2024). Em 2024, foi de 51,1% aos 70 anos ou mais, 2,7 vezes a dos obrigatórios de 18 a 69 anos (18,6%). Em 2022, caiu de 52,1% entre analfabetos para 11,9% no superior completo. O Sudeste tem a maior taxa nos quatro anos, e 8 das 10 UFs com menor abstenção de 2024 são do Nordeste. A população do município se associa à abstenção só nas municipais (Spearman de 0,65 em 2020 e 0,59 em 2024, contra 0,16 e 0,19 nas gerais). Na Parte 2, o mesmo pipeline pandas rodou também para 2012, 2014 e 2016 e virou a referência de validação da Silver em Spark e o ponto de comparação do benchmark.

# 4. Arquitetura da Parte 2

## 4.1 Ambiente e configuração do cluster

O cluster roda em Docker Compose, num host Windows 11 com AMD Ryzen 5 5600H (6 núcleos, 12 threads) e 15,4 GB de RAM. O Docker recebe 10 GB e 6 CPUs. São oito serviços, todos da mesma imagem (Debian 12, Python 3.11.18, OpenJDK 11.0.33.1, Hadoop 3.3.6, Spark 3.5.5 com Scala 2.12.18): um NameNode e dois DataNodes (HDFS, replicação 2), um ResourceManager e dois NodeManagers (YARN, 3.072 MB e 2 vcores cada), o History Server do Spark e o contêiner `jupyter`, que é o driver (6 GB). Uma aplicação Spark sobe no YARN em modo client com 4 executores de 1 núcleo e 1 GB (mais 256 MB de overhead) e driver de 1.500 MB. O catálogo é o metastore Hive embutido do Spark, em Derby. Toda a configuração está em `hdfs/README.md` e `spark/conf/`.

## 4.2 Camadas

| Camada | Caminho no HDFS | Conteúdo | Tamanho (uma réplica) |
|---|---|---|---|
| Bronze | `/datalake/bronze/` | CSVs do TSE como saem dos ZIPs, por ano; IBGE; manifesto com data de ingestão e arquivo de origem | 14,27 GiB |
| Silver | `/datalake/silver/tse/` | Parquet zstd, 43.404.730 linhas, particionado por `ano` e `sg_uf` (188 partições) | 378,5 MiB |
| Gold | `/datalake/gold/` | Esquema estrela e agregadas, Parquet zstd, catálogo `dw` | 218,5 MiB |
| Serviço (relacional) | Supabase, esquema `dw` | Dimensões e agregadas completas, amostra de 1% da fato | 89,21 MB |
| Serviço (documentos) | MongoDB Atlas, banco `dw_abstencao` | Fato desnormalizada (amostra), `municipios` e agregadas | 304,00 MB |

: Tabela 1. Camadas, locais e tamanhos medidos. HDFS em MiB (saída de `hdfs dfs -du`), bancos em MB (10^6 bytes).

A Bronze guarda os CSVs sem alteração, em `/datalake/bronze/tse/ano=AAAA/`, e tem 218 arquivos. A série de comparecimento e abstenção de 2012 a 2024 somou 48.728.368 linhas, 1.271.632 abaixo do piso de 50 milhões que o enunciado exige. Entrou então o plano B: o perfil do eleitorado do TSE de 2024 (26 CSVs, 8.940.315 linhas), que eleva o total bruto do TSE para 57.668.683 linhas e a Bronze para 57.763.381 com o IBGE (`reports/volume_bronze.csv`). Essa fonte só dá volume: não entra na fato. A ingestão levou cerca de 25 minutos, lendo os arquivos do disco do Windows por dentro do contêiner. O `hdfs fsck` fechou em `HEALTHY`, com 266 blocos, replicação média de 2,0 e nenhum bloco ausente ou corrompido (`hdfs/fsck_relatorio.txt`).

A Silver reescreve em PySpark as regras de limpeza da Parte 1. A leitura usa `StructType` explícito (as 43 colunas como texto), porque a inferência faz uma passada extra e perde zeros à esquerda em códigos como `CD_MUNICIPIO` (o experimento E2 mede a diferença). O pipeline usa Spark SQL (`tipo_eleicao`, `data_turno` e `mes_ano`), a DataFrame API, uma função de janela (`tem_2o_turno`) e três junções por broadcast com as tabelas pequenas do IBGE. A partição por `ano` e `sg_uf` segue os filtros das consultas e do painel, e a cardinalidade (7 eleições por 26 a 28 UFs) dá 188 diretórios. A execução no cluster levou 804,3 s e gerou três shuffles de 3,71, 3,99 e 4,65 GB; a execução adaptativa (AQE) pulou os estágios redundantes (`reports/spark_estagios_silver.md`). A validação compara a Silver com a referência pandas da Parte 1: as 188 partições têm as mesmas linhas, aptos, comparecimentos e abstenções, e as contagens de nulos por coluna coincidem (`reports/validacao_silver.csv`). A Silver tem 10,9% menos linhas que a Bronze de comparecimento (43.404.730 contra 48.728.368), pelas mesmas razões da Parte 1: junção de células partidas e reagregação de 2024.

O data warehouse fica na Gold, como o enunciado recomenda, e não em tabelas externas sobre a Silver. A razão é prática: as chaves substitutas e as dimensões precisam ser materializadas de qualquer forma para chegar ao Supabase e ao MongoDB, e a fato em Parquet (212,7 MiB) é bem menor que a Silver larga. A camada de serviço recebe a Gold por um recorte, descrito na seção 6.

# 5. Modelo dimensional

O processo de negócio é o comparecimento e a abstenção do eleitorado nas eleições de 2012 a 2024. O grão da fato é a célula de perfil: eleição e turno × município × zona × perfil (faixa etária, escolaridade, gênero e estado civil). A fato tem 43.404.730 linhas, o mesmo grão e o mesmo número de linhas da Silver, e a Gold foi construída em 356,6 s. A Figura 1 mostra o modelo: cinco dimensões com chave substituta (`dim_tempo`, `dim_local`, `dim_faixa_etaria`, `dim_escolaridade` e `dim_perfil_demografico`, esta uma dimensão "lixo" de gênero × estado civil), a zona como dimensão degenerada, a tabela anual `ibge_municipio_ano` com população e PIB e três agregadas calculadas sobre a base completa. Toda dimensão tem o membro `sk = 0` ("NÃO INFORMADO"), e nenhuma chave estrangeira da fato é nula.

As medidas aditivas são `qt_aptos`, `qt_comparecimento`, `qt_abstencao` e as quantidades de voto facultativo (aptos não soma entre turnos). A taxa de abstenção, o PIB per capita e as abstenções por 100 mil habitantes são não aditivos e sempre recalculados da razão das somas. População e PIB são semiaditivos: somam entre municípios, não entre anos. As três agregadas (`agg_uf_eleicao_turno`, `agg_municipio_eleicao_turno` e `agg_perfil_eleicao`, 355, 56.949 e 3.045 linhas) alimentam os números oficiais do painel. O dicionário completo está em `reports/dicionario_gold.md`.

![Figura 1. Modelo dimensional da Gold.](figuras/modelo_dimensional.png){width=84%}

| Consulta | Pergunta | Técnica |
|---|---|---|
| C1 | Taxa por eleição e turno, 2012 a 2024 | agregação |
| C2 | Gerais × municipais, variação sobre a eleição anterior do mesmo tipo | `LAG` |
| C3 | Faixa etária e peso do voto facultativo | agregação |
| C4 | Gradiente de escolaridade por eleição | agregação |
| C5 | Ranking das UFs por eleição | `RANK` |
| C6 | Região × eleição, distância à taxa nacional | agregação |
| C7 | Taxa por quintil de população e de PIB per capita | `NTILE`, junção com IBGE |
| C8 | Dez municípios com maior taxa por eleição | `ROW_NUMBER` |
| C9 | Variação do 1º para o 2º turno por UF | junção entre turnos |
| C10 | Variação entre eleições do mesmo tipo por UF | `LAG` |

: Tabela 2. As dez consultas analíticas (`warehouse/consultas.sql`, saídas em `reports/consultas_gold/`).

As dez consultas deixam de fora o exterior e o membro `sk_local = 0`, e rodaram no cluster em 54,8 s. A Gold foi conferida contra a Parte 1: as abstenções do 1º turno de 2018, 2020, 2022 e 2024, por UF, e, por município, as marcas `outlier_iqr` e as abstenções por 100 mil habitantes do 1º turno são idênticas (`reports/validacao_gold.csv`).

# 6. Camada de serviço

## 6.1 O recorte: amostra estratificada

O Supabase gratuito limita o banco a 500 MB e o MongoDB Atlas M0 a 512 MB (dados mais índices, sem compressão), e o enunciado pede no máximo cerca de 400 MB em cada serviço. A fato completa não cabe: pelos 137,1 bytes por linha do Supabase e os 623 do MongoDB, ocupar 43,4 milhões de linhas pediria cerca de 6 GB e 27 GB (extrapolação linear, não medida). Um recorte só por tempo ou só por região também não serve, porque uma única eleição chega a 8,7 milhões de células (2022) e o painel perderia a série histórica ou o mapa. A decisão (ADR 0001) foi carregar nos dois bancos a mesma amostra estratificada da fato, com estratos eleição × turno × UF e semente fixa. As dimensões e as agregadas, calculadas sobre a base completa, vão inteiras. Os números oficiais do painel (mapa, indicadores, séries) vêm das agregadas; a amostra atende os filtros finos, a validação cruzada e os benchmarks E9 a E11.

O sorteio mantém a linha quando `pmod(xxhash64(42, chaves do grão), 1.000.000) < fração × 1.000.000`. A decisão de cada linha depende só da semente e da chave, nunca da ordem, então a mesma Silver dá o mesmo recorte. A fração final é 0,010: 434.717 das 43.404.730 células (1,0015%). Os 355 estratos ficaram com frações entre 0,0061 e 0,0129 (mediana 0,0100), nenhum vazio. A fração passou por três valores, e cada mudança veio de uma medida nova.

| Fração | Origem | O que a medida mostrou |
|---|---|---|
| 0,035 | Piloto com 217.107 linhas no Supabase e 10.000 documentos no Mongo | 140,9 bytes por linha no Postgres; 237,6 bytes por documento, mas só do tamanho comprimido |
| 0,015 | Carga real bloqueada pelo Atlas (`over your space quota`) com 890.000 documentos | A cota do M0 conta o `dataSize` sem compressão; 0,015 cabia (438,49 MB), mas passava da meta de 400 MB |
| 0,010 | Decisão com 623 bytes por documento e 33,3 MB de coleções auxiliares | Meta de 400 MB dá 0,0136, arredondado para baixo a múltiplo de 0,005 |

: Tabela 3. A cadeia 0,035 → 0,015 → 0,010 (`reports/recorte.md`).

Com 0,010, o Supabase ocupa 89,21 MB (`pg_database_size`) e o MongoDB 304,00 MB entre dados e índices sem compressão, 79,60 MB já comprimidos. O erro da amostra contra a Gold completa, na taxa de abstenção das 14 combinações de eleição e turno, tem média de 0,349 ponto percentual e máximo de 1,429 (2024, 2º turno, uma eleição pequena); nos 1º turnos fica abaixo de 0,44 ponto. Com 0,035 o erro médio seria 0,150, e com 0,015, 0,253 (Anexo A). As taxas da amostra são estimativas: batem entre o Supabase e o MongoDB, que têm a mesma amostra, mas não batem exatamente com a Gold completa. Como a fração realizada varia de 0,0061 a 0,0129 por estrato, o painel rotula as contagens como "na amostra de 1%" e não as expande pela fração inversa.

## 6.2 Supabase

O esquema `dw` (`supabase/schema.sql`) tem as cinco dimensões com a chave substituta como chave primária, `ibge_municipio_ano`, as três agregadas e a `fato_recorte`, com cinco chaves estrangeiras, tipos `smallint`, `integer`, `bigint` nas somas e `numeric` no PIB per capita. Sete índices na fato (um por chave estrangeira, um composto `(sk_tempo, sk_local)` e um em `ano`) são criados depois da carga. A carga usa `COPY` com `psycopg` e leva 17,5 s no total, 12,4 s só para a fato. A `fato_recorte` ocupa 59,60 MB, dos quais 36,90 de dados e 22,67 de índices. O painel acessa o banco com o usuário `painel_leitura`, só de leitura e com limite de 60 s por consulta. As dez consultas foram portadas para PostgreSQL (`supabase/consultas.sql`); a C7 foi reescrita para somar a fato por município antes de juntar com os quintis, o que levou a consulta de 14,5 s para 0,7 s na carga de 0,035 (o Postgres escolhia um laço aninhado que descartava 39 milhões de linhas). Os planos de C1, C5 e C7 estão em `supabase/explain/`: as três fazem uma leitura sequencial paralela da fato, porque usam quase todas as linhas.

## 6.3 MongoDB Atlas

O banco `dw_abstencao` tem cinco coleções. `fato_celulas` tem um documento por célula do recorte, com `tempo`, `local` e `perfil` embutidos e as medidas na raiz. `municipios` tem um documento por município, com população e PIB de todos os anos num array, e as três agregadas viram uma coleção cada. Embutir tempo, local e perfil faz sentido porque as dez consultas filtram e agrupam justamente por eles: o `$match` inicial usa índice (`tempo.ano` com `local.uf`, `perfil.faixa` e `tempo.turno`) e o `$group` não precisa de `$lookup`. O custo é espaço: 575 bytes de BSON por documento, 623 com índices, contra cerca de 85 e 137 bytes por linha no Postgres, porque cada documento repete nomes de campos e rótulos. O IBGE fica referenciado, porque repetir a mesma população em milhares de células de um município não serviria a nenhuma consulta além da C7, que agrega por município antes do `$lookup`. As dez consultas viraram pipelines (`mongodb/pipelines.py`, o enunciado pedia seis). A carga com `insert_many` em lotes de 5.000 levou 510,1 s, 433,5 s só para a fato, cerca de mil documentos por segundo no M0.

## 6.4 Relacional × documentos

| Critério | Spark SQL (Gold no HDFS) | Supabase (PostgreSQL) | MongoDB Atlas (M0) |
|---|---|---|---|
| Modelagem | Estrela em 10 tabelas, Parquet zstd, fato particionada por `ano` | As mesmas tabelas, com chaves e 7 índices | 5 coleções; tempo, local e perfil embutidos; IBGE referenciado |
| Consulta | Spark SQL | SQL do PostgreSQL | Pipelines de agregação |
| Escrever C1 a C10 | 255 linhas de SQL | 264 linhas, quase cópia do Spark | 423 linhas, mais auxiliares (`NTILE` não existe, `$topN` na C8) |
| Tamanho | Gold completa: 218,5 MiB | Recorte: 89,21 MB | Recorte: 304,00 MB (79,60 MB comprimido) |
| Tempo de carga | 356,6 s para a Gold completa | 17,5 s | 510,1 s |
| Limitações | Precisa do cluster; cada consulta paga agendamento | Limite de 500 MB forçou o recorte | Cota de 512 MB sem compressão; ordenação limitada a 32 MB; inserção lenta |

: Tabela 4. Comparação dos modelos (`reports/comparacao_modelos.md`). Tamanhos e cargas não se comparam linha a linha: o Spark guarda 43,4 milhões de linhas e os bancos, 434.717.

As dez consultas rodadas sobre o mesmo recorte dão as mesmas linhas e os mesmos números no Spark, no Supabase e no MongoDB: inteiros exatos e taxas com tolerância de 1e-9, e a maior diferença bruta foi zero (`reports/validacao_consultas.csv`).

# 7. Resultados analíticos

As figuras desta seção vêm da Gold completa, nunca da amostra, e seguem as regras da Parte 1: título que expressa a conclusão, eixos com unidade e fonte no rodapé.

A série de sete eleições (Figura 2) responde à limitação da Parte 1. No 1º turno, as municipais foram de 16,4% (2012) a 17,6% (2016), 23,1% (2020) e 21,7% (2024); as gerais, de 19,3% (2014) a 20,2% (2018) e 20,8% (2022). Contra a eleição anterior do mesmo tipo, 2020 subiu 5,57 pontos, enquanto 2016 tinha subido 1,17 e 2024 caiu 1,47: o salto de 2020 destoa da tendência de cada tipo, o que é compatível com a pandemia, embora a base não isole esse efeito. Entre as gerais, a alta foi de 0,90 e 0,60 ponto. No 2º turno das municipais, que só ocorre nas cidades com mais de 200 mil eleitores, a taxa foi de 19,1% (2012), 21,4% (2016), 29,5% (2020) e 29,3% (2024).

![Figura 2. Abstenção no 1º turno, 2012 a 2024.](figuras/p2_01_serie_geral_municipal.png){width=72%}

Os mapas por UF (Figura 3) mostram o Sudeste como a região de maior abstenção e o Nordeste como a de menor em 2024 (24,9% e 16,5%). A distância à taxa nacional em 2020 foi de +3,15 pontos no Sudeste e −4,60 no Nordeste, e em 2024, +3,18 e −5,13. A UF varia de 14,2% (CE) a 26,2% (RJ). O mapa interativo, com seletor de eleição, está em `reports/figuras/p2_mapa_interativo.html` e no painel.

![Figura 3. Abstenção por UF em cada eleição, 1º turno.](figuras/p2_02_mapa_uf_por_eleicao.png){width=92%}

A faixa de 70 anos ou mais tem a maior abstenção em todas as eleições (Figura 4): entre 56,7% e 64,1% de 2012 a 2022 e 51,1% em 2024, 4,8 vezes a dos jovens de 16 e 17 anos (10,6%). Há gradiente de escolaridade em todas as sete eleições (Figura 5): os analfabetos se abstiveram entre 40% e 52%, e quem tem superior completo, entre 12% e 19%.

![Figura 4. Abstenção por faixa etária e eleição.](figuras/p2_03_calor_faixa_eleicao.png){width=72%}

![Figura 5. Abstenção por escolaridade e eleição.](figuras/p2_04_escolaridade_eleicao.png){width=72%}

Entre os municípios, a população se associa à abstenção (Spearman de 0,56 em 2012 e 0,59 em 2024), e o PIB per capita tem relação fraca que mudou de sinal (−0,23 e 0,20) (Figura 6). São correlações entre municípios, sem implicação sobre o comportamento de cada eleitor. O ranking móvel das UFs (Figura 7), com janelas de três eleições, mostra mudanças grandes: o Amapá subiu do 25º ao 12º lugar entre as janelas até 2016 e até 2024, e a Bahia caiu do 2º ao 15º.

![Figura 6. Taxa municipal × população e PIB per capita, 2012 e 2024.](figuras/p2_05_dispersao_pib_populacao.png){width=72%}

![Figura 7. Posição das UFs no ranking de abstenção, janelas de três eleições.](figuras/p2_06_ranking_ufs.png){width=60%}

O painel (`app/streamlit_app.py`) tem um seletor de fonte (Supabase ou MongoDB), filtros de período, turno, região, UF e faixa etária aplicados na consulta ao banco, três abas (Visão geral com `st.metric`, Análises com o mapa e Desempenho, a partir de `benchmarks/resultados.csv`), o tempo e a fonte de cada consulta na tela, `st.cache_data` com TTL de 600 s e conexões em `st.cache_resource`. As credenciais vêm de `st.secrets`, com os usuários somente leitura. A Figura 8 mostra a mesma eleição de 2024 nas duas fontes: 155.912.680 aptos, 33.797.125 abstenções e 21,68%, iguais à C1 da Gold.

![Figura 8. Painel: Visão geral com o Supabase (esquerda) e Análises com o MongoDB (direita).](figuras/painel_capturas.png){width=100%}

# 8. Testes de desempenho

## 8.1 Plano e protocolo

Os doze experimentos (`benchmarks/plano_testes.md`) seguem o protocolo do enunciado: uma execução fria e cinco quentes por configuração, com mediana e desvio-padrão das quentes, tempo por `time.perf_counter`, ações que forçam a execução no Spark, cache limpo entre execuções (menos no E8), limite de 30 minutos e falha tratada como resultado. Os 888 registros estão em `benchmarks/resultados.csv`. Pandas e DuckDB rodam no host (12 threads), o Spark no contêiner (6 vCPU, 10 GB), local com `local[4]` ou no YARN com 4 executores, e Supabase e MongoDB em `sa-east-1`, pela internet, na mesma faixa de horário. Por isso os tempos de tecnologias diferentes valem como ordem de grandeza. A coluna `memoria_mb` não se compara entre tecnologias.

## 8.2 Processamento: E1 a E8

![Figura 9. E1: tempo da carga de referência por fração dos dados.](figuras/p2_perf_01_tempo_por_fracao.png){width=70%}

| Tecnologia | 10% | 25% | 50% | 100% |
|---|---:|---:|---:|---:|
| pandas (host) | 13,7 ± 0,1 | 33,4 ± 0,4 | 66,6 ± 0,6 | falha_memoria (6 de 6) |
| DuckDB (host) | 3,2 ± 0,05 | 5,9 ± 0,4 | 11,6 ± 0,4 | 21,5 ± 0,5 |
| Spark local | 6,1 ± 0,6 | 13,2 ± 0,3 | 25,6 ± 0,3 | 51,1 ± 0,4 |
| Spark no cluster | 6,8 ± 1,1 | 14,7 ± 0,4 | 27,0 ± 0,4 | 53,8 ± 0,3 |

: Tabela 5. E1: mediana ± desvio-padrão (s) das cinco execuções quentes. 100% = 188 CSVs, 13.533 MB.

E1 (da Bronze ao agregado). A carga é ler o CSV, filtrar o 1º turno, somar por ano × UF × faixa etária e gravar em Parquet. DuckDB, Spark local e Spark no cluster crescem de forma quase linear com o volume. O DuckDB é o mais rápido em todas as frações e levou 21,5 s com os dados inteiros, contra 51 s do Spark local e 54 s do cluster. O cluster não ganhou do Spark local, porque os dois usam a mesma máquina. O pandas, que lê tudo como texto, é de 4 a 6 vezes mais lento que o DuckDB e, com 100% dos dados, bateu no teto de memória nas seis execuções. A falha vale para este host, com cerca de 6,2 GB de RAM disponível (teto de 5,6 GB); o pandas pedia perto de 8 GB nessa fração, e nada disso é um limite do pandas numa máquina com mais memória livre. O pandas e o DuckDB do E1 foram repetidos depois de liberar a memória da máquina virtual do Docker, e os tempos mudaram menos de 4%.

E2 (schema explícito × inferência), no cluster com 25% dos dados: 13,1 ± 0,7 s com o schema explícito e 34,9 ± 0,6 s com a inferência, 2,7 vezes mais, porque a inferência lê os 3.405 MB duas vezes (6.810 MB lidos) e roda 165 tarefas contra 83.

![Figura 10. E3: tempo e speedup com 1 a 4 executores.](figuras/p2_perf_02_speedup.png){width=80%}

E3 (executores). Com 25% dos dados, o tempo caiu de 34,4 s (1 executor) para 21,8, 16,7 e 14,8 s (4 executores), um speedup de 1,6, 2,1 e 2,3 vezes, o que dá eficiência de 58% com quatro. Ficou abaixo do ideal, como o plano previa. O shuffle é pequeno (0,12 MB), então a causa provável é a parte fixa do job, de agendamento e coordenação, que não diminui com mais executores (o experimento não separou essa parte).

![Figura 11. E4: tamanho em disco, escrita e leitura por formato.](figuras/p2_perf_03_tamanho_formato.png){width=82%}

E4 (formato). A `fato_comparecimento` ocupa 2.447 MB em CSV, 303 MB em Parquet com snappy e 222 MB com zstd (o zstd é 27% menor que o snappy). A escrita levou 34,0 ± 4,9 s em CSV, 19,2 ± 0,4 s com snappy e 18,7 ± 0,6 s com zstd. A leitura com agregação levou 17,6 s em CSV e 1,1 e 1,0 s em Parquet, 17 vezes menos. O zstd custa pouco na escrita e comprime mais, o que justifica sua escolha para as três camadas.

| Experimento | Configuração | Mediana ± desvio (s) | Observação |
|---|---|---:|---|
| E5, `ano_2022` | particionado por ano | 1,29 ± 0,68 | lê 14,0 MB |
| E5, `ano_2022` | não particionado | 1,49 ± 0,30 | lê 153,5 MB |
| E5, sem filtro | particionado por ano | 1,89 ± 0,32 | lê 70,0 MB |
| E5, sem filtro | não particionado | 1,43 ± 0,14 | lê 141,2 MB |
| E6 | Silver (397 MB) | 3,24 ± 0,51 | 11 tarefas |
| E6 | Gold (223 MB) | 2,24 ± 0,30 | 9 tarefas |
| E6 | agregada (355 linhas) | 0,15 ± 0,06 | 1 tarefa |
| E7 | broadcast join | 4,28 ± 0,95 | shuffle 0,01 MB, 206 tarefas |
| E7 | sort-merge join | 14,70 ± 1,46 | shuffle 355,97 MB, 406 tarefas |
| E8 | sem cache | 2,13 ± 0,27 | |
| E8 | com cache | 1,11 ± 0,16 | |

: Tabela 6. E5 a E8, no cluster com 4 executores e a fato completa.

E5 (particionamento). Com o filtro de 2022, a cópia particionada lê 14,0 MB e a não particionada, 153,5 MB, a mesma consulta com o mesmo filtro. O tempo, porém, mal mudou (1,29 e 1,49 s, dentro do desvio): a leitura é tão curta que o agendamento do Spark domina. Sem filtro, a cópia particionada ficou um pouco mais lenta (1,89 contra 1,43 s), provavelmente por ler mais diretórios, o que o experimento não isolou. A poda de partições economiza bytes, e o ganho de tempo só aparece com volumes maiores.

![Figura 12. E6: a mesma consulta na Silver, na Gold e na tabela agregada.](figuras/p2_perf_04_camadas.png){width=60%}

E6 (camadas). A mesma pergunta (taxa por UF e ano no 1º turno) levou 3,24 s na Silver, 2,24 s na Gold e 0,15 s na agregada, 21 vezes menos que a Silver. A agregada lê 355 linhas, e seu tempo é quase só o custo fixo de agendar o job. Os totais das três camadas foram conferidos antes de medir.

E7 (junção). O broadcast da `dim_local` (5.766 linhas) foi 3,4 vezes mais rápido que o sort-merge e quase não gera shuffle (0,01 MB contra 356 MB), com metade das tarefas. A execução adaptativa foi desligada nos dois casos, para que o Spark não trocasse a estratégia.

E8 (cache). Com a tabela em cache, a consulta caiu de 2,13 para 1,11 s, 1,9 vez. A hipótese de que a primeira execução com cache seria mais cara não se confirmou: a fria foi de 9,5 s com cache e 12,2 s sem. Com tempos de 1 a 2 s, a diferença absoluta é pequena.

## 8.3 Camada de serviço: E9 a E12

![Figura 13. E9 e E10: tempo das dez consultas nas três tecnologias e divisão entre servidor e rede.](figuras/p2_perf_05_consultas_nuvem.png){width=86%}

E9 (C1 a C10 nas três tecnologias). Sobre o mesmo recorte de 434.717 linhas, o Supabase levou de 0,09 a 0,36 s (mediana por consulta), o Spark SQL de 0,93 a 1,91 s e o MongoDB de 0,62 a 11,14 s (Anexo B). O Supabase foi o mais rápido nas dez consultas, de 3,5 a 31 vezes mais que o MongoDB. O MongoDB é muito mais lento na C7 (11,1 s), que classifica todos os municípios em quintis com `$unionWith` e `$lookup`; o Spark SQL ganha do MongoDB na C7 (1,48 contra 11,14 s) e empata na C8. Os desvios ficam abaixo de 0,07 s nos bancos, e a primeira execução (fria) do Spark SQL na C1 levou 17,3 s, pela subida da sessão. A latência de rede medida (`SELECT 1` e `ping`) é de cerca de 21,8 ms no Supabase e 20,2 ms no MongoDB, na mediana.

E10 (tempo do servidor). No MongoDB, o servidor responde por 95% a 99,6% do tempo medido no cliente (por exemplo, 692 ms de 715 ms na C1) e a rede, por menos de 3,2%. No Supabase, o servidor aparece com 80% a 89% e a rede com 5% a 17%. O tempo do servidor no Supabase vem do `EXPLAIN ANALYZE`, que mede cada nó do plano e infla o resultado: na C1, o servidor registra 137 ms enquanto o tempo total da mesma consulta no E9 é de 118 ms. Os valores do Supabase são, portanto, um teto, e a conclusão vale para a ordem de grandeza: nas consultas curtas a rede custa cerca de 20 ms, e o resto é trabalho do banco.

| Banco | Consulta | Com índices (s) | Sem índices (s) | Servidor com / sem (ms) |
|---|---|---:|---:|---:|
| MongoDB | S1 (SP, 2022) | 0,043 ± 0,001 | 0,297 ± 0,010 | 25 / 284 |
| MongoDB | S2 (ano 2012) | 0,116 ± 0,004 | 0,327 ± 0,006 | 84 / 270 |
| MongoDB | S3 (faixa 55 a 59, 2022) | 0,037 ± 0,001 | 0,277 ± 0,005 | 18 / 267 |
| Supabase | S1 | 0,030 ± 0,009 | 0,049 ± 0,010 | 13,3 / 28,1 |
| Supabase | S2 | 0,028 ± 0,013 | 0,047 ± 0,010 | 8,1 / 25,9 |
| Supabase | S3 | 0,032 ± 0,013 | 0,047 ± 0,009 | 14,0 / 28,8 |
| Supabase | S4 (série de um município) | 0,022 ± 0,010 | 0,037 ± 0,012 | 0,43 / 15,7 |

: Tabela 7. E11: consultas seletivas, mediana ± desvio das quentes (tempo no cliente) e mediana do tempo do servidor.

E11 (com e sem índices). Nas dez consultas C1 a C10 os índices não mudam nada: a razão entre os tempos sem e com índices fica entre 0,98 e 1,01 nos dois bancos, porque elas agregam quase toda a fato e o planejador faz varredura completa de qualquer forma. A primeira versão do experimento só tinha essas consultas e terminou com esse resultado negativo, então foram acrescentadas quatro consultas seletivas (S1 a S4), cujos planos foram ajustados antes de medir para que usassem o índice (confirmado por `IXSCAN` no MongoDB e `Index Scan` no Postgres, e a ausência dele sem índices). Nelas, o índice faz diferença. O MongoDB fica de 2,8 a 7,6 vezes mais rápido no cliente e de 3 a 15 vezes no servidor. No Postgres, o ganho no servidor é de 2 a 36 vezes; no cliente a diferença é de 0,015 a 0,02 s, dentro do ruído de uma latência de 20 ms, e por isso o argumento do Postgres vem do tempo do servidor.

| Método | Mediana ± desvio (s) | Observação |
|---|---:|---|
| Supabase, `COPY` (do host) | 0,66 ± 0,06 | 100.000 linhas |
| Supabase, JDBC do Spark, lote de 10.000 (do contêiner) | 18,03 ± 0,23 | mesmas linhas |
| MongoDB, `insert_many` em lotes de 1.000 | 289,1 ± 4,2 | 100.000 documentos |
| MongoDB, lotes de 5.000 | 99,7 ± 2,3 | |
| MongoDB, lotes de 20.000 | 39,8 ± 11,8 | uma repetição de 16,9 s |

: Tabela 8. E12: carga de 100.000 linhas da fato.

E12 (carga). O `COPY` foi 27 vezes mais rápido que o JDBC, mas essa comparação mistura método e caminho de rede: o `COPY` roda do host e o JDBC, de dentro do contêiner, com a sessão do Spark. No MongoDB, aumentar o lote de 1.000 para 5.000 e para 20.000 documentos reduziu o tempo em 2,9 e 2,5 vezes, e o lote de 20.000 teve a maior variação, com uma repetição fora do padrão (16,9 s). O pico do Atlas durante o experimento foi de 337,8 MB de dados mais 27,6 MB de índices, cerca de 365 MB, 147 MB abaixo da cota de 512 MB.

# 9. Discussão

## 9.1 Recomendação para esta base

Respondendo à pergunta central: para esta base e estas consultas, o processamento distribuído não se paga em velocidade, e o modelo relacional serve melhor ao consumo analítico. Os 13,5 GB de CSV cabem numa única máquina com DuckDB, que os processou em 21 s com os 12 threads do host, de 2,4 a 2,5 vezes mais rápido que o Spark com 4 núcleos, e com pico de 1,9 GB de memória, enquanto o pandas esgotou a RAM disponível. O Spark mostrou escalar (2,3 vezes com 4 executores, tempo linear no volume), mas o cluster deste projeto é uma simulação numa só máquina e não tem hardware extra para ganhar. A recomendação é usar o Spark com Parquet para construir a Gold, onde ele entrega o que o DuckDB não oferece sozinho: HDFS replicado, catálogo e um pipeline que escala quando o volume passar da memória de uma máquina. Para servir o painel, a recomendação é o Supabase, com o esquema estrela em PostgreSQL.

| Tecnologia | O que mediu | Custo | Benefício |
|---|---|---|---|
| Spark e HDFS | 51 a 54 s na carga completa; 2,3× com 4 executores; Silver em 804 s | Oito contêineres, cerca de 25 min de ingestão, JVM e agendamento | Escala além da memória de uma máquina, Parquet 11× menor, catálogo e tolerância a falhas |
| DuckDB | 21 s na carga completa, 1,9 GB de memória | Uma só máquina | Mais simples e rápido nesta escala |
| Gold (DW) | 2,24 s contra 3,24 s na Silver; 0,15 s na agregada | 357 s para construir e 218,5 MiB | Chaves, consultas SQL padronizadas, números únicos para as duas nuvens |
| Supabase | 0,09 a 0,36 s nas dez consultas; 89,21 MB; carga em 17,5 s | Limite de 500 MB e pausa após 7 dias sem uso | SQL, índices, esquema estrela; consulta seletiva em 0,02 a 0,03 s |
| MongoDB Atlas | 0,62 a 11,1 s; 304,00 MB; carga em 510,1 s | Documentos 4,5× maiores por linha, C7 a 11 s, cota que bloqueou a carga | Documento pronto para ler, índices compostos eficazes (até 7,6× nas consultas seletivas) |

: Tabela 9. Custo e benefício de cada tecnologia nesta base.

## 9.2 Custo e benefício

O processamento distribuído custa configuração, memória e tempo de agendamento. Na carga de 13,5 GB esse custo não foi compensado, e as consultas curtas sobre o recorte (0,9 a 1,9 s no Spark SQL contra 0,1 a 0,4 s no Supabase) mostram o mesmo: um job do Spark tem piso de cerca de um segundo. O benefício aparece quando os dados excedem a memória, como na carga completa para o pandas, e quando o armazenamento precisa ser compartilhado e replicado. O formato pesa mais que o motor: trocar CSV por Parquet com zstd reduziu o espaço 11 vezes e a leitura 17 vezes.

O data warehouse na Gold compensa por três razões medidas: a consulta fica mais rápida a cada camada (3,24, 2,24 e 0,15 s), as chaves substitutas e as dimensões padronizam as dez consultas, que dão o mesmo resultado em três motores, e as agregadas pequenas (de 0,01 a 2,5 MB em Parquet, de 0,08 a 11,86 MB no Supabase) bastam para o painel. O custo é construir e manter o modelo: 357 s por reconstrução e a necessidade de refazer o recorte se a Silver ganhar um município ou uma faixa nova.

O Supabase combina com um esquema estrela: a Gold virou 264 linhas de SQL quase copiadas, carregou em 17,5 s e responde em décimos de segundo. O MongoDB mostrou o ponto fraco do modelo de documentos nesta base, que é essencialmente agregação sobre uma tabela larga, com uma junção (C7) e sem hierarquia que justifique aninhar. Os documentos pesam 4,5 vezes mais por linha, a carga é 29 vezes mais lenta e a consulta com junção levou 11 s. Os índices compostos funcionam bem nas consultas seletivas, mas sem vantagem sobre o Postgres aqui.

# 10. Limitações e trabalhos futuros

- As taxas calculadas sobre a fato amostrada são estimativas, com erro médio de 0,349 ponto percentual e máximo de 1,429 contra a Gold completa. A fração realizada varia de 0,0061 a 0,0129 por estrato, e o painel rotula as contagens como "na amostra de 1%".
- Os planos gratuitos moldaram o desenho. O Supabase tem 500 MB e pausa depois de 7 dias sem uso. O MongoDB M0 tem 512 MB contados sem compressão: a primeira carga foi bloqueada nessa cota. O M0 também ignora `allowDiskUse`, limita cada ordenação a 32 MB e derrubou a conexão ao receber 100.000 documentos de uma vez. Os recursos são compartilhados, então a variação entre execuções tende a ser maior, e todas as medições nos serviços rodaram numa só janela de horário, na região `sa-east-1`.
- O cluster usa Java 11 e não o 17, porque o Hadoop 3.3.6 só suporta os runtimes 8 e 11.
- O metastore é o Derby embutido do Spark, que aceita uma JVM por vez: só um notebook ou script com Spark pode estar aberto de cada vez, e um metastore compartilhado (Postgres) seria o próximo passo.
- A Bronze só passa dos 50 milhões de linhas brutas com o plano B, o perfil do eleitorado de 2024. A série de comparecimento e abstenção tem 48.728.368 linhas, e a fato tem 43.404.730 células. A fonte complementar dá volume, mas não entra nas análises.
- O benchmark compara ambientes diferentes: pandas e DuckDB no host, Spark numa máquina virtual com 6 vCPU e 10 GB, e os bancos pela internet. A memória não é comparável entre tecnologias. No E5 e no E8 os tempos são de 1 a 2 s, e o agendamento do Spark domina. O E10 do Supabase é um teto, porque o `EXPLAIN` mede cada nó. O E12 mistura método e caminho de rede. As consultas S1 a S4 foram ajustadas ao planejador antes de medir. Cinco repetições dão pouca base para caudas, e a falha do pandas vale só para este host, com cerca de 6,2 GB livres.
- As 188 partições da Silver têm em média 2 MiB. O HDFS tolera isso nesta escala, mas arquivos tão pequenos prejudicariam um volume maior.
- As hipóteses da Parte 1 continuam em aberto: o cadastro desatualizado como explicação das taxas de 88% a 99% acima dos 90 anos, a quebra de série da população em 2022 e as correlações entre municípios.
- Falta a apresentação de 15 minutos das Partes 1 e 2, deixada para depois da entrega do relatório. O painel só estará publicado depois do deploy no Streamlit Community Cloud, e o Supabase gratuito pausa depois de 7 dias sem uso: convém acessá-lo na véspera e guardar as capturas de tela como reserva.

Como trabalhos futuros: medir o Spark num cluster com mais de uma máquina; repetir E9 a E11 com a fato completa num banco sem o limite de 500 MB; testar o conector do Spark para o MongoDB e partições por mês; refazer as perguntas com a regressão beta ponderada da Parte 1 e testar o cadastro desatualizado contra o Censo 2022 por idade.

# 11. Referências e fontes de dados

- TSE. Portal de Dados Abertos, "Comparecimento e Abstenção" (2012 a 2024) e "Perfil do Eleitorado" (2024), CC-BY. <https://dadosabertos.tse.jus.br>.
- IBGE. SIDRA, tabelas 6579 (população estimada), 4709 (Censo 2022) e 5938 (PIB dos municípios), e API de localidades. <https://sidra.ibge.gov.br>.
- betafcc. Municipios-Brasileiros-TSE, de-para dos códigos de município TSE e IBGE. <https://github.com/betafcc/Municipios-Brasileiros-TSE>.
- Apache Hadoop 3.3.6, Apache Spark 3.5.5, DuckDB, PostgreSQL, Supabase, MongoDB Atlas, Streamlit: documentações oficiais, nas versões do `requirements.txt` e do `docker/Dockerfile`.
- Projeto, Descrição da Parte 2 (enunciado), com os limites dos planos gratuitos do Supabase e do MongoDB Atlas M0.
- Arquivos do repositório citados: `reports/log_limpeza.csv`, `reports/volume_bronze.csv`, `reports/spark_estagios_silver.md`, `reports/validacao_silver.csv`, `reports/dicionario_gold.md`, `reports/recorte.md`, `reports/comparacao_modelos.md`, `benchmarks/plano_testes.md`, `benchmarks/resultados.csv`, `supabase/tamanho.csv`, `mongodb/tamanho.json`, `docs/adr/0001-recorte-amostra-estratificada.md`.

```{=openxml}
<w:p><w:r><w:br w:type="page"/></w:r></w:p>
```

# Anexos

## Anexo A. Erro da amostra contra a Gold completa

| Eleição e turno | Amostra | Gold completa | Erro (pp) |
|---|---:|---:|---:|
| 2012, 1º | 16,573% | 16,411% | +0,162 |
| 2012, 2º | 18,444% | 19,114% | −0,671 |
| 2014, 1º | 18,862% | 19,293% | −0,431 |
| 2014, 2º | 21,072% | 21,001% | +0,071 |
| 2016, 1º | 17,447% | 17,580% | −0,133 |
| 2016, 2º | 20,810% | 21,384% | −0,573 |
| 2018, 1º | 20,030% | 20,193% | −0,163 |
| 2018, 2º | 21,156% | 21,164% | −0,009 |
| 2020, 1º | 23,232% | 23,149% | +0,083 |
| 2020, 2º | 29,954% | 29,531% | +0,422 |
| 2022, 1º | 21,002% | 20,788% | +0,214 |
| 2022, 2º | 20,851% | 20,418% | +0,433 |
| 2024, 1º | 21,586% | 21,677% | −0,091 |
| 2024, 2º | 30,688% | 29,259% | +1,429 |

: Tabela A1. Taxa de abstenção da amostra (0,010) e da Gold completa, sem o exterior (`reports/recorte.md`).

## Anexo B. E9: tempo por consulta (mediana ± desvio das cinco execuções quentes, em segundos)

| Consulta | Spark SQL | Supabase | MongoDB Atlas |
|---|---:|---:|---:|
| C1 | 1,91 ± 0,53 | 0,118 ± 0,020 | 0,702 ± 0,010 |
| C2 | 1,32 ± 0,34 | 0,094 ± 0,016 | 0,618 ± 0,002 |
| C3 | 1,36 ± 0,22 | 0,116 ± 0,010 | 0,771 ± 0,006 |
| C4 | 1,01 ± 0,11 | 0,113 ± 0,009 | 0,660 ± 0,005 |
| C5 | 1,22 ± 0,18 | 0,119 ± 0,016 | 0,757 ± 0,005 |
| C6 | 1,25 ± 0,30 | 0,202 ± 0,013 | 0,713 ± 0,003 |
| C7 | 1,48 ± 0,45 | 0,361 ± 0,007 | 11,138 ± 0,067 |
| C8 | 1,31 ± 0,25 | 0,232 ± 0,010 | 1,384 ± 0,007 |
| C9 | 1,19 ± 0,10 | 0,097 ± 0,011 | 0,867 ± 0,003 |
| C10 | 0,93 ± 0,16 | 0,104 ± 0,011 | 0,711 ± 0,002 |

: Tabela B1. E9 sobre o recorte de 434.717 linhas (`benchmarks/resultados.csv`).

## Anexo C. Estágios da Silver no Spark (aplicação `silver-tse-pyspark`, 804,3 s)

| Estágio | Tarefas | O que faz | Shuffle gerado |
|---|---:|---|---:|
| 0 a 5 e 7 | 1 a 5 | Lê os Parquets do IBGE e prepara três `BroadcastExchange` | nenhum |
| 6 | 127 | Lê 48.728.368 linhas (13,54 GB), padroniza, tipa, agrega parcialmente | 3,71 GB |
| 9 | 67 | Conclui a agregação (43.404.730 registros), Spark SQL | 3,99 GB |
| 12 | 73 | Função de janela, derivações, três `BroadcastHashJoin` com o IBGE | 4,65 GB |
| 16 | 76 | Grava a Silver em Parquet zstd, 396,9 MB | nenhum |

: Tabela C1. Estágios e shuffles lidos no History Server (`reports/spark_estagios_silver.md`). Os estágios 8, 10 a 11 e 13 a 15 foram pulados pela AQE.

## Anexo D. Capturas do painel

![Figura D1. Painel, aba Desempenho, com o Supabase como fonte.](figuras/painel_desempenho_supabase.png){width=46%}

![Figura D2. Painel com filtros que não devolvem nenhuma linha: a tela avisa em vez de mostrar números vazios.](figuras/painel_filtro_vazio.png){width=60%}
