# Recorte estratificado e carga no Supabase

Este relatório descreve como a fato da Gold foi reduzida para caber nos bancos gratuitos, qual fração foi escolhida e quanto a carga ocupou no Supabase. O raciocínio geral está no ADR 0001 (`docs/adr/0001-recorte-amostra-estratificada.md`). O código está em `warehouse/recorte.py` (sorteio e exportação) e `supabase/carga.py` (carga).

## Método

A Gold completa tem 43.404.730 células de perfil na fato. O recorte mantém uma linha quando

`pmod(xxhash64(42, sk_tempo, sk_local, nr_zona, sk_faixa_etaria, sk_escolaridade, sk_perfil), 1.000.000) < fração × 1.000.000`

A semente é 42. A chave do hash tem as seis colunas que formam o grão da fato (eleição e turno, município, zona e as três dimensões de perfil). Usei as chaves substitutas no lugar das naturais porque a fato só guarda elas, e elas são determinísticas: cada `sk_*` vem de `row_number()` ordenado pela chave natural, então uma nova construção da Gold sobre a mesma Silver produz os mesmos números. Se a Silver ganhar um município ou uma faixa nova, as chaves depois dele mudam e o sorteio muda junto; nesse caso o recorte precisa ser refeito e recarregado nos dois bancos. Uma zona nula entra no hash como -1 (as cinco chaves estrangeiras nunca são nulas, porque a Gold troca a nula por 0).

Como o hash é uniforme, cada estrato eleição × turno × UF entra com a mesma fração, a menos do erro de sorteio. A decisão de cada linha depende só da semente e da chave dela, nunca da ordem nem do particionamento, e uma fração maior contém a menor. Só funções nativas do Spark entram no cálculo.

As dimensões, `ibge_municipio_ano` e as três agregadas são copiadas da Gold completa, nunca recalculadas sobre a amostra. As agregadas são os números oficiais do painel, e as chaves substitutas só valem para os dados completos. A fato amostrada mantém a coluna `ano` da Gold.

## A fração e a conta

O plano gratuito limita o Supabase a 500 MB e o MongoDB Atlas M0 a 512 MB, e o enunciado do trabalho pede no máximo cerca de 400 MB em cada serviço. A regra do projeto é escolher a maior fração, arredondada para baixo a um múltiplo de 0,005, que mantém cada banco em até cerca de 400 MB com dimensões, IBGE, agregadas e índices. No Mongo, a medida é `dataSize + indexSize` (o tamanho sem compressão, que o M0 conta contra os 512 MB); no Supabase, o tamanho do banco (`pg_database_size`). O piso é 0,005.

### Primeira conta (Task 6): 0,035

O piloto usou a fração 0,005 (217.107 linhas), carregada de verdade no Supabase.

| Medida | Valor |
|---|---|
| Banco do Supabase antes da carga (`pg_database_size`) | 11,10 MB |
| `fato_recorte` com 7 índices e 217.107 linhas | 30,60 MB, ou 140,9 bytes por linha (85,4 de dados e 55,4 de índices) |
| Banco inteiro depois da carga piloto | 59,95 MB |
| Parte que não depende da fração (banco vazio, dimensões, IBGE, agregadas) | 29,35 MB |

No Mongo, o piloto montou 10.000 documentos da fato no formato da Task 7 e os inseriu numa coleção de rascunho com os três índices já criados (script `scripts/piloto_tamanho_mongo.py`). Mediu o `collStats` (`storageSize` mais `totalIndexSize`, que é o tamanho comprimido do WiredTiger): 237,6 bytes por documento. Com 50.000 documentos e os índices criados antes, deu 317,1 bytes; com os índices criados depois da inserção, 219,8 bytes. Com 237,6 bytes e 15 MB para as coleções auxiliares, a conta dava 0,035 e uma estimativa de 376 MB. Essa medida de 237,6 bytes veio do piloto de 10.000 documentos com os índices criados antes da inserção, e não de uma carga compacta.

### O que a carga real mostrou

A carga da Task 7 com 0,035 parou no meio: o Atlas bloqueou as escritas (`you are over your space quota, using 512 MB of 512 MB`) com 890.000 documentos na coleção, quando o `dataSize` chegou a 512,08 MB. A cota do M0 não olha o tamanho comprimido (`storageSize`), como o piloto supôs: ela olha o tamanho dos dados sem compressão, e o piloto só mediu a parte comprimida. O mais provável é que a cota some também os índices (o `dataSize` mais o `indexSize` na hora do bloqueio dava 537,7 MB, perto de 512 MiB), e por isso as contas abaixo usam `dataSize + indexSize`.

A fração 0,015 coube na cota (438,49 MB, 85,6% de 512 MB), mas passou da meta de 400 MB que o enunciado do trabalho pede ("ocupar no máximo cerca de 400 MB em cada serviço") e deixava só 74 MB livres no Atlas para os experimentos da Task 9 (E11 apaga e recria índices, E12 carrega lotes numa coleção de rascunho). Por isso a fração final é 0,010.

Medidas da carga final, com a fração 0,010 e os índices criados DEPOIS da inserção (`mongodb/tamanho.json`):

| Coleção | Documentos | BSON (`dataSize`) | Armazenado (`storageSize`) | Índices |
|---|---|---|---|---|
| `fato_celulas` | 434.717 | 250,24 MB (575 bytes por documento) | 39,10 MB | 20,49 MB |
| `municipios` | 5.571 | 5,54 MB | 2,76 MB | 0,32 MB |
| `agg_uf_eleicao_turno` | 355 | 0,07 MB | 0,07 MB | 0,07 MB |
| `agg_municipio_eleicao_turno` | 56.949 | 23,48 MB | 13,48 MB | 2,73 MB |
| `agg_perfil_eleicao` | 3.045 | 0,89 MB | 0,41 MB | 0,18 MB |
| Banco inteiro | 500.637 | 280,22 MB | 55,82 MB | 23,78 MB |

O banco inteiro ocupa **304,00 MB** entre dados e índices sem compressão (`dataSize + indexSize`: 59,4% da cota de 512 MB, 96,0 MB abaixo da meta de 400 MB e 208 MB abaixo da cota) e 79,60 MB já comprimidos (`storageSize + indexSize`). Por documento da fato, o BSON tem 575 bytes (o piloto, sem o `_id` e o cabeçalho, deu 558,7) e o total entre dados e índices sem compressão é de 623 bytes. Os 237,6 bytes do piloto eram o pior caso de dois e mediam só o tamanho comprimido, que não é o que a cota conta.

### Conta final

Cada documento da fato custa 623 bytes entre dados e índices sem compressão (250,24 MB de dados e 20,49 MB de índices em 434.717 documentos), e as quatro coleções auxiliares ocupam 33,3 MB (29,99 MB de dados e 3,29 MB de índices, o campo `colecoes_auxiliares_mb` de `mongodb/tamanho.json`). Na fração `f`, o banco tem `623 × 43.404.730 × f + 33,3 MB`. Os tamanhos de índice e de armazenamento oscilam um pouco de uma leitura para outra do Atlas (o índice das auxiliares deu 2,57 MB numa leitura e 3,29 MB noutra); os números acima são os da leitura mais recente:

- Meta de 400 MB: (400 − 33,3) ÷ (623 × 43.404.730) = 0,0136, que arredondado para baixo a um múltiplo de 0,005 é **0,010**.
- Limite de 512 MB do M0: 0,0177, o que daria 0,015 (438,49 MB medidos, descartado pelos motivos acima).

A fração é **0,010** nos dois bancos, porque o Supabase e o Mongo precisam ter a mesma amostra. O Supabase ficou em 89,21 MB.

## Resultado do recorte

Com a fração 0,010 o recorte tem 434.717 linhas, ou 1,0015% da fato. O estrato mais raro ainda recebe linhas.

Fração obtida nos 355 estratos eleição × turno × UF (o detalhe está em `reports/recorte_estratos.csv`):

| Estratos | Quantidade | Mínima | Mediana | Máxima |
|---|---|---|---|---|
| Todos | 355 | 0,0061 | 0,0100 | 0,0129 |
| Com 2.000 linhas ou mais na Gold | 353 | 0,0080 | 0,0100 | 0,0129 |
| Com menos de 2.000 linhas | 2 | 0,0061 | 0,0064 | 0,0067 |

Nenhum estrato ficou vazio. O menor tem 1.142 linhas na Gold (2024, 2º turno, Tocantins) e 7 na amostra. Entre os maiores, a fração varia de 0,0080 (2014, 2º turno, Amapá, 83 de 10.321 linhas) a 0,0129 (2012, 2º turno, Rio Grande do Norte, 77 de 5.956).

## Exportação

A exportação roda no contêiner `jupyter` e grava Parquet com compressão zstd em `data/gold/servico/` (a pasta do host). Ela também grava o catálogo `dw.fato_recorte`, com os arquivos em `hdfs:///datalake/gold/fato_recorte`, e um `manifesto.json` com a fração e as linhas de cada tabela. Os arquivos não vão para o git. A primeira exportação foi de 0,035; depois foi refeita com 0,015 e, por fim, com 0,010, que é a vigente.

| Tabela | Linhas | Tamanho do Parquet |
|---|---|---|
| dim_tempo | 15 | 2,0 KB |
| dim_local | 5.766 | 111,1 KB |
| dim_faixa_etaria | 23 | 2,1 KB |
| dim_escolaridade | 9 | 1,3 KB |
| dim_perfil_demografico | 18 | 1,8 KB |
| ibge_municipio_ano | 38.983 | 733,8 KB |
| fato_recorte | 434.717 | 2,69 MB |
| agg_uf_eleicao_turno | 355 | 11,0 KB |
| agg_municipio_eleicao_turno | 56.949 | 2,42 MB |
| agg_perfil_eleicao | 3.045 | 66,9 KB |

A exportação levou 39,7 segundos de relógio dentro do Spark.

## Carga no Supabase

A carga apaga as tabelas uma a uma (`drop table if exists dw.<tabela> cascade`), recria o esquema, copia os dados com `COPY`, confere que as linhas do Parquet, do lote e do banco são iguais, cria os índices depois e dá `grant select` ao usuário de leitura.

| Etapa | Segundos |
|---|---|
| Apagar e criar as tabelas (`schema.sql`) | 0,6 |
| dim_tempo, dim_perfil_demografico | 0,1 cada |
| dim_faixa_etaria | 0,1 |
| dim_escolaridade | 0,2 |
| dim_local | 0,2 |
| ibge_municipio_ano | 0,4 |
| fato_recorte | 12,4 |
| agg_uf_eleicao_turno | 0,1 |
| agg_municipio_eleicao_turno | 1,4 |
| agg_perfil_eleicao | 0,2 |
| Índices (`indices.sql`) | 1,1 |
| `grant` e `analyze` | 0,6 |

Tamanho final (`supabase/tamanho.csv`): a `fato_recorte` ocupa 59,60 MB (36,90 de dados e 22,67 de índices, 137,1 bytes por linha, com 7 índices), `agg_municipio_eleicao_turno` 11,86 MB, `ibge_municipio_ano` 4,27 MB, `agg_perfil_eleicao` 0,95 MB, `dim_local` 0,84 MB e as demais tabelas menos de 0,1 MB. O banco inteiro tem 89,21 MB, abaixo da meta de 400 MB e dos 500 MB do plano.

## Carga no MongoDB Atlas

O código está em `mongodb/` (`documentos.py`, `carga.py`, `pipelines.py`). A carga apaga e recria as cinco coleções, insere em lotes de 5.000 documentos e cria os índices depois da inserção. Tempos da carga final (a inserção da fato é lenta no M0, cerca de 1.000 documentos por segundo): `fato_celulas` 433,5 s, `municipios` 10,7 s, `agg_uf_eleicao_turno` 2,0 s, `agg_municipio_eleicao_turno` 55,1 s, `agg_perfil_eleicao` 4,0 s e os índices 4,8 s no total. As medidas de tamanho estão na seção "A fração e a conta".

## As consultas no Supabase

As dez consultas portadas ficam em `supabase/consultas.sql` e rodam sobre `dw.fato_recorte`. Todas devolvem linhas. Com o usuário de carga e com o somente leitura, que tem um limite de 60 segundos por consulta, todas terminam em menos de 1 segundo na carga de 0,010 (a mais lenta, a C7, leva 0,4 s):

| Consulta | Linhas |
|---|---|
| C1 | 14 |
| C2 | 7 |
| C3 | 56 |
| C4 | 63 |
| C5 | 349 |
| C6 | 70 |
| C7 | 118 |
| C8 | 140 |
| C9 | 164 |
| C10 | 185 |

A C7 precisou de uma reescrita. Na carga de 0,035, a versão copiada do Spark juntava as 1,5 milhão de linhas da fato com os quintis e o Postgres escolhia um laço aninhado que descartava 39 milhões de linhas (14,5 segundos). A versão do Supabase soma a fato por eleição, turno e município antes de juntar com os quintis. O resultado é idêntico (conferi as 118 linhas contra a versão original) e o tempo cai para 0,7 segundo.

Os planos de C1, C5 e C7 estão em `supabase/explain/`. As três consultas fazem uma leitura sequencial paralela da fato (a consulta usa quase todas as linhas, então um índice não ajudaria) e juntam as dimensões por hash.

## Conferência com o Spark e erro da amostra

A C1 sobre `dw.fato_recorte` (0,010) rodou no Spark e no Supabase. As 14 linhas são iguais: a diferença nas somas de aptos e abstenção é zero e a maior diferença na taxa é zero. A validação completa das dez consultas entre Spark, Supabase e Mongo fica para a Task 8.

A taxa da amostra contra a taxa da Gold completa (`dw.agg_uf_eleicao_turno`, sem o exterior), em pontos percentuais:

| Eleição e turno | Amostra | Gold completa | Erro (pp) |
|---|---|---|---|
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

O erro absoluto médio é de 0,349 ponto percentual e o máximo, de 1,429 (2024, 2º turno, uma eleição pequena). Nos 1º turnos, que têm mais linhas, o erro fica abaixo de 0,44 ponto. Com a fração de 0,035 o erro médio era de 0,150 e o máximo, de 0,616; com 0,015, 0,253 e 1,112; a redução para 0,010 custou precisão. Por isso o painel mostra as taxas oficiais pelas agregadas, calculadas sobre a base completa, e usa a fato amostrada nos filtros finos.

## Leitura somente com o usuário do painel

Com `SUPABASE_DB_URL_LEITURA`, o `select` funciona em `dim_tempo`, `dim_local`, `fato_recorte` e `agg_uf_eleicao_turno`, e `insert`, `update`, `delete` e `create table` são recusados. O usuário abre transações somente leitura por padrão; pedindo uma transação de escrita, o `insert` também é recusado, agora por falta de privilégio (`InsufficientPrivilege`). O teste é `scripts/testar_conexoes.py`.

## Leitura somente com o usuário do painel no MongoDB

Com `MONGODB_URI_LEITURA`, o `find` funciona em `fato_celulas`, `municipios` e `agg_uf_eleicao_turno`, e o `aggregate` roda sobre a fato. `insert`, `update`, `delete`, `create_index`, `drop` e `create_collection` são recusados (`user is not allowed to do action`, código 8000), e nenhum documento intruso ficou no banco. O teste é `scripts/testar_conexoes.py`.
