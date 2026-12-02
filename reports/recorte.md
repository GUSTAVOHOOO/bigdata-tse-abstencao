# Recorte estratificado e carga no Supabase

Este relatório descreve como a fato da Gold foi reduzida para caber nos bancos gratuitos, qual fração foi escolhida e quanto a carga ocupou no Supabase. O raciocínio geral está no ADR 0001 (`docs/adr/0001-recorte-amostra-estratificada.md`). O código está em `warehouse/recorte.py` (sorteio e exportação) e `supabase/carga.py` (carga).

## Método

A Gold completa tem 43.404.730 células de perfil na fato. O recorte mantém uma linha quando

`pmod(xxhash64(42, sk_tempo, sk_local, nr_zona, sk_faixa_etaria, sk_escolaridade, sk_perfil), 1.000.000) < fração × 1.000.000`

A semente é 42. A chave do hash tem as seis colunas que formam o grão da fato (eleição e turno, município, zona e as três dimensões de perfil). Usei as chaves substitutas no lugar das naturais porque a fato só guarda elas, e elas são determinísticas: cada `sk_*` vem de `row_number()` ordenado pela chave natural, então uma nova construção da Gold sobre a mesma Silver produz os mesmos números. Se a Silver ganhar um município ou uma faixa nova, as chaves depois dele mudam e o sorteio muda junto; nesse caso o recorte precisa ser refeito e recarregado nos dois bancos. Uma zona nula entra no hash como -1 (as cinco chaves estrangeiras nunca são nulas, porque a Gold troca a nula por 0).

Como o hash é uniforme, cada estrato eleição × turno × UF entra com a mesma fração, a menos do erro de sorteio. A decisão de cada linha depende só da semente e da chave dela, nunca da ordem nem do particionamento, e uma fração maior contém a menor. Só funções nativas do Spark entram no cálculo.

As dimensões, `ibge_municipio_ano` e as três agregadas são copiadas da Gold completa, nunca recalculadas sobre a amostra. As agregadas são os números oficiais do painel, e as chaves substitutas só valem para os dados completos. A fato amostrada mantém a coluna `ano` da Gold.

## A fração e a conta

O limite de cada banco é de 500 MB no Supabase e de 512 MB no MongoDB Atlas M0. A regra do projeto é escolher a maior fração, arredondada para baixo a um múltiplo de 0,005, que mantém os dois bancos dentro do limite com dimensões, IBGE, agregadas e índices. O piso é 0,005.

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

A carga da Task 7 com 0,035 parou no meio: o Atlas bloqueou as escritas (`you are over your space quota, using 512 MB of 512 MB`) com 890.000 documentos na coleção, quando o `dataSize` chegou a 512,08 MB. A cota do M0 não olha o tamanho comprimido (`storageSize`), como o piloto supôs: ela olha o tamanho dos dados sem compressão, e o piloto só mediu a parte comprimida. O mais provável é que a cota some também os índices (o `dataSize` mais o `indexSize` na hora do bloqueio dava 537,7 MB, perto de 512 MiB), e por isso todas as contas abaixo usam `dataSize + indexSize`.

Medidas da carga final, com a fração 0,015 e os índices criados DEPOIS da inserção (`mongodb/tamanho.json`):

| Coleção | Documentos | BSON (`dataSize`) | Armazenado (`storageSize`) | Índices |
|---|---|---|---|---|
| `fato_celulas` | 651.387 | 374,95 MB (575 bytes por documento) | 56,85 MB | 30,23 MB (19,39 só do `_id`) |
| `municipios` | 5.571 | 5,54 MB | 2,77 MB | 0,33 MB |
| `agg_uf_eleicao_turno` | 355 | 0,07 MB | 0,07 MB | 0,07 MB |
| `agg_municipio_eleicao_turno` | 56.949 | 23,48 MB | 13,55 MB | 2,74 MB |
| `agg_perfil_eleicao` | 3.045 | 0,89 MB | 0,41 MB | 0,18 MB |
| Banco inteiro | 717.307 | 404,94 MB | 73,65 MB | 33,55 MB |

O banco inteiro ocupa 438,49 MB entre dados e índices sem compressão, 85,6% da cota de 512 MB, e 107,20 MB já comprimidos (`storageSize + indexSize`). Por documento da fato, o BSON tem 575 bytes (o piloto, sem o `_id` de 12 bytes e o cabeçalho, deu 558,7) e o armazenado tem cerca de 134 bytes entre dados e índices. Os 237,6 bytes do piloto eram o pior caso de dois, e não uma medida compacta: a carga real, com os índices depois, ficou bem abaixo disso, mas isso não ajuda quando o limite é o tamanho sem compressão.

### Conta final

Com o tamanho sem compressão, cada documento da fato custa 622 bytes entre dados e índices (374,95 MB e 30,23 MB em 651.387 documentos), e as coleções auxiliares ocupam 33,3 MB. Na fração `f`, o banco tem `622 × 43.404.730 × f + 33,3 MB`:

- Limite de 512 MB do M0: (512 − 33,3) ÷ (622 × 43.404.730) = 0,0177, que arredondado para baixo é 0,015.
- Meta de 400 MB: (400 − 33,3) ÷ (622 × 43.404.730) = 0,0136, que daria 0,010.

A fração é **0,015**: é a maior que cabe na cota de 512 MB com folga (74 MB, 14%). Ela passa da meta de 400 MB (438,49 MB medidos), e a escolha de 0,010 no lugar dela fica anotada como alternativa no relatório da Task 7. O Supabase ficou em 118,09 MB, bem abaixo do limite.

## Resultado do recorte

Com a fração 0,015 o recorte tem 651.387 linhas, ou 1,5007% da fato. O estrato mais raro ainda recebe linhas.

Fração obtida nos 355 estratos eleição × turno × UF (o detalhe está em `reports/recorte_estratos.csv`):

| Estratos | Quantidade | Mínima | Mediana | Máxima |
|---|---|---|---|---|
| Todos | 355 | 0,0120 | 0,0150 | 0,0175 |
| Com 2.000 linhas ou mais na Gold | 353 | 0,0120 | 0,0150 | 0,0175 |
| Com menos de 2.000 linhas | 2 | 0,0128 | 0,0130 | 0,0131 |

Nenhum estrato ficou vazio. O menor tem 1.142 linhas na Gold (2024, 2º turno, Tocantins) e 15 na amostra. Entre os maiores, a fração varia de 0,0120 (2020, 2º turno, Amapá, 25 de 2.075 linhas) a 0,0175 (2014, 1º turno, Amapá, 181 de 10.321).

## Exportação

A exportação roda no contêiner `jupyter` e grava Parquet com compressão zstd em `data/gold/servico/` (a pasta do host). Ela também grava o catálogo `dw.fato_recorte`, com os arquivos em `hdfs:///datalake/gold/fato_recorte`, e um `manifesto.json` com a fração e as linhas de cada tabela. Os arquivos não vão para o git. A exportação foi refeita com 0,015 depois que a carga do Mongo com 0,035 estourou a cota.

| Tabela | Linhas | Tamanho do Parquet |
|---|---|---|
| dim_tempo | 15 | 2,0 KB |
| dim_local | 5.766 | 111,1 KB |
| dim_faixa_etaria | 23 | 2,1 KB |
| dim_escolaridade | 9 | 1,3 KB |
| dim_perfil_demografico | 18 | 1,8 KB |
| ibge_municipio_ano | 38.983 | 733,8 KB |
| fato_recorte | 651.387 | 3,83 MB |
| agg_uf_eleicao_turno | 355 | 11,0 KB |
| agg_municipio_eleicao_turno | 56.949 | 2,42 MB |
| agg_perfil_eleicao | 3.045 | 66,9 KB |

A exportação levou 42,0 segundos de relógio dentro do Spark.

## Carga no Supabase

A carga apaga as tabelas uma a uma (`drop table if exists dw.<tabela> cascade`), recria o esquema, copia os dados com `COPY`, confere que as linhas do Parquet, do lote e do banco são iguais, cria os índices depois e dá `grant select` ao usuário de leitura.

| Etapa | Segundos |
|---|---|
| Apagar e criar as tabelas (`schema.sql`) | 0,5 |
| dim_tempo, dim_escolaridade, dim_perfil_demografico | 0,1 cada |
| dim_faixa_etaria | 0,2 |
| dim_local | 0,2 |
| ibge_municipio_ano | 0,4 |
| fato_recorte | 19,4 |
| agg_uf_eleicao_turno | 0,1 |
| agg_municipio_eleicao_turno | 1,1 |
| agg_perfil_eleicao | 0,2 |
| Índices (`indices.sql`) | 1,9 |
| `grant` e `analyze` | 0,9 |

Tamanho final (`supabase/tamanho.csv`): a `fato_recorte` ocupa 88,47 MB (55,25 de dados e 33,19 de índices, 135,8 bytes por linha, com 7 índices), `agg_municipio_eleicao_turno` 11,86 MB, `ibge_municipio_ano` 4,27 MB, `agg_perfil_eleicao` 0,95 MB, `dim_local` 0,84 MB e as demais tabelas menos de 0,1 MB. O banco inteiro tem 118,09 MB, abaixo dos 380 MB da regra e dos 500 MB do plano.

## Carga no MongoDB Atlas

O código está em `mongodb/` (`documentos.py`, `carga.py`, `pipelines.py`). A carga apaga e recria as cinco coleções, insere em lotes de 5.000 documentos e cria os índices depois da inserção. Tempos da carga final (a inserção da fato é lenta no M0, cerca de 1.000 documentos por segundo): `fato_celulas` 641,6 s, `municipios` 9,6 s, `agg_uf_eleicao_turno` 2,0 s, `agg_municipio_eleicao_turno` 55,1 s, `agg_perfil_eleicao` 4,1 s e os índices 6,2 s no total. As medidas de tamanho estão na seção "A fração e a conta".

## As consultas no Supabase

As dez consultas portadas ficam em `supabase/consultas.sql` e rodam sobre `dw.fato_recorte`. Todas devolvem linhas. Com o usuário de carga e com o somente leitura, que tem um limite de 60 segundos por consulta, todas terminam em menos de 1 segundo na carga de 0,015 (a mais lenta, a C7, leva 0,4 s):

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

A C1 sobre `dw.fato_recorte` (0,015) rodou no Spark e no Supabase. As 14 linhas são iguais: a diferença nas somas de aptos e abstenção é zero e a maior diferença na taxa é zero. A validação completa das dez consultas entre Spark, Supabase e Mongo fica para a Task 8.

A taxa da amostra contra a taxa da Gold completa (`dw.agg_uf_eleicao_turno`, sem o exterior), em pontos percentuais:

| Eleição e turno | Amostra | Gold completa | Erro (pp) |
|---|---|---|---|
| 2012, 1º | 16,580% | 16,411% | +0,169 |
| 2012, 2º | 18,824% | 19,114% | −0,290 |
| 2014, 1º | 19,020% | 19,293% | −0,273 |
| 2014, 2º | 21,065% | 21,001% | +0,064 |
| 2016, 1º | 17,539% | 17,580% | −0,041 |
| 2016, 2º | 20,806% | 21,384% | −0,578 |
| 2018, 1º | 20,130% | 20,193% | −0,063 |
| 2018, 2º | 21,336% | 21,164% | +0,172 |
| 2020, 1º | 23,110% | 23,149% | −0,039 |
| 2020, 2º | 29,862% | 29,531% | +0,330 |
| 2022, 1º | 20,913% | 20,788% | +0,125 |
| 2022, 2º | 20,543% | 20,418% | +0,126 |
| 2024, 1º | 21,520% | 21,677% | −0,157 |
| 2024, 2º | 30,372% | 29,259% | +1,112 |

O erro absoluto médio é de 0,253 ponto percentual e o máximo, de 1,112 (2024, 2º turno, uma eleição pequena). Nos 1º turnos, que têm mais linhas, o erro fica abaixo de 0,28 ponto. Com a fração de 0,035 o erro médio era de 0,150 e o máximo, de 0,616; a redução para 0,015 custou precisão. Por isso o painel mostra as taxas oficiais pelas agregadas, calculadas sobre a base completa, e usa a fato amostrada nos filtros finos.

## Leitura somente com o usuário do painel

Com `SUPABASE_DB_URL_LEITURA`, o `select` funciona em `dim_tempo`, `dim_local`, `fato_recorte` e `agg_uf_eleicao_turno`, e `insert`, `update`, `delete` e `create table` são recusados. O usuário abre transações somente leitura por padrão; pedindo uma transação de escrita, o `insert` também é recusado, agora por falta de privilégio (`InsufficientPrivilege`). O teste é `scripts/testar_conexoes.py`.

## Leitura somente com o usuário do painel no MongoDB

Com `MONGODB_URI_LEITURA`, o `find` funciona em `fato_celulas`, `municipios` e `agg_uf_eleicao_turno`, e o `aggregate` roda sobre a fato. `insert`, `update`, `delete`, `create_index`, `drop` e `create_collection` são recusados (`user is not allowed to do action`, código 8000), e nenhum documento intruso ficou no banco. O teste é `scripts/testar_conexoes.py`.
