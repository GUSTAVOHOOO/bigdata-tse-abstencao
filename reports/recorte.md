# Recorte estratificado e carga no Supabase

Este relatório descreve como a fato da Gold foi reduzida para caber nos bancos gratuitos, qual fração foi escolhida e quanto a carga ocupou no Supabase. O raciocínio geral está no ADR 0001 (`docs/adr/0001-recorte-amostra-estratificada.md`). O código está em `warehouse/recorte.py` (sorteio e exportação) e `supabase/carga.py` (carga).

## Método

A Gold completa tem 43.404.730 células de perfil na fato. O recorte mantém uma linha quando

`pmod(xxhash64(42, sk_tempo, sk_local, nr_zona, sk_faixa_etaria, sk_escolaridade, sk_perfil), 1.000.000) < fração × 1.000.000`

A semente é 42. A chave do hash tem as seis colunas que formam o grão da fato (eleição e turno, município, zona e as três dimensões de perfil). Usei as chaves substitutas no lugar das naturais porque a fato só guarda elas, e elas são determinísticas: cada `sk_*` vem de `row_number()` ordenado pela chave natural, então uma nova construção da Gold sobre a mesma Silver produz os mesmos números. Se a Silver ganhar um município ou uma faixa nova, as chaves depois dele mudam e o sorteio muda junto; nesse caso o recorte precisa ser refeito e recarregado nos dois bancos. Uma zona nula entra no hash como -1 (as cinco chaves estrangeiras nunca são nulas, porque a Gold troca a nula por 0).

Como o hash é uniforme, cada estrato eleição × turno × UF entra com a mesma fração, a menos do erro de sorteio. A decisão de cada linha depende só da semente e da chave dela, nunca da ordem nem do particionamento, e uma fração maior contém a menor. Só funções nativas do Spark entram no cálculo.

As dimensões, `ibge_municipio_ano` e as três agregadas são copiadas da Gold completa, nunca recalculadas sobre a amostra. As agregadas são os números oficiais do painel, e as chaves substitutas só valem para os dados completos. A fato amostrada mantém a coluna `ano` da Gold.

## A fração e a conta

O limite de cada banco é de 500 MB no Supabase e de 512 MB no MongoDB Atlas M0. A regra do projeto é escolher a maior fração, arredondada para baixo a um múltiplo de 0,005, que mantém os dois bancos abaixo de 380 MB com dimensões, IBGE, agregadas e índices, contando o que já ocupa o banco. O piso é 0,005.

### Medidas do piloto

O piloto usou a fração 0,005 (217.107 linhas), carregada de verdade no Supabase.

| Medida | Valor |
|---|---|
| Banco do Supabase antes da carga (`pg_database_size`) | 11,10 MB |
| `fato_recorte` com 8 índices e 217.107 linhas | 30,60 MB, ou 140,9 bytes por linha (85,4 de dados e 55,4 de índices) |
| Banco inteiro depois da carga piloto | 59,95 MB |
| Parte que não depende da fração (banco vazio, dimensões, IBGE, agregadas) | 29,35 MB |

No Mongo, o código da carga é da Task 7 e ainda não existe. Montei 10.000 documentos da fato no formato exato da Task 7, medi o BSON com `bson.encode` e inseri os mesmos documentos numa coleção de rascunho `_piloto` (apagada no fim) com os três índices. Como o M0 conta o tamanho comprimido do WiredTiger, a medida usada é `collStats`: `storageSize` mais `totalIndexSize`, dividida pelo número de documentos. O script é `scripts/piloto_tamanho_mongo.py`.

| Piloto no Atlas | Documentos | BSON cru por documento | Armazenado por documento |
|---|---|---|---|
| Índices criados antes da inserção | 10.000 | 558,7 bytes | 237,6 bytes (127,0 de dados e 110,6 de índices) |
| Índices criados antes da inserção | 50.000 | 558,6 bytes | 317,1 bytes (143,9 de dados e 173,3 de índices) |
| Índices criados depois da inserção | 50.000 | 558,6 bytes | 219,8 bytes (156,3 de dados e 63,5 de índices) |

A diferença está nos índices. Quando eles são criados antes e os documentos entram em ordem aleatória, as páginas dos índices ficam pela metade e o espaço por documento cresce com o volume. Criar os índices depois de inserir tudo, como no Postgres, deixa o índice compacto. Usei 237,6 bytes por documento, a maior das duas medidas feitas com índices construídos de forma compacta, e a Task 7 deve criar os índices depois da carga. Com os índices criados antes, o custo sobe para cerca de 317 bytes por documento, o que levaria o Mongo a uns 497 MB na fração 0,035 e estouraria a meta de 400 MB.

As quatro coleções auxiliares também contam. Medi o BSON cru: `municipios` (um documento por município, com o IBGE por ano dentro) tem 6,28 MB, `agg_uf_eleicao_turno` tem 0,06 MB, `agg_municipio_eleicao_turno` tem 22,51 MB e `agg_perfil_eleicao` tem 0,84 MB, num total de 29,70 MB. Com uma razão de armazenamento de 0,40 (a da fato foi de 0,23 a 0,28, e usei um valor mais alto porque as agregadas têm muitos números) dá 11,9 MB, mais cerca de 2,8 MB do índice `_id` (42 bytes por documento nos 66.115 documentos). Arredondo o conjunto para 15 MB.

### Conta por banco

Supabase: (380 − 29,35) MB ÷ (140,9 bytes × 43.404.730 linhas) = 350,65 ÷ 6.115,6 = 0,0573, que arredondado para baixo é 0,055.

MongoDB: (380 − 15) MB ÷ (237,6 bytes × 43.404.730 linhas) = 365 ÷ 10.312,9 = 0,03539, que arredondado para baixo é 0,035.

O Mongo é o banco mais restrito, então a fração escolhida é 0,035. Com ela, o Mongo deve ficar em 1.519.512 × 237,6 bytes + 15 MB = 376 MB, uma folga de 4 MB sobre os 380 MB. A estimativa tem incerteza maior que isso. Se a medição real da Task 7 passar de 400 MB, a regra do projeto manda reduzir a fração (para 0,030) e recarregar os dois bancos.

## Resultado do recorte

Com a fração 0,035 o recorte tem 1.519.512 linhas, ou 3,5008% da fato. O estrato mais raro ainda recebe linhas.

Fração obtida nos 355 estratos eleição × turno × UF (o detalhe está em `reports/recorte_estratos.csv`):

| Estratos | Quantidade | Mínima | Mediana | Máxima |
|---|---|---|---|---|
| Todos | 355 | 0,0289 | 0,0350 | 0,0401 |
| Com 2.000 linhas ou mais na Gold | 353 | 0,0304 | 0,0350 | 0,0401 |
| Com menos de 2.000 linhas | 2 | 0,0289 | 0,0296 | 0,0303 |

Nenhum estrato ficou vazio. O menor tem 1.142 linhas na Gold (2024, 2º turno, Tocantins) e 33 na amostra. Entre os maiores, a fração varia de 0,0304 (2024, 2º turno, Rio de Janeiro, 205 de 6.754 linhas) a 0,0401 (2016, 2º turno, Alagoas, 205 de 5.115).

## Exportação

A exportação roda no contêiner `jupyter` e grava Parquet com compressão zstd em `data/gold/servico/` (a pasta do host). Ela também grava o catálogo `dw.fato_recorte`, com os arquivos em `hdfs:///datalake/gold/fato_recorte`, e um `manifesto.json` com a fração e as linhas de cada tabela. Os arquivos não vão para o git.

| Tabela | Linhas | Tamanho do Parquet |
|---|---|---|
| dim_tempo | 15 | 2,1 KB |
| dim_local | 5.766 | 113,8 KB |
| dim_faixa_etaria | 23 | 2,1 KB |
| dim_escolaridade | 9 | 1,3 KB |
| dim_perfil_demografico | 18 | 1,8 KB |
| ibge_municipio_ano | 38.983 | 751,4 KB |
| fato_recorte | 1.519.512 | 8,87 MB |
| agg_uf_eleicao_turno | 355 | 11,2 KB |
| agg_municipio_eleicao_turno | 56.949 | 2,54 MB |
| agg_perfil_eleicao | 3.045 | 68,5 KB |

A exportação levou 50,4 segundos de relógio dentro do Spark (cerca de 73 segundos com a subida da sessão).

## Carga no Supabase

A carga apaga as tabelas uma a uma (`drop table if exists dw.<tabela> cascade`), recria o esquema, copia os dados com `COPY`, confere que as linhas do Parquet, do lote e do banco são iguais, cria os índices depois e dá `grant select` ao usuário de leitura.

| Etapa | Segundos |
|---|---|
| Apagar e criar as tabelas (`schema.sql`) | 0,4 |
| dim_tempo, dim_faixa_etaria, dim_escolaridade, dim_perfil_demografico | 0,1 cada |
| dim_local | 0,2 |
| ibge_municipio_ano | 0,4 |
| fato_recorte | 46,8 |
| agg_uf_eleicao_turno | 0,1 |
| agg_municipio_eleicao_turno | 1,5 |
| agg_perfil_eleicao | 0,2 |
| Índices (`indices.sql`) | 16,8 |
| `grant` e `analyze` | 1,5 |

Tamanho final (`supabase/tamanho.csv`): a `fato_recorte` ocupa 203,98 MB (128,65 de dados e 75,28 de índices, 134,2 bytes por linha), `agg_municipio_eleicao_turno` 11,86 MB, `ibge_municipio_ano` 4,28 MB, `agg_perfil_eleicao` 0,95 MB, `dim_local` 0,84 MB e as demais tabelas menos de 0,1 MB. O banco inteiro tem 233,55 MB, abaixo dos 380 MB da regra e dos 500 MB do plano. A estimativa feita antes da carga era de 243,5 MB.

## As consultas no Supabase

As dez consultas portadas ficam em `supabase/consultas.sql` e rodam sobre `dw.fato_recorte`. Todas devolvem linhas. Com o usuário de carga e com o somente leitura, que tem um limite de 60 segundos por consulta, todas terminam em menos de 2 segundos:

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

A C7 precisou de uma reescrita. A versão copiada do Spark juntava as 1,5 milhão de linhas da fato com os quintis e o Postgres escolhia um laço aninhado que descartava 39 milhões de linhas (14,5 segundos). A versão do Supabase soma a fato por eleição, turno e município antes de juntar com os quintis. O resultado é idêntico (conferi as 118 linhas contra a versão original) e o tempo cai para 0,7 segundo.

Os planos de C1, C5 e C7 estão em `supabase/explain/`. As três consultas fazem uma leitura sequencial paralela da fato (a consulta usa quase todas as linhas, então um índice não ajudaria) e juntam as dimensões por hash.

## Conferência com o Spark e erro da amostra

A C1 sobre `dw.fato_recorte` rodou no Spark e no Supabase. As 14 linhas são iguais: a diferença nas somas de aptos e abstenção é zero e a maior diferença na taxa é zero. A validação completa das dez consultas entre Spark, Supabase e Mongo fica para a Task 8.

A taxa da amostra contra a taxa da Gold completa (`dw.agg_uf_eleicao_turno`, sem o exterior), em pontos percentuais:

| Eleição e turno | Amostra | Gold completa | Erro (pp) |
|---|---|---|---|
| 2012, 1º | 16,508% | 16,411% | +0,098 |
| 2012, 2º | 18,972% | 19,114% | −0,142 |
| 2014, 1º | 19,183% | 19,293% | −0,110 |
| 2014, 2º | 21,117% | 21,001% | +0,116 |
| 2016, 1º | 17,522% | 17,580% | −0,058 |
| 2016, 2º | 20,947% | 21,384% | −0,437 |
| 2018, 1º | 20,258% | 20,193% | +0,064 |
| 2018, 2º | 21,237% | 21,164% | +0,073 |
| 2020, 1º | 23,150% | 23,149% | +0,001 |
| 2020, 2º | 29,798% | 29,531% | +0,267 |
| 2022, 1º | 20,829% | 20,788% | +0,040 |
| 2022, 2º | 20,458% | 20,418% | +0,040 |
| 2024, 1º | 21,637% | 21,677% | −0,040 |
| 2024, 2º | 29,875% | 29,259% | +0,616 |

O erro absoluto médio é de 0,150 ponto percentual e o máximo, de 0,616 (2024, 2º turno, uma eleição pequena). Nos 1º turnos, que têm mais linhas, o erro fica abaixo de 0,11 ponto. Por isso o painel mostra as taxas oficiais pelas agregadas, calculadas sobre a base completa, e usa a fato amostrada nos filtros finos.

## Leitura somente com o usuário do painel

Com `SUPABASE_DB_URL_LEITURA`, o `select` funciona em `dim_tempo`, `dim_local`, `fato_recorte` e `agg_uf_eleicao_turno`, e `insert`, `update`, `delete` e `create table` são recusados. O usuário abre transações somente leitura por padrão; pedindo uma transação de escrita, o `insert` também é recusado, agora por falta de privilégio (`InsufficientPrivilege`). O teste é `scripts/testar_conexoes.py`.
