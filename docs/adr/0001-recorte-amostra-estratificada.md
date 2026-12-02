# Recorte da camada de serviço por amostra estratificada

Os planos gratuitos limitam o banco a 500 MB no Supabase e a 512 MB (dados mais índices) no MongoDB Atlas M0, com meta de cerca de 400 MB em cada um. A fato completa (de 50 a 54 milhões de células de perfil, 2012–2024) não cabe. Uma única eleição já tem perto de 10 milhões de células, e um documento desnormalizado ocupa várias vezes o espaço de uma linha relacional. Por isso, nenhum recorte só por tempo ou só por região cabe sem deixar o painel sem série histórica ou sem mapa.

A decisão: carregar nos dois bancos a **mesma amostra estratificada** da fato, com estratos eleição × turno × UF, fração fixa e semente fixa. A fração exata é definida depois de medir o tamanho real de uma linha no Postgres e de um documento no Mongo, de modo que o banco mais restrito fique abaixo de cerca de 400 MB. As dimensões e as tabelas agregadas, calculadas sobre a base completa, vão inteiras para os dois bancos. Os indicadores "oficiais" do painel (mapa, `st.metric`, séries) vêm das agregadas. A fato amostrada atende os filtros finos, a validação cruzada entre bancos e os benchmarks E9–E11.

## Alternativas consideradas

- **Recorte geográfico** (uma ou duas UFs com a série inteira): perde o mapa nacional e a comparação entre UFs, que estão no centro das perguntas 4 e 5.
- **Recorte temporal** (a eleição mais recente): nem 2024 sozinha cabe. Além disso, perde a série 2012–2024, que justifica a base ampliada.

## Consequências

- As taxas calculadas sobre a fato amostrada são estimativas. Elas batem entre o Supabase e o Mongo (mesma amostra), mas não batem exatamente com a Gold completa. O relatório (seção 6 e Limitações) precisa dizer isso, com a fração usada e o erro observado contra as agregadas.
- Na validação, Spark SQL × Supabase × Mongo é feita sobre a mesma amostra, aplicada também no Spark.

## Fração escolhida

A fração é 0,015: o recorte tem 651.387 das 43.404.730 células da fato (1,5007%), sorteadas com a semente 42. O sorteio mantém a linha quando `pmod(xxhash64(42, sk_tempo, sk_local, nr_zona, sk_faixa_etaria, sk_escolaridade, sk_perfil), 1.000.000) < fração × 1.000.000`. Os 355 estratos eleição × turno × UF ficaram com frações entre 0,0120 e 0,0175 (mediana 0,0150), e nenhum ficou vazio.

A regra foi escolher a maior fração, arredondada para baixo a um múltiplo de 0,005, que cabe nos dois bancos com dimensões, IBGE, agregadas e índices. A primeira conta, feita na Task 6 com um piloto, deu 0,035. A carga real no MongoDB Atlas na Task 7 mostrou que a conta estava errada, e a fração caiu para 0,015. O caminho foi este (`reports/recorte.md` tem o detalhe):

- Piloto da Task 6: o Supabase ocupou 140,9 bytes por linha com todos os índices (0,055 de fração). No Mongo, 10.000 documentos com os índices criados ANTES da inserção ocuparam 237,6 bytes entre dados e índices comprimidos (`collStats`: `storageSize` mais `totalIndexSize`), e a conta dava 0,035. Essa medida era a de um piloto pequeno com índices criados antes, e não de uma carga compacta.
- Carga real com 0,035: o Atlas M0 bloqueou as escritas (`over your space quota`) com 890.000 documentos, quando o `dataSize` chegou a 512 MB. A cota do M0 conta o tamanho SEM compressão (e, ao que tudo indica, os índices também). O documento da fato tem 575 bytes de BSON, e o piloto só tinha olhado a parte comprimida.
- Conta final, com `dataSize + indexSize` medidos na carga de 0,015: 622 bytes por documento da fato e 33,3 MB nas coleções auxiliares. O limite de 512 MB dá 0,0177 (0,015 arredondado) e a meta de 400 MB daria 0,0136 (0,010).

A fração vale 0,015 nos dois bancos, porque o Supabase e o Mongo precisam ter a mesma amostra. O Mongo ficou com 438,49 MB entre dados e índices sem compressão (85,6% da cota de 512 MB; 404,94 MB de dados, 33,55 MB de índices e 107,20 MB depois da compressão), um pouco acima da meta de 400 MB e com folga de 74 MB sobre a cota. O Supabase ficou com 118,09 MB.

A semente e a chave do hash são fixas e usam as chaves substitutas, que a Gold gera por `row_number()` na ordem da chave natural. A mesma Silver dá o mesmo recorte. Se a Silver ganhar um município ou uma faixa nova, as chaves mudam e o recorte precisa ser refeito nos dois bancos.

Contra a Gold completa, a taxa de abstenção da amostra errou 0,253 ponto percentual em média nas 14 combinações de eleição e turno, e 1,112 no pior caso (2024, 2º turno). Com 0,035 eram 0,150 e 0,616. A C1 sobre o recorte deu o mesmo resultado no Spark e no Supabase, e as dez consultas deram o mesmo resultado no Mongo e no Supabase.
