# Recorte da camada de serviço por amostra estratificada

Os planos gratuitos limitam o banco a 500 MB no Supabase e a 512 MB (dados mais índices) no MongoDB Atlas M0, com meta de cerca de 400 MB em cada um. A fato completa (de 50 a 54 milhões de células de perfil, 2012–2024) não cabe. Uma única eleição já tem perto de 10 milhões de células, e um documento desnormalizado ocupa várias vezes o espaço de uma linha relacional. Por isso, nenhum recorte só por tempo ou só por região cabe sem deixar o painel sem série histórica ou sem mapa.

A decisão: carregar nos dois bancos a **mesma amostra estratificada** da fato, com estratos eleição × turno × UF, fração fixa e semente fixa. A fração exata é definida depois de medir o tamanho real de uma linha no Postgres e de um documento no Mongo, de modo que o banco mais restrito fique abaixo de cerca de 400 MB. As dimensões e as tabelas agregadas, calculadas sobre a base completa, vão inteiras para os dois bancos. Os indicadores "oficiais" do painel (mapa, `st.metric`, séries) vêm das agregadas. A fato amostrada atende os filtros finos, a validação cruzada entre bancos e os benchmarks E9–E11.

## Alternativas consideradas

- **Recorte geográfico** (uma ou duas UFs com a série inteira): perde o mapa nacional e a comparação entre UFs, que estão no centro das perguntas 4 e 5.
- **Recorte temporal** (a eleição mais recente): nem 2024 sozinha cabe. Além disso, perde a série 2012–2024, que justifica a base ampliada.

## Consequências

- As taxas calculadas sobre a fato amostrada são estimativas. Elas batem entre o Supabase e o Mongo (mesma amostra), mas não batem exatamente com a Gold completa. O relatório (seção 6 e Limitações) precisa dizer isso, com a fração usada e o erro observado contra as agregadas.
- Na validação, Spark SQL × Supabase × Mongo é feita sobre a mesma amostra, aplicada também no Spark.
