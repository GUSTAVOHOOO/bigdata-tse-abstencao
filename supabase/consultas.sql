-- As dez consultas C1–C10 portadas do Spark SQL (`warehouse/consultas.sql`) para o PostgreSQL do Supabase.
-- Rodam sobre dw.fato_recorte (a amostra estratificada), as dimensões e as tabelas de dw. Mesma semântica
-- da Gold: toda taxa é Σ qt_abstencao / Σ qt_aptos dentro de um turno (nenhuma soma entre turnos, nenhuma
-- média de taxas); o eleitorado do exterior (l.exterior = FALSE) e o membro "não informado" de dim_local
-- (l.sk_local <> 0) ficam fora de toda taxa; a C7 só enxerga os municípios de dw.ibge_municipio_ano.
-- As somas são convertidas para bigint (sem estouro de inteiro) e `1.0 *` força a divisão decimal.
-- Como a fato é uma amostra, os totais são estimativas; os números oficiais vêm das agregadas.

-- C1 Taxa de abstenção por eleição e turno, 2012–2024
-- Regra comum às dez consultas: a taxa é Σ qt_abstencao / Σ qt_aptos dentro de um turno. Os aptos se
-- repetem entre o 1º e o 2º turno, então nenhuma consulta soma turnos nem tira média de taxas.
SELECT t.ano,
       t.nr_turno,
       t.tipo_eleicao,
       SUM(f.qt_aptos)::bigint AS qt_aptos,
       SUM(f.qt_abstencao)::bigint AS qt_abstencao,
       ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
FROM dw.fato_recorte f
JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_local l ON f.sk_local = l.sk_local
WHERE l.exterior = FALSE
  AND l.sk_local <> 0
GROUP BY t.ano, t.nr_turno, t.tipo_eleicao
ORDER BY t.ano, t.nr_turno;

-- C2 Eleições gerais × municipais ao longo do tempo (1º turno), com a variação sobre a eleição anterior do mesmo tipo
WITH por_tipo AS (
    SELECT t.tipo_eleicao,
           t.ano,
           t.nr_turno,
           SUM(f.qt_aptos)::bigint AS qt_aptos,
           SUM(f.qt_abstencao)::bigint AS qt_abstencao,
           ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
    FROM dw.fato_recorte f
    JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_local l ON f.sk_local = l.sk_local
    WHERE t.nr_turno = 1
      AND l.exterior = FALSE
      AND l.sk_local <> 0
    GROUP BY t.tipo_eleicao, t.ano, t.nr_turno
)
SELECT tipo_eleicao,
       ano,
       nr_turno,
       qt_aptos,
       qt_abstencao,
       taxa_abstencao,
       ROUND(100 * (taxa_abstencao - LAG(taxa_abstencao) OVER (PARTITION BY tipo_eleicao ORDER BY ano)), 2)
           AS variacao_pp_eleicao_anterior
FROM por_tipo
ORDER BY tipo_eleicao, ano;

-- C3 Faixa etária e peso do voto facultativo (1º turno)
-- peso_facultativo_aptos: parcela dos aptos da faixa com voto facultativo (16–17, 70+ e analfabetos).
-- peso_facultativo_abstencoes: parcela das abstenções da faixa que vem de eleitores com voto facultativo.
SELECT t.ano,
       t.nr_turno,
       fe.faixa_etaria_agrupada,
       SUM(f.qt_aptos)::bigint AS qt_aptos,
       SUM(f.qt_abstencao)::bigint AS qt_abstencao,
       ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao,
       ROUND(1.0 * SUM(CASE WHEN f.voto_facultativo THEN f.qt_aptos ELSE 0 END)
             / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS peso_facultativo_aptos,
       ROUND(1.0 * SUM(CASE WHEN f.voto_facultativo THEN f.qt_abstencao ELSE 0 END)
             / NULLIF(SUM(f.qt_abstencao)::bigint, 0), 6) AS peso_facultativo_abstencoes
FROM dw.fato_recorte f
JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_local l ON f.sk_local = l.sk_local
JOIN dw.dim_faixa_etaria fe ON f.sk_faixa_etaria = fe.sk_faixa_etaria
WHERE t.nr_turno = 1
  AND l.exterior = FALSE
  AND l.sk_local <> 0
GROUP BY t.ano, t.nr_turno, fe.faixa_etaria_agrupada
ORDER BY t.ano, fe.faixa_etaria_agrupada;

-- C4 Gradiente de escolaridade por eleição (1º turno)
SELECT t.ano,
       t.nr_turno,
       es.cd_grau_escolaridade,
       es.ds_grau_escolaridade,
       SUM(f.qt_aptos)::bigint AS qt_aptos,
       SUM(f.qt_abstencao)::bigint AS qt_abstencao,
       ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
FROM dw.fato_recorte f
JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_local l ON f.sk_local = l.sk_local
JOIN dw.dim_escolaridade es ON f.sk_escolaridade = es.sk_escolaridade
WHERE t.nr_turno = 1
  AND l.exterior = FALSE
  AND l.sk_local <> 0
GROUP BY t.ano, t.nr_turno, es.cd_grau_escolaridade, es.ds_grau_escolaridade
ORDER BY t.ano, es.cd_grau_escolaridade;

-- C5 Ranking das UFs por eleição e turno (função de janela RANK, 1 = maior abstenção)
WITH por_uf AS (
    SELECT t.ano,
           t.nr_turno,
           l.sg_uf,
           SUM(f.qt_aptos)::bigint AS qt_aptos,
           SUM(f.qt_abstencao)::bigint AS qt_abstencao,
           ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
    FROM dw.fato_recorte f
    JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_local l ON f.sk_local = l.sk_local
    WHERE l.exterior = FALSE
      AND l.sk_local <> 0
    GROUP BY t.ano, t.nr_turno, l.sg_uf
)
SELECT ano,
       nr_turno,
       RANK() OVER (PARTITION BY ano, nr_turno ORDER BY taxa_abstencao DESC) AS posicao,
       sg_uf,
       qt_aptos,
       qt_abstencao,
       taxa_abstencao
FROM por_uf
WHERE taxa_abstencao IS NOT NULL
ORDER BY ano, nr_turno, posicao, sg_uf;

-- C6 Região × eleição: a taxa de cada região e a distância para o país (2020 destoa?)
WITH por_regiao AS (
    SELECT t.ano,
           t.nr_turno,
           l.nm_regiao,
           SUM(f.qt_aptos)::bigint AS qt_aptos,
           SUM(f.qt_abstencao)::bigint AS qt_abstencao,
           ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
    FROM dw.fato_recorte f
    JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_local l ON f.sk_local = l.sk_local
    WHERE l.exterior = FALSE
      AND l.sk_local <> 0
    GROUP BY t.ano, t.nr_turno, l.nm_regiao
),
nacional AS (
    SELECT t.ano,
           t.nr_turno,
           ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
    FROM dw.fato_recorte f
    JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_local l ON f.sk_local = l.sk_local
    WHERE l.exterior = FALSE
      AND l.sk_local <> 0
    GROUP BY t.ano, t.nr_turno
)
SELECT r.ano,
       r.nr_turno,
       r.nm_regiao,
       r.qt_aptos,
       r.qt_abstencao,
       r.taxa_abstencao,
       n.taxa_abstencao AS taxa_nacional,
       ROUND(100 * (r.taxa_abstencao - n.taxa_abstencao), 2) AS dif_pp_nacional
FROM por_regiao r
JOIN nacional n ON r.ano = n.ano AND r.nr_turno = n.nr_turno
ORDER BY r.ano, r.nr_turno, r.nm_regiao;

-- C7 Taxa por quintil de população e de PIB per capita (NTILE(5) sobre ibge_municipio_ano; 1 = menor)
-- Mesmo resultado da versão do Spark, mas a fato é somada antes por eleição, turno e município (um
-- registro por município) e só então entra na junção com os quintis. No Postgres, juntar os 1,5 milhão
-- de linhas da fato direto com os quintis dava um laço aninhado com 39 milhões de linhas descartadas
-- (14 s); assim o plano é um hash join sobre poucas dezenas de milhares de linhas. Cada município tem
-- uma linha por eleição e turno, então COUNT(*) é o número de municípios do quintil.
WITH quintil_pop AS (
    SELECT sk_local,
           ano,
           NTILE(5) OVER (PARTITION BY ano ORDER BY populacao, sk_local) AS quintil
    FROM dw.ibge_municipio_ano
    WHERE populacao IS NOT NULL
      AND populacao > 0
),
quintil_pib AS (
    SELECT sk_local,
           ano,
           NTILE(5) OVER (PARTITION BY ano ORDER BY pib_per_capita, sk_local) AS quintil
    FROM dw.ibge_municipio_ano
    WHERE pib_per_capita IS NOT NULL
),
classes AS (
    SELECT 'populacao' AS criterio, sk_local, ano, quintil FROM quintil_pop
    UNION ALL
    SELECT 'pib_per_capita' AS criterio, sk_local, ano, quintil FROM quintil_pib
),
por_municipio AS (
    SELECT t.ano,
           t.nr_turno,
           f.sk_local,
           SUM(f.qt_aptos)::bigint AS qt_aptos,
           SUM(f.qt_abstencao)::bigint AS qt_abstencao
    FROM dw.fato_recorte f
    JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
    GROUP BY t.ano, t.nr_turno, f.sk_local
)
SELECT c.criterio,
       m.ano,
       m.nr_turno,
       c.quintil,
       COUNT(*) AS municipios,
       SUM(m.qt_aptos)::bigint AS qt_aptos,
       SUM(m.qt_abstencao)::bigint AS qt_abstencao,
       ROUND(1.0 * SUM(m.qt_abstencao)::bigint / NULLIF(SUM(m.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
FROM por_municipio m
JOIN classes c ON m.sk_local = c.sk_local AND m.ano = c.ano
GROUP BY c.criterio, m.ano, m.nr_turno, c.quintil
ORDER BY c.criterio, m.ano, m.nr_turno, c.quintil;

-- C8 Os 10 municípios com maior taxa de abstenção em cada eleição e turno
WITH por_municipio AS (
    SELECT t.ano,
           t.nr_turno,
           l.sk_local,
           l.sg_uf,
           l.nm_municipio,
           SUM(f.qt_aptos)::bigint AS qt_aptos,
           SUM(f.qt_abstencao)::bigint AS qt_abstencao,
           ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
    FROM dw.fato_recorte f
    JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_local l ON f.sk_local = l.sk_local
    WHERE l.exterior = FALSE
      AND l.sk_local <> 0
    GROUP BY t.ano, t.nr_turno, l.sk_local, l.sg_uf, l.nm_municipio
),
ordenado AS (
    SELECT ano,
           nr_turno,
           ROW_NUMBER() OVER (PARTITION BY ano, nr_turno ORDER BY taxa_abstencao DESC, sk_local) AS posicao,
           sg_uf,
           nm_municipio,
           qt_aptos,
           qt_abstencao,
           taxa_abstencao
    FROM por_municipio
    WHERE taxa_abstencao IS NOT NULL
)
SELECT ano, nr_turno, posicao, sg_uf, nm_municipio, qt_aptos, qt_abstencao, taxa_abstencao
FROM ordenado
WHERE posicao <= 10
ORDER BY ano, nr_turno, posicao;

-- C9 Variação da abstenção do 1º para o 2º turno, por UF, nos municípios que tiveram 2º turno (mesmo conjunto nos dois turnos)
WITH por_turno AS (
    SELECT t.ano,
           t.nr_turno,
           l.sg_uf,
           SUM(f.qt_aptos)::bigint AS qt_aptos,
           SUM(f.qt_abstencao)::bigint AS qt_abstencao,
           ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
    FROM dw.fato_recorte f
    JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_local l ON f.sk_local = l.sk_local
    WHERE f.tem_2o_turno = TRUE
      AND l.exterior = FALSE
      AND l.sk_local <> 0
      AND t.nr_turno IN (1, 2)
    GROUP BY t.ano, t.nr_turno, l.sg_uf
)
SELECT p1.ano,
       p1.sg_uf,
       p1.qt_aptos AS qt_aptos_1o_turno,
       p2.qt_aptos AS qt_aptos_2o_turno,
       p1.taxa_abstencao AS taxa_1o_turno,
       p2.taxa_abstencao AS taxa_2o_turno,
       ROUND(100 * (p2.taxa_abstencao - p1.taxa_abstencao), 2) AS variacao_pp
FROM por_turno p1
JOIN por_turno p2 ON p1.ano = p2.ano AND p1.sg_uf = p2.sg_uf
WHERE p1.nr_turno = 1
  AND p2.nr_turno = 2
ORDER BY p1.ano, p1.sg_uf;

-- C10 Variação entre eleições do mesmo tipo, por UF (função de janela LAG, 1º turno)
WITH por_uf AS (
    SELECT t.tipo_eleicao,
           t.ano,
           t.nr_turno,
           l.sg_uf,
           SUM(f.qt_aptos)::bigint AS qt_aptos,
           SUM(f.qt_abstencao)::bigint AS qt_abstencao,
           ROUND(1.0 * SUM(f.qt_abstencao)::bigint / NULLIF(SUM(f.qt_aptos)::bigint, 0), 6) AS taxa_abstencao
    FROM dw.fato_recorte f
    JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_local l ON f.sk_local = l.sk_local
    WHERE t.nr_turno = 1
      AND l.exterior = FALSE
      AND l.sk_local <> 0
    GROUP BY t.tipo_eleicao, t.ano, t.nr_turno, l.sg_uf
)
SELECT tipo_eleicao,
       sg_uf,
       ano,
       nr_turno,
       qt_aptos,
       qt_abstencao,
       taxa_abstencao,
       LAG(ano) OVER (PARTITION BY tipo_eleicao, sg_uf ORDER BY ano) AS ano_anterior,
       LAG(taxa_abstencao) OVER (PARTITION BY tipo_eleicao, sg_uf ORDER BY ano) AS taxa_anterior,
       ROUND(100 * (taxa_abstencao - LAG(taxa_abstencao) OVER (PARTITION BY tipo_eleicao, sg_uf ORDER BY ano)), 2)
           AS variacao_pp
FROM por_uf
ORDER BY tipo_eleicao, sg_uf, ano;
