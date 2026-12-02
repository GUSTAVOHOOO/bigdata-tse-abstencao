-- Índices da camada de serviço, criados DEPOIS da carga (`supabase/carga.py`). As chaves primárias das
-- dimensões, de `ibge_municipio_ano` e das agregadas já vêm do `schema.sql`.

-- Uma por chave estrangeira da fato (junção com cada dimensão)
create index fato_recorte_sk_tempo_idx           on dw.fato_recorte (sk_tempo);
create index fato_recorte_sk_local_idx           on dw.fato_recorte (sk_local);
create index fato_recorte_sk_faixa_etaria_idx    on dw.fato_recorte (sk_faixa_etaria);
create index fato_recorte_sk_escolaridade_idx    on dw.fato_recorte (sk_escolaridade);
create index fato_recorte_sk_perfil_idx          on dw.fato_recorte (sk_perfil);

-- Eleição × município (série de um município, consulta C7)
create index fato_recorte_tempo_local_idx        on dw.fato_recorte (sk_tempo, sk_local);

-- Filtro de ano do painel
create index fato_recorte_ano_idx                on dw.fato_recorte (ano);

-- Filtros de ano, turno e UF nas agregadas: não precisam de índice extra. As chaves primárias de
-- `agg_uf_eleicao_turno` e `agg_municipio_eleicao_turno` começam em (ano, nr_turno, sg_uf), e a de
-- `agg_perfil_eleicao` começa em (ano, nr_turno), então já servem esses filtros.
