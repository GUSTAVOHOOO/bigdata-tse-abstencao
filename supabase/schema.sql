-- Esquema `dw` da camada de serviço no Supabase (PostgreSQL 17): as dimensões e as agregadas da Gold
-- completa e o recorte estratificado da fato (ADR 0001). Mesmos nomes de tabela e de coluna da Gold.
-- O esquema `dw` já existe (dono: etl_carga); `supabase/carga.py` apaga cada tabela com
-- `drop table if exists ... cascade` antes de rodar este arquivo, e os índices ficam em `indices.sql`
-- (criados depois da carga, que assim é mais rápida). Tipos: `tinyint` do Spark vira `smallint`, `string`
-- vira `text`, e a única medida decimal (`pib_per_capita`) é `numeric`.

-- Dimensões: a chave substituta `sk_*` é a primária; `sk = 0` é o membro NÃO INFORMADO.

create table dw.dim_tempo (
    sk_tempo     integer  primary key,
    ano          smallint,
    nr_turno     smallint,
    data_turno   date,
    mes_ano      text,
    tipo_eleicao text
);

create table dw.dim_local (
    sk_local          integer  primary key,
    cd_municipio_tse  text,
    cd_municipio_ibge text,
    nm_municipio      text,
    sg_uf             text,
    nm_regiao         text,
    exterior          boolean
);

create table dw.dim_faixa_etaria (
    sk_faixa_etaria       integer  primary key,
    cd_faixa_etaria       smallint,
    ds_faixa_etaria       text,
    faixa_etaria_agrupada text,
    grupo_idade           text
);

create table dw.dim_escolaridade (
    sk_escolaridade      integer  primary key,
    cd_grau_escolaridade smallint,
    ds_grau_escolaridade text
);

create table dw.dim_perfil_demografico (
    sk_perfil       integer  primary key,
    cd_genero       smallint,
    ds_genero       text,
    cd_estado_civil smallint,
    ds_estado_civil text
);

-- População e PIB por município e ano de eleição (sem o exterior).

create table dw.ibge_municipio_ano (
    sk_local        integer  not null,
    ano             smallint not null,
    populacao       integer,
    fonte_populacao text,
    pib_mil_reais   bigint,
    ano_pib         smallint,
    pib_per_capita  numeric,
    primary key (sk_local, ano)
);

-- Fato amostrada: grão de célula de perfil, só as linhas sorteadas. Não tem chave primária (o grão
-- não é declarado único) e mantém `ano`, a coluna de partição da Gold, para o filtro por ano.

create table dw.fato_recorte (
    sk_tempo                integer  not null references dw.dim_tempo (sk_tempo),
    sk_local                integer  not null references dw.dim_local (sk_local),
    sk_faixa_etaria         integer  not null references dw.dim_faixa_etaria (sk_faixa_etaria),
    sk_escolaridade         integer  not null references dw.dim_escolaridade (sk_escolaridade),
    sk_perfil               integer  not null references dw.dim_perfil_demografico (sk_perfil),
    nr_zona                 smallint,
    qt_aptos                integer,
    qt_comparecimento       integer,
    qt_abstencao            integer,
    qt_comparec_facultativo integer,
    qt_abst_facultativo     integer,
    voto_facultativo        boolean,
    tem_2o_turno            boolean,
    inconsistente           boolean,
    perfil_implausivel      boolean,
    ano                     smallint
);

-- Agregadas: calculadas na Gold COMPLETA, copiadas como estão. As somas são bigint e a taxa é a
-- razão das somas dentro de um turno.

create table dw.agg_uf_eleicao_turno (
    ano               smallint not null,
    nr_turno          smallint not null,
    tipo_eleicao      text,
    sg_uf             text     not null,
    nm_regiao         text,
    exterior          boolean,
    qt_aptos          bigint,
    qt_comparecimento bigint,
    qt_abstencao      bigint,
    taxa_abstencao    double precision,
    primary key (ano, nr_turno, sg_uf)
);

create table dw.agg_municipio_eleicao_turno (
    ano                     smallint not null,
    nr_turno                smallint not null,
    tipo_eleicao            text,
    sg_uf                   text     not null,
    cd_municipio_tse        text     not null,
    cd_municipio_ibge       text,
    nm_municipio            text,
    nm_regiao               text,
    exterior                boolean,
    populacao               integer,
    fonte_populacao         text,
    pib_per_capita          numeric,
    qt_aptos                bigint,
    qt_comparecimento       bigint,
    qt_abstencao            bigint,
    taxa_abstencao          double precision,
    abstencoes_por_100k_hab double precision,
    outlier_iqr             boolean,
    primary key (ano, nr_turno, sg_uf, cd_municipio_tse)
);

create table dw.agg_perfil_eleicao (
    ano                   smallint not null,
    nr_turno              smallint not null,
    tipo_eleicao          text,
    faixa_etaria_agrupada text     not null,
    grupo_idade           text     not null,
    ds_grau_escolaridade  text     not null,
    ds_genero             text     not null,
    exterior              boolean  not null,
    qt_aptos              bigint,
    qt_comparecimento     bigint,
    qt_abstencao          bigint,
    taxa_abstencao        double precision,
    primary key (ano, nr_turno, faixa_etaria_agrupada, grupo_idade, ds_grau_escolaridade, ds_genero, exterior)
);
