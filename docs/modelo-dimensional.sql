-- =============================================================================
-- Modelo dimensional da MercadoFacil (esquema estrela, constelação de 2 fatos)
-- Dialeto: SQL ANSI (testado em PostgreSQL-compatível e SQLite >= 3.25).
-- Descrição e justificativas: docs/modelo-dimensional.md
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Dimensões
-- -----------------------------------------------------------------------------

-- Calendário: uma linha por dia. Chave inteira no formato AAAAMMDD.
CREATE TABLE dim_tempo (
    sk_tempo        INTEGER      PRIMARY KEY,          -- ex.: 20250601
    data            DATE         NOT NULL UNIQUE,
    ano             SMALLINT     NOT NULL,
    trimestre       SMALLINT     NOT NULL CHECK (trimestre BETWEEN 1 AND 4),
    mes             SMALLINT     NOT NULL CHECK (mes BETWEEN 1 AND 12),
    nome_mes        VARCHAR(12)  NOT NULL,
    dia             SMALLINT     NOT NULL,
    dia_semana      SMALLINT     NOT NULL,             -- 1 = domingo ... 7 = sábado
    fim_de_semana   BOOLEAN      NOT NULL
);

-- Produto: SCD tipo 2 (categoria, marca e preço de catálogo mudam com o tempo).
CREATE TABLE dim_produto (
    sk_produto        INTEGER       PRIMARY KEY,       -- chave substituta
    product_id        BIGINT        NOT NULL,          -- chave natural (origem)
    titulo            VARCHAR(200)  NOT NULL,
    marca             VARCHAR(60)   NOT NULL,
    categoria         VARCHAR(60)   NOT NULL,
    preco_catalogo    NUMERIC(12,2) NOT NULL,
    valido_de         DATE          NOT NULL,
    valido_ate        DATE          NOT NULL DEFAULT '9999-12-31',
    versao_atual      BOOLEAN       NOT NULL DEFAULT TRUE
);
CREATE INDEX ix_dim_produto_natural ON dim_produto (product_id, versao_atual);

-- Usuário: só o identificador pseudonimizado e atributos não sensíveis.
CREATE TABLE dim_usuario (
    sk_usuario       INTEGER      PRIMARY KEY,
    user_id_hash     CHAR(64)     NOT NULL UNIQUE,     -- HMAC-SHA256 do user_id (LGPD)
    user_bucket      SMALLINT     NOT NULL,            -- user_id % 10 (segmento usado no ML)
    primeira_compra  DATE                              -- NULL = nunca comprou
);

-- Tipo de evento: pequena dimensão com a posição no funil.
CREATE TABLE dim_tipo_evento (
    sk_tipo_evento   SMALLINT     PRIMARY KEY,
    event_type       VARCHAR(20)  NOT NULL UNIQUE,     -- view, add_to_cart, purchase
    etapa_funil      SMALLINT     NOT NULL,            -- 1, 2, 3
    gera_receita     BOOLEAN      NOT NULL
);

-- Sentimento calculado das avaliações (léxico do estágio nlp).
CREATE TABLE dim_sentimento (
    sk_sentimento    SMALLINT     PRIMARY KEY,
    sentimento       VARCHAR(3)   NOT NULL UNIQUE,     -- neg, neu, pos
    descricao        VARCHAR(20)  NOT NULL
);

-- -----------------------------------------------------------------------------
-- Fatos
-- -----------------------------------------------------------------------------

-- Grão: UM evento de interação (view, add_to_cart ou purchase) de um usuário
-- com um produto num instante. Fato transacional, sem agregação.
CREATE TABLE fato_eventos (
    event_id          VARCHAR(20)   PRIMARY KEY,       -- dimensão degenerada
    sk_tempo          INTEGER       NOT NULL REFERENCES dim_tempo (sk_tempo),
    sk_produto        INTEGER       NOT NULL REFERENCES dim_produto (sk_produto),
    sk_usuario        INTEGER       NOT NULL REFERENCES dim_usuario (sk_usuario),
    sk_tipo_evento    SMALLINT      NOT NULL REFERENCES dim_tipo_evento (sk_tipo_evento),
    hora              SMALLINT      NOT NULL CHECK (hora BETWEEN 0 AND 23),
    ts_epoch          BIGINT        NOT NULL,          -- instante exato (auditoria)
    quantidade        SMALLINT      NOT NULL DEFAULT 1, -- aditiva: contagem de eventos
    preco_evento      NUMERIC(12,2) NOT NULL,          -- semi-aditiva: preço visto no evento
    valor_receita     NUMERIC(12,2) NOT NULL,          -- aditiva: preco_evento se purchase, senão 0
    razao_preco       NUMERIC(8,4)  NOT NULL           -- não aditiva: preco_evento / preco_catalogo
);
CREATE INDEX ix_fato_eventos_tempo   ON fato_eventos (sk_tempo);
CREATE INDEX ix_fato_eventos_produto ON fato_eventos (sk_produto);

-- Grão: UMA avaliação escrita sobre um produto.
CREATE TABLE fato_avaliacoes (
    review_id         VARCHAR(20)   PRIMARY KEY,       -- dimensão degenerada
    sk_produto        INTEGER       NOT NULL REFERENCES dim_produto (sk_produto),
    sk_sentimento     SMALLINT      NOT NULL REFERENCES dim_sentimento (sk_sentimento),
    quantidade        SMALLINT      NOT NULL DEFAULT 1, -- aditiva
    nota              SMALLINT      NOT NULL CHECK (nota BETWEEN 1 AND 5), -- média faz sentido, soma não
    qtd_tokens        INTEGER       NOT NULL           -- aditiva
);

-- Cargas fixas das dimensões pequenas.
INSERT INTO dim_tipo_evento VALUES
    (1, 'view',        1, FALSE),
    (2, 'add_to_cart', 2, FALSE),
    (3, 'purchase',    3, TRUE);

INSERT INTO dim_sentimento VALUES
    (1, 'neg', 'negativo'),
    (2, 'neu', 'neutro'),
    (3, 'pos', 'positivo');

-- =============================================================================
-- Consulta analítica
-- Pergunta de negócio: "Em cada categoria, quantos carrinhos viram compra,
-- quanto vale a compra média e o que os clientes dizem dos produtos? Há
-- categoria que converte bem mas é mal avaliada (ou o contrário)?"
-- Combina os dois fatos pela dimensão conformada dim_produto (drill-across):
-- cada fato é agregado separadamente no mesmo grão (categoria) e só depois
-- os resultados são unidos, para não multiplicar linhas entre eventos e reviews.
-- =============================================================================
WITH funil AS (
    SELECT p.categoria,
           SUM(CASE WHEN t.event_type = 'view'        THEN f.quantidade ELSE 0 END) AS visualizacoes,
           SUM(CASE WHEN t.event_type = 'add_to_cart' THEN f.quantidade ELSE 0 END) AS carrinhos,
           SUM(CASE WHEN t.event_type = 'purchase'    THEN f.quantidade ELSE 0 END) AS compras,
           SUM(f.valor_receita)                                                     AS receita
    FROM fato_eventos f
    JOIN dim_produto     p ON p.sk_produto     = f.sk_produto
    JOIN dim_tipo_evento t ON t.sk_tipo_evento = f.sk_tipo_evento
    GROUP BY p.categoria
),
avaliacao AS (
    SELECT p.categoria,
           COUNT(*)                                                    AS avaliacoes,
           AVG(CAST(a.nota AS NUMERIC))                                AS nota_media,
           SUM(CASE WHEN s.sentimento = 'neg' THEN 1 ELSE 0 END)       AS avaliacoes_negativas
    FROM fato_avaliacoes a
    JOIN dim_produto    p ON p.sk_produto    = a.sk_produto
    JOIN dim_sentimento s ON s.sk_sentimento = a.sk_sentimento
    GROUP BY p.categoria
)
SELECT f.categoria,
       f.visualizacoes,
       f.carrinhos,
       f.compras,
       ROUND(100.0 * f.compras / NULLIF(f.carrinhos, 0), 2)              AS pct_carrinho_para_compra,
       ROUND(f.receita, 2)                                                AS receita,
       ROUND(f.receita / NULLIF(f.compras, 0), 2)                         AS ticket_medio,
       COALESCE(a.avaliacoes, 0)                                          AS avaliacoes,
       ROUND(a.nota_media, 2)                                             AS nota_media,
       ROUND(100.0 * a.avaliacoes_negativas / NULLIF(a.avaliacoes, 0), 2) AS pct_avaliacoes_negativas,
       RANK() OVER (ORDER BY f.receita DESC)                              AS rank_receita
FROM funil f
LEFT JOIN avaliacao a ON a.categoria = f.categoria
ORDER BY rank_receita, f.categoria;
