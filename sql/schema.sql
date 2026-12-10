-- Estrutura do banco do coletor de relatos de tempo severo.
-- Postgres 15+ (Supabase, Postgres do INPE, ou qualquer outro).
-- Pode rodar mais de uma vez: so cria o que ainda nao existe.

-- Um post do Bluesky que casou com algum fenomeno.
create table if not exists relatos (
    id            bigint generated always as identity primary key,
    uri           text not null unique,          -- at://did/app.bsky.feed.post/rkey (chave natural)
    url           text not null,                 -- link para abrir o post no navegador
    autor         text not null,                 -- DID do autor ou hash, com --pseudonimizar
    criado_em     timestamptz,                   -- hora do post, informada pelo autor
    coletado_em   timestamptz not null default now(),
    time_us       bigint,                        -- carimbo do Jetstream (microssegundos)
    texto         text not null,
    idiomas       text[] not null default '{}',
    fenomenos     text[] not null,               -- ex.: {granizo,vendaval}
    termos        jsonb not null default '{}',   -- termos encontrados por fenomeno
    hashtags      text[] not null default '{}',
    links         text[] not null default '{}',
    n_imagens     integer not null default 0,
    alt_imagens   text[] not null default '{}',
    tem_video     boolean not null default false,
    eh_resposta   boolean not null default false,
    origem        text not null default 'tempo_real'  -- 'tempo_real' (Jetstream) ou 'historico' (busca)
);

-- Bancos criados antes da coleta historica: acrescenta a coluna origem.
alter table relatos add column if not exists origem text not null default 'tempo_real';

create index if not exists relatos_criado_em_idx on relatos (criado_em desc);
create index if not exists relatos_coletado_em_idx on relatos (coletado_em desc);
create index if not exists relatos_fenomenos_idx on relatos using gin (fenomenos);

-- Ponto onde a coleta parou, para retomar apos reinicio
-- (necessario em hospedagens sem disco persistente, como o Render gratis).
create table if not exists coletor_estado (
    id             text primary key,             -- nome do coletor, ex.: 'bluesky'
    cursor_us      bigint not null,
    atualizado_em  timestamptz not null default now()
);

-- Resumo diario por fenomeno (horario de Brasilia).
create or replace view relatos_por_dia
with (security_invoker = true) as
select (coalesce(criado_em, coletado_em) at time zone 'America/Sao_Paulo')::date as dia,
       f as fenomeno,
       count(*) as total
from relatos, unnest(fenomenos) as f
group by 1, 2;

-- Supabase expoe as tabelas do schema public pela API REST.
-- RLS ligado e sem politicas = a API publica (chave anon) nao le nem grava nada.
-- O coletor conecta direto no Postgres com o usuario dono das tabelas e nao e afetado.
alter table relatos enable row level security;
alter table coletor_estado enable row level security;
