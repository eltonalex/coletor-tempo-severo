# Coletor de relatos de tempo severo no Bluesky

Escuta o **Jetstream** (fluxo público e gratuito com todos os posts do Bluesky) e guarda só os posts em português que citam chuva forte, granizo, vendaval, tornado, enxurrada, enchente/alagamento, cheia de rio, deslizamento, raios ou neblina/nevoeiro.

Os relatos podem ser gravados em **Postgres** (Supabase, Postgres do INPE ou qualquer Postgres 15+), em **arquivos JSONL** diários, ou nos dois.

O coletor em tempo real não exige conta, chave de API nem pagamento. A **coleta histórica** (posts de dias ou meses atrás) usa a busca do Bluesky e precisa de uma conta com senha de app; veja [Coleta histórica](#coleta-histórica).

## Estrutura

| Arquivo | Função |
| --- | --- |
| `coletor.py` | Conecta ao Jetstream, filtra e envia os relatos aos destinos |
| `historico.py` | Coleta histórica pela busca do Bluesky (linha de comando e `POST /historico`) |
| `armazenamento.py` | Destinos: Postgres (em lote, sem duplicar) e JSONL |
| `sql/schema.sql` | Tabelas `relatos` e `coletor_estado` e a view `relatos_por_dia` |
| `termos.json` | Palavras-chave por fenômeno e exclusões de usos figurados |
| `testar_filtro.py`, `testar_postgres.py`, `testar_api.py`, `testar_historico.py` | Testes do filtro, do banco, da API e da coleta histórica |
| `Dockerfile`, `docker-compose.yml` | Execução em contêiner |
| `render.yaml` | Implantação no Render (protótipo) |
| `.env.example` | Modelo das variáveis de configuração |
| `.github/workflows/ci.yml` | Testes (com Postgres) e build Docker a cada push |

`dados/` e `.env` ficam fora do Git, porque contêm posts coletados e senhas.

## Configuração

O coletor é configurado por variáveis de ambiente (ou pelas opções equivalentes na linha de comando):

| Variável | Opção | Padrão | O que faz |
| --- | --- | --- | --- |
| `DATABASE_URL` | `--database-url` | vazio | Postgres de destino. Vazio = não usa banco |
| `SALVAR_JSONL` | `--sem-jsonl` | `1` | `0` desliga os arquivos JSONL |
| `PSEUDONIMIZAR` | `--pseudonimizar` | `0` | `1` grava um hash no lugar do identificador do autor (LGPD) |
| `PORT` | `--porta` | `0` | Porta da API HTTP (`/saude`, `/relatos`, `/estatisticas`). `0` = desligado |
| `PASTA_DADOS` | `--saida` | `dados` | Pasta dos arquivos JSONL |
| `BSKY_HANDLE` | | vazio | Conta do Bluesky usada pela coleta histórica |
| `BSKY_APP_PASSWORD` | | vazio | Senha **de app** dessa conta (nunca a senha principal) |
| `TOKEN_HISTORICO` | | vazio | Token exigido em `POST`/`DELETE /historico`. Vazio = coleta histórica pela API desligada |

Outras opções: `--duracao N` (para após N segundos), `--todos-idiomas`, `--sem-cursor` (começa do momento atual), `-v` (mostra cada relato).

## Criar o banco no Supabase

1. No painel do Supabase, abra **SQL Editor**, cole o conteúdo de [`sql/schema.sql`](sql/schema.sql) e clique em **Run**. O script pode ser rodado de novo sem problema.
2. Em **Connect** (ou Project Settings > Database), copie a connection string do **Session pooler**, que usa a porta 5432 e funciona em redes só IPv4. Troque `[YOUR-PASSWORD]` pela senha do banco.
3. Copie `.env.example` para `.env` e cole a string em `DATABASE_URL`.

O script liga o RLS (Row Level Security) nas tabelas sem criar políticas. Com isso, a API pública do Supabase (chave `anon`) não lê nem grava os relatos. O coletor conecta direto no Postgres e não é afetado.

Quem já tinha criado o banco antes da coleta histórica deve rodar o `sql/schema.sql` de novo: ele acrescenta a coluna `origem` (os relatos antigos ficam como `tempo_real`).

Para levar ao INPE, basta rodar o mesmo `sql/schema.sql` no Postgres de lá e trocar a `DATABASE_URL`. Nada no código depende do Supabase.

### Consultas úteis

```sql
-- últimos relatos
select criado_em, fenomenos, texto, url from relatos order by criado_em desc limit 50;

-- totais por dia e fenômeno (horário de Brasília)
select * from relatos_por_dia order by dia desc, total desc;

-- só granizo nas últimas 24 h
select * from relatos where 'granizo' = any(fenomenos) and criado_em > now() - interval '24 hours';
```

## Rodar com Docker (recomendado)

Requer Docker com o Compose (Docker Desktop no Windows/Mac, ou Docker Engine no Linux).

```bash
cp .env.example .env              # e preencha DATABASE_URL
mkdir -p dados
docker compose up -d --build      # constrói a imagem e inicia em segundo plano
docker compose logs -f            # resumo a cada 60 s (Ctrl+C sai só do log)
curl http://localhost:8080/saude  # estado do coletor em JSON
docker compose down               # para o coletor
```

- O contêiner reinicia sozinho se cair ou se o computador reiniciar.
- Sem `DATABASE_URL`, grava só em `./dados/`.
- Para editar `termos.json` sem reconstruir a imagem, descomente a linha do volume `termos.json` no `docker-compose.yml` e rode `docker compose restart`.
- **Linux:** o contêiner roda com o usuário 1000. Se aparecer "Sem permissao para gravar", rode `sudo chown -R 1000:1000 dados`.

## Rodar no Render (protótipo)

1. No Render, clique em **New > Blueprint** e escolha este repositório. O `render.yaml` cria um Web Service Docker no plano gratuito.
2. Quando o Render pedir, cole a `DATABASE_URL` do Supabase.
3. O endpoint `https://<seu-servico>.onrender.com/saude` mostra o estado da coleta.
4. Para a coleta histórica pela API, preencha `BSKY_HANDLE` e `BSKY_APP_PASSWORD` em **Environment**. O `TOKEN_HISTORICO` é gerado pelo Render.

O plano gratuito **dorme após 15 minutos sem acessos HTTP**. Enquanto dorme, a coleta para. Quando alguém abre `/saude`, o serviço acorda e retoma do cursor salvo no banco. O Jetstream guarda cerca de 24 h, então pausas menores que isso não perdem posts. Para preencher pausas maiores, use a [coleta histórica](#coleta-histórica) no período que ficou de fora.

## API HTTP

Com `PORT` definida, o coletor responde em JSON (caminhos desconhecidos dão 404 e métodos não aceitos, 405):

| Rota | O que devolve |
| --- | --- |
| `GET /saude` (ou `/`) | Estado da coleta desde que o serviço ligou: `status`, contadores e relatos por fenômeno. 200 se ok, 503 se não chegam eventos há 2 min |
| `GET /relatos` | Últimos relatos gravados no banco, do mais novo para o mais antigo |
| `GET /estatisticas` | Total no banco, por origem (`tempo_real`/`historico`), relatos por fenômeno e por dia no período, e o cursor do coletor |
| `GET /historico` | Andamento da coleta histórica atual ou da última |
| `POST /historico` | Inicia uma coleta histórica (exige token; veja [Coleta histórica](#coleta-histórica)) |
| `DELETE /historico` | Interrompe a coleta histórica em andamento (exige token) |

Parâmetros de `/relatos`:

- `fenomeno`: um dos nomes de `termos.json` (ex.: `granizo`)
- `limite`: 1 a 500 (padrão 50)
- `desde` e `ate`: data ou data/hora ISO da coleta (ex.: `2026-12-10` ou `2026-12-10T15:00:00-03:00`; sem fuso, vale UTC)
- `antes_de_id`: para paginar; use o `proxima_pagina_antes_de_id` da resposta anterior
- `origem`: `tempo_real` ou `historico`
- `data_por`: `coletado_em` (padrão) ou `criado_em`. Para relatos históricos use `criado_em`, porque `coletado_em` é o dia em que a coleta histórica rodou

Parâmetro de `/estatisticas`: `dias`, de 1 a 365 (padrão 7). Os dias são contados pela hora da coleta, no horário de Brasília.

`/relatos` e `/estatisticas` precisam de `DATABASE_URL`; sem banco, respondem 503. As respostas não trazem o campo `autor`.

```bash
curl "https://<seu-servico>.onrender.com/relatos?fenomeno=granizo&limite=10"
curl "https://<seu-servico>.onrender.com/estatisticas?dias=30"
```

## Coleta histórica

O Jetstream só guarda cerca de 24 h. Para buscar relatos de dias ou meses atrás, `historico.py` usa a busca do Bluesky (`app.bsky.feed.searchPosts`): procura cada termo da lista `busca` do `termos.json`, em português, dentro do período, pagina por pagina. Cada post achado passa pelo **mesmo filtro** do tempo real e vai para a **mesma tabela** `relatos`, com `origem = 'historico'`. Posts que já estavam no banco (mesma `uri`) são ignorados, então rodar de novo o mesmo período não duplica nada. O cursor do coletor em tempo real não é alterado.

A busca do Bluesky exige login. Crie uma **senha de app** em Configurações > Privacidade e segurança > Senhas de app e defina `BSKY_HANDLE` e `BSKY_APP_PASSWORD` (no `.env` ou no Render). Não use a senha principal e não coloque nenhuma das duas no Git.

### Pela linha de comando (recomendado para períodos longos)

```bash
export BSKY_HANDLE=seu.handle.bsky.social BSKY_APP_PASSWORD=xxxx-xxxx-xxxx-xxxx
export DATABASE_URL=postgresql://...

# teste rápido: só mostra o que acharia, sem gravar
python historico.py --desde 2026-12-01 --busca granizo --simular -v

# grava novembro inteiro no banco
python historico.py --desde 2026-11-01 --ate 2026-12-01 --sem-jsonl

# com Docker
docker compose run --rm --entrypoint python coletor-bluesky historico.py --desde 2026-11-01 --ate 2026-12-01
```

Opções: `--busca termo1,termo2` (troca a lista do `termos.json`), `--janela-horas N` (fatia o período; padrão 24), `--todos-idiomas`, `--pseudonimizar`, `--simular`, `-v`. Datas sem fuso valem como UTC; `--ate` é exclusivo e, se omitido, vale agora.

### Pela API

Defina também `TOKEN_HISTORICO` (no Render ele é sorteado automaticamente; veja em Environment). Depois:

```bash
API=https://<seu-servico>.onrender.com
curl -X POST -H "Authorization: Bearer $TOKEN_HISTORICO" "$API/historico?desde=2026-11-01&ate=2026-11-08"
curl "$API/historico"                 # andamento: etapas_feitas/etapas_total, relatos, por_fenomeno, erro
curl -X DELETE -H "Authorization: Bearer $TOKEN_HISTORICO" "$API/historico"   # interrompe
curl "$API/relatos?origem=historico&data_por=criado_em&desde=2026-11-01"
```

Parâmetros de `POST /historico` (na URL): `desde` (obrigatório), `ate` (padrão: agora), `busca` (termos separados por vírgula), `janela_horas` (padrão 24) e `todos_idiomas=1`. Só uma coleta roda por vez (a segunda recebe 409). Sem token, ou com token errado, a resposta é 401.

### Limites

- A busca é por palavra, não por regex. Os termos de `busca` só trazem candidatos; quem decide se é relato é o filtro de `fenomenos`. Se um termo novo for importante, acrescente-o nas duas listas.
- O Bluesky limita a paginação de cada busca. Se uma janela passar de 100 páginas (10 mil posts) para um termo, aparece um aviso em `avisos`; rode de novo com `--janela-horas` menor (por exemplo 6).
- A busca respeita o limite de requisições do Bluesky: em caso de 429, o script espera e tenta de novo.
- **Render grátis:** o serviço dorme após 15 minutos sem acessos HTTP, e isso interrompe a coleta histórica. Para períodos longos, rode pela linha de comando no seu computador ou no servidor do INPE. Pela API, abrir `GET /historico` de tempos em tempos mantém o serviço acordado. Se for interrompida, basta pedir o mesmo período de novo: o que já foi gravado é ignorado.

## Rodar sem Docker

Requer Python 3.9 ou mais novo.

```bash
python -m venv .venv
source .venv/bin/activate         # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python testar_filtro.py           # deve terminar com "0 falha(s)"
# com um Postgres de TESTE (apaga as tabelas): DATABASE_URL=... python testar_postgres.py && python testar_api.py
python coletor.py -v --duracao 600
```

O script não lê o arquivo `.env` sozinho. Exporte as variáveis antes (`export DATABASE_URL=...`) ou passe `--database-url`.

## O que é gravado

Cada relato tem estes campos (tabela `relatos` ou uma linha de `dados/relatos_AAAA-MM-DD.jsonl`):

```json
{"criado_em": "2026-12-09T17:00:00Z", "autor": "did:plc:...", "url": "https://bsky.app/profile/.../post/...",
 "texto": "Granizo enorme agora em Lages #granizo", "idiomas": ["pt"],
 "fenomenos": ["granizo"], "termos": {"granizo": ["granizo"]}, "hashtags": ["granizo"],
 "n_imagens": 1, "alt_imagens": ["pedras de gelo no quintal"], "tem_video": false, "eh_resposta": false,
 "origem": "tempo_real"}
```

O ponto onde a coleta parou fica na tabela `coletor_estado` e em `dados/estado.json`. Ao reiniciar, o coletor usa o mais recente dos dois. No banco, os relatos são gravados em lotes a cada 5 s. Se o banco cair, os relatos ficam em memória e são gravados quando ele voltar.

## Testes

```bash
python testar_filtro.py
# use um banco de TESTE: o script apaga e recria as tabelas
DATABASE_URL=postgresql://postgres:senha@localhost:5432/postgres python testar_postgres.py
DATABASE_URL=... python testar_api.py
# coleta histórica com um servidor Bluesky falso (local); sem DATABASE_URL pula a parte do banco
python testar_historico.py
```

## Ajustar as palavras-chave

Edite `termos.json`. Os padrões são expressões regulares, **sem acento e em minúsculas**, porque o texto do post é normalizado antes. A lista `exclusoes` remove usos figurados, como "foi tornado público", "chuva de gols" e "marco temporal". Depois de editar, rode `python testar_filtro.py`.

## Limitações conhecidas

- O filtro por palavras ainda deixa passar ruído, como notícias de outros países e piadas. A próxima etapa é classificar os relatos com um LLM.
- Posts sem a marcação de idioma `pt` são ignorados, a menos que use `--todos-idiomas`.
- Ainda não há geolocalização. A localização precisa ser extraída do texto numa próxima etapa.

## Licença

[GPL-3.0](LICENSE).
