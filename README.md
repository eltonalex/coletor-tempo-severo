# Coletor de relatos de tempo severo no Bluesky

Escuta o **Jetstream** (fluxo público e gratuito com todos os posts do Bluesky), guarda só os posts em português que citam chuva forte, granizo, vendaval, tornado, enxurrada, enchente/alagamento, cheia de rio, deslizamento, raios ou neblina/nevoeiro, e grava um arquivo JSONL por dia.

Não precisa de conta, chave de API nem pagamento.

## Estrutura

| Arquivo | Função |
| --- | --- |
| `coletor.py` | Conecta ao Jetstream, filtra e grava os relatos |
| `termos.json` | Palavras-chave por fenômeno e exclusões de usos figurados |
| `testar_filtro.py` | Testes do filtro com frases de exemplo |
| `Dockerfile`, `docker-compose.yml` | Execução em contêiner |
| `.github/workflows/ci.yml` | Roda os testes e o build Docker a cada push no GitHub |

A pasta `dados/` fica fora do Git (`.gitignore`), porque contém posts coletados.

## Como rodar

Requer Python 3.9 ou mais novo.

```bash
cd coletor-bluesky
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python testar_filtro.py          # confere o filtro (deve terminar com "0 falha(s)")
python coletor.py -v --duracao 600   # teste de 10 minutos, mostrando cada relato
python coletor.py                # coleta contínua até Ctrl+C
```

Opções úteis:

| Opção | O que faz |
| --- | --- |
| `--saida PASTA` | Pasta dos arquivos (padrão `dados`) |
| `--duracao N` | Para depois de N segundos |
| `--pseudonimizar` | Grava um hash no lugar do identificador do autor (LGPD) |
| `--todos-idiomas` | Não exige que o post esteja marcado como português |
| `--sem-cursor` | Ignora onde parou e começa do momento atual |
| `-v` | Mostra cada relato no terminal |

A cada 60 s o log mostra quantos eventos chegaram, quantos posts em português e quantos relatos por fenômeno.

## Rodar com Docker (recomendado para coleta contínua)

Requer Docker com o Compose (Docker Desktop no Windows/Mac, ou Docker Engine no Linux).

```bash
cd coletor-bluesky
mkdir -p dados
docker compose up -d --build     # constrói a imagem e inicia em segundo plano
docker compose logs -f           # acompanha o resumo a cada 60 s (Ctrl+C sai só do log)
docker compose down              # para o coletor
```

- Os relatos ficam em `./dados/` no seu computador, mesmo depois de parar ou recriar o contêiner.
- O contêiner reinicia sozinho se cair ou se o computador reiniciar (`restart: unless-stopped`).
- Por padrão grava o autor pseudonimizado (`--pseudonimizar`). Para mudar as opções, edite `command:` no `docker-compose.yml`.
- Para editar `termos.json` sem reconstruir a imagem, descomente a linha do volume `termos.json` no `docker-compose.yml` e rode `docker compose restart`.
- `docker compose ps` mostra `healthy` quando o coletor está recebendo eventos.
- **Linux:** o contêiner roda com o usuário 1000. Se aparecer "Sem permissao para gravar", rode `sudo chown -R 1000:1000 dados`.
- Testar o filtro dentro do contêiner: `docker compose run --rm --entrypoint python coletor-bluesky testar_filtro.py`

## O que é gravado

`dados/relatos_AAAA-MM-DD.jsonl`, um post por linha:

```json
{"criado_em": "2026-12-09T17:00:00Z", "autor": "did:plc:...", "url": "https://bsky.app/profile/.../post/...",
 "texto": "Granizo enorme agora em Lages #granizo", "idiomas": ["pt"],
 "fenomenos": ["granizo"], "termos": {"granizo": ["granizo"]}, "hashtags": ["granizo"],
 "n_imagens": 1, "alt_imagens": ["pedras de gelo no quintal"], "tem_video": false, "eh_resposta": false}
```

`dados/estado.json` guarda o ponto onde a coleta parou. Ao reiniciar, o coletor continua dali (o Jetstream mantém cerca de 24 h de histórico).

## Ajustar as palavras-chave

Edite `termos.json`. Os padrões são expressões regulares, **sem acento e em minúsculas** (o texto do post é normalizado antes). `exclusoes` remove usos figurados ("foi tornado público", "chuva de gols", "marco temporal"). Depois de editar, rode `python testar_filtro.py`.

## Limitações conhecidas

- O filtro por palavras ainda deixa passar ruído (ex.: notícias de outros países, piadas). A próxima etapa é classificar os relatos com um LLM.
- Posts sem a marcação de idioma `pt` são ignorados, a menos que use `--todos-idiomas`.
- Não há geolocalização ainda: a localização precisa ser extraída do texto na próxima etapa.

## Rodar continuamente

Use o Docker (acima), ou em um servidor Linux sem Docker use `systemd`, `tmux` ou `nohup python coletor.py &`. O consumo de disco é baixo, porque só os relatos filtrados são gravados.

## Licença

[GPL-3.0](LICENSE).
