FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=America/Sao_Paulo \
    PASTA_DADOS=/app/dados

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY coletor.py armazenamento.py historico.py verificar_saude.py termos.json \
     testar_filtro.py testar_postgres.py testar_historico.py ./
COPY sql/ sql/

# usuario sem privilegios; /app/dados e o volume com os arquivos JSONL
RUN useradd --create-home --uid 1000 coletor \
    && mkdir -p /app/dados && chown coletor:coletor /app/dados
USER coletor
VOLUME ["/app/dados"]

HEALTHCHECK --interval=2m --timeout=10s --start-period=3m --retries=3 \
  CMD ["python", "verificar_saude.py"]

# Configuracao por variaveis de ambiente (veja .env.example):
#   DATABASE_URL, SALVAR_JSONL, PSEUDONIMIZAR, PORT
#   e, para a coleta historica: BSKY_HANDLE, BSKY_APP_PASSWORD, TOKEN_HISTORICO
# Coleta historica pela linha de comando:
#   docker compose run --rm --entrypoint python coletor-bluesky historico.py --desde 2026-11-01
ENTRYPOINT ["python", "coletor.py"]
