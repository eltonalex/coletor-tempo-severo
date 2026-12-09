FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=America/Sao_Paulo

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY coletor.py termos.json testar_filtro.py ./

# usuario sem privilegios; /app/dados e o volume com os relatos
RUN useradd --create-home --uid 1000 coletor \
    && mkdir -p /app/dados && chown coletor:coletor /app/dados
USER coletor
VOLUME ["/app/dados"]

# saudavel se o cursor foi salvo nos ultimos 5 minutos (o coletor salva a cada 60 s)
HEALTHCHECK --interval=2m --timeout=10s --start-period=3m --retries=3 \
  CMD python -c "import os,sys,time; p='/app/dados/estado.json'; sys.exit(0 if os.path.exists(p) and time.time()-os.path.getmtime(p) < 300 else 1)"

ENTRYPOINT ["python", "coletor.py", "--saida", "/app/dados"]
CMD ["--pseudonimizar"]
