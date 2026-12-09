#!/usr/bin/env python3
"""
Teste de integracao com Postgres. Use um banco de TESTE (apaga e recria as tabelas):
    DATABASE_URL=postgresql://postgres:senha@localhost:5432/postgres python testar_postgres.py
"""
import os, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
import psycopg
from armazenamento import ArmazenamentoPostgres

url = os.environ.get("DATABASE_URL")
if not url:
    sys.exit("defina DATABASE_URL apontando para um banco de teste")

with psycopg.connect(url, autocommit=True) as c:
    c.execute("drop view if exists relatos_por_dia; drop table if exists relatos, coletor_estado")
    c.execute(Path(__file__).with_name("sql").joinpath("schema.sql").read_text())

def reg(i, fen, criado="2026-12-09T17:00:00Z"):
    return {"coletado_em": "2026-12-09T17:00:05+00:00", "criado_em": criado, "time_us": i,
            "autor": "abc123", "uri": f"at://did:plc:x/app.bsky.feed.post/{i}",
            "url": f"https://bsky.app/profile/did:plc:x/post/{i}", "texto": f"teste {fen}",
            "idiomas": ["pt"], "fenomenos": [fen], "termos": {fen: [fen]}, "hashtags": [],
            "links": [], "n_imagens": 0, "alt_imagens": [], "tem_video": False, "eh_resposta": False}

erros = 0
def checa(nome, ok):
    global erros
    erros += not ok
    print("OK   " if ok else "FALHA", nome)

a = ArmazenamentoPostgres(url)
checa("cursor vazio no inicio", a.ler_cursor() is None)
a.gravar(reg(1, "granizo"))
a.gravar(reg(2, "tornado", criado="data-invalida"))
a.gravar(reg(1, "granizo"))  # duplicado: deve ser ignorado
a.descarregar(1765300000000002)
checa("cursor salvo", a.ler_cursor() == 1765300000000002)
a.gravar(reg(3, "granizo"))
a.fechar(1765300000000003)

with psycopg.connect(url) as c:
    n = c.execute("select count(*) from relatos").fetchone()[0]
    checa(f"3 relatos sem duplicar (achou {n})", n == 3)
    sem_data = c.execute("select count(*) from relatos where criado_em is null").fetchone()[0]
    checa("data invalida vira null", sem_data == 1)
    termos = c.execute("select termos from relatos where time_us = 1").fetchone()[0]
    checa("termos em jsonb", termos == {"granizo": ["granizo"]})
    resumo = dict(c.execute("select fenomeno, total from relatos_por_dia").fetchall())
    checa(f"view relatos_por_dia {resumo}", resumo == {"granizo": 2, "tornado": 1})
    checa("cursor final", c.execute("select cursor_us from coletor_estado").fetchone()[0] == 1765300000000003)

b = ArmazenamentoPostgres(url)
checa("outro processo le o cursor", b.ler_cursor() == 1765300000000003)
b.conn.close()

print(f"\n{erros} falha(s)")
sys.exit(1 if erros else 0)
