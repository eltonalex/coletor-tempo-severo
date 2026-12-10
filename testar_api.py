#!/usr/bin/env python3
"""
Testes da API HTTP (/saude, /relatos, /estatisticas). Use um banco de TESTE
(apaga e recria as tabelas):
    DATABASE_URL=postgresql://postgres:senha@localhost:5432/postgres python testar_api.py
"""
import asyncio, json, os, socket, sys
from argparse import Namespace
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
import psycopg
from coletor import Coletor

url = os.environ.get("DATABASE_URL")
if not url:
    sys.exit("defina DATABASE_URL apontando para um banco de teste")

with psycopg.connect(url, autocommit=True) as c:
    c.execute("drop view if exists relatos_por_dia; drop table if exists relatos, coletor_estado")
    c.execute(Path(__file__).with_name("sql").joinpath("schema.sql").read_text())
    for i, fen in enumerate(["granizo", "granizo", "tornado", "vendaval", "granizo"], 1):
        c.execute("insert into relatos (uri, url, autor, criado_em, coletado_em, texto, fenomenos) "
                  "values (%s, %s, 'x', now(), now() - make_interval(days => %s), %s, %s)",
                  (f"at://x/{i}", f"https://bsky.app/x/{i}", 0 if i < 5 else 30, f"post {i}", [fen]))
    c.execute("update relatos set origem = 'historico', criado_em = now() - interval '40 days' where id = 2")
    c.execute("insert into coletor_estado values ('bluesky', 123, now())")

erros = 0
def checa(nome, ok):
    global erros
    erros += not ok
    print("OK   " if ok else "FALHA", nome)

def livre():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def args(db, porta):
    return Namespace(termos=str(Path(__file__).with_name("termos.json")), database_url=db,
                     jsonl=False, saida="dados", sem_cursor=True, porta=porta)

async def http(porta, linha):
    r, w = await asyncio.open_connection("127.0.0.1", porta)
    w.write(f"{linha} HTTP/1.1\r\nHost: x\r\n\r\n".encode()); await w.drain()
    dados = await r.read(); w.close()
    cab, corpo = dados.split(b"\r\n\r\n", 1)
    return int(cab.split()[1]), (json.loads(corpo) if corpo else None)

async def principal():
    col = Coletor(args(url, livre()))
    R = col.responder

    c, j = await R("GET", "/relatos")
    checa(f"/relatos lista tudo ({c}, {j.get('quantidade')})", c == 200 and j["quantidade"] == 5)
    checa("mais recente primeiro", [x["id"] for x in j["relatos"]] == [5, 4, 3, 2, 1])
    checa("sem campo autor", "autor" not in j["relatos"][0])
    c, j = await R("GET", "/relatos?fenomeno=granizo")
    checa(f"filtro por fenomeno ({j.get('quantidade')})", c == 200 and j["quantidade"] == 3)
    c, j = await R("GET", "/relatos?limite=2")
    checa("limite e paginacao", j["quantidade"] == 2 and j["proxima_pagina_antes_de_id"] == 4)
    c, j = await R("GET", "/relatos?limite=2&antes_de_id=4")
    checa("pagina seguinte", [x["id"] for x in j["relatos"]] == [3, 2])
    from datetime import datetime, timedelta, timezone
    ontem = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()
    c, j = await R("GET", f"/relatos?desde={ontem}")
    checa(f"filtro desde ({j.get('quantidade')})", j["quantidade"] == 4)
    c, j = await R("GET", f"/relatos?ate={ontem}")
    checa(f"filtro ate ({j.get('quantidade')})", j["quantidade"] == 1)
    c, j = await R("GET", "/relatos?origem=historico")
    checa("filtro por origem", c == 200 and [x["id"] for x in j["relatos"]] == [2] and j["relatos"][0]["origem"] == "historico")
    c, j = await R("GET", f"/relatos?ate={ontem}&data_por=criado_em")
    checa(f"data_por=criado_em ({j.get('quantidade')})", c == 200 and [x["id"] for x in j["relatos"]] == [2])
    c, _ = await R("GET", "/relatos?origem=outra")
    checa("origem invalida -> 400", c == 400)
    c, _ = await R("GET", "/relatos?data_por=hoje")
    checa("data_por invalido -> 400", c == 400)
    c, _ = await R("GET", "/relatos?fenomeno=nuvem")
    checa("fenomeno desconhecido -> 400", c == 400)
    c, _ = await R("GET", "/relatos?limite=9999")
    checa("limite fora da faixa -> 400", c == 400)
    c, _ = await R("GET", "/relatos?desde=ontem")
    checa("data invalida -> 400", c == 400)

    c, j = await R("GET", "/estatisticas")
    checa(f"/estatisticas total ({j.get('total_relatos')})", c == 200 and j["total_relatos"] == 5)
    checa(f"por_fenomeno 7 dias {j['por_fenomeno']}",
          j["por_fenomeno"] == {"granizo": 2, "tornado": 1, "vendaval": 1})
    checa("relatos_no_periodo", j["relatos_no_periodo"] == 4)
    checa(f"por_origem {j['por_origem']}", j["por_origem"] == {"tempo_real": 4, "historico": 1})
    checa("coletor_estado", j["coletor_estado"][0]["cursor_us"] == 123)
    c, j = await R("GET", "/estatisticas?dias=60")
    checa("dias=60 inclui o antigo", j["por_fenomeno"]["granizo"] == 3)

    c, j = await R("GET", "/xyz")
    checa("caminho desconhecido -> 404", c == 404 and "/relatos" in j["rotas"])
    c, _ = await R("POST", "/relatos")
    checa("POST -> 405", c == 405)
    c, j = await R("GET", "/saude/")
    checa("/saude responde (inicio = 200)", c == 200 and "status" in j)

    # ida e volta por HTTP de verdade
    tarefa = asyncio.create_task(col._servidor_http())
    await asyncio.sleep(0.3)
    p = col.args.porta
    c, j = await http(p, "GET /relatos?fenomeno=tornado&limite=1")
    checa("HTTP real: /relatos", c == 200 and j["relatos"][0]["texto"] == "post 3")
    c, j = await http(p, "GET /estatisticas")
    checa("HTTP real: /estatisticas (datas em JSON)", c == 200 and isinstance(j["ultimo_coletado_em"], str))
    c, _ = await http(p, "GET /nada")
    checa("HTTP real: 404", c == 404)
    c, j = await http(p, "HEAD /saude")
    checa("HTTP real: HEAD sem corpo", c == 200 and j is None)
    col.parar.set(); await tarefa
    col.consultas.fechar()
    for d in col.destinos:
        d.conn.close()

    # sem banco: so /saude funciona
    sem = Coletor(Namespace(**{**vars(args(None, 1)), "jsonl": True, "saida": "/tmp/teste_api_dados"}))
    c, _ = await sem.responder("GET", "/relatos")
    checa("sem banco: /relatos -> 503", c == 503)

asyncio.run(principal())
print(f"\n{erros} falha(s)")
sys.exit(1 if erros else 0)
