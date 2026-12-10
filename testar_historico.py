#!/usr/bin/env python3
"""
Testes da coleta historica com um servidor Bluesky FALSO (local, sem internet).
    python testar_historico.py
Com DATABASE_URL de um banco de TESTE (apaga e recria as tabelas), testa tambem
a gravacao no Postgres (origem='historico' e duplicados ignorados).
"""
import asyncio, json, os, shutil, socket, sys, tempfile, threading, time
from argparse import Namespace
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
sys.path.insert(0, str(Path(__file__).parent))
from coletor import Coletor, Filtro
from historico import ClienteBluesky, ColetaHistorica, janelas, ler_data, termos_de_busca, criar_destinos

TERMOS = Path(__file__).with_name("termos.json")
erros = 0
def checa(nome, ok):
    global erros
    erros += not ok
    print("OK   " if ok else "FALHA", nome)


def post(i, texto, langs=("pt",), criado="2026-11-03T18:00:00Z", alt=None):
    rec = {"$type": "app.bsky.feed.post", "text": texto, "createdAt": criado, "langs": list(langs)}
    if alt:
        rec["embed"] = {"$type": "app.bsky.embed.images", "images": [{"alt": alt}]}
    return {"uri": f"at://did:plc:autor{i}/app.bsky.feed.post/rk{i}", "cid": f"c{i}",
            "author": {"did": f"did:plc:autor{i}", "handle": f"a{i}.bsky.social"},
            "record": rec, "indexedAt": criado}


# posts que o servidor falso devolve, por termo de busca (o servidor ignora since/until)
POSTS = {
    "granizo": [post(1, "Granizo enorme agora em Lages"),
                post(2, "Chuva de pedra em Curitiba, amassou o carro"),
                post(3, "Hail storm in Denver", langs=("en",)),
                post(4, "granizo de ideias", langs=("pt",))],  # casa? 'granizo' casa: e relato
    '"chuva de pedra"': [post(2, "Chuva de pedra em Curitiba, amassou o carro"),  # repetido
                         post(5, "Que chuva de gols ontem")],                     # exclusao
    "tornado": [post(6, "Foi tornado publico o edital"),                         # exclusao
                post(7, "olha isso", alt="nuvem funil sobre a BR-282")],          # pelo alt
}


class Falso(BaseHTTPRequestHandler):
    estado = {}

    def log_message(self, *a):
        pass

    def _json(self, codigo, obj, cab=None):
        corpo = json.dumps(obj).encode()
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json")
        for k, v in (cab or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(corpo)))
        self.end_headers()
        self.wfile.write(corpo)

    def do_POST(self):
        e = self.estado
        n = int(self.headers.get("Content-Length") or 0)
        corpo = json.loads(self.rfile.read(n) or b"{}")
        if self.path.endswith("createSession"):
            e["logins"] += 1
            if corpo.get("password") != "senha-app":
                return self._json(401, {"error": "AuthenticationRequired", "message": "Invalid identifier or password"})
            e["token"] = f"acesso{e['logins']}"
            return self._json(200, {"accessJwt": e["token"], "refreshJwt": "renova", "handle": corpo["identifier"],
                                    "did": "did:plc:eu", "didDoc": {"service": [
                                        {"id": "#atproto_pds", "type": "AtprotoPersonalDataServer",
                                         "serviceEndpoint": e["pds"]}]}})
        if self.path.endswith("refreshSession"):
            e["renovacoes"] += 1
            e["token"] = f"renovado{e['renovacoes']}"
            return self._json(200, {"accessJwt": e["token"], "refreshJwt": "renova"})
        self._json(404, {"error": "MethodNotImplemented"})

    def do_GET(self):
        e = self.estado
        u = urlsplit(self.path)
        if not u.path.endswith("app.bsky.feed.searchPosts"):
            return self._json(404, {"error": "MethodNotImplemented"})
        q = {k: v[-1] for k, v in parse_qs(u.query).items()}
        e["buscas"].append(q)
        time.sleep(e.get("atraso", 0))
        if self.headers.get("Authorization") != f"Bearer {e['token']}":
            return self._json(401, {"error": "AuthenticationRequired"})
        if e.pop("expirar", False):
            return self._json(400, {"error": "ExpiredToken", "message": "Token has expired"})
        if e.pop("limitar", False):
            return self._json(429, {"error": "RateLimitExceeded"}, {"Retry-After": "1"})
        lista = POSTS.get(q["q"], [])
        if q.get("lang"):
            lista = [p for p in lista if q["lang"] in p["record"]["langs"]]
        ini = int(q.get("cursor") or 0)
        pagina = lista[ini:ini + 2]  # 2 por pagina, para testar o cursor
        resp = {"posts": pagina, "hitsTotal": len(lista)}
        if ini + 2 < len(lista):
            resp["cursor"] = str(ini + 2)
        self._json(200, resp)


def subir_servidor():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Falso)
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    Falso.estado = {"logins": 0, "renovacoes": 0, "token": None, "buscas": [], "pds": base}
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, base


class Memoria:
    def __init__(self):
        self.regs, self.descargas = [], 0
    def gravar(self, r):
        self.regs.append(r)
    def descarregar(self, cursor):
        assert cursor is None
        self.descargas += 1


srv, base = subir_servidor()
esperas = []

# ---- utilidades
d, a = ler_data("2026-11-01"), ler_data("2026-11-03T12:00:00Z")
js = list(janelas(d, a, 24))
checa(f"janelas de 24 h ({len(js)})", len(js) == 3 and js[0][1] == a and js[-1][0] == d)
checa("data sem fuso vira UTC", ler_data("2026-11-01T10:00").tzinfo is not None)
checa("termos de busca no termos.json", "granizo" in termos_de_busca(TERMOS))

# ---- cliente: login errado
c = ClienteBluesky("eu.bsky.social", "errada", base, pausa=0, dormir=esperas.append)
try:
    c.buscar_posts("granizo", d, a)
    checa("senha errada gera erro", False)
except Exception as e:
    checa(f"senha errada gera erro ({e})", "401" in str(e))

# ---- coleta completa
c = ClienteBluesky("@eu.bsky.social", "senha-app", base, pausa=0, dormir=esperas.append)
mem = Memoria()
col = ColetaHistorica(c, Filtro(TERMOS), [mem], ["granizo", "chuva de pedra", "tornado"],
                      ler_data("2026-11-03"), ler_data("2026-11-04"))
Falso.estado["limitar"] = True
p = col.executar()
uris = sorted(r["uri"].rsplit("/", 1)[-1] for r in mem.regs)
checa(f"status concluida ({p['status']}, {p['erro']})", p["status"] == "concluida")
checa(f"relatos certos {uris}", uris == ["rk1", "rk2", "rk4", "rk7"])
checa("ingles fica de fora (lang=pt na busca)", all(b.get("lang") == "pt" for b in Falso.estado["buscas"]))
checa("frase vai entre aspas", any(b["q"] == '"chuva de pedra"' for b in Falso.estado["buscas"]))
checa("since/until enviados", Falso.estado["buscas"][-1]["since"] == "2026-11-03T00:00:00.000Z"
      and Falso.estado["buscas"][-1]["until"] == "2026-11-04T00:00:00.000Z")
checa("paginou pelo cursor", any(b.get("cursor") == "2" for b in Falso.estado["buscas"]))
checa("repetido entre termos conta 1 vez", p["posts_vistos"] == 6 and p["relatos"] == 4)
checa("429 espera e tenta de novo", 1 in esperas)
checa("origem historico", all(r["origem"] == "historico" for r in mem.regs))
r1 = next(r for r in mem.regs if r["uri"].endswith("rk1"))
checa("registro completo", r1["url"] == "https://bsky.app/profile/did:plc:autor1/post/rk1"
      and r1["criado_em"] == "2026-11-03T18:00:00Z" and r1["fenomenos"] == ["granizo"]
      and r1["autor"] == "did:plc:autor1" and r1["time_us"] is None)
checa("descarrega sem mexer no cursor", mem.descargas >= 3)
checa("por_fenomeno", p["por_fenomeno"] == {"granizo": 3, "tornado": 1})

# ---- token expirado e renovado
Falso.estado["expirar"] = True
c.buscar_posts("granizo", d, a)
checa("token expirado e renovado", Falso.estado["renovacoes"] == 1 and c.acesso == "renovado1")

# ---- todos os idiomas e pseudonimizar
mem2 = Memoria()
ColetaHistorica(c, Filtro(TERMOS), [mem2], ["granizo"], d, a, todos_idiomas=True, pseudonimizar=True).executar()
checa("todos_idiomas nao manda lang", "lang" not in Falso.estado["buscas"][-1])
checa("pseudonimizar grava hash", all(not r["autor"].startswith("did:") for r in mem2.regs))

# ---- cancelar
mem3 = Memoria()
col3 = ColetaHistorica(c, Filtro(TERMOS), [mem3], ["granizo"], ler_data("2026-10-01"), ler_data("2026-11-01"))
col3.parar.set()
checa("cancelar", col3.executar()["status"] == "cancelada" and not mem3.regs)


# ---- API: POST/GET/DELETE /historico
def args(**kw):
    base_args = dict(termos=str(TERMOS), database_url=None, jsonl=True, saida=tempfile.mkdtemp(),
                     sem_cursor=True, porta=0, pseudonimizar=False, verbose=False,
                     token_historico="segredo", bsky_handle="eu.bsky.social",
                     bsky_senha="senha-app", bsky_servico=base)
    base_args.update(kw)
    return Namespace(**base_args)

def livre():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

async def http(porta, linha, cab=""):
    r, w = await asyncio.open_connection("127.0.0.1", porta)
    w.write(f"{linha} HTTP/1.1\r\nHost: x\r\n{cab}\r\n".encode()); await w.drain()
    dados = await r.read(); w.close()
    cabecalho, corpo = dados.split(b"\r\n\r\n", 1)
    return int(cabecalho.split()[1]), (json.loads(corpo) if corpo else None)

async def api():
    ok = {"authorization": "Bearer segredo"}
    col = Coletor(args())
    R = col.responder
    c_, j = await R("GET", "/historico")
    checa("GET /historico sem coleta", c_ == 200 and j["status"] == "nenhuma")
    c_, _ = await R("POST", "/historico?desde=2026-11-03")
    checa("POST sem token -> 401", c_ == 401)
    c_, _ = await R("POST", "/historico?desde=2026-11-03", {"authorization": "Bearer errado"})
    checa("token errado -> 401", c_ == 401)
    c_, _ = await R("POST", "/historico", ok)
    checa("sem desde -> 400", c_ == 400)
    c_, _ = await R("POST", "/historico?desde=2026-11-05&ate=2026-11-03", ok)
    checa("ate antes de desde -> 400", c_ == 400)
    c_, _ = await R("DELETE", "/historico", ok)
    checa("DELETE sem coleta -> 409", c_ == 409)
    Falso.estado["atraso"] = 0.1  # deixa a coleta lenta para testar o 409
    c_, j = await R("POST", "/historico?desde=2026-11-03&ate=2026-11-04&busca=granizo,tornado", ok)
    checa(f"POST inicia ({c_})", c_ == 202 and j["termos_busca"] == ["granizo", "tornado"])
    c2, _ = await R("POST", "/historico?desde=2026-11-03", ok)
    await col._tarefa_historico
    Falso.estado["atraso"] = 0
    checa("segunda coleta ao mesmo tempo -> 409", c2 == 409)
    c_, j = await R("GET", "/historico")
    checa(f"termina e mostra progresso ({j['status']}, {j['relatos']})",
          j["status"] == "concluida" and j["relatos"] == 4)
    linhas = [json.loads(l) for f in Path(col.args.saida).glob("relatos_*.jsonl") for l in f.open()]
    checa(f"gravou no JSONL ({len(linhas)})", len(linhas) == 4 and linhas[0]["origem"] == "historico")
    c_, _ = await R("PUT", "/historico", ok)
    checa("PUT -> 405", c_ == 405)
    c_, _ = await R("POST", "/relatos", ok)
    checa("POST /relatos continua 405", c_ == 405)
    shutil.rmtree(col.args.saida, ignore_errors=True)

    # sem token configurado e sem credenciais
    c_, _ = await Coletor(args(token_historico=None)).responder("POST", "/historico?desde=2026-11-03", ok)
    checa("sem TOKEN_HISTORICO -> 503", c_ == 503)
    c_, _ = await Coletor(args(bsky_senha=None)).responder("POST", "/historico?desde=2026-11-03", ok)
    checa("sem senha de app -> 503", c_ == 503)

    # HTTP de verdade, com cabecalho Authorization
    col = Coletor(args(porta=livre()))
    tarefa = asyncio.create_task(col._servidor_http())
    await asyncio.sleep(0.3)
    p_ = col.args.porta
    c_, _ = await http(p_, "POST /historico?desde=2026-11-03&ate=2026-11-04&busca=granizo")
    checa("HTTP real: POST sem token -> 401", c_ == 401)
    c_, j = await http(p_, "POST /historico?desde=2026-11-03&ate=2026-11-04&busca=granizo",
                       "Authorization: Bearer segredo\r\n")
    checa("HTTP real: POST com token -> 202", c_ == 202)
    await col._tarefa_historico
    c_, j = await http(p_, "GET /historico")
    checa("HTTP real: GET /historico", c_ == 200 and j["status"] == "concluida")
    col.parar.set(); await tarefa
    shutil.rmtree(col.args.saida, ignore_errors=True)

asyncio.run(api())


# ---- Postgres (opcional)
url = os.environ.get("DATABASE_URL")
if url:
    import psycopg
    from armazenamento import ArmazenamentoPostgres
    with psycopg.connect(url, autocommit=True) as cn:
        cn.execute("drop view if exists relatos_por_dia; drop table if exists relatos, coletor_estado")
        # banco antigo, sem a coluna origem: o schema.sql deve acrescenta-la
        cn.execute("create table relatos (id bigint generated always as identity primary key, "
                   "uri text not null unique, url text not null, autor text not null, criado_em timestamptz, "
                   "coletado_em timestamptz not null default now(), time_us bigint, texto text not null, "
                   "idiomas text[] not null default '{}', fenomenos text[] not null, termos jsonb not null default '{}', "
                   "hashtags text[] not null default '{}', links text[] not null default '{}', "
                   "n_imagens integer not null default 0, alt_imagens text[] not null default '{}', "
                   "tem_video boolean not null default false, eh_resposta boolean not null default false)")
        cn.execute("insert into relatos (uri, url, autor, texto, fenomenos) values "
                   "('at://did:plc:autor1/app.bsky.feed.post/rk1', 'u', 'x', 'ja tinha', '{granizo}')")
        cn.execute(TERMOS.with_name("sql").joinpath("schema.sql").read_text())
        cn.execute("insert into coletor_estado values ('bluesky', 999, now())")
    ColetaHistorica(c, Filtro(TERMOS), criar_destinos(url), ["granizo", "tornado"],
                    ler_data("2026-11-03"), ler_data("2026-11-04")).executar()
    with psycopg.connect(url) as cn:
        linhas = dict(cn.execute("select uri, origem from relatos").fetchall())
        cursor = cn.execute("select cursor_us from coletor_estado").fetchone()[0]
        criado = cn.execute("select criado_em from relatos where uri like '%rk7'").fetchone()[0]
    checa("migracao: coluna origem criada", linhas["at://did:plc:autor1/app.bsky.feed.post/rk1"] == "tempo_real")
    checa(f"Postgres: historicos gravados ({len(linhas)})", len(linhas) == 4
          and sum(v == "historico" for v in linhas.values()) == 3)
    checa("Postgres: cursor do tempo real intacto", cursor == 999)
    checa("Postgres: criado_em do post", criado == datetime(2026, 11, 3, 18, tzinfo=timezone.utc))
else:
    print("(sem DATABASE_URL: pulei os testes com Postgres)")

srv.shutdown()
print(f"\n{erros} falha(s)")
sys.exit(1 if erros else 0)
