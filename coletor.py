#!/usr/bin/env python3
"""
Coletor de relatos de tempo severo no Bluesky (via Jetstream).

Conecta ao Jetstream (fluxo publico e gratuito de todos os posts do Bluesky),
filtra posts em portugues que citam fenomenos de tempo severo e grava em
um Postgres (se DATABASE_URL estiver definida) e/ou em arquivos JSONL diarios.

Uso:
    pip install -r requirements.txt
    python coletor.py                       # roda ate Ctrl+C
    python coletor.py --duracao 600         # roda por 10 minutos
    python coletor.py --saida dados --todos-idiomas

Retoma de onde parou: o cursor (timestamp do ultimo evento) fica na tabela
coletor_estado e/ou em <saida>/estado.json. O Jetstream guarda cerca de 24 h de historico, entao
uma parada curta nao perde posts.
"""
import argparse
import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import signal
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import websockets

SERVIDORES = [
    "wss://jetstream2.us-east.bsky.network/subscribe",
    "wss://jetstream1.us-east.bsky.network/subscribe",
    "wss://jetstream1.us-west.bsky.network/subscribe",
    "wss://jetstream2.us-west.bsky.network/subscribe",
]
COLECAO = "app.bsky.feed.post"
RECUO_US = 5_000_000
ORIGENS = ("tempo_real", "historico")  # ao reconectar, volta 5 s para nao perder eventos

log = logging.getLogger("coletor")


# ---------------------------------------------------------------- filtro

def normalizar(texto: str) -> str:
    """Minusculas, sem acentos, espacos simples."""
    t = unicodedata.normalize("NFKD", texto.lower())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", t)


class Filtro:
    def __init__(self, caminho_termos: Path):
        cfg = json.loads(Path(caminho_termos).read_text(encoding="utf-8"))
        self.padroes = {
            fen: re.compile(r"\b(?:" + "|".join(lst) + r")\b")
            for fen, lst in cfg["fenomenos"].items()
        }
        self.exclusao = re.compile(r"\b(?:" + "|".join(cfg["exclusoes"]) + r")\b")

    def classificar(self, texto: str) -> dict:
        """Devolve {fenomeno: [termos encontrados]} ou {} se nada casar."""
        t = normalizar(texto)
        t_limpo = self.exclusao.sub(" ", t)  # remove usos figurados antes de buscar
        achados = {}
        for fen, rx in self.padroes.items():
            termos = sorted({m.group(0) for m in rx.finditer(t_limpo)})
            if termos:
                achados[fen] = termos
        return achados


# ---------------------------------------------------------------- registro

def eh_portugues(rec: dict) -> bool:
    return any(l.lower().startswith("pt") for l in rec.get("langs") or [])


def texto_para_filtro(rec: dict) -> str:
    """Texto do post mais o texto alternativo das imagens."""
    texto = rec.get("text", "")
    emb = rec.get("embed") or {}
    for img in (emb.get("media") or emb).get("images") or []:
        texto += " " + (img.get("alt") or "")
    return texto


def montar_registro(evento: dict, achados: dict, pseudonimizar: bool, origem: str = "tempo_real") -> dict:
    commit = evento["commit"]
    rec = commit["record"]
    did = evento["did"]
    rkey = commit["rkey"]

    hashtags, links = [], []
    for f in rec.get("facets") or []:
        for feat in f.get("features") or []:
            tipo = feat.get("$type", "")
            if tipo.endswith("#tag"):
                hashtags.append(feat.get("tag"))
            elif tipo.endswith("#link"):
                links.append(feat.get("uri"))

    embed = rec.get("embed") or {}
    tipo_embed = embed.get("$type", "")
    midia = embed.get("media") or embed  # recordWithMedia guarda a midia em "media"
    imagens = midia.get("images") or []
    alt_imagens = [i.get("alt", "") for i in imagens if i.get("alt")]
    tem_video = "video" in (midia.get("$type") or tipo_embed)

    autor = hashlib.sha256(did.encode()).hexdigest()[:16] if pseudonimizar else did
    return {
        "coletado_em": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "criado_em": rec.get("createdAt"),
        "time_us": evento.get("time_us"),
        "autor": autor,
        "uri": f"at://{did}/{COLECAO}/{rkey}",
        "url": f"https://bsky.app/profile/{did}/post/{rkey}",
        "texto": rec.get("text", ""),
        "idiomas": rec.get("langs") or [],
        "fenomenos": sorted(achados),
        "termos": achados,
        "hashtags": hashtags,
        "links": links,
        "n_imagens": len(imagens),
        "alt_imagens": alt_imagens,
        "tem_video": tem_video,
        "eh_resposta": "reply" in rec,
        "origem": origem,
    }


# ---------------------------------------------------------------- API HTTP: utilidades

MOTIVOS = {200: "OK", 202: "Accepted", 400: "Bad Request", 401: "Unauthorized",
           404: "Not Found", 405: "Method Not Allowed", 409: "Conflict",
           500: "Internal Server Error", 503: "Service Unavailable"}


class ParametroInvalido(ValueError):
    pass


def _inteiro(q, nome, padrao, minimo, maximo):
    if nome not in q or q[nome] == "":
        return padrao
    try:
        v = int(q[nome])
    except ValueError:
        raise ParametroInvalido(f"{nome} deve ser um numero inteiro")
    if v < minimo or (maximo is not None and v > maximo):
        raise ParametroInvalido(f"{nome} deve estar entre {minimo} e {maximo if maximo else 'infinito'}")
    return v


def _data_param(q, nome):
    """Aceita AAAA-MM-DD ou data/hora ISO 8601; sem fuso, assume UTC."""
    v = q.get(nome)
    if not v:
        return None
    try:
        dt = datetime.fromisoformat(v.strip().replace("Z", "+00:00"))
    except ValueError:
        raise ParametroInvalido(f"{nome} deve ser uma data ISO, ex.: 2026-12-10 ou 2026-12-10T15:00:00-03:00")
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _json_padrao(o):
    if isinstance(o, datetime):
        return o.isoformat()
    if hasattr(o, "isoformat"):  # date
        return o.isoformat()
    return str(o)


# ---------------------------------------------------------------- coletor

class Coletor:
    def __init__(self, args):
        self.args = args
        self.filtro = Filtro(args.termos)
        self.destinos = []
        if args.database_url:
            from armazenamento import ArmazenamentoPostgres
            self.destinos.append(ArmazenamentoPostgres(args.database_url))
        self.consultas = None
        if args.database_url and args.porta:
            from armazenamento import ConsultasPostgres
            self.consultas = ConsultasPostgres(args.database_url)
        if args.jsonl:
            from armazenamento import ArmazenamentoJsonl
            self.destinos.append(ArmazenamentoJsonl(args.saida))
        if not self.destinos:
            sys.exit("Nenhum destino: defina DATABASE_URL ou deixe os arquivos JSONL ligados.")
        self.cursor = None if args.sem_cursor else self._ler_cursor()
        self.parar = asyncio.Event()
        self.n_eventos = self.n_pt = self.n_relatos = 0
        self.por_fenomeno = {}
        self.ultimo_evento = None  # time.monotonic() do ultimo evento recebido
        self.inicio = time.monotonic()
        self.historico = None         # ColetaHistorica em andamento ou a ultima
        self._tarefa_historico = None

    def _ler_cursor(self):
        # usa o cursor mais recente entre os destinos (banco e arquivo)
        cursores = []
        for d in self.destinos:
            try:
                c = d.ler_cursor()
                if c:
                    cursores.append(c)
            except Exception as e:
                log.warning("nao consegui ler o cursor (%s)", e)
        return max(cursores) if cursores else None

    def _gravar(self, registro: dict):
        for d in self.destinos:
            d.gravar(registro)

    async def _descarregar(self):
        cursor = self.cursor
        for d in self.destinos:
            await asyncio.to_thread(d.descarregar, cursor)

    def processar(self, bruto: str):
        ev = json.loads(bruto)
        self.n_eventos += 1
        self.ultimo_evento = time.monotonic()
        if ev.get("time_us"):
            self.cursor = ev["time_us"]
        commit = ev.get("commit") or {}
        if ev.get("kind") != "commit" or commit.get("operation") != "create":
            return
        rec = commit.get("record") or {}
        if not self.args.todos_idiomas and not eh_portugues(rec):
            return
        self.n_pt += 1
        achados = self.filtro.classificar(texto_para_filtro(rec))
        if not achados:
            return
        self.n_relatos += 1
        for fen in achados:
            self.por_fenomeno[fen] = self.por_fenomeno.get(fen, 0) + 1
        reg = montar_registro(ev, achados, self.args.pseudonimizar)
        self._gravar(reg)
        if self.args.verbose:
            log.info("[%s] %s", ",".join(reg["fenomenos"]), reg["texto"][:140].replace("\n", " "))

    def estado(self) -> dict:
        atraso = None if self.ultimo_evento is None else round(time.monotonic() - self.ultimo_evento, 1)
        return {
            "status": "ok" if atraso is not None and atraso < 120 else "sem_eventos",
            "segundos_desde_ultimo_evento": atraso,
            "ligado_ha_segundos": round(time.monotonic() - self.inicio),
            "eventos": self.n_eventos,
            "posts_pt": self.n_pt,
            "relatos": self.n_relatos,
            "por_fenomeno": self.por_fenomeno,
        }

    async def _ciclo_gravacao(self):
        """Descarrega no banco a cada --lote-segundos e loga um resumo a cada --intervalo."""
        prox_resumo = time.monotonic() + self.args.intervalo
        while not self.parar.is_set():
            try:
                await asyncio.wait_for(self.parar.wait(), timeout=self.args.lote_segundos)
            except asyncio.TimeoutError:
                pass
            await self._descarregar()
            if time.monotonic() >= prox_resumo:
                prox_resumo += self.args.intervalo
                log.info("eventos=%d  posts_pt=%d  relatos=%d  %s",
                         self.n_eventos, self.n_pt, self.n_relatos,
                         json.dumps(self.por_fenomeno, ensure_ascii=False))

    # ------------------------------------------------------------ API HTTP

    async def responder(self, metodo: str, alvo: str, cabecalhos: dict = None):
        """Devolve (codigo HTTP, objeto JSON) para uma requisicao."""
        partes = urlsplit(alvo)
        caminho = partes.path.rstrip("/") or "/"
        q = {k: v[-1] for k, v in parse_qs(partes.query).items()}
        leitura = {"GET": None, "HEAD": None}
        rotas = {"/": (leitura, self._rota_saude), "/saude": (leitura, self._rota_saude),
                 "/relatos": (leitura, self._rota_relatos),
                 "/estatisticas": (leitura, self._rota_estatisticas),
                 "/historico": ({"GET": None, "HEAD": None, "POST": "token", "DELETE": "token"},
                                self._rota_historico)}
        if caminho not in rotas:
            return 404, {"erro": "caminho nao encontrado", "rotas": sorted(set(rotas) - {"/"})}
        metodos, rota = rotas[caminho]
        if metodo not in metodos:
            return 405, {"erro": "metodo nao permitido", "metodos": sorted(metodos)}
        if metodos[metodo] == "token":
            negado = self._checar_token(cabecalhos or {})
            if negado:
                return negado
        try:
            return await (rota(q, metodo) if caminho == "/historico" else rota(q))
        except ParametroInvalido as e:
            return 400, {"erro": str(e)}
        except Exception as e:
            log.warning("erro na API (%s %s): %s: %s", metodo, alvo, type(e).__name__, e)
            return 500, {"erro": "erro interno ao consultar o banco"}

    def _checar_token(self, cabecalhos):
        esperado = getattr(self.args, "token_historico", None)
        if not esperado:
            return 503, {"erro": "coleta historica pela API desligada: defina TOKEN_HISTORICO"}
        auth = cabecalhos.get("authorization", "")
        recebido = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
        if not hmac.compare_digest(recebido.encode(), esperado.encode()):
            return 401, {"erro": "token invalido; envie o cabecalho Authorization: Bearer <TOKEN_HISTORICO>"}
        return None

    async def _rota_saude(self, q):
        est = self.estado()
        # nos primeiros 2 minutos o coletor ainda esta conectando: responde 200
        ok = est["status"] == "ok" or est["ligado_ha_segundos"] < 120
        return (200 if ok else 503), est

    async def _rota_relatos(self, q):
        if self.consultas is None:
            return 503, {"erro": "sem banco configurado (DATABASE_URL)"}
        fen = q.get("fenomeno")
        if fen and fen not in self.filtro.padroes:
            raise ParametroInvalido(f"fenomeno desconhecido; use um de: {', '.join(self.filtro.padroes)}")
        origem = q.get("origem") or None
        if origem and origem not in ORIGENS:
            raise ParametroInvalido(f"origem deve ser uma de: {', '.join(ORIGENS)}")
        data_por = q.get("data_por") or "coletado_em"
        if data_por not in ("coletado_em", "criado_em"):
            raise ParametroInvalido("data_por deve ser coletado_em ou criado_em")
        limite = _inteiro(q, "limite", 50, 1, 500)
        antes = _inteiro(q, "antes_de_id", None, 1, None)
        desde, ate = _data_param(q, "desde"), _data_param(q, "ate")
        linhas = await asyncio.to_thread(self.consultas.relatos, fen, desde, ate, antes, limite,
                                         origem, data_por)
        resp = {"quantidade": len(linhas), "relatos": linhas}
        if len(linhas) == limite:
            resp["proxima_pagina_antes_de_id"] = linhas[-1]["id"]
        return 200, resp

    async def _rota_estatisticas(self, q):
        if self.consultas is None:
            return 503, {"erro": "sem banco configurado (DATABASE_URL)"}
        dias = _inteiro(q, "dias", 7, 1, 365)
        return 200, await asyncio.to_thread(self.consultas.estatisticas, dias)

    async def _rota_historico(self, q, metodo):
        h = self.historico
        rodando = h is not None and h.progresso["status"] in ("aguardando", "rodando")
        if metodo in ("GET", "HEAD"):
            if h is None:
                return 200, {"status": "nenhuma", "dica": "inicie com POST /historico?desde=AAAA-MM-DD"}
            return 200, h.progresso
        if metodo == "DELETE":
            if not rodando:
                return 409, {"erro": "nenhuma coleta historica em andamento"}
            h.parar.set()
            return 202, {"status": "parando", "progresso": h.progresso}
        # POST: inicia
        if rodando:
            return 409, {"erro": "ja existe uma coleta historica em andamento", "progresso": h.progresso}
        from historico import ClienteBluesky, ColetaHistorica, criar_destinos, termos_de_busca
        desde, ate = _data_param(q, "desde"), _data_param(q, "ate") or datetime.now(timezone.utc)
        if desde is None:
            raise ParametroInvalido("informe desde (ex.: ?desde=2026-11-01&ate=2026-11-08)")
        if ate <= desde:
            raise ParametroInvalido("ate deve ser depois de desde")
        if (ate - desde).days > 366:
            raise ParametroInvalido("periodo maximo de 366 dias por coleta")
        janela = _inteiro(q, "janela_horas", 24, 1, 24 * 31)
        busca = [t for t in q["busca"].split(",") if t.strip()] if q.get("busca") else termos_de_busca(self.args.termos)
        a = self.args
        if not getattr(a, "bsky_handle", None) or not getattr(a, "bsky_senha", None):
            return 503, {"erro": "defina BSKY_HANDLE e BSKY_APP_PASSWORD no servico"}
        destinos = await asyncio.to_thread(criar_destinos, a.database_url, a.jsonl, a.saida)
        if not destinos:
            return 503, {"erro": "sem destino: defina DATABASE_URL"}
        cliente = ClienteBluesky(a.bsky_handle, a.bsky_senha, getattr(a, "bsky_servico", None)
                                 or "https://bsky.social")
        todos = q.get("todos_idiomas", "").lower() in ("1", "true", "sim")
        self.historico = ColetaHistorica(cliente, self.filtro, destinos, busca, desde, ate, janela,
                                         todos, getattr(a, "pseudonimizar", False),
                                         verbose=getattr(a, "verbose", False))
        self._tarefa_historico = asyncio.create_task(asyncio.to_thread(self.historico.executar))
        log.info("coleta historica iniciada pela API: %s a %s", desde.isoformat(), ate.isoformat())
        return 202, self.historico.progresso

    async def _servidor_http(self):
        """Servidor HTTP minimo (sem dependencias): /saude, /relatos, /estatisticas e /historico."""
        async def atender(reader, writer):
            try:
                cab = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10)
                linhas = cab.decode("latin-1").split("\r\n")
                linha = linhas[0].split()
                cabecalhos = {}
                for l in linhas[1:]:
                    if ":" in l:
                        k, v = l.split(":", 1)
                        cabecalhos[k.strip().lower()] = v.strip()
                if len(linha) < 2:
                    codigo, obj, metodo = 400, {"erro": "requisicao invalida"}, "GET"
                else:
                    metodo = linha[0].upper()
                    codigo, obj = await self.responder(metodo, linha[1], cabecalhos)
                corpo = json.dumps(obj, ensure_ascii=False, default=_json_padrao).encode()
                writer.write(
                    f"HTTP/1.1 {codigo} {MOTIVOS.get(codigo, '')}\r\n"
                    f"Content-Type: application/json; charset=utf-8\r\n"
                    f"Access-Control-Allow-Origin: *\r\n"
                    f"Access-Control-Allow-Headers: Authorization\r\n"
                    f"Content-Length: {len(corpo)}\r\nConnection: close\r\n\r\n".encode()
                    + (b"" if metodo == "HEAD" else corpo))
                await writer.drain()
            except Exception:
                pass
            finally:
                writer.close()

        srv = await asyncio.start_server(atender, "0.0.0.0", self.args.porta)
        log.info("API HTTP em http://0.0.0.0:%d (/saude, /relatos, /estatisticas, /historico)", self.args.porta)
        async with srv:
            await self.parar.wait()

    async def _conectar(self, url_base: str):
        url = f"{url_base}?wantedCollections={COLECAO}"
        if self.cursor:
            url += f"&cursor={self.cursor - RECUO_US}"
        log.info("conectando em %s", url)
        async with websockets.connect(url, max_size=2**22, ping_interval=30) as ws:
            while not self.parar.is_set():
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=60)
                except asyncio.TimeoutError:
                    raise ConnectionError("60 s sem eventos")
                try:
                    self.processar(msg)
                except Exception as e:  # um post malformado nao derruba o coletor
                    log.debug("evento ignorado: %s", e)

    async def rodar(self):
        tarefas = [asyncio.create_task(self._ciclo_gravacao())]
        if self.args.porta:
            tarefas.append(asyncio.create_task(self._servidor_http()))
        i, espera = 0, 1
        while not self.parar.is_set():
            antes = self.n_eventos
            try:
                await self._conectar(SERVIDORES[i % len(SERVIDORES)])
                espera = 1
            except Exception as e:
                if self.parar.is_set():
                    break
                if self.n_eventos > antes:  # a conexao funcionou antes de cair
                    espera = 1
                log.warning("conexao caiu (%s); tentando de novo em %d s", e, espera)
                i += 1
                try:
                    await asyncio.wait_for(self.parar.wait(), timeout=espera)
                except asyncio.TimeoutError:
                    pass
                espera = min(espera * 2, 60)
        if self.historico is not None:
            self.historico.parar.set()
        if self._tarefa_historico is not None:
            await asyncio.gather(self._tarefa_historico, return_exceptions=True)
        await asyncio.gather(*tarefas)
        for d in self.destinos:
            await asyncio.to_thread(d.fechar, self.cursor)
        if self.consultas is not None:
            self.consultas.fechar()


def _env_bool(nome, padrao):
    v = os.environ.get(nome)
    return padrao if v is None else v.strip().lower() in ("1", "true", "sim", "yes", "on")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--database-url", default=os.environ.get("DATABASE_URL"),
                    help="Postgres de destino (padrao: variavel DATABASE_URL)")
    ap.add_argument("--sem-jsonl", dest="jsonl", action="store_false",
                    default=_env_bool("SALVAR_JSONL", True),
                    help="nao grava arquivos JSONL (ou SALVAR_JSONL=0)")
    ap.add_argument("--saida", default=os.environ.get("PASTA_DADOS", "dados"),
                    help="pasta dos arquivos JSONL (padrao: dados)")
    ap.add_argument("--termos", default=str(Path(__file__).with_name("termos.json")))
    ap.add_argument("--porta", type=int, default=int(os.environ.get("PORT", "0") or 0),
                    help="porta do endpoint HTTP de saude (padrao: variavel PORT; 0 = desligado)")
    ap.add_argument("--duracao", type=int, default=0, help="segundos para rodar (0 = sem limite)")
    ap.add_argument("--intervalo", type=int, default=60, help="segundos entre resumos no log")
    ap.add_argument("--lote-segundos", type=float, default=5, help="segundos entre gravacoes no banco")
    ap.add_argument("--todos-idiomas", action="store_true", help="nao exige idioma pt no post")
    ap.add_argument("--pseudonimizar", action="store_true", default=_env_bool("PSEUDONIMIZAR", False),
                    help="grava hash do autor em vez do DID (ou PSEUDONIMIZAR=1)")
    ap.add_argument("--sem-cursor", action="store_true", help="ignora o cursor salvo e comeca do agora")
    ap.add_argument("-v", "--verbose", action="store_true", help="mostra cada relato no log")
    args = ap.parse_args()
    # coleta historica pela API (POST /historico); segredos so por variavel de ambiente
    args.token_historico = os.environ.get("TOKEN_HISTORICO") or None
    args.bsky_handle = os.environ.get("BSKY_HANDLE") or None
    args.bsky_senha = os.environ.get("BSKY_APP_PASSWORD") or None
    args.bsky_servico = os.environ.get("BSKY_SERVICO") or None

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    col = Coletor(args)
    log.info("destinos: %s", ", ".join(type(d).__name__.replace("Armazenamento", "") for d in col.destinos))

    async def principal():
        loop = asyncio.get_running_loop()
        for s in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(s, col.parar.set)
            except NotImplementedError:  # Windows
                pass
        if args.duracao:
            loop.call_later(args.duracao, col.parar.set)
        await col.rodar()

    try:
        asyncio.run(principal())
    except KeyboardInterrupt:
        for d in col.destinos:
            d.fechar(col.cursor)
    log.info("fim: %d relatos encontrados", col.n_relatos)


if __name__ == "__main__":
    sys.exit(main())
