#!/usr/bin/env python3
"""
Coleta historica de relatos no Bluesky (backfill).

O Jetstream so guarda cerca de 24 h. Para periodos mais antigos, este modulo
usa a busca do Bluesky (app.bsky.feed.searchPosts), procurando cada termo de
"busca" do termos.json em portugues, dentro de um periodo, pagina por pagina.
Cada post encontrado passa pelo MESMO filtro do coletor em tempo real e vai
para a mesma tabela relatos, com origem = 'historico'. Posts repetidos (mesma
uri) sao ignorados pelo banco.

A busca exige login: use uma senha de app do Bluesky (Configuracoes >
Privacidade e seguranca > Senhas de app), nunca a senha principal.

Uso:
    export BSKY_HANDLE=seu.handle.bsky.social BSKY_APP_PASSWORD=xxxx-xxxx-xxxx-xxxx
    export DATABASE_URL=postgresql://...
    python historico.py --desde 2026-11-01 --ate 2026-11-08
    python historico.py --desde 2026-11-01 --busca granizo,"chuva de pedra" --simular -v

Tambem pode ser disparado pela API HTTP do coletor: POST /historico (veja o README).
"""
import argparse
import json
import logging
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from coletor import Filtro, eh_portugues, montar_registro, texto_para_filtro

log = logging.getLogger("coletor")

SERVICO_PADRAO = "https://bsky.social"
MAX_PAGINAS = 100  # por termo e janela (100 x 100 posts); acima disso, use janelas menores


class ErroBluesky(Exception):
    def __init__(self, status, erro, mensagem=""):
        super().__init__(f"HTTP {status} {erro}: {mensagem}".strip())
        self.status, self.erro, self.mensagem = status, erro, mensagem


# ---------------------------------------------------------------- cliente XRPC

class ClienteBluesky:
    """Cliente minimo do Bluesky (so biblioteca padrao): login, renovacao do token e busca."""

    def __init__(self, handle, senha_app, servico=SERVICO_PADRAO, pausa=0.25, timeout=30,
                 dormir=time.sleep):
        if not handle or not senha_app:
            raise ValueError("defina BSKY_HANDLE e BSKY_APP_PASSWORD (senha de app do Bluesky)")
        self.handle, self.senha = handle.lstrip("@"), senha_app
        self.servico = self.pds = servico.rstrip("/")
        self.pausa, self.timeout, self.dormir = pausa, timeout, dormir
        self.acesso = self.renovacao = None
        self.n_requisicoes = 0

    def _http(self, metodo, base, nsid, params=None, corpo=None, token=None):
        url = f"{base}/xrpc/{nsid}"
        if params:
            url += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        dados = None if corpo is None else json.dumps(corpo).encode()
        req = urllib.request.Request(url, data=dados, method=metodo)
        req.add_header("Accept", "application/json")
        req.add_header("User-Agent", "coletor-tempo-severo (pesquisa)")
        if dados is not None:
            req.add_header("Content-Type", "application/json")
        if token:
            req.add_header("Authorization", f"Bearer {token}")
        self.n_requisicoes += 1
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            try:
                j = json.loads(e.read() or b"{}")
            except ValueError:
                j = {}
            err = ErroBluesky(e.code, j.get("error", e.reason), j.get("message", ""))
            err.cabecalhos = dict(e.headers or {})
            raise err from None

    def entrar(self):
        s = self._http("POST", self.servico, "com.atproto.server.createSession",
                       corpo={"identifier": self.handle, "password": self.senha})
        self._guardar_sessao(s)
        log.info("login no Bluesky como %s (PDS %s)", s.get("handle", self.handle), self.pds)

    def _guardar_sessao(self, s):
        self.acesso, self.renovacao = s["accessJwt"], s["refreshJwt"]
        # contas fora do bsky.social: as chamadas vao para o PDS indicado no didDoc
        for svc in (s.get("didDoc") or {}).get("service") or []:
            if svc.get("id", "").endswith("#atproto_pds") and svc.get("serviceEndpoint"):
                self.pds = svc["serviceEndpoint"].rstrip("/")

    def _renovar(self):
        try:
            self._guardar_sessao(self._http("POST", self.pds, "com.atproto.server.refreshSession",
                                            token=self.renovacao))
        except ErroBluesky:
            self.entrar()

    def chamar(self, nsid, params):
        """GET autenticado, com renovacao do token e espera em caso de limite (429) ou erro 5xx."""
        if self.acesso is None:
            self.entrar()
        falhas = 0
        while True:
            try:
                r = self._http("GET", self.pds, nsid, params, token=self.acesso)
                if self.pausa:
                    self.dormir(self.pausa)
                return r
            except ErroBluesky as e:
                if e.status in (400, 401) and e.erro in ("ExpiredToken", "InvalidToken", "AuthenticationRequired"):
                    self._renovar()
                    continue
                if e.status == 429 or e.status >= 500:
                    falhas += 1
                    if falhas > 5:
                        raise
                    espera = self._espera_limite(e, falhas)
                    log.warning("Bluesky respondeu %s; esperando %d s", e.status, espera)
                    self.dormir(espera)
                    continue
                raise

    @staticmethod
    def _espera_limite(e, falhas):
        cab = {k.lower(): v for k, v in getattr(e, "cabecalhos", {}).items()}
        try:
            if "retry-after" in cab:
                return max(1, min(int(cab["retry-after"]), 600))
            if "ratelimit-reset" in cab:  # epoch em segundos
                return max(1, min(int(cab["ratelimit-reset"]) - int(time.time()), 600))
        except ValueError:
            pass
        return min(2 ** falhas * 5, 300)

    def buscar_posts(self, q, desde, ate, lang="pt", cursor=None, limite=100):
        return self.chamar("app.bsky.feed.searchPosts", {
            "q": q, "sort": "latest", "since": _iso(desde), "until": _iso(ate),
            "lang": lang, "limit": limite, "cursor": cursor})


# ---------------------------------------------------------------- utilidades

def _iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def ler_data(texto, nome="data"):
    """AAAA-MM-DD ou data/hora ISO 8601; sem fuso, assume UTC."""
    try:
        dt = datetime.fromisoformat(texto.strip().replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        raise ValueError(f"{nome} deve ser uma data ISO, ex.: 2026-12-10 ou 2026-12-10T15:00:00-03:00")
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def janelas(desde, ate, horas):
    """Divide [desde, ate) em pedacos de `horas`, do mais recente para o mais antigo."""
    passo = timedelta(hours=horas)
    fim = ate
    while fim > desde:
        ini = max(desde, fim - passo)
        yield ini, fim
        fim = ini


def termos_de_busca(caminho_termos):
    cfg = json.loads(Path(caminho_termos).read_text(encoding="utf-8"))
    busca = cfg.get("busca")
    if not busca:
        raise ValueError(f"{caminho_termos} nao tem a lista 'busca' (termos para a coleta historica)")
    return busca


def _consulta(termo):
    # frases vao entre aspas para a busca do Bluesky procurar a expressao exata
    termo = termo.strip()
    return f'"{termo}"' if " " in termo and not termo.startswith('"') else termo


def criar_destinos(database_url=None, jsonl=False, saida="dados"):
    destinos = []
    if database_url:
        from armazenamento import ArmazenamentoPostgres
        destinos.append(ArmazenamentoPostgres(database_url))
    if jsonl:
        from armazenamento import ArmazenamentoJsonl
        destinos.append(ArmazenamentoJsonl(saida))
    return destinos


def post_para_evento(post):
    """PostView da busca -> o mesmo formato de evento do Jetstream usado por montar_registro."""
    uri = post["uri"]
    return {"did": post["author"]["did"], "time_us": None,
            "commit": {"rkey": uri.rsplit("/", 1)[-1], "record": post.get("record") or {}}}


# ---------------------------------------------------------------- coleta

class ColetaHistorica:
    """
    Executa uma coleta historica (bloqueante; na API roda numa thread).
    `progresso` pode ser lido a qualquer momento; `parar.set()` interrompe.
    """

    def __init__(self, cliente, filtro, destinos, busca, desde, ate, janela_horas=24,
                 todos_idiomas=False, pseudonimizar=False, max_paginas=MAX_PAGINAS, verbose=False):
        if ate <= desde:
            raise ValueError("'ate' deve ser depois de 'desde'")
        self.cliente, self.filtro, self.destinos = cliente, filtro, destinos
        self.busca = [b for b in busca if b.strip()]
        self.desde, self.ate, self.janela_horas = desde, ate, janela_horas
        self.todos_idiomas, self.pseudonimizar = todos_idiomas, pseudonimizar
        self.max_paginas, self.verbose = max_paginas, verbose
        self.parar = threading.Event()
        self._vistos = set()
        n_janelas = len(list(janelas(desde, ate, janela_horas)))
        self.progresso = {
            "status": "aguardando", "desde": desde.isoformat(), "ate": ate.isoformat(),
            "janela_horas": janela_horas, "termos_busca": self.busca,
            "etapas_total": n_janelas * len(self.busca), "etapas_feitas": 0,
            "janela_atual": None, "requisicoes": 0, "posts_vistos": 0, "posts_pt": 0,
            "relatos": 0, "por_fenomeno": {}, "avisos": [], "erro": None,
            "iniciado_em": None, "terminado_em": None,
        }

    def executar(self):
        p = self.progresso
        p["status"], p["iniciado_em"] = "rodando", _agora()
        try:
            for ini, fim in janelas(self.desde, self.ate, self.janela_horas):
                p["janela_atual"] = [ini.isoformat(), fim.isoformat()]
                for termo in self.busca:
                    if self.parar.is_set():
                        p["status"] = "cancelada"
                        return p
                    self._buscar(termo, ini, fim)
                    p["etapas_feitas"] += 1
                    self._descarregar()
                log.info("historico: janela %s a %s pronta; %d relatos ate agora",
                         ini.date(), fim.date(), p["relatos"])
            p["status"] = "concluida"
        except Exception as e:
            p["status"], p["erro"] = "erro", f"{type(e).__name__}: {e}"
            log.warning("coleta historica falhou: %s", p["erro"])
        finally:
            p["requisicoes"] = self.cliente.n_requisicoes
            p["terminado_em"] = _agora()
            self._fechar()
        return p

    def _buscar(self, termo, ini, fim):
        cursor = None
        lang = None if self.todos_idiomas else "pt"
        for _ in range(self.max_paginas):
            if self.parar.is_set():
                return
            r = self.cliente.buscar_posts(_consulta(termo), ini, fim, lang=lang, cursor=cursor)
            self.progresso["requisicoes"] = self.cliente.n_requisicoes
            for post in r.get("posts") or []:
                self._processar(post)
            cursor = r.get("cursor")
            if not cursor or not r.get("posts"):
                return
        aviso = (f"'{termo}' em {ini.isoformat()}..{fim.isoformat()} passou de "
                 f"{self.max_paginas} paginas; use --janela-horas menor para nao perder posts")
        log.warning(aviso)
        self.progresso["avisos"].append(aviso)

    def _processar(self, post):
        p = self.progresso
        uri = post.get("uri")
        if not uri or uri in self._vistos:  # o mesmo post aparece em varios termos
            return
        self._vistos.add(uri)
        p["posts_vistos"] += 1
        rec = post.get("record") or {}
        if not self.todos_idiomas and not eh_portugues(rec):
            return
        p["posts_pt"] += 1
        achados = self.filtro.classificar(texto_para_filtro(rec))
        if not achados:
            return
        reg = montar_registro(post_para_evento(post), achados, self.pseudonimizar, origem="historico")
        for d in self.destinos:
            d.gravar(reg)
        p["relatos"] += 1
        for fen in achados:
            p["por_fenomeno"][fen] = p["por_fenomeno"].get(fen, 0) + 1
        if self.verbose:
            log.info("[%s] %s %s", ",".join(reg["fenomenos"]), reg["criado_em"],
                     reg["texto"][:140].replace("\n", " "))

    def _descarregar(self):
        for d in self.destinos:
            d.descarregar(None)  # None: nao mexe no cursor do coletor em tempo real

    def _fechar(self):
        for d in self.destinos:
            try:
                d.descarregar(None)
                if hasattr(d, "conn") and d.conn is not None:
                    d.conn.close()
            except Exception as e:
                log.warning("erro ao fechar destino: %s", e)


def _agora():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------- linha de comando

class _Simulado:
    """Destino que so imprime (para --simular)."""
    def gravar(self, r):
        print(json.dumps({k: r[k] for k in ("criado_em", "url", "fenomenos", "texto")}, ensure_ascii=False))
    def descarregar(self, cursor):
        pass


def main(argv=None):
    from coletor import _env_bool
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--desde", required=True, help="inicio do periodo (AAAA-MM-DD ou ISO; sem fuso = UTC)")
    ap.add_argument("--ate", help="fim do periodo, exclusivo (padrao: agora)")
    ap.add_argument("--busca", help="termos separados por virgula (padrao: lista 'busca' do termos.json)")
    ap.add_argument("--janela-horas", type=float, default=24,
                    help="tamanho de cada fatia do periodo, em horas (padrao 24)")
    ap.add_argument("--todos-idiomas", action="store_true", help="nao exige idioma pt")
    ap.add_argument("--pseudonimizar", action="store_true", default=_env_bool("PSEUDONIMIZAR", False))
    ap.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    ap.add_argument("--sem-jsonl", dest="jsonl", action="store_false", default=_env_bool("SALVAR_JSONL", True))
    ap.add_argument("--saida", default=os.environ.get("PASTA_DADOS", "dados"))
    ap.add_argument("--termos", default=str(Path(__file__).with_name("termos.json")))
    ap.add_argument("--servico", default=os.environ.get("BSKY_SERVICO", SERVICO_PADRAO),
                    help="servidor de login do Bluesky (padrao https://bsky.social)")
    ap.add_argument("--simular", action="store_true", help="nao grava nada; so mostra os relatos")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    try:
        desde = ler_data(args.desde, "--desde")
        ate = ler_data(args.ate, "--ate") if args.ate else datetime.now(timezone.utc)
        busca = args.busca.split(",") if args.busca else termos_de_busca(args.termos)
        cliente = ClienteBluesky(os.environ.get("BSKY_HANDLE"), os.environ.get("BSKY_APP_PASSWORD"),
                                 args.servico)
    except ValueError as e:
        sys.exit(str(e))
    destinos = [_Simulado()] if args.simular else criar_destinos(args.database_url, args.jsonl, args.saida)
    if not destinos:
        sys.exit("Nenhum destino: defina DATABASE_URL, deixe os arquivos JSONL ligados ou use --simular.")

    coleta = ColetaHistorica(cliente, Filtro(args.termos), destinos, busca, desde, ate,
                             args.janela_horas, args.todos_idiomas, args.pseudonimizar,
                             verbose=args.verbose)
    log.info("coleta historica de %s a %s: %d termos x %d janelas",
             desde.isoformat(), ate.isoformat(), len(coleta.busca),
             coleta.progresso["etapas_total"] // max(1, len(coleta.busca)))
    try:
        p = coleta.executar()
    except KeyboardInterrupt:
        coleta.parar.set()
        p = coleta.progresso
        p["status"] = "cancelada"
    resumo = {k: p[k] for k in ("status", "requisicoes", "posts_vistos", "posts_pt", "relatos",
                                "por_fenomeno", "erro")}
    log.info("fim: %s", json.dumps(resumo, ensure_ascii=False))
    return 0 if p["status"] == "concluida" else 1


if __name__ == "__main__":
    sys.exit(main())
