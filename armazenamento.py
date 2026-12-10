"""
Destinos dos relatos: arquivos JSONL e/ou Postgres.

O Postgres e usado quando ha uma DATABASE_URL (Supabase, Postgres do INPE
ou qualquer Postgres 15+). A estrutura das tabelas esta em sql/schema.sql.
"""
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("coletor")


class ArmazenamentoJsonl:
    """Um arquivo relatos_AAAA-MM-DD.jsonl por dia, mais estado.json com o cursor."""

    def __init__(self, pasta):
        self.pasta = Path(pasta)
        self.pasta.mkdir(parents=True, exist_ok=True)
        teste = self.pasta / ".teste_escrita"
        try:
            teste.write_text("ok")
            teste.unlink()
        except OSError as e:
            sys.exit(f"Sem permissao para gravar em {self.pasta.resolve()}: {e}. "
                     "No Docker em Linux, rode: sudo chown -R 1000:1000 dados")
        self.arq_estado = self.pasta / "estado.json"

    def ler_cursor(self):
        try:
            return json.loads(self.arq_estado.read_text())["cursor"]
        except Exception:
            return None

    def salvar_cursor(self, cursor):
        if cursor:
            self.arq_estado.write_text(json.dumps({"cursor": cursor}))

    def gravar(self, registro):
        dia = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        with open(self.pasta / f"relatos_{dia}.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(registro, ensure_ascii=False) + "\n")

    def descarregar(self, cursor):
        self.salvar_cursor(cursor)

    def fechar(self, cursor):
        self.salvar_cursor(cursor)


def _data(texto):
    """createdAt do Bluesky -> datetime, ou None se vier malformado."""
    if not texto:
        return None
    try:
        t = texto.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(t)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


class ArmazenamentoPostgres:
    """
    Grava em lote na tabela relatos (ignora duplicados pela uri) e guarda o
    cursor em coletor_estado. Se o banco cair, guarda os relatos em memoria
    (ate LIMITE_FILA) e tenta de novo no proximo ciclo.
    """

    COLUNAS = ("uri", "url", "autor", "criado_em", "coletado_em", "time_us", "texto",
               "idiomas", "fenomenos", "termos", "hashtags", "links", "n_imagens",
               "alt_imagens", "tem_video", "eh_resposta", "origem")
    LIMITE_FILA = 50_000

    def __init__(self, url, nome="bluesky"):
        import psycopg  # so exigido quando ha DATABASE_URL
        from psycopg.types.json import Jsonb
        self._psycopg, self._Jsonb = psycopg, Jsonb
        self.url, self.nome = url, nome
        self.fila = []
        self.conn = None
        self.total_gravado = 0
        self._conectar()  # falha logo na partida se a URL estiver errada

    def _conectar(self):
        if self.conn is None or self.conn.closed:
            # prepare_threshold=None: compativel com o pooler em modo transacao (porta 6543)
            self.conn = self._psycopg.connect(self.url, autocommit=True,
                                              prepare_threshold=None, connect_timeout=15)
            log.info("conectado ao Postgres")
        return self.conn

    def ler_cursor(self):
        with self._conectar().cursor() as cur:
            cur.execute("select cursor_us from coletor_estado where id = %s", (self.nome,))
            linha = cur.fetchone()
        return linha[0] if linha else None

    def gravar(self, registro):
        r = dict(registro)
        r["criado_em"] = _data(r.get("criado_em"))
        r["coletado_em"] = _data(r.get("coletado_em")) or datetime.now(timezone.utc)
        r["termos"] = self._Jsonb(r.get("termos") or {})
        r["origem"] = r.get("origem") or "tempo_real"
        self.fila.append(tuple(r.get(c) for c in self.COLUNAS))
        if len(self.fila) > self.LIMITE_FILA:
            self.fila = self.fila[-self.LIMITE_FILA:]
            log.warning("fila do banco cheia; descartando os relatos mais antigos")

    def descarregar(self, cursor):
        """Grava a fila e o cursor numa transacao. Chamado a cada poucos segundos."""
        lote, self.fila = self.fila, []
        if not lote and not cursor:
            return
        sql = (f"insert into relatos ({', '.join(self.COLUNAS)}) "
               f"values ({', '.join(['%s'] * len(self.COLUNAS))}) "
               "on conflict (uri) do nothing")
        try:
            conn = self._conectar()
            with conn.transaction(), conn.cursor() as cur:
                if lote:
                    cur.executemany(sql, lote)
                if cursor:
                    cur.execute(
                        "insert into coletor_estado (id, cursor_us, atualizado_em) values (%s, %s, now()) "
                        "on conflict (id) do update set cursor_us = excluded.cursor_us, atualizado_em = now()",
                        (self.nome, cursor))
            self.total_gravado += len(lote)
        except Exception as e:
            self.fila = lote + self.fila  # devolve o lote para a proxima tentativa
            log.warning("erro ao gravar no Postgres (%s: %s); %d relatos aguardando nova tentativa",
                        type(e).__name__, str(e).strip()[:200], len(self.fila))
            try:
                if self.conn is not None:
                    self.conn.close()
            except Exception:
                pass
            self.conn = None

    def fechar(self, cursor):
        self.descarregar(cursor)
        if self.conn is not None:
            self.conn.close()


class ConsultasPostgres:
    """
    Leituras para a API HTTP (/relatos e /estatisticas). Usa uma conexao
    propria, separada da que grava, para uma nao atrapalhar a outra.
    """

    CAMPOS_RELATO = ("id", "url", "criado_em", "coletado_em", "texto", "fenomenos",
                     "termos", "hashtags", "n_imagens", "tem_video", "eh_resposta", "origem")

    def __init__(self, url):
        import psycopg
        from psycopg.rows import dict_row
        self._psycopg, self._dict_row = psycopg, dict_row
        self.url = url
        self.conn = None

    def _executar(self, sql, params=()):
        for tentativa in (1, 2):  # reconecta uma vez se a conexao tiver caido
            try:
                if self.conn is None or self.conn.closed:
                    self.conn = self._psycopg.connect(
                        self.url, autocommit=True, prepare_threshold=None,
                        connect_timeout=15, row_factory=self._dict_row)
                with self.conn.cursor() as cur:
                    cur.execute("set statement_timeout = '15s'")
                    cur.execute(sql, params)
                    return cur.fetchall()
            except self._psycopg.OperationalError:
                try:
                    if self.conn is not None:
                        self.conn.close()
                except Exception:
                    pass
                self.conn = None
                if tentativa == 2:
                    raise

    def relatos(self, fenomeno=None, desde=None, ate=None, antes_de_id=None, limite=50,
                origem=None, data_por="coletado_em"):
        """Relatos mais recentes primeiro (por id). antes_de_id serve para paginar.
        desde/ate filtram pela hora da coleta ou, com data_por='criado_em', pela hora do post."""
        coluna = {"coletado_em": "coletado_em", "criado_em": "criado_em"}[data_por]
        filtros, params = [], []
        if fenomeno:
            filtros.append("fenomenos @> array[%s]::text[]")
            params.append(fenomeno)
        if origem:
            filtros.append("origem = %s")
            params.append(origem)
        if desde:
            filtros.append(f"{coluna} >= %s")
            params.append(desde)
        if ate:
            filtros.append(f"{coluna} < %s")
            params.append(ate)
        if antes_de_id:
            filtros.append("id < %s")
            params.append(antes_de_id)
        where = ("where " + " and ".join(filtros)) if filtros else ""
        sql = (f"select {', '.join(self.CAMPOS_RELATO)} from relatos {where} "
               "order by id desc limit %s")
        return self._executar(sql, (*params, limite))

    def estatisticas(self, dias=7):
        geral = self._executar(
            "select count(*) as total, min(coletado_em) as primeiro_coletado_em, "
            "max(coletado_em) as ultimo_coletado_em from relatos")[0]
        periodo = "coletado_em >= now() - make_interval(days => %s)"
        por_fenomeno = self._executar(
            f"select f as fenomeno, count(*) as total from relatos, unnest(fenomenos) f "
            f"where {periodo} group by 1 order by 2 desc", (dias,))
        por_dia = self._executar(
            "select (coletado_em at time zone 'America/Sao_Paulo')::date as dia, "
            "f as fenomeno, count(*) as total from relatos, unnest(fenomenos) f "
            f"where {periodo} group by 1, 2 order by 1 desc, 3 desc", (dias,))
        por_origem = self._executar("select origem, count(*) as total from relatos group by 1")
        estado = self._executar("select id, cursor_us, atualizado_em from coletor_estado")
        total_periodo = self._executar(
            f"select count(*) as n from relatos where {periodo}", (dias,))[0]["n"]
        return {
            "total_relatos": geral["total"],
            "primeiro_coletado_em": geral["primeiro_coletado_em"],
            "ultimo_coletado_em": geral["ultimo_coletado_em"],
            "dias": dias,
            "relatos_no_periodo": total_periodo,
            "por_origem": {r["origem"]: r["total"] for r in por_origem},
            "por_fenomeno": {r["fenomeno"]: r["total"] for r in por_fenomeno},
            "por_dia": por_dia,
            "coletor_estado": estado,
        }

    def fechar(self):
        if self.conn is not None:
            self.conn.close()
