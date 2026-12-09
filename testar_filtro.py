#!/usr/bin/env python3
"""Testes do filtro com frases de exemplo. Rode: python testar_filtro.py"""
import json, sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
from coletor import Filtro, Coletor

f = Filtro(Path(__file__).with_name("termos.json"))

POSITIVOS = {
    "Caiu um granizo do tamanho de um ovo aqui em Erechim": "granizo",
    "Chuva de pedra agora em Curitiba, amassou o carro todo": "granizo",
    "Que temporal em Porto Alegre, a rua alagou toda": "chuva_forte",
    "Rua alagada no Jardim Ângela, água na canela": "alagamento_enchente",
    "Vendaval destelhou metade das casas do bairro": "vendaval",
    "Filmei um tornado perto de Chapecó agora": "tornado",
    "Nuvem funil se formando sobre a BR-282": "tornado",
    "Enxurrada arrastou um carro na ladeira aqui": "enxurrada",
    "O rio Taquari subiu 3 metros em 6 horas": "cheia_rio",
    "Queda de barreira na serra, BR-376 interditada": "deslizamento",
    "Deslizamento de terra atingiu duas casas em Petrópolis": "deslizamento",
    "Caiu um raio no prédio aqui do lado, que susto": "raios",
    "Muita trovoada e relâmpago em BH agora": "raios",
    "Neblina forte na Dutra, visibilidade zero": "neblina_nevoeiro",
    "Nevoeiro fechou o aeroporto de Guarulhos": "neblina_nevoeiro",
}
NEGATIVOS = [
    "Foi tornado público o resultado do concurso",
    "Que chuva de gols nesse jogo do Grêmio",
    "Votação do marco temporal no STF hoje",
    "Estou transbordando de felicidade",
    "Fiz um raio-x do joelho ontem",
    "Tempestade de ideias na reunião de amanhã",
    "Hoje o dia está lindo e ensolarado",
]

erros = 0
for txt, esperado in POSITIVOS.items():
    r = f.classificar(txt)
    ok = esperado in r
    erros += not ok
    print(("OK   " if ok else "FALHA"), esperado.ljust(20), txt, "->", r)
for txt in NEGATIVOS:
    r = f.classificar(txt)
    ok = not r
    erros += not ok
    print(("OK   " if ok else "FALHA"), "(negativo)".ljust(20), txt, "->", r)

# teste ponta a ponta com um evento no formato do Jetstream
class A:  # argumentos minimos
    saida = tempfile.mkdtemp(); termos = str(Path(__file__).with_name("termos.json"))
    sem_cursor = True; todos_idiomas = False; pseudonimizar = True; verbose = False
    database_url = None; jsonl = True
col = Coletor(A)
ev = {"did": "did:plc:exemplo123", "time_us": 1765300000000000, "kind": "commit",
      "commit": {"rev": "x", "operation": "create", "collection": "app.bsky.feed.post", "rkey": "3abc",
                 "record": {"$type": "app.bsky.feed.post", "text": "Granizo enorme agora em Lages #granizo",
                            "langs": ["pt"], "createdAt": "2026-12-09T17:00:00Z",
                            "facets": [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "granizo"}]}],
                            "embed": {"$type": "app.bsky.embed.images", "images": [{"alt": "pedras de gelo no quintal"}]}}}}
col.processar(json.dumps(ev))
ev2 = json.loads(json.dumps(ev)); ev2["commit"]["record"]["langs"] = ["en"]
col.processar(json.dumps(ev2))  # deve ser ignorado (idioma)
arqs = list(Path(A.saida).glob("relatos_*.jsonl"))
linhas = [json.loads(l) for a in arqs for l in open(a, encoding="utf-8")]
ok = len(linhas) == 1 and linhas[0]["fenomenos"] == ["granizo"] and linhas[0]["hashtags"] == ["granizo"]
erros += not ok
print(("OK   " if ok else "FALHA"), "ponta a ponta".ljust(20), json.dumps(linhas, ensure_ascii=False)[:300])

print(f"\n{erros} falha(s)")
sys.exit(1 if erros else 0)
