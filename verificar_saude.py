"""HEALTHCHECK do Docker: usa o endpoint HTTP se PORT estiver definida; senao, o estado.json."""
import os, sys, time, urllib.request

porta = os.environ.get("PORT")
if porta:
    try:
        urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            f"http://127.0.0.1:{porta}/saude", timeout=5)
        sys.exit(0)
    except Exception:
        sys.exit(1)
p = os.path.join(os.environ.get("PASTA_DADOS", "/app/dados"), "estado.json")
sys.exit(0 if os.path.exists(p) and time.time() - os.path.getmtime(p) < 300 else 1)
