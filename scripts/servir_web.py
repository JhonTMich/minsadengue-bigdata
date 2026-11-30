"""Sirve la web en local: nube/web en la raíz y <base>/web/datos en /datos/, como en el bucket.

    python scripts/servir_web.py --base data/_nube --puerto 8000
"""

import argparse
import functools
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

RAIZ = Path(__file__).resolve().parents[1]


class Manejador(SimpleHTTPRequestHandler):
    def __init__(self, *args, datos, **kwargs):
        self.datos = datos
        super().__init__(*args, directory=str(RAIZ / "nube/web"), **kwargs)

    def translate_path(self, path):
        ruta = unquote(urlsplit(path).path)
        if ruta.startswith("/datos/"):
            destino = (self.datos / ruta.removeprefix("/datos/")).resolve()
            # No servir nada fuera de la carpeta de datos.
            return str(destino) if destino.is_relative_to(self.datos.resolve()) else str(self.datos / "__no__")
        return super().translate_path(path)

    def end_headers(self):
        self.send_header("Cache-Control", "no-cache")
        super().end_headers()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", type=Path, default=RAIZ / "data/_nube")
    parser.add_argument("--puerto", type=int, default=8000)
    args = parser.parse_args()
    manejador = functools.partial(Manejador, datos=args.base / "web/datos")
    servidor = ThreadingHTTPServer(("127.0.0.1", args.puerto), manejador)
    print(f"Web en http://127.0.0.1:{args.puerto}/  (datos: {args.base / 'web/datos'})", flush=True)
    servidor.serve_forever()


if __name__ == "__main__":
    main()
