"""Descarga del portal de datos abiertos la publicación vigente de vigilancia de dengue.

El dataset tiene un recurso CSV con id fijo; cuando el MINSA publica otro corte cambia el
nombre del archivo (..._2000_2025_0.csv), no el recurso. Por eso la URL se pide a la API
del portal en cada corrida y nunca se fija en el código.

El firewall del portal rechaza el agente por defecto de curl y urllib (HTTP 418). El
cliente se identifica con su propio nombre; no se hace pasar por un navegador.
"""

import argparse
import hashlib
import json
import urllib.request
from pathlib import Path

DATASET = "vigilancia-epidemiol%C3%B3gica-de-dengue"
API = f"https://www.datosabiertos.gob.pe/api/3/action/package_show?id={DATASET}"
AGENTE = "minsadengue-bigdata/1.0 (proyecto academico; datos abiertos)"
BLOQUE = 1024 * 1024


def pedir(url, timeout=120, abrir=urllib.request.urlopen):
    return abrir(urllib.request.Request(url, headers={"User-Agent": AGENTE}), timeout=timeout)


def elegir_recurso(respuesta):
    """El CSV vigente del dataset. Falla si hay cero o varios: elegir uno a ciegas mezclaría cortes."""
    if not respuesta.get("success"):
        raise ValueError("La API del portal no devolvió el dataset de dengue.")
    resultado = respuesta["result"]
    paquete = resultado[0] if isinstance(resultado, list) else resultado
    csv = [r for r in paquete.get("resources", []) if str(r.get("format", "")).lower() == "csv"]
    if len(csv) != 1:
        raise ValueError(f"Se esperaba un recurso CSV en el dataset y hay {len(csv)}; revisar el portal.")
    recurso = csv[0]
    if not str(recurso.get("url", "")).startswith("https://www.datosabiertos.gob.pe/"):
        raise ValueError("La URL del recurso no pertenece al portal de datos abiertos.")
    return {"recurso_id": recurso.get("id"), "nombre": recurso.get("name"), "url": recurso["url"],
            "modificado": recurso.get("last_modified")}


def metadatos(abrir=urllib.request.urlopen):
    with pedir(API, timeout=60, abrir=abrir) as resp:
        return elegir_recurso(json.loads(resp.read().decode("utf-8")))


def descargar(url, destino, abrir=urllib.request.urlopen):
    """Copia la publicación sin cambios. Devuelve su sha256 y su tamaño en bytes."""
    destino.parent.mkdir(parents=True, exist_ok=True)
    temporal = destino.with_suffix(".parcial")
    digest, total = hashlib.sha256(), 0
    with pedir(url, timeout=600, abrir=abrir) as resp, temporal.open("wb") as salida:
        for bloque in iter(lambda: resp.read(BLOQUE), b""):
            digest.update(bloque)
            salida.write(bloque)
            total += len(bloque)
    if total == 0:
        temporal.unlink()
        raise ValueError("El portal devolvió un archivo vacío.")
    temporal.replace(destino)
    return digest.hexdigest(), total


def main():
    parser = argparse.ArgumentParser(description="Publicación vigente de dengue del MINSA, sin cambios")
    parser.add_argument("--destino", type=Path, required=True, help="Ruta del CSV a escribir")
    args = parser.parse_args()
    meta = metadatos()
    sha, total = descargar(meta["url"], args.destino)
    print(json.dumps({**meta, "sha256": sha, "bytes": total, "destino": str(args.destino)},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
