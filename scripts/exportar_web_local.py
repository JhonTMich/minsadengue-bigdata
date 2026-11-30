"""Vista previa de la web sin Spark: lee Gold local con pandas y escribe <base>/web/datos.

Usa la misma lógica que paso_06_web (nube/pipeline/web_datos.py); solo cambia quién lee Parquet.
En AWS los JSON los escribe paso_06_web en EMR; este script es para revisar la web en la laptop.

    python scripts/exportar_web_local.py --base data/_nube
    python scripts/servir_web.py --base data/_nube
"""

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "nube"))

from pipeline.web_datos import documentos, serializar  # noqa: E402


def filas(ruta, columnas=None):
    df = pd.read_parquet(ruta, columns=columnas)
    for col in df.columns:
        if isinstance(df[col].dtype, pd.CategoricalDtype):  # particiones ano=...
            df[col] = df[col].astype(int)
    # object + None: tipos nativos de Python y nulos en vez de NaN, como Row.asDict() de Spark.
    return df.astype(object).where(df.notna(), None).to_dict("records")


def leer_json_spark(carpeta):
    parte = next(Path(carpeta).glob("part-*"))
    return json.loads(parte.read_text(encoding="utf-8"))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", type=Path, default=RAIZ / "data/_nube")
    args = parser.parse_args()
    gold = args.base / "gold"

    puntero = leer_json_spark(args.base / "modelos/vigente")
    # El puntero guarda la ruta del contenedor Docker; se resuelve dentro de --base.
    meta = leer_json_spark(args.base / "modelos" / Path(puntero["ruta"]).name / "metadatos")
    manifiesto = filas(args.base / "control/manifiesto")
    for fila in manifiesto:
        fila["anios_afectados"] = [int(a) for a in (fila["anios_afectados"] if fila["anios_afectados"] is not None else [])]
    docs = documentos(
        alertas=filas(gold / "alertas", ["cod_dep", "departamento", "ano", "semana", "casos", "umbral_q3",
                                         "brote_actual", "probabilidad", "alerta", "brote_observado", "umbral_alerta"]),
        panel=filas(gold / "panel_dengue_clima"),
        dim_semana=filas(gold / "dim_semana", ["ano", "semana", "fecha_inicio", "fecha_fin"]),
        departamentos=filas(gold / "dim_departamento", ["cod_dep", "departamento"]),
        meta=meta,
        metricas_modelo=filas(gold / "modelo_metricas") if (gold / "modelo_metricas").exists() else [],
        manifiesto=manifiesto)

    destino = args.base / "web/datos"
    total = 0
    for nombre, doc in docs.items():
        archivo = destino / nombre
        archivo.parent.mkdir(parents=True, exist_ok=True)
        texto = serializar(doc)
        archivo.write_text(texto, encoding="utf-8")
        total += len(texto.encode("utf-8"))
    print(f"{len(docs)} archivos, {total / 1024:.0f} KiB en {destino}")


if __name__ == "__main__":
    main()
