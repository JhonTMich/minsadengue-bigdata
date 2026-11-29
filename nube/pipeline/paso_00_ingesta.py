"""Fuentes a Raw desde la nube: descarga la publicación del MINSA y el clima de NASA POWER.

Reemplaza a dividir_cargas.py y descargar_clima.py en la laptop. Corre en el driver del
clúster (EMR, con salida a internet por la subred pública) y escribe con el sistema de
archivos de Hadoop, el mismo que usan los demás pasos, así que no necesita boto3.

Publicación en dos tiempos: la carga se sube a raw/_entrante y recién al final se mueve a
raw/<fuente>/fecha_carga=..., primero el clima y luego el dengue. Bronze solo lee
raw/<fuente>/fecha_carga=*, de modo que un fallo a mitad de la subida no deja una carga
incompleta a la vista.
"""

import json
import tempfile
from datetime import date
from pathlib import Path

from ingesta.preparar_carga import REGISTRO, preparar
from pipeline.comun import (Cronometro, _sistema_archivos, argumentos, cargas_en_raw, crear_spark,
                            escribir_evidencia, existe, ruta)

FUENTES = ("clima", "dengue")  # orden de publicación: el dengue cierra la carga


def max_anio_silver(spark, base):
    fs, path = _sistema_archivos(spark, ruta(base, "silver", "dengue_nacional", "ano=*"))
    anios = [int(e.getPath().getName().split("=", 1)[1]) for e in (fs.globStatus(path) or []) if e.isDirectory()]
    return max(anios) if anios else None


def ultima_fuente(spark, base, fecha_carga):
    """Registro de la carga automática más reciente anterior a esta. Las manuales no tienen."""
    for fecha in reversed([f for f in cargas_en_raw(spark, base, "dengue") if f < fecha_carga]):
        archivo = ruta(base, "raw", "dengue", f"fecha_carga={fecha}", REGISTRO)
        if existe(spark, archivo):
            return json.loads(spark.read.text(archivo, wholetext=True).first()[0])
    return None


def borrar(spark, destino):
    fs, path = _sistema_archivos(spark, destino)
    if fs.exists(path):
        fs.delete(path, True)


def publicar(spark, base, trabajo, fecha_carga):
    jvm = spark.sparkContext._jvm
    entrante = ruta(base, "raw", "_entrante", f"fecha_carga={fecha_carga}")
    borrar(spark, entrante)  # restos de una corrida anterior que falló antes de publicar
    publicadas = []
    for fuente in FUENTES:
        carpeta = trabajo / fuente
        if not carpeta.is_dir():
            continue  # año recién empezado: todavía no hay una semana de clima cerrada
        for archivo in sorted(carpeta.iterdir()):
            fs, destino = _sistema_archivos(spark, ruta(entrante, fuente, archivo.name))
            fs.copyFromLocalFile(False, True, jvm.org.apache.hadoop.fs.Path(archivo.resolve().as_uri()), destino)
        publicadas.append(fuente)
    for fuente in publicadas:
        fs, origen = _sistema_archivos(spark, ruta(entrante, fuente))
        _, final = _sistema_archivos(spark, ruta(base, "raw", fuente, f"fecha_carga={fecha_carga}"))
        fs.mkdirs(final.getParent())
        if not fs.rename(origen, final):
            raise RuntimeError(f"No se pudo publicar {fuente} en Raw; la carga quedó en {entrante}.")
    borrar(spark, entrante)
    return publicadas


def main():
    parser = argumentos("Fuentes a Raw: MINSA y NASA POWER descargados en la nube")
    parser.add_argument("--fecha-carga", default=date.today().isoformat())
    args = parser.parse_args()
    fecha_carga = date.fromisoformat(args.fecha_carga).isoformat()
    spark = crear_spark("dengue-paso0-ingesta", args.shuffle)
    crono = Cronometro()

    destino = {f: ruta(args.base, "raw", f, f"fecha_carga={fecha_carga}") for f in FUENTES}
    if existe(spark, destino["dengue"]):
        resumen = {"fecha_carga": fecha_carga, "resultado": "carga ya publicada; no se descargó"}
    elif existe(spark, destino["clima"]):
        raise RuntimeError(f"Raw tiene clima sin dengue para {fecha_carga}: una publicación quedó a "
                           "medias. Revisar y borrar esa carpeta de clima antes de repetir.")
    else:
        with tempfile.TemporaryDirectory(prefix="ingesta_") as temporal:
            with crono.etapa("descarga"):
                registro = preparar(Path(temporal), fecha_carga, date.today(),
                                    previa=ultima_fuente(spark, args.base, fecha_carga),
                                    max_anio_silver=max_anio_silver(spark, args.base))
            if registro["publicacion_nueva"]:
                with crono.etapa("publicacion_raw"):
                    registro["publicadas"] = publicar(spark, args.base, Path(temporal), fecha_carga)
        resumen = {"fecha_carga": fecha_carga,
                   "resultado": "carga nueva en Raw" if registro["publicacion_nueva"]
                   else "el MINSA no publicó cambios; no hay carga nueva",
                   "fuente": registro}
    print(resumen["resultado"], flush=True)
    escribir_evidencia(spark, args.base, "paso_00_ingesta", {**resumen, "tiempos": crono.tiempos})
    spark.stop()


if __name__ == "__main__":
    main()
