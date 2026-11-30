"""Exporta Gold a los JSON que lee la web pública: resumen.json y uno por departamento.

Siempre escribe en <base>/web/datos. Con --publicar s3://<BUCKET>-web/datos copia además los
mismos archivos al bucket del sitio, si ese bucket existe (lo crea `desplegar.py web`); si
todavía no existe, la evidencia lo registra y el paso termina bien. Corre en cada corrida,
haya o no cargas nuevas: es barato (unas 25 000 filas agregadas) y deja la web al día.
"""

from pyspark.sql import functions as F

from pipeline.comun import (Cronometro, argumentos, crear_spark, escribir_evidencia, escribir_texto, existe,
                            leer_json, leer_manifiesto, ruta)
from pipeline.web_datos import documentos, serializar


def filas(df):
    return [r.asDict() for r in df.collect()]


def sitio_disponible(spark, destino):
    """True si el bucket del sitio existe. Un bucket ausente no es error: la web aún no se creó.
    Cualquier otro problema (por ejemplo, falta de permisos) sí detiene el paso."""
    raiz = "/".join(destino.split("/")[:3]) + "/"
    try:
        return existe(spark, raiz)
    except Exception as error:  # Py4JJavaError; no se importa para no depender de py4j aquí
        if "NoSuchBucket" in str(error) or "does not exist" in str(error):
            return False
        raise


def main():
    parser = argumentos("Exporta Gold a los JSON de la web pública")
    parser.add_argument("--publicar", help="s3://<bucket-web>/datos: copia también al sitio, si el bucket existe")
    args = parser.parse_args()
    spark = crear_spark("dengue-paso6-web", args.shuffle)
    crono = Cronometro()

    def gold(tabla):
        return spark.read.parquet(ruta(args.base, "gold", tabla))

    puntero = ruta(args.base, "modelos", "vigente")
    if not existe(spark, puntero) or not existe(spark, ruta(args.base, "gold", "alertas")):
        raise ValueError("No hay modelo vigente o alertas: ejecutar antes paso_04_modelo y paso_05_alertas.")
    meta = leer_json(spark, ruta(leer_json(spark, puntero)["ruta"], "metadatos"))

    with crono.etapa("lectura"):
        metricas = ruta(args.base, "gold", "modelo_metricas")
        datos = {
            "alertas": filas(gold("alertas").select(
                "cod_dep", "departamento", "ano", "semana", "casos", "umbral_q3", "brote_actual", "probabilidad",
                "alerta", "brote_observado", "umbral_alerta")),
            "panel": filas(gold("panel_dengue_clima")),
            "dim_semana": filas(gold("dim_semana").select("ano", "semana", "fecha_inicio", "fecha_fin")),
            "departamentos": filas(gold("dim_departamento").select("cod_dep", "departamento")),
            "metricas_modelo": (filas(spark.read.parquet(metricas).filter(F.col("version") == meta["version"]))
                                if existe(spark, metricas) else []),
            "manifiesto": filas(leer_manifiesto(spark, args.base)),
        }

    with crono.etapa("armado"):
        docs = {nombre: serializar(doc) for nombre, doc in documentos(meta=meta, **datos).items()}

    destinos = [ruta(args.base, "web", "datos")]
    publicado = False
    if args.publicar:
        publicado = sitio_disponible(spark, args.publicar)
        if publicado:
            destinos.append(args.publicar)
        else:
            print(f"El bucket de {args.publicar} no existe: ejecutar `desplegar.py web` para crear el sitio.", flush=True)

    with crono.etapa("escritura"):
        for destino in destinos:
            for nombre, texto in docs.items():
                escribir_texto(spark, ruta(destino, nombre), texto)

    escribir_evidencia(spark, args.base, "paso_06_web", {
        "version_modelo": meta["version"], "archivos": len(docs),
        "bytes": sum(len(t.encode("utf-8")) for t in docs.values()),
        "destinos": destinos, "sitio_publicado": publicado, "tiempos": crono.tiempos})
    spark.stop()


if __name__ == "__main__":
    main()
