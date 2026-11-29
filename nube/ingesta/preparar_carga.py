"""Arma en una carpeta local la carga de una corrida automática: dengue del MINSA y clima de NASA.

No usa Spark ni AWS; paso_00_ingesta la sube a Raw. Las descargas se reciben como
parámetros para probarla sin red.

Qué años lleva la carga: el último año que ya está en Silver y los posteriores. El MINSA
publica el archivo acumulado y suele corregir el año más reciente; Silver solo reescribe
un año si sus conteos cambiaron, así que reenviar un año igual no modifica nada.
"""

import json
from datetime import datetime, timezone

from ingesta import descargar_clima, descargar_minsa, dividir_cargas

REGISTRO = "fuente_minsa.json"


def anio_corte(max_anio_silver):
    """Años > corte entran en la carga. Sin Silver (lago vacío) entra la publicación completa."""
    return None if max_anio_silver is None else max_anio_silver - 1


def preparar(trabajo, fecha_carga, hoy, previa=None, max_anio_silver=None,
             minsa=descargar_minsa, bajar_nasa=descargar_clima.descargar, pausa=2):
    """Deja trabajo/dengue y trabajo/clima listos para Raw y devuelve el registro de la fuente.

    previa es el registro de la última carga automática. Si la publicación no cambió
    (mismo sha256), no se arma carga y el registro lo indica con publicacion_nueva=False."""
    meta = minsa.metadatos()
    publicacion = trabajo / "publicacion" / "minsa.csv"
    sha, total = minsa.descargar(meta["url"], publicacion)
    registro = {**meta, "sha256": sha, "bytes": total, "fecha_carga": fecha_carga,
                "descargado_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    if previa and previa.get("sha256") == sha:
        publicacion.unlink()
        return {**registro, "publicacion_nueva": False, "carga_previa": previa.get("fecha_carga")}

    corte = anio_corte(max_anio_silver)
    incluir = (lambda anio: True) if corte is None else (lambda anio: anio > corte)
    try:
        _, anios = dividir_cargas.dividir(publicacion, trabajo / "dengue", "dengue", incluir)
    except ValueError:
        raise ValueError(f"La publicación del MINSA no trae años posteriores a {corte}; "
                         "es más antigua que lo que ya hay en Silver.") from None
    finally:
        publicacion.unlink()

    rango = descargar_clima.rango_carga(anios, hoy)
    clima = None
    if rango:
        final, filas, relleno = descargar_clima.descargar_rango(trabajo / "clima", *rango,
                                                                bajar=bajar_nasa, pausa=pausa)
        clima = {"desde": rango[0].isoformat(), "hasta": rango[1].isoformat(), "archivo": final.name,
                 "filas": filas, "valores_relleno": relleno}

    registro = {**registro, "publicacion_nueva": True, "anio_corte": corte, "anios": anios, "clima": clima}
    # El registro va con la carga: la próxima corrida compara su sha256 para no repetirla.
    (trabajo / "dengue" / REGISTRO).write_text(json.dumps(registro, ensure_ascii=False), encoding="utf-8")
    return registro
