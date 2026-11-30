"""Arma los JSON de la web pública a partir de filas de Gold.

Python puro, sin Spark: paso_06_web le pasa filas recolectadas en el driver (unas 25 000) y
scripts/exportar_web_local.py le pasa las mismas filas leídas con pandas. Solo publica conteos
agregados por departamento y semana; nunca registros individuales.
"""

import json
import math
from datetime import date, datetime, timezone

from pipeline.metricas import resumen as metricas

SEMANAS_TENDENCIA = 8


def _numero(valor, digitos=None):
    if valor is None:
        return None
    valor = float(valor)
    if math.isnan(valor):
        return None
    return round(valor, digitos) if digitos is not None else valor


def _entero(valor):
    numero = _numero(valor)
    return None if numero is None else int(numero)


def _booleano(valor):
    if valor is None or (isinstance(valor, float) and math.isnan(valor)):
        return None
    return bool(valor)


def _fecha(valor):
    if valor is None:
        return None
    if isinstance(valor, datetime):
        return valor.date().isoformat()
    if isinstance(valor, date):
        return valor.isoformat()
    return str(valor)[:10]


def _clave(fila):
    return int(fila["ano"]), int(fila["semana"])


def _modelo(meta):
    return {"version": meta["version"], "experimento": meta["experimento"],
            "umbral": float(meta["umbral"]), "n_variables": len(meta.get("variables", [])),
            "entrenamiento": {"desde": meta["entrenamiento"]["desde"], "hasta": meta["entrenamiento"]["hasta"]},
            "validacion_anios": meta.get("validacion", {}).get("anios"),
            "horizonte_semanas": meta.get("horizonte_semanas", 4),
            "definicion_brote": meta.get("definicion_brote"), "seleccion": meta.get("seleccion")}


def _desempenio(alertas, hasta):
    """Métricas fuera de entrenamiento por año, como en paso_05: modelo contra persistencia."""
    cerradas = [a for a in alertas if int(a["ano"]) > hasta and a["probabilidad"] is not None
                and a["brote_observado"] is not None]
    grupos = {}
    for a in cerradas:
        grupos.setdefault(str(a["ano"]), []).append(a)
    if len(grupos) > 1:
        grupos[f"{min(grupos)}-{max(grupos)}"] = cerradas
    salida = []
    for periodo, filas in grupos.items():
        for subconjunto, sel in (("completo", filas), ("sin_brote_actual", [f for f in filas if not f["brote_actual"]])):
            if not sel:
                continue
            etiquetas = [f["brote_observado"] for f in sel]
            umbral = sel[0]["umbral_alerta"]
            salida.append({"periodo": periodo, "subconjunto": subconjunto,
                           "modelo": metricas(etiquetas, [f["probabilidad"] for f in sel], umbral),
                           "persistencia": metricas(etiquetas, [f["brote_actual"] for f in sel], 0.5)})
    return salida


def _cargas(manifiesto):
    """Una fila por fecha de carga, desde la etapa Gold: qué años trajo y cuándo se procesó."""
    por_fecha = {}
    for fila in manifiesto:
        if fila["etapa"] != "gold":
            continue
        carga = por_fecha.setdefault(fila["fecha_carga"], {"fecha_carga": fila["fecha_carga"], "fuentes": set(),
                                                           "anios": set(), "filas_gold": 0, "procesada_utc": None})
        carga["fuentes"].add(fila["fuente"])
        carga["anios"].update(int(a) for a in (fila["anios_afectados"] or []))
        carga["filas_gold"] = max(carga["filas_gold"], int(fila["filas"] or 0))
        procesada = fila["fecha_proceso"]
        procesada = procesada.isoformat(timespec="seconds") if isinstance(procesada, datetime) else str(procesada)
        carga["procesada_utc"] = max(filter(None, [carga["procesada_utc"], procesada]))
    return [{**c, "fuentes": sorted(c["fuentes"]), "anios": sorted(c["anios"])}
            for _, c in sorted(por_fecha.items())]


def documentos(alertas, panel, dim_semana, departamentos, meta, metricas_modelo=(), manifiesto=(), generado=None):
    """Devuelve {ruta relativa: objeto JSON}: resumen.json y departamentos/<cod_dep>.json."""
    if not alertas:
        raise ValueError("No hay alertas en Gold: ejecutar antes paso_05_alertas.")
    fechas = {_clave(s): (_fecha(s["fecha_inicio"]), _fecha(s["fecha_fin"])) for s in dim_semana}
    nombres = {d["cod_dep"]: d["departamento"] for d in departamentos}
    alertas = [{**a, "ano": int(a["ano"]), "semana": int(a["semana"]),
                "probabilidad": _numero(a["probabilidad"]), "brote_actual": _entero(a["brote_actual"]),
                "brote_observado": _entero(a["brote_observado"]), "alerta": _booleano(a["alerta"]),
                "umbral_q3": _numero(a["umbral_q3"]), "umbral_alerta": _numero(a["umbral_alerta"])}
               for a in alertas]
    por_semana = {(a["cod_dep"], a["ano"], a["semana"]): a for a in alertas}
    modelo = _modelo(meta)

    series = {}
    for fila in sorted(panel, key=lambda f: (f["cod_dep"], *_clave(f))):
        clave = _clave(fila)
        if clave not in fechas:
            raise ValueError(f"La semana {clave} del panel no está en dim_semana.")
        a = por_semana.get((fila["cod_dep"], *clave), {})
        s = series.setdefault(fila["cod_dep"], {k: [] for k in (
            "fecha", "ano", "semana", "casos", "canal", "prob", "alerta", "brote", "observado",
            "temp", "hum", "precip")})
        s["fecha"].append(fechas[clave][0])
        s["ano"].append(clave[0])
        s["semana"].append(clave[1])
        s["casos"].append(_entero(fila["casos"]))
        s["canal"].append(_numero(a.get("umbral_q3"), 1))
        s["prob"].append(_numero(a.get("probabilidad"), 4))
        s["alerta"].append(None if a.get("alerta") is None else int(a["alerta"]))
        s["brote"].append(a.get("brote_actual"))
        s["observado"].append(a.get("brote_observado"))
        s["temp"].append(_numero(fila.get("temp_media"), 1))
        s["hum"].append(_numero(fila.get("hum_media"), 1))
        s["precip"].append(_numero(fila.get("precip_total"), 1))

    puntuadas = [a for a in alertas if a["probabilidad"] is not None]
    ultima = max(_clave(a) for a in puntuadas)
    actuales = []
    for a in (a for a in puntuadas if _clave(a) == ultima):
        s = series[a["cod_dep"]]
        tendencia = [p for p in s["prob"] if p is not None][-SEMANAS_TENDENCIA:]
        actuales.append({"cod_dep": a["cod_dep"], "departamento": nombres.get(a["cod_dep"], a["departamento"]),
                         "probabilidad": round(a["probabilidad"], 4), "alerta": bool(a["alerta"]),
                         "casos": _entero(a["casos"]), "canal": _numero(a["umbral_q3"], 1),
                         "brote_actual": a["brote_actual"], "tendencia": tendencia})
    actuales.sort(key=lambda d: (-d["probabilidad"], d["departamento"]))

    claves = sorted({_clave(f) for f in panel})
    nacional = {"fecha": [fechas[k][0] for k in claves], "casos": [], "en_alerta": [], "en_brote": [], "evaluados": []}
    casos = {}
    for fila in panel:
        casos[_clave(fila)] = casos.get(_clave(fila), 0) + int(fila["casos"])
    conteos = {}
    for a in puntuadas:
        c = conteos.setdefault(_clave(a), [0, 0, 0])
        c[0] += 1 if a["alerta"] else 0
        c[1] += a["brote_actual"] or 0
        c[2] += 1
    for k in claves:
        nacional["casos"].append(casos[k])
        alerta, brote, evaluados = conteos.get(k, (None, None, None))
        nacional["en_alerta"].append(alerta)
        nacional["en_brote"].append(brote)
        nacional["evaluados"].append(evaluados)

    validacion = sorted(({k: (_numero(v, 4) if isinstance(v, float) else v) for k, v in m.items()
                          if k in {"modelo", "subconjunto", "elegido", "anios_validacion", "n", "positivos", "auc",
                                   "precision_promedio", "umbral", "precision", "recall"}}
                         for m in metricas_modelo if m.get("version") == meta["version"]),
                        key=lambda m: (m["subconjunto"], -(m.get("precision_promedio") or 0)))

    generado = generado or datetime.now(timezone.utc)
    resumen = {
        "generado_utc": generado.isoformat(timespec="seconds"),
        "modelo": modelo,
        "semana_actual": {"ano": ultima[0], "semana": ultima[1], "fecha_inicio": fechas[ultima][0],
                          "fecha_fin": fechas[ultima][1]},
        "departamentos": actuales,
        "nacional": nacional,
        "desempeno": _desempenio(alertas, modelo["entrenamiento"]["hasta"]),
        "validacion": validacion,
        "cargas": _cargas(manifiesto),
        "totales": {"departamentos": len(series), "semanas": len(claves), "casos": sum(casos.values()),
                    "desde": claves[0][0], "hasta": claves[-1][0]},
    }
    salida = {"resumen.json": resumen}
    for cod_dep, s in series.items():
        salida[f"departamentos/{cod_dep}.json"] = {"cod_dep": cod_dep, "departamento": nombres.get(cod_dep),
                                                  "entrenamiento_hasta": modelo["entrenamiento"]["hasta"],
                                                  "umbral": modelo["umbral"], **s}
    return salida


def serializar(documento):
    # allow_nan=False: un NaN rompería JSON.parse en el navegador; mejor fallar aquí.
    return json.dumps(documento, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
