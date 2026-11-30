"""Despliega la Lambda semanal y la regla de EventBridge que la dispara.

Usa el código ya publicado con `desplegar.py subir` (RELEASE y BOOTSTRAP del estado): si el
pipeline local cambió desde entonces, pide volver a subirlo para que la Lambda no lance una
versión distinta de la revisada. Se puede repetir: actualiza la función y la regla.
"""

import io
import json
import time
import zipfile
from pathlib import Path

from cuenta_propia import FUNCION_LAMBDA, PROYECTO, etiquetas, preparar_rol_lambda
from errores import ErrorAWS

INFRA = Path(__file__).resolve().parent
MODULOS_LAMBDA = ["lambda_semanal.py", "desplegar.py", "costos.py", "errores.py"]
REGLA = FUNCION_LAMBDA
CRON_PREDETERMINADO = "cron(0 11 ? * MON *)"  # lunes 06:00 en Lima (UTC-5)
RUNTIME = "python3.12"


def paquete_lambda():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archivo:
        for nombre in MODULOS_LAMBDA:
            info = zipfile.ZipInfo(nombre)  # fecha fija: mismo código, mismo ZIP
            info.compress_type = zipfile.ZIP_DEFLATED
            archivo.writestr(info, (INFRA / nombre).read_bytes())
    return buffer.getvalue()


def variables(deploy, corrida):
    # AWS_REGION la fija Lambda y no se puede definir; el handler la lee del runtime.
    v = {k: val for k, val in deploy.c.items() if val and k != "AWS_REGION"}
    return {**v, "RELEASE": deploy.state["release"], "BOOTSTRAP": deploy.state["bootstrap"], "CORRIDA": corrida}


def _funcion_actual(deploy):
    try:
        return deploy.aws("lambda", "get-function", "--function-name", FUNCION_LAMBDA)
    except ErrorAWS as error:
        if "ResourceNotFoundException" not in str(error):
            raise
        return None


def _crear(deploy, rol_arn, zip_path, entorno, intentos=6):
    tags = {t["Key"]: t["Value"] for t in etiquetas(deploy.c["BUCKET"])}
    for intento in range(1, intentos + 1):
        try:
            return deploy.aws("lambda", "create-function", "--function-name", FUNCION_LAMBDA,
                              "--runtime", RUNTIME, "--handler", "lambda_semanal.handler", "--role", rol_arn,
                              "--zip-file", f"fileb://{zip_path}", "--timeout", "120", "--memory-size", "256",
                              "--environment", json.dumps({"Variables": entorno}), "--tags", json.dumps(tags))
        except ErrorAWS as error:
            # Un rol recién creado tarda unos segundos en poder asumirse.
            if "cannot be assumed" not in str(error) or intento == intentos:
                raise
            time.sleep(10)


def programar(deploy, corrida="carga", cron=CRON_PREDETERMINADO, pausar=False, paquete_actual=None):
    deploy.identidad()
    if not deploy.dry_run and not (deploy.state.get("release") and deploy.state.get("bootstrap")):
        raise ValueError("Primero ejecutar `desplegar.py subir` (sin --fecha-carga) para publicar el código.")
    if paquete_actual and deploy.state.get("release") and paquete_actual != deploy.state["release"]:
        raise ValueError("El pipeline local cambió desde el último `subir`; volver a subirlo antes de programar.")
    deploy.state.setdefault("release", "0" * 64)
    deploy.state.setdefault("bootstrap", f"codigo/bootstrap/{'0' * 64}.sh")

    rol_arn = preparar_rol_lambda(deploy)
    zip_path = deploy.salida / "lambda" / "funcion.zip"
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    zip_path.write_bytes(paquete_lambda())
    entorno = variables(deploy, corrida)

    actual = _funcion_actual(deploy) or None  # la simulación recibe {} y muestra la creación
    if actual is None:
        funcion = _crear(deploy, rol_arn, zip_path, entorno)
    else:
        tags = actual.get("Tags", {})
        if tags.get("Proyecto") != PROYECTO or tags.get("Bucket") != deploy.c["BUCKET"]:
            raise ValueError(f"La función {FUNCION_LAMBDA} ya existe y no pertenece a este proyecto/bucket.")
        deploy.aws("lambda", "update-function-code", "--function-name", FUNCION_LAMBDA,
                   "--zip-file", f"fileb://{zip_path}")
        deploy.aws("lambda", "wait", "function-updated-v2", "--function-name", FUNCION_LAMBDA)
        funcion = deploy.aws("lambda", "update-function-configuration", "--function-name", FUNCION_LAMBDA,
                             "--role", rol_arn, "--environment", json.dumps({"Variables": entorno}))
    deploy.aws("lambda", "wait", "function-updated-v2" if actual else "function-active-v2",
               "--function-name", FUNCION_LAMBDA)
    funcion_arn = funcion.get("FunctionArn") or (
        f"arn:aws:lambda:{deploy.c['AWS_REGION']}:{deploy.c['EXPECTED_ACCOUNT_ID']}:function:{FUNCION_LAMBDA}")

    estado = "DISABLED" if pausar else "ENABLED"
    regla = deploy.aws("events", "put-rule", "--name", REGLA, "--schedule-expression", cron, "--state", estado,
                       "--description", "Corrida semanal del pipeline de dengue (paso_00 a paso_06)",
                       "--tags", json.dumps(etiquetas(deploy.c["BUCKET"])[:2]))
    regla_arn = regla.get("RuleArn") or (
        f"arn:aws:events:{deploy.c['AWS_REGION']}:{deploy.c['EXPECTED_ACCOUNT_ID']}:rule/{REGLA}")
    try:
        deploy.aws("lambda", "add-permission", "--function-name", FUNCION_LAMBDA, "--statement-id",
                   "eventbridge-semanal", "--action", "lambda:InvokeFunction",
                   "--principal", "events.amazonaws.com", "--source-arn", regla_arn)
    except ErrorAWS as error:
        if "ResourceConflictException" not in str(error):  # el permiso ya existía
            raise
    deploy.aws("events", "put-targets", "--rule", REGLA,
               "--targets", json.dumps([{"Id": "lambda-semanal", "Arn": funcion_arn, "Input": "{}"}]))

    resumen = {"funcion": funcion_arn, "regla": regla_arn, "cron": cron, "estado": estado, "corrida": corrida,
               "release": entorno["RELEASE"], "rol": rol_arn}
    if not deploy.dry_run:
        deploy.state["programacion"] = resumen
        deploy.guardar()
    print(json.dumps(resumen, indent=2, ensure_ascii=False))
    return resumen
