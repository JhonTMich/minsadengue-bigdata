"""Sitio web público en un bucket S3 aparte (<BUCKET>-web) con alojamiento de sitio estático.

El bucket de datos sigue privado y con el bloqueo de acceso público completo. El sitio solo
contiene HTML, CSS, JS y los JSON agregados que escribe paso_06_web (casos por departamento y
semana, probabilidades y métricas); ningún registro individual de la vigilancia.

Qué hace `desplegar.py web`, en orden:
1. Crea <BUCKET>-web si no existe (o verifica que sea de este proyecto) y lo cifra con SSE-S3.
2. Permite solo lectura pública por política (s3:GetObject); las ACL públicas siguen bloqueadas.
3. Activa el alojamiento de sitio web con index.html.
4. Da permiso al rol EC2 de EMR para escribir en <BUCKET>-web/datos/ (paso_06 de cada corrida).
5. Sube nube/web y copia los JSON ya generados en datalake/web/datos, si existen.
"""

import json
from pathlib import Path

from cuenta_propia import PROYECTO, actualizar_politica_datos
from desplegar import bucket_web
from errores import ErrorAWS

WEB = Path(__file__).resolve().parents[1] / "web"
# Tipo explícito: en Windows el AWS CLI puede adivinar .js como text/plain desde el registro.
ARCHIVOS = {"index.html": "text/html; charset=utf-8", "estilos.css": "text/css; charset=utf-8",
            "app.js": "text/javascript; charset=utf-8"}
# Regiones antiguas usan s3-website-<región>; las demás, s3-website.<región>.
REGIONES_GUION = {"us-east-1", "us-west-1", "us-west-2", "ap-southeast-1", "ap-southeast-2",
                  "ap-northeast-1", "eu-west-1", "sa-east-1", "us-gov-west-1"}


def url_sitio(bucket, region):
    separador = "-" if region in REGIONES_GUION else "."
    return f"http://{bucket}.s3-website{separador}{region}.amazonaws.com"


def politica_publica(bucket):
    return {"Version": "2012-10-17", "Statement": [{
        "Sid": "LecturaPublicaDelSitio", "Effect": "Allow", "Principal": "*",
        "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{bucket}/*"}]}


def _bucket(deploy, web):
    owner = ["--bucket", web, "--expected-bucket-owner", deploy.c["EXPECTED_ACCOUNT_ID"]]
    try:
        deploy.aws("s3api", "head-bucket", *owner)
        existe = True
    except ErrorAWS as error:
        # 403 nunca se interpreta como permiso para crear o tomar un bucket ajeno.
        if "(404)" not in str(error) and "NoSuchBucket" not in str(error):
            raise
        existe = False
    if existe and not deploy.dry_run:
        try:
            tags = deploy.aws("s3api", "get-bucket-tagging", *owner).get("TagSet", [])
        except ErrorAWS as error:
            if "NoSuchTagSet" not in str(error):
                raise
            tags = []
        tags = {t["Key"]: t["Value"] for t in tags}
        if tags.get("Proyecto") != PROYECTO or tags.get("Bucket") != deploy.c["BUCKET"]:
            raise ValueError(f"El bucket {web} ya existe y no está etiquetado como sitio de este proyecto.")
    if not existe:
        args = ["s3api", "create-bucket", "--bucket", web]
        if deploy.c["AWS_REGION"] != "us-east-1":
            args += ["--create-bucket-configuration", f"LocationConstraint={deploy.c['AWS_REGION']}"]
        deploy.aws(*args)
        deploy.aws("s3api", "put-bucket-tagging", *owner, "--tagging", json.dumps({"TagSet": [
            {"Key": "Proyecto", "Value": PROYECTO}, {"Key": "Bucket", "Value": deploy.c["BUCKET"]},
            {"Key": "Uso", "Value": "sitio-web"}]}))
    return owner


def publicar_web(deploy):
    deploy.identidad()
    deploy.bucket_propio()
    web = bucket_web(deploy.c["BUCKET"])
    owner = _bucket(deploy, web)

    cifrado = {"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]}
    deploy.aws("s3api", "put-bucket-encryption", *owner, "--server-side-encryption-configuration", json.dumps(cifrado))
    bloqueo = {"BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": False, "RestrictPublicBuckets": False}
    deploy.aws("s3api", "put-public-access-block", *owner, "--public-access-block-configuration", json.dumps(bloqueo))
    try:
        deploy.aws("s3api", "put-bucket-policy", *owner, "--policy", json.dumps(politica_publica(web)))
    except ErrorAWS as error:
        if "AccessDenied" in str(error) or "BlockPublicPolicy" in str(error):
            raise ValueError("La cuenta bloquea políticas públicas (Block Public Access de la cuenta). Para "
                             "publicar el sitio, desactivar en S3 > Block Public Access settings for this "
                             "account solo BlockPublicPolicy y RestrictPublicBuckets, y repetir.") from error
        raise
    sitio = {"IndexDocument": {"Suffix": "index.html"}, "ErrorDocument": {"Key": "index.html"}}
    deploy.aws("s3api", "put-bucket-website", *owner, "--website-configuration", json.dumps(sitio))
    actualizar_politica_datos(deploy)

    for nombre, tipo in ARCHIVOS.items():
        deploy.aws("s3", "cp", str(WEB / nombre), f"s3://{web}/{nombre}", "--only-show-errors",
                   "--content-type", tipo, "--cache-control", "no-cache")
    origen = f"s3://{deploy.c['BUCKET']}/{deploy.prefijo}/web/datos/"
    hay_datos = deploy.aws("s3api", "list-objects-v2", "--bucket", deploy.c["BUCKET"], "--prefix",
                           f"{deploy.prefijo}/web/datos/", "--max-keys", "1",
                           "--expected-bucket-owner", deploy.c["EXPECTED_ACCOUNT_ID"]).get("KeyCount", 0)
    if hay_datos or deploy.dry_run:
        deploy.aws("s3", "sync", origen, f"s3://{web}/datos/", "--only-show-errors",
                   "--content-type", "application/json; charset=utf-8", "--cache-control", "no-cache")

    url = url_sitio(web, deploy.c["AWS_REGION"])
    if deploy.dry_run:
        print(f"Simulación: si {web} no existe se crea; no se creó nada. URL prevista: {url}")
        return url
    deploy.state["web"] = {"bucket": web, "url": url}
    deploy.guardar()
    if not hay_datos:
        print("Aún no hay JSON en datalake/web/datos: la próxima corrida (paso_06_web) los publica.")
    print(f"Sitio publicado: {url}")
    return url
