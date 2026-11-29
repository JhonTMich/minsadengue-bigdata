"""Lambda que EventBridge invoca cada semana: crea el clúster EMR con la corrida ya cargada.

No espera a EMR (una Lambda dura 15 minutos como máximo). El clúster se crea con los pasos
incluidos y KeepJobFlowAliveWhenNoSteps=False: EMR lo apaga al terminar el último paso, y
cualquier paso que falle termina el clúster (ActionOnFailure=TERMINATE_CLUSTER).

Antes de crear comprueba la cuenta, que el código publicado con `desplegar.py subir`
exista en S3 y que no haya otro clúster del proyecto activo. Uno activo hace más de
MAX_HORAS se considera colgado y se apaga; uno más reciente hace que esta semana se omita.

Usa boto3, que viene en el runtime de Lambda; desplegar.py sigue usando el AWS CLI.
"""

import json
import os
import re
from datetime import date, datetime, timezone

from costos import DATA_GIB, ROOT_GIB
from desplegar import CORRIDAS, PERMITIDAS, pasos, validar_config

PROYECTO = "minsadengue-bigdata"
TAG_EMR = "for-use-with-amazon-emr-managed-policies"
ACTIVOS = ["STARTING", "BOOTSTRAPPING", "RUNNING", "WAITING"]
MAX_HORAS_PREDETERMINADO = 3


def configuracion(entorno):
    """Variables de entorno de la Lambda, validadas con las reglas de entorno.env."""
    config = validar_config({k: entorno[k] for k in PERMITIDAS if entorno.get(k)}, origen="las variables de la Lambda")
    release, bootstrap = entorno.get("RELEASE", ""), entorno.get("BOOTSTRAP", "")
    if not re.fullmatch(r"[0-9a-f]{64}", release):
        raise ValueError("RELEASE debe ser el sha256 del paquete que imprimió `desplegar.py subir`.")
    if not re.fullmatch(r"codigo/bootstrap/[0-9a-f]{64}\.sh", bootstrap):
        raise ValueError("BOOTSTRAP debe ser la clave codigo/bootstrap/<sha256>.sh del estado de desplegar.")
    corrida = entorno.get("CORRIDA", "carga")
    if corrida not in CORRIDAS:
        raise ValueError(f"CORRIDA debe ser una de {sorted(CORRIDAS)}.")
    max_horas = float(entorno.get("MAX_HORAS", MAX_HORAS_PREDETERMINADO))
    if not 1 <= max_horas <= 12:
        raise ValueError("MAX_HORAS debe estar entre 1 y 12.")
    return {**config, "RELEASE": release, "BOOTSTRAP": bootstrap, "CORRIDA": corrida, "MAX_HORAS": max_horas}


def solicitud(c, fecha_ingesta=None):
    """Argumentos de run_job_flow: el mismo clúster y los mismos pasos que crea desplegar.py."""
    bucket = c["BUCKET"]
    grupos = [{"Name": tipo, "InstanceRole": tipo, "InstanceType": c["INSTANCIA"], "InstanceCount": cantidad,
               "EbsConfiguration": {"EbsBlockDeviceConfigs": [
                   {"VolumeSpecification": {"VolumeType": "gp3", "SizeInGB": DATA_GIB}, "VolumesPerInstance": 1}]}}
              for tipo, cantidad in (("MASTER", 1), ("CORE", int(c["NODOS_CORE"])))]
    lista = pasos(bucket, c["RELEASE"], c["SHUFFLE_PARTITIONS"], c["CORRIDA"], ingesta=True,
                  fecha_ingesta=fecha_ingesta)
    return {
        "Name": "minsadengue-semanal",
        "ReleaseLabel": c["EMR_RELEASE"],
        "Applications": [{"Name": "Spark"}],
        "ServiceRole": c["ROL_SERVICIO_EMR"],
        "JobFlowRole": c["PERFIL_INSTANCIA_EMR"],
        "LogUri": f"s3://{bucket}/logs/emr/",
        "Instances": {"InstanceGroups": grupos, "Ec2SubnetId": c["SUBNET_ID"],
                      "KeepJobFlowAliveWhenNoSteps": False, "TerminationProtected": False},
        "Steps": [{"Name": p["Name"], "ActionOnFailure": p["ActionOnFailure"],
                   "HadoopJarStep": {"Jar": p["Jar"], "Args": p["Args"]}} for p in lista],
        "BootstrapActions": [{"Name": "instalar-librerias-python",
                              "ScriptBootstrapAction": {"Path": f"s3://{bucket}/{c['BOOTSTRAP']}"}}],
        "EbsRootVolumeSize": ROOT_GIB,
        "StepConcurrencyLevel": 1,
        "AutoTerminationPolicy": {"IdleTimeout": int(c["IDLE_TIMEOUT"])},
        "VisibleToAllUsers": True,
        "Tags": [{"Key": "Proyecto", "Value": PROYECTO}, {"Key": "Bucket", "Value": bucket},
                 {"Key": TAG_EMR, "Value": "true"}, {"Key": "Origen", "Value": "lambda-semanal"}],
    }


def clusteres_del_proyecto(emr, bucket):
    propios = []
    for pagina in emr.get_paginator("list_clusters").paginate(ClusterStates=ACTIVOS):
        for resumen in pagina["Clusters"]:
            cluster = emr.describe_cluster(ClusterId=resumen["Id"])["Cluster"]
            tags = {t["Key"]: t["Value"] for t in cluster.get("Tags", [])}
            if tags.get("Proyecto") == PROYECTO and tags.get("Bucket") == bucket:
                propios.append(cluster)
    return propios


def codigo_publicado(s3, c):
    claves = [f"codigo/{c['RELEASE']}/pipeline.zip", c["BOOTSTRAP"]]
    claves += [f"codigo/{c['RELEASE']}/{nombre}" for nombre in CORRIDAS[c["CORRIDA"]]]
    for clave in claves:
        try:
            s3.head_object(Bucket=c["BUCKET"], Key=clave, ExpectedBucketOwner=c["EXPECTED_ACCOUNT_ID"])
        except Exception as error:  # botocore ClientError; no se importa para probar sin boto3
            raise ValueError(f"Falta s3://{c['BUCKET']}/{clave}: ejecutar `desplegar.py subir` "
                             "y actualizar RELEASE y BOOTSTRAP.") from error


def ejecutar(evento, entorno, emr, s3, sts, ahora=None):
    ahora = ahora or datetime.now(timezone.utc)
    c = configuracion(entorno)
    if sts.get_caller_identity()["Account"] != c["EXPECTED_ACCOUNT_ID"]:
        raise ValueError("La Lambda corre en otra cuenta; no se crean recursos.")
    fecha = evento.get("fecha_ingesta") if isinstance(evento, dict) else None
    if fecha:
        fecha = date.fromisoformat(fecha).isoformat()

    apagados = []
    for cluster in clusteres_del_proyecto(emr, c["BUCKET"]):
        creado = cluster["Status"]["Timeline"]["CreationDateTime"]
        horas = (ahora - creado).total_seconds() / 3600
        if horas < c["MAX_HORAS"]:
            return {"resultado": "omitido", "motivo": f"el clúster {cluster['Id']} sigue activo ({horas:.1f} h)"}
        emr.terminate_job_flows(JobFlowIds=[cluster["Id"]])
        apagados.append({"cluster_id": cluster["Id"], "horas": round(horas, 1)})

    codigo_publicado(s3, c)
    respuesta = emr.run_job_flow(**solicitud(c, fecha))
    return {"resultado": "lanzado", "cluster_id": respuesta["JobFlowId"], "corrida": c["CORRIDA"],
            "release": c["RELEASE"], "fecha_ingesta": fecha or "la del día en el clúster",
            "apagados_por_exceder_max_horas": apagados}


def handler(evento, contexto):
    import boto3
    region = os.environ["AWS_REGION"]
    resultado = ejecutar(evento, os.environ, boto3.client("emr", region_name=region),
                         boto3.client("s3", region_name=region), boto3.client("sts", region_name=region))
    print(json.dumps(resultado, ensure_ascii=False, default=str))
    return resultado
