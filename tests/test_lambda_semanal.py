"""Lambda semanal: arma run_job_flow y decide si lanzar. Sin boto3, credenciales ni red."""

import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "nube" / "infra"))

import lambda_semanal as ls
from test_desplegar import CONFIG

ENTORNO = {**CONFIG, "RELEASE": "a" * 64, "BOOTSTRAP": f"codigo/bootstrap/{'b' * 64}.sh"}
AHORA = datetime(2026, 11, 30, 11, 0, tzinfo=timezone.utc)


class Paginador:
    def __init__(self, clusters):
        self.clusters = clusters

    def paginate(self, ClusterStates):
        yield {"Clusters": [{"Id": c["Id"]} for c in self.clusters]}


class EMRFalso:
    def __init__(self, clusters=()):
        self.clusters = list(clusters)
        self.creados, self.apagados = [], []

    def get_paginator(self, nombre):
        assert nombre == "list_clusters"
        return Paginador(self.clusters)

    def describe_cluster(self, ClusterId):
        return {"Cluster": next(c for c in self.clusters if c["Id"] == ClusterId)}

    def terminate_job_flows(self, JobFlowIds):
        self.apagados += JobFlowIds

    def run_job_flow(self, **kw):
        self.creados.append(kw)
        return {"JobFlowId": "j-NUEVO"}


class S3Falso:
    def __init__(self, faltan=()):
        self.faltan, self.consultadas = set(faltan), []

    def head_object(self, Bucket, Key, ExpectedBucketOwner):
        self.consultadas.append(Key)
        if Key in self.faltan:
            raise RuntimeError("404")
        return {}


class STSFalso:
    def __init__(self, cuenta=CONFIG["EXPECTED_ACCOUNT_ID"]):
        self.cuenta = cuenta

    def get_caller_identity(self):
        return {"Account": self.cuenta}


def cluster(id_, horas, proyecto="minsadengue-bigdata", bucket=CONFIG["BUCKET"]):
    return {"Id": id_, "Status": {"Timeline": {"CreationDateTime": AHORA - timedelta(hours=horas)}},
            "Tags": [{"Key": "Proyecto", "Value": proyecto}, {"Key": "Bucket", "Value": bucket}]}


class LambdaSemanal(unittest.TestCase):
    def ejecutar(self, evento=None, entorno=ENTORNO, emr=None, s3=None, sts=None):
        self.emr, self.s3 = emr or EMRFalso(), s3 or S3Falso()
        return ls.ejecutar(evento or {}, entorno, self.emr, self.s3, sts or STSFalso(), ahora=AHORA)

    def test_lanza_la_corrida_de_carga_con_paso_00_y_se_apaga_sola(self):
        resultado = self.ejecutar()
        self.assertEqual((resultado["resultado"], resultado["cluster_id"]), ("lanzado", "j-NUEVO"))
        pedido = self.emr.creados[0]
        self.assertEqual([p["Name"] for p in pedido["Steps"]],
                         ["paso_00_ingesta", "paso_01_bronze", "paso_02_silver", "paso_03_gold", "paso_05_alertas",
                          "paso_06_web"])
        self.assertFalse(pedido["Instances"]["KeepJobFlowAliveWhenNoSteps"])
        self.assertTrue(all(p["ActionOnFailure"] == "TERMINATE_CLUSTER" for p in pedido["Steps"]))
        self.assertEqual(pedido["AutoTerminationPolicy"], {"IdleTimeout": 900})
        self.assertIn({"Key": "Origen", "Value": "lambda-semanal"}, pedido["Tags"])
        self.assertEqual(sum(g["InstanceCount"] for g in pedido["Instances"]["InstanceGroups"]), 2)

    def test_usa_el_codigo_publicado_y_el_bootstrap_del_estado(self):
        pedido = (self.ejecutar(), self.emr.creados[0])[1]
        args = pedido["Steps"][0]["HadoopJarStep"]["Args"]
        self.assertIn(f"s3://{CONFIG['BUCKET']}/codigo/{'a' * 64}/pipeline.zip", args)
        self.assertEqual(pedido["BootstrapActions"][0]["ScriptBootstrapAction"]["Path"],
                         f"s3://{CONFIG['BUCKET']}/{ENTORNO['BOOTSTRAP']}")
        self.assertIn(f"codigo/{'a' * 64}/paso_00_ingesta.py", self.s3.consultadas)

    def test_fecha_de_ingesta_desde_el_evento(self):
        self.ejecutar({"fecha_ingesta": "2026-12-06"})
        self.assertEqual(self.emr.creados[0]["Steps"][0]["HadoopJarStep"]["Args"][-2:],
                         ["--fecha-carga", "2026-12-06"])
        with self.assertRaises(ValueError):
            self.ejecutar({"fecha_ingesta": "06/12/2026"})

    def test_sin_codigo_en_s3_no_crea_cluster(self):
        s3 = S3Falso(faltan={f"codigo/{'a' * 64}/pipeline.zip"})
        with self.assertRaisesRegex(ValueError, "desplegar.py subir"):
            self.ejecutar(s3=s3)
        self.assertEqual(self.emr.creados, [])

    def test_otra_cuenta_no_crea_nada(self):
        with self.assertRaisesRegex(ValueError, "otra cuenta"):
            self.ejecutar(sts=STSFalso("999999999999"))
        self.assertEqual(self.emr.creados, [])

    def test_cluster_reciente_del_proyecto_omite_la_semana(self):
        resultado = self.ejecutar(emr=EMRFalso([cluster("j-ACTIVO", 1)]))
        self.assertEqual(resultado["resultado"], "omitido")
        self.assertEqual((self.emr.creados, self.emr.apagados), ([], []))

    def test_cluster_colgado_se_apaga_y_se_lanza_uno_nuevo(self):
        resultado = self.ejecutar(emr=EMRFalso([cluster("j-COLGADO", 5)]))
        self.assertEqual(self.emr.apagados, ["j-COLGADO"])
        self.assertEqual(resultado["apagados_por_exceder_max_horas"], [{"cluster_id": "j-COLGADO", "horas": 5.0}])
        self.assertEqual(len(self.emr.creados), 1)

    def test_clusteres_ajenos_no_se_tocan(self):
        ajenos = [cluster("j-OTRO", 9, proyecto="otro"), cluster("j-OTRO-BUCKET", 9, bucket="otro-bucket")]
        self.assertEqual(self.ejecutar(emr=EMRFalso(ajenos))["resultado"], "lanzado")
        self.assertEqual(self.emr.apagados, [])

    def test_variables_invalidas(self):
        for cambio in ({"RELEASE": "abc"}, {"BOOTSTRAP": "otro/x.sh"}, {"CORRIDA": "reentrenar"},
                       {"MAX_HORAS": "48"}, {"NODOS_CORE": "9"}, {"BUCKET": ""}):
            with self.subTest(cambio=cambio), self.assertRaises(ValueError):
                ls.configuracion({**ENTORNO, **cambio})

    def test_corrida_completa_reentrena(self):
        self.ejecutar(entorno={**ENTORNO, "CORRIDA": "completa"})
        self.assertIn("paso_04_modelo", [p["Name"] for p in self.emr.creados[0]["Steps"]])


if __name__ == "__main__":
    unittest.main()
