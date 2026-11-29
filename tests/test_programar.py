"""programar: Lambda y regla de EventBridge. Sin credenciales ni AWS."""

import contextlib
import io
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "nube" / "infra"))

import desplegar as d
import programar as pr
from errores import ErrorAWS
from test_desplegar import CONFIG

RELEASE = "a" * 64
BOOTSTRAP = f"codigo/bootstrap/{'b' * 64}.sh"
PROPIA = {"Configuration": {"FunctionArn": "arn:fn"},
          "Tags": {"Proyecto": "minsadengue-bigdata", "Bucket": CONFIG["BUCKET"]}}


class Programar(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.deploy = d.Despliegue(CONFIG.copy(), Path(temp.name))
        self.deploy.state.update(release=RELEASE, bootstrap=BOOTSTRAP)
        salida = contextlib.redirect_stdout(io.StringIO())
        salida.__enter__()
        self.addCleanup(salida.__exit__, None, None, None)
        self.llamadas = []

    def correr(self, funcion=None, **kw):
        def aws(*args, **_):
            self.llamadas.append(args)
            if args[:2] == ("lambda", "get-function"):
                if funcion is None:
                    raise ErrorAWS("ResourceNotFoundException")
                return funcion
            if args[:2] == ("iam", "get-role"):
                raise ErrorAWS("NoSuchEntity")
            return {"FunctionArn": "arn:fn"} if args[0] == "lambda" else {"RuleArn": "arn:regla"}
        with patch.object(self.deploy, "identidad"), patch.object(self.deploy, "aws", side_effect=aws):
            return pr.programar(self.deploy, **kw)

    def llamada(self, servicio, operacion):
        return next(a for a in self.llamadas if a[:2] == (servicio, operacion))

    def valor(self, args, opcion):
        return args[args.index(opcion) + 1]

    def test_crea_funcion_con_el_codigo_publicado_y_sin_aws_region(self):
        self.correr()
        crear = self.llamada("lambda", "create-function")
        entorno = json.loads(self.valor(crear, "--environment"))["Variables"]
        self.assertEqual((entorno["RELEASE"], entorno["BOOTSTRAP"], entorno["CORRIDA"]), (RELEASE, BOOTSTRAP, "carga"))
        self.assertNotIn("AWS_REGION", entorno)
        self.assertEqual(self.valor(crear, "--handler"), "lambda_semanal.handler")
        self.assertEqual(self.valor(crear, "--role"), "arn:aws:iam::123456789012:role/MinsaDengueLambdaSemanal")

    def test_las_variables_pasan_la_validacion_del_handler(self):
        import lambda_semanal
        self.correr()
        entorno = json.loads(self.valor(self.llamada("lambda", "create-function"), "--environment"))["Variables"]
        config = lambda_semanal.configuracion({**entorno, "AWS_REGION": CONFIG["AWS_REGION"]})
        self.assertEqual(config["RELEASE"], RELEASE)

    def test_zip_trae_el_handler_y_sus_dependencias(self):
        with zipfile.ZipFile(io.BytesIO(pr.paquete_lambda())) as archivo:
            self.assertEqual(set(archivo.namelist()), set(pr.MODULOS_LAMBDA))
        self.assertEqual(pr.paquete_lambda(), pr.paquete_lambda())

    def test_regla_semanal_apunta_a_la_funcion(self):
        resumen = self.correr()
        regla = self.llamada("events", "put-rule")
        self.assertEqual((self.valor(regla, "--schedule-expression"), self.valor(regla, "--state")),
                         ("cron(0 11 ? * MON *)", "ENABLED"))
        destino = json.loads(self.valor(self.llamada("events", "put-targets"), "--targets"))
        self.assertEqual(destino[0]["Arn"], "arn:fn")
        permiso = self.llamada("lambda", "add-permission")
        self.assertEqual(self.valor(permiso, "--source-arn"), "arn:regla")
        self.assertEqual(self.deploy.state["programacion"], resumen)

    def test_pausar_deja_la_regla_desactivada(self):
        self.correr(pausar=True)
        self.assertEqual(self.valor(self.llamada("events", "put-rule"), "--state"), "DISABLED")

    def test_repetir_actualiza_sin_crear(self):
        self.correr(funcion=PROPIA)
        operaciones = [a[1] for a in self.llamadas if a[0] == "lambda"]
        self.assertNotIn("create-function", operaciones)
        self.assertIn("update-function-code", operaciones)
        self.assertIn("update-function-configuration", operaciones)

    def test_no_toma_una_funcion_ajena(self):
        ajena = {**PROPIA, "Tags": {"Proyecto": "otro"}}
        with self.assertRaisesRegex(ValueError, "no pertenece"):
            self.correr(funcion=ajena)
        self.assertFalse([a for a in self.llamadas if a[:2] == ("lambda", "update-function-code")])

    def test_exige_subir_y_codigo_al_dia(self):
        with self.assertRaisesRegex(ValueError, "cambió"):
            self.correr(paquete_actual="c" * 64)
        self.deploy.state.pop("release")
        with self.assertRaisesRegex(ValueError, "subir"):
            self.correr()
        self.assertEqual(self.llamadas, [])

    def test_reintenta_mientras_el_rol_nuevo_se_propaga(self):
        intentos = []

        def aws(*args, **_):
            if args[:2] == ("lambda", "create-function"):
                intentos.append(1)
                if len(intentos) < 3:
                    raise ErrorAWS("InvalidParameterValueException: The role defined cannot be assumed by Lambda")
                return {"FunctionArn": "arn:fn"}
            if args[:2] == ("lambda", "get-function"):
                raise ErrorAWS("ResourceNotFoundException")
            if args[:2] == ("iam", "get-role"):
                raise ErrorAWS("NoSuchEntity")
            return {}
        with patch.object(self.deploy, "identidad"), patch.object(self.deploy, "aws", side_effect=aws), \
             patch.object(pr.time, "sleep"):
            pr.programar(self.deploy)
        self.assertEqual(len(intentos), 3)

    def test_simulacion_no_guarda_estado(self):
        self.deploy.dry_run = True
        with patch.object(d.subprocess, "run", side_effect=AssertionError("No debe invocar AWS")):
            pr.programar(self.deploy)
        self.assertFalse(self.deploy.state_path.exists())


if __name__ == "__main__":
    unittest.main()
