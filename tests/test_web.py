"""Web pública: JSON que arma paso_06 y publicación en S3, sin Spark ni AWS."""

import contextlib
import io
import json
import re
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "nube" / "infra"))
sys.path.insert(0, str(RAIZ / "nube"))

import cuenta_propia as cuenta
import desplegar
import sitio_web
from errores import ErrorAWS
from pipeline.web_datos import documentos, serializar
from test_desplegar import CONFIG

META = {"version": "v1", "experimento": "contexto_clima", "umbral": 0.85, "variables": ["a", "b"],
        "entrenamiento": {"desde": 2005, "hasta": 2023}, "validacion": {"anios": [2021, 2023]},
        "horizonte_semanas": 4, "definicion_brote": "casos > Q3", "seleccion": "AP"}


def gold_sintetico():
    """Dos departamentos, 2023 (entrenamiento) y 2024 (fuera), 3 semanas por año."""
    dim, panel, alertas = [], [], []
    for ano in (2023, 2024):
        for semana in (1, 2, 3):
            inicio = date(ano, 1, 1) + timedelta(weeks=semana - 1)
            dim.append({"ano": ano, "semana": semana, "fecha_inicio": inicio, "fecha_fin": inicio + timedelta(days=6)})
            for cod, nombre, base in (("20", "PIURA", 0.9), ("15", "LIMA", 0.1)):
                casos = semana * (10 if cod == "20" else 1)
                panel.append({"cod_dep": cod, "departamento": nombre, "ano": ano, "semana": semana, "casos": casos,
                              "temp_media": 27.04, "hum_media": float("nan"), "precip_total": 3.0})
                prob = min(base + semana / 100, 0.99)
                alertas.append({"cod_dep": cod, "departamento": nombre, "ano": ano, "semana": semana, "casos": casos,
                                "umbral_q3": 5.0, "brote_actual": int(cod == "20" and semana > 1),
                                "probabilidad": prob, "alerta": prob >= 0.85, "umbral_alerta": 0.85,
                                # La última semana todavía no tiene etiqueta (faltan las 4 siguientes).
                                "brote_observado": None if (ano, semana) == (2024, 3) else int(cod == "20")})
    manifiesto = [
        {"etapa": "gold", "fuente": f, "fecha_carga": "2026-11-17", "anios_afectados": [2023], "filas": 6,
         "fecha_proceso": datetime(2026, 11, 24, 6, 0, tzinfo=timezone.utc)} for f in ("dengue", "clima")] + [
        {"etapa": "gold", "fuente": "dengue", "fecha_carga": "2026-11-18", "anios_afectados": [2024], "filas": 6,
         "fecha_proceso": datetime(2026, 11, 24, 14, 0, tzinfo=timezone.utc)},
        {"etapa": "silver", "fuente": "dengue", "fecha_carga": "2026-11-18", "anios_afectados": [2024], "filas": 99,
         "fecha_proceso": datetime(2026, 11, 24, 13, 0, tzinfo=timezone.utc)}]
    metricas = [{"version": "v1", "modelo": "contexto_clima", "subconjunto": "completo", "elegido": True,
                 "anios_validacion": "2021-2023", "n": 10, "positivos": 4, "auc": 0.9, "precision_promedio": 0.8,
                 "umbral": 0.85, "precision": float("nan"), "recall": 0.5},
                {"version": "v0", "modelo": "viejo", "subconjunto": "completo", "elegido": True}]
    return {"alertas": alertas, "panel": panel, "dim_semana": dim, "meta": META, "metricas_modelo": metricas,
            "departamentos": [{"cod_dep": "20", "departamento": "PIURA"}, {"cod_dep": "15", "departamento": "LIMA"}],
            "manifiesto": manifiesto}


class DocumentosWeb(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.docs = documentos(**gold_sintetico(), generado=datetime(2026, 11, 29, tzinfo=timezone.utc))
        cls.resumen = cls.docs["resumen.json"]

    def test_un_resumen_y_un_archivo_por_departamento(self):
        self.assertEqual(set(self.docs), {"resumen.json", "departamentos/20.json", "departamentos/15.json"})

    def test_semana_actual_es_la_ultima_puntuada_y_el_ranking_va_de_mayor_a_menor(self):
        self.assertEqual(self.resumen["semana_actual"], {"ano": 2024, "semana": 3, "fecha_inicio": "2024-01-15",
                                                         "fecha_fin": "2024-01-21"})
        deps = self.resumen["departamentos"]
        self.assertEqual([d["cod_dep"] for d in deps], ["20", "15"])
        self.assertEqual([d["alerta"] for d in deps], [True, False])
        self.assertEqual(deps[0]["casos"], 30)
        self.assertEqual(len(deps[0]["tendencia"]), 6)

    def test_nacional_suma_departamentos_y_cuenta_alertas(self):
        nac = self.resumen["nacional"]
        self.assertEqual(len(nac["fecha"]), 6)
        self.assertEqual(nac["casos"][:3], [11, 22, 33])
        self.assertEqual(nac["en_alerta"][:3], [1, 1, 1])
        self.assertEqual(nac["evaluados"][0], 2)

    def test_desempenio_solo_fuera_de_entrenamiento_y_con_etiqueta(self):
        periodos = {(d["periodo"], d["subconjunto"]) for d in self.resumen["desempeno"]}
        self.assertEqual(periodos, {("2024", "completo"), ("2024", "sin_brote_actual")})
        completo = next(d for d in self.resumen["desempeno"] if d["subconjunto"] == "completo")
        self.assertEqual(completo["modelo"]["n"], 4)  # 2 semanas cerradas x 2 departamentos
        self.assertEqual(completo["modelo"]["auc"], 1.0)

    def test_validacion_de_la_version_vigente_sin_nan(self):
        self.assertEqual([v["modelo"] for v in self.resumen["validacion"]], ["contexto_clima"])
        self.assertIsNone(self.resumen["validacion"][0]["precision"])

    def test_cargas_desde_gold_agrupadas_por_fecha(self):
        cargas = self.resumen["cargas"]
        self.assertEqual([c["fecha_carga"] for c in cargas], ["2026-11-17", "2026-11-18"])
        self.assertEqual(cargas[0]["fuentes"], ["clima", "dengue"])
        self.assertEqual(cargas[1]["anios"], [2024])

    def test_serie_por_departamento_columnar_sin_nan_ni_registros_individuales(self):
        serie = self.docs["departamentos/20.json"]
        columnas = {"fecha", "ano", "semana", "casos", "canal", "prob", "alerta", "brote", "observado",
                    "temp", "hum", "precip"}
        self.assertEqual(set(serie) - columnas, {"cod_dep", "departamento", "entrenamiento_hasta", "umbral"})
        self.assertEqual({len(serie[c]) for c in columnas}, {6})
        self.assertEqual(serie["hum"], [None] * 6)
        self.assertEqual(serie["temp"][0], 27.0)
        self.assertIsNone(serie["observado"][-1])
        json.loads(serializar(serie))  # NaN no llega al JSON: allow_nan=False fallaría

    def test_semana_sin_calendario_falla(self):
        datos = gold_sintetico()
        datos["dim_semana"] = datos["dim_semana"][1:]
        with self.assertRaisesRegex(ValueError, "dim_semana"):
            documentos(**datos)

    def test_sin_alertas_falla_con_mensaje(self):
        datos = gold_sintetico()
        datos["alertas"] = []
        with self.assertRaisesRegex(ValueError, "paso_05"):
            documentos(**datos)


class PasoWebEnElDespliegue(unittest.TestCase):
    def test_paso_06_va_al_final_y_publica_en_el_bucket_web(self):
        for corrida in desplegar.CORRIDAS:
            lista = desplegar.pasos(CONFIG["BUCKET"], "abc", 8, corrida)
            self.assertEqual(lista[-1]["Name"], "paso_06_web")
            args = lista[-1]["Args"]
            self.assertEqual(args[args.index("--publicar") + 1], "s3://minsadengue-prueba-web/datos")
            self.assertTrue(all("--publicar" not in p["Args"] for p in lista[:-1]))

    def test_nombre_del_bucket_web_respeta_el_limite_de_s3(self):
        self.assertEqual(desplegar.bucket_web("a" * 59), "a" * 59 + "-web")
        with self.assertRaisesRegex(ValueError, "59"):
            desplegar.bucket_web("a" * 60)

    def test_emr_solo_escribe_en_datos_del_sitio(self):
        politica = cuenta.politica_ec2(CONFIG["BUCKET"])
        web = [s for s in politica["Statement"] if "minsadengue-prueba-web" in json.dumps(s)]
        self.assertEqual(len(web), 2)
        escritura = next(s for s in web if "s3:PutObject" in s["Action"])
        self.assertEqual(escritura["Resource"], "arn:aws:s3:::minsadengue-prueba-web/datos/*")

    def test_archivos_del_sitio_existen_y_se_referencian(self):
        for nombre in sitio_web.ARCHIVOS:
            self.assertTrue((sitio_web.WEB / nombre).is_file(), nombre)
        html = (sitio_web.WEB / "index.html").read_text(encoding="utf-8")
        self.assertIn('src="app.js"', html)
        self.assertIn('href="estilos.css"', html)
        # Sin scripts ni estilos externos: la web funciona aunque un CDN falle en la presentación.
        self.assertIsNone(re.search(r'<(script|link)[^>]+(src|href)="https?://', html))

    def test_url_del_sitio_segun_region(self):
        self.assertEqual(sitio_web.url_sitio("b", "us-east-1"), "http://b.s3-website-us-east-1.amazonaws.com")
        self.assertEqual(sitio_web.url_sitio("b", "sa-east-1"), "http://b.s3-website-sa-east-1.amazonaws.com")
        self.assertEqual(sitio_web.url_sitio("b", "eu-central-1"), "http://b.s3-website.eu-central-1.amazonaws.com")


class PublicarWeb(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.deploy = desplegar.Despliegue(CONFIG.copy(), Path(self.temp.name))
        self.stdout = contextlib.redirect_stdout(io.StringIO())
        self.stdout.__enter__()
        self.addCleanup(self.stdout.__exit__, None, None, None)
        self.llamadas = []

    def aws_falso(self, existe=False, tags=None, politica_bloqueada=False, datos=1):
        def aws(*args, region=None):
            self.llamadas.append(args)
            if args[:2] == ("sts", "get-caller-identity"):
                return {"Account": CONFIG["EXPECTED_ACCOUNT_ID"]}
            if args[:2] == ("s3api", "get-bucket-location"):
                return {"LocationConstraint": None}
            if args[:2] == ("s3api", "head-bucket") and "minsadengue-prueba-web" in args and not existe:
                raise ErrorAWS("An error occurred (404) when calling the HeadBucket operation: Not Found")
            if args[:2] == ("s3api", "get-bucket-tagging"):
                return {"TagSet": tags or []}
            if args[:2] == ("s3api", "put-bucket-policy") and politica_bloqueada:
                raise ErrorAWS("An error occurred (AccessDenied) ... because public policies are blocked by the BlockPublicPolicy")
            if args[:2] == ("iam", "get-role"):
                return {"Role": {"Tags": [{"Key": "Proyecto", "Value": cuenta.PROYECTO},
                                          {"Key": "Bucket", "Value": CONFIG["BUCKET"]}]}}
            if args[:2] == ("s3api", "list-objects-v2"):
                return {"KeyCount": datos}
            return {}
        return aws

    def operaciones(self):
        return [a[1] for a in self.llamadas]

    def test_crea_el_sitio_publico_sin_tocar_el_bucket_de_datos(self):
        with patch.object(self.deploy, "aws", side_effect=self.aws_falso()):
            url = sitio_web.publicar_web(self.deploy)
        self.assertEqual(url, "http://minsadengue-prueba-web.s3-website-us-east-1.amazonaws.com")
        self.assertIn("create-bucket", self.operaciones())
        escrituras = [a for a in self.llamadas if a[0] == "s3api" and a[1].startswith("put-")]
        for args in escrituras:
            self.assertEqual(args[args.index("--bucket") + 1], "minsadengue-prueba-web")
        politica = next(a for a in self.llamadas if a[1] == "put-bucket-policy")
        doc = json.loads(politica[politica.index("--policy") + 1])
        self.assertEqual(doc["Statement"][0]["Action"], "s3:GetObject")
        self.assertEqual(doc["Statement"][0]["Resource"], "arn:aws:s3:::minsadengue-prueba-web/*")
        bloqueo = next(a for a in self.llamadas if a[1] == "put-public-access-block")
        bloqueo = json.loads(bloqueo[bloqueo.index("--public-access-block-configuration") + 1])
        self.assertTrue(bloqueo["BlockPublicAcls"] and bloqueo["IgnorePublicAcls"])
        subidas = {a[3].rsplit("/", 1)[1]: a[a.index("--content-type") + 1] for a in self.llamadas if a[:2] == ("s3", "cp")}
        self.assertEqual(subidas, sitio_web.ARCHIVOS)
        sync = next(a for a in self.llamadas if a[:2] == ("s3", "sync"))
        self.assertEqual(sync[2:4], ("s3://minsadengue-prueba/datalake/web/datos/", "s3://minsadengue-prueba-web/datos/"))
        self.assertIn("put-role-policy", self.operaciones())
        self.assertEqual(json.loads((Path(self.temp.name) / "estado.json").read_text())["web"]["url"], url)

    def test_sin_datos_aun_no_copia_y_lo_avisa(self):
        with patch.object(self.deploy, "aws", side_effect=self.aws_falso(datos=0)):
            sitio_web.publicar_web(self.deploy)
        self.assertNotIn("sync", self.operaciones())

    def test_no_toma_un_bucket_existente_de_otro_uso(self):
        with patch.object(self.deploy, "aws", side_effect=self.aws_falso(existe=True, tags=[{"Key": "x", "Value": "y"}])):
            with self.assertRaisesRegex(ValueError, "no está etiquetado"):
                sitio_web.publicar_web(self.deploy)
        self.assertFalse([op for op in self.operaciones() if op.startswith("put-") or op == "create-bucket"])

    def test_bloqueo_publico_de_la_cuenta_explica_que_hacer(self):
        with patch.object(self.deploy, "aws", side_effect=self.aws_falso(politica_bloqueada=True)):
            with self.assertRaisesRegex(ValueError, "Block Public Access"):
                sitio_web.publicar_web(self.deploy)
        self.assertNotIn("put-bucket-website", self.operaciones())


if __name__ == "__main__":
    unittest.main()
