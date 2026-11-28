"""paso_00: descarga del MINSA y de NASA POWER en la nube. Sin red ni AWS.

Las pruebas de Python puro corren en cualquier entorno; las de Spark se omiten sin PySpark."""

import contextlib
import hashlib
import io
import json
import sys
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "nube"))

from ingesta import descargar_clima as clima
from ingesta import descargar_minsa as minsa
from ingesta import preparar_carga as pc

CABECERA = "departamento,provincia,distrito,ubigeo,ano,semana\n"
PUBLICACION = (CABECERA + '"LORETO",MAYNAS,IQUITOS,160101,2024,52\n'
               '"LORETO",MAYNAS,IQUITOS,160101,2025,1\n' '"PIURA",PIURA,PIURA,200101,2026,40\n')


def paquete(*recursos, success=True):
    return {"success": success, "result": [{"name": "vigilancia-epidemiológica-de-dengue",
                                            "resources": list(recursos)}]}


RECURSO = {"id": "79e21c8d", "name": "datos_abiertos_vigilancia_dengue_2000_2025.csv", "format": "csv",
           "url": "https://www.datosabiertos.gob.pe/sites/default/files/datos_abiertos_vigilancia_dengue_2000_2025_0.csv",
           "last_modified": "Jue, 10/22/2026 - 10:16"}


class Respuesta(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class MinsaFalso:
    """Reemplaza al módulo descargar_minsa: misma interfaz, sin red."""

    def __init__(self, contenido=PUBLICACION):
        self.contenido = contenido.encode("utf-8")

    def metadatos(self):
        return minsa.elegir_recurso(paquete(RECURSO))

    def descargar(self, url, destino):
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_bytes(self.contenido)
        return hashlib.sha256(self.contenido).hexdigest(), len(self.contenido)


def nasa_falsa(llamadas):
    def bajar(lat, lon, desde, hasta):
        llamadas.append((desde, hasta))
        dias = [(desde + timedelta(days=i)).strftime("%Y%m%d") for i in range((hasta - desde).days + 1)]
        serie = {v: {d: 1.0 for d in dias} for v in clima.VARIABLES}
        return json.dumps({"properties": {"parameter": serie}}).encode("utf-8")
    return bajar


class PortalMinsa(unittest.TestCase):
    def test_elige_el_unico_csv_del_dataset(self):
        pdf = dict(RECURSO, id="otro", format="pdf")
        meta = minsa.elegir_recurso(paquete(pdf, RECURSO))
        self.assertEqual((meta["recurso_id"], meta["url"]), ("79e21c8d", RECURSO["url"]))

    def test_rechaza_cero_o_varios_csv_y_urls_ajenas(self):
        for respuesta in (paquete(), paquete(RECURSO, dict(RECURSO, id="b")), paquete(RECURSO, success=False),
                          paquete(dict(RECURSO, url="https://otro.example/dengue.csv"))):
            with self.assertRaises(ValueError):
                minsa.elegir_recurso(respuesta)

    def test_se_identifica_con_nombre_propio(self):
        pedidos = []

        def abrir(pedido, timeout):
            pedidos.append(pedido)
            return Respuesta(json.dumps(paquete(RECURSO)).encode("utf-8"))

        minsa.metadatos(abrir=abrir)
        agente = pedidos[0].get_header("User-agent")
        self.assertTrue(agente.startswith("minsadengue-bigdata/"))
        self.assertNotIn("Mozilla", agente)

    def test_descarga_sin_cambios_y_con_sha(self):
        with tempfile.TemporaryDirectory() as temp:
            destino = Path(temp) / "p" / "minsa.csv"
            sha, total = minsa.descargar(RECURSO["url"], destino,
                                         abrir=lambda p, timeout: Respuesta(PUBLICACION.encode()))
            self.assertEqual(destino.read_bytes(), PUBLICACION.encode())
            self.assertEqual((sha, total), (hashlib.sha256(PUBLICACION.encode()).hexdigest(), len(PUBLICACION)))
            with self.assertRaisesRegex(ValueError, "vacío"):
                minsa.descargar(RECURSO["url"], destino.with_name("vacio.csv"),
                                abrir=lambda p, timeout: Respuesta(b""))
            self.assertEqual(sorted(p.name for p in destino.parent.iterdir()), ["minsa.csv"])


class RangoClima(unittest.TestCase):
    def test_ultimo_sabado(self):
        self.assertEqual(clima.ultimo_sabado(date(2026, 11, 28)), date(2026, 11, 28))  # sábado
        self.assertEqual(clima.ultimo_sabado(date(2026, 11, 27)), date(2026, 11, 21))

    def test_anio_cerrado_completo_y_anio_en_curso_hasta_la_ultima_semana(self):
        self.assertEqual(clima.rango_carga([2025], date(2026, 11, 28)), (date(2024, 12, 29), date(2026, 1, 3)))
        desde, hasta = clima.rango_carga([2025, 2026], date(2026, 11, 28))
        self.assertEqual((desde, hasta), (date(2024, 12, 29), date(2026, 11, 21)))
        self.assertEqual(hasta.weekday(), 5)
        self.assertEqual(((hasta - desde).days + 1) % 7, 0)

    def test_anio_recien_empezado_no_tiene_clima(self):
        self.assertIsNone(clima.rango_carga([2027], date(2027, 1, 5)))


class PrepararCarga(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.trabajo = Path(temp.name)
        self.nasa = []
        self.stdout = contextlib.redirect_stdout(io.StringIO())
        self.stdout.__enter__()
        self.addCleanup(self.stdout.__exit__, None, None, None)

    def preparar(self, **kw):
        return pc.preparar(self.trabajo, "2026-11-28", date(2026, 11, 28), minsa=MinsaFalso(),
                           bajar_nasa=nasa_falsa(self.nasa), pausa=0, **kw)

    def test_lleva_el_ultimo_anio_de_silver_y_los_nuevos(self):
        registro = self.preparar(max_anio_silver=2025)
        self.assertEqual((registro["anio_corte"], registro["anios"]), (2024, [2025, 2026]))
        self.assertEqual(sorted(p.name for p in (self.trabajo / "dengue").iterdir()),
                         ["fuente_minsa.json", "vigilancia_dengue_2025_2026.csv"])
        csv = (self.trabajo / "dengue" / "vigilancia_dengue_2025_2026.csv").read_text(encoding="utf-8")
        self.assertNotIn(",2024,", csv)
        self.assertEqual(json.loads((self.trabajo / "dengue" / pc.REGISTRO).read_text(encoding="utf-8")), registro)
        self.assertFalse((self.trabajo / "publicacion" / "minsa.csv").exists())

    def test_clima_de_los_mismos_anios_una_peticion_por_punto(self):
        registro = self.preparar(max_anio_silver=2025)
        self.assertEqual(set(self.nasa), {(date(2024, 12, 29), date(2026, 11, 21))})
        self.assertEqual(len(self.nasa), len(clima.PUNTOS))
        archivos = sorted(p.name for p in (self.trabajo / "clima").iterdir())
        self.assertEqual(len([a for a in archivos if a.endswith(".json")]), len(clima.PUNTOS))
        self.assertIn("clima_nasa_power_20241229_20261121.csv", archivos)
        self.assertEqual(registro["clima"]["filas"], len(clima.PUNTOS) * ((date(2026, 11, 21) - date(2024, 12, 29)).days + 1))

    def test_lago_vacio_recibe_la_publicacion_completa(self):
        registro = self.preparar(max_anio_silver=None)
        self.assertEqual((registro["anio_corte"], registro["anios"]), (None, [2024, 2025, 2026]))

    def test_publicacion_repetida_no_arma_carga(self):
        previa = {"sha256": hashlib.sha256(PUBLICACION.encode()).hexdigest(), "fecha_carga": "2026-11-21"}
        registro = self.preparar(previa=previa, max_anio_silver=2025)
        self.assertFalse(registro["publicacion_nueva"])
        self.assertEqual(registro["carga_previa"], "2026-11-21")
        self.assertFalse((self.trabajo / "dengue").exists())
        self.assertEqual(self.nasa, [])

    def test_publicacion_mas_antigua_que_silver_se_rechaza(self):
        with self.assertRaisesRegex(ValueError, "más antigua"):
            self.preparar(max_anio_silver=2028)
        self.assertEqual(self.nasa, [])


try:
    from pyspark.sql import SparkSession
except ImportError:
    SparkSession = None


@unittest.skipIf(SparkSession is None, "Requiere PySpark: correr dentro del contenedor Docker o en CI")
class PublicacionEnRaw(unittest.TestCase):
    """paso_00 completo sobre un data lake local, con las descargas reemplazadas."""

    @classmethod
    def setUpClass(cls):
        from pipeline import paso_00_ingesta
        cls.paso = paso_00_ingesta
        cls.spark = SparkSession.builder.master("local[1]").appName("prueba-paso0").getOrCreate()
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name) / "lago"
        (self.base / "silver/dengue_nacional/ano=2025").mkdir(parents=True)

    def correr(self, fecha="2026-11-28", minsa_falso=None):
        nasa = []

        def preparar(trabajo, fecha_carga, hoy, **kw):
            return pc.preparar(trabajo, fecha_carga, date(2026, 11, 28), minsa=minsa_falso or MinsaFalso(),
                               bajar_nasa=nasa_falsa(nasa), pausa=0, **kw)

        argv = ["paso_00", "--base", self.base.as_uri(), "--fecha-carga", fecha]
        with patch.object(self.paso, "preparar", preparar), patch.object(sys, "argv", argv), \
             patch.object(self.paso, "crear_spark", return_value=self.spark), \
             patch.object(self.spark, "stop"), contextlib.redirect_stdout(io.StringIO()) as salida:
            self.paso.main()
        return salida.getvalue(), nasa

    def test_publica_clima_y_dengue_y_limpia_lo_provisional(self):
        salida, _ = self.correr()
        self.assertIn("carga nueva en Raw", salida)
        dengue = self.base / "raw/dengue/fecha_carga=2026-11-28"
        self.assertEqual(sorted(p.name for p in dengue.iterdir() if not p.name.startswith(".")),
                         ["fuente_minsa.json", "vigilancia_dengue_2025_2026.csv"])
        self.assertTrue(list((self.base / "raw/clima/fecha_carga=2026-11-28").glob("clima_nasa_power_*.csv")))
        self.assertFalse((self.base / "raw/_entrante/fecha_carga=2026-11-28").exists())
        self.assertTrue(list((self.base / "evidencias/paso_00_ingesta").iterdir()))

    def test_repetir_el_mismo_dia_no_descarga(self):
        self.correr()
        salida, nasa = self.correr()
        self.assertIn("ya publicada", salida)
        self.assertEqual(nasa, [])

    def test_semana_siguiente_sin_cambios_del_minsa_no_crea_carga(self):
        self.correr("2026-11-21")
        salida, nasa = self.correr("2026-11-28")
        self.assertIn("no publicó cambios", salida)
        self.assertFalse((self.base / "raw/dengue/fecha_carga=2026-11-28").exists())
        self.assertEqual(nasa, [])

    def test_clima_sin_dengue_detiene_la_corrida(self):
        (self.base / "raw/clima/fecha_carga=2026-11-28").mkdir(parents=True)
        with self.assertRaisesRegex(RuntimeError, "a medias"):
            self.correr()


if __name__ == "__main__":
    unittest.main()
