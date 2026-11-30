# Ejecutar el pipeline en una cuenta AWS propia

Estos comandos cubren el punto 2 del proyecto: bucket S3 privado, cifrado y
versionado; clúster EMR; Bronze, Silver, Gold, modelo MLlib y alertas en AWS.
Reutilizan el pipeline local sin modificar sus transformaciones. Athena y Grafana
se configuran aparte.

Estado: implementación probada sin recursos AWS. Para cerrar el punto 2 faltan
configurar la cuenta, ejecutar y conservar evidencias reales. No se dispone de
Learner Lab universitario; el proyecto usará una cuenta propia.

## 1. Acceso y configuración

Se desarrolla y prueba con Spark local. EMR se crea solo durante las ejecuciones
reales y se termina al finalizar. S3 conserva las capas, modelos y evidencias;
Athena y Grafana podrán consultar Gold sin mantener el clúster encendido. AWS
Emulator es opcional para probar APIs; no acredita ejecución cloud del pipeline.

1. Crear o elegir una sola cuenta AWS para el proyecto. Revisar créditos, plan de
   cuenta y acceso a EMR; no asumir que los servicios están cubiertos por Free Tier.
2. Configurar alertas de AWS Budgets y revisar cuotas de EC2/EMR. Una alerta no
   bloquea automáticamente los cargos. La cuenta necesita un medio de pago válido
   si así lo exige su plan y debe poder utilizar EMR.
3. Configurar un perfil de AWS CLI v2 siguiendo la [guía oficial de autenticación](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-authentication.html).
   Usar una identidad con permisos para IAM, VPC, S3, EMR, `iam:PassRole` y
   `pricing:GetProducts`. Guardar las credenciales fuera del repositorio y no
   compartirlas por chat. El perfil se selecciona con `AWS_PROFILE` en la terminal.
4. Instalar Python 3.9+ y AWS CLI v2 en el equipo que ejecutará los comandos. En
   Windows se puede usar `uv run python` si no se dispone de Python en el PATH.
5. Copiar `nube/config/entorno.example.env` a `nube/config/entorno.env` y completar:

| Variable | Cómo elegirla |
|---|---|
| `EXPECTED_ACCOUNT_ID` | Los 12 dígitos de la cuenta propia |
| `AWS_REGION` | Misma para bucket y clúster; comenzar con `us-east-1` |
| `BUCKET` | Nombre único de un bucket dedicado al proyecto |
| `ROL_SERVICIO_EMR` | `MinsaDengueEMRService`, creado por `preparar` |
| `PERFIL_INSTANCIA_EMR` | `MinsaDengueEMREC2`, rol y perfil del mismo nombre |
| `SUBNET_ID` | Vacío al inicio; `preparar` crea una subred dedicada |
| `EMR_RELEASE` | La plantilla propone `emr-7.1.0`, con Spark 3.5.0 |
| `INSTANCIA` | `m5.xlarge`; comprobar disponibilidad y cuotas |
| `NODOS_CORE` | `1`: un primario y un core, dos nodos totales |
| `IDLE_TIMEOUT` | Segundos de inactividad para autoapagado; predeterminado `900` |

No se necesita una clave SSH. El comando `preparar` crea dos roles IAM y el perfil
EC2, una VPC dedicada con DNS, una subred pública, una tabla de rutas y un Internet
Gateway. No crea NAT Gateway, instancias ni clústeres. La VPC y subred llevan las
etiquetas requeridas por `AmazonEMRServicePolicy_v2`. Los permisos de datos del rol
EC2 se limitan al bucket del proyecto y no incluyen permisos administrativos.

Revisar primero la simulación y después ejecutar con las credenciales configuradas:

```bash
python nube/infra/desplegar.py preparar --dry-run
python nube/infra/desplegar.py preparar
```

Se genera `output/aws/entorno.preparado.env`, sin credenciales, con `SUBNET_ID`.
Copiarlo a `nube/config/entorno.env` para continuar (PowerShell:
`Copy-Item output/aws/entorno.preparado.env nube/config/entorno.env`). Ambos archivos
están fuera de Git. Conservar `output/aws/estado.json`: permite retomar la preparación
y reutilizar sus recursos. No ejecutar preparaciones en paralelo.

Los roles existentes solo se reutilizan si pertenecen al mismo proyecto y bucket.
La preparación rechaza una subred ajena proporcionada en el archivo inicial.
Si falla una llamada de creación de forma ambigua, comprobar la consola antes de
reintentar. IAM puede tardar en propagar el perfil; reintentar la comprobación tras
unos minutos si AWS todavía no lo reconoce. No crear otro clúster para resolverlo.

### Estimar antes de crear el clúster

```bash
python nube/infra/desplegar.py estimar --horas 1
```

Consulta AWS Price List Query API y guarda `output/aws/estimacion.json` con fecha,
región, instancia y SKU de las tarifas. Compara 2 y 4 nodos totales para la misma
duración. Incluye EC2 Linux On-Demand, recargo EMR, una IPv4 por nodo y 47 GiB gp3
por nodo (15 raíz + 32 datos). El despliegue configura explícitamente esos discos.
EBS se aproxima con 730 horas/mes. Las horas deben incluir arranque, trabajo, espera
y apagado. S3, solicitudes/versiones, CloudWatch, consultas, transferencias e
impuestos se muestran como excluidos. Créditos y descuentos tampoco se descuentan.

`cluster --horas 1 --max-usd 2` vuelve a estimar y no crea EMR si el total parcial
supera USD 2. Este valor es un umbral de revisión configurable, **no un tope de
facturación** ni una garantía de que la sesión dure una hora. La supervisión y el
autoapagado continúan siendo necesarios. No se sustituyen precios faltantes por
cero. Si la cuenta no permite consultar precios, revisar ese permiso antes de crear
el clúster o usar una cotización revisada con `--tarifas archivo.json`.

Para recalcular sin llamadas AWS se puede reutilizar una cotización guardada:
`python nube/infra/desplegar.py estimar --tarifas output/aws/estimacion.json --dry-run`.
Verificar su fecha antes de usarla para crear recursos. La simulación sin tarifas
solo imprime las consultas previstas; no inventa un importe.

## 2. Preparar una carga local

Ejecutar desde la raíz del repositorio. Si el compañero ya generó las cargas,
reutilizar sus carpetas; de lo contrario, con los originales disponibles:

```bash
python nube/ingesta/dividir_cargas.py --base data/_nube --parte historico --fecha-carga 2026-11-17 --dengue data/raw/datos_abiertos_vigilancia_dengue_2000_2024.csv --clima data/raw/clima_nasa/clima_departamentos.csv
```

Se esperan archivos CSV en `data/_nube/raw/dengue/fecha_carga=2026-11-17/` y
`data/_nube/raw/clima/fecha_carga=2026-11-17/`. La fecha identifica el lote de
carga; no representa la fecha de publicación de la fuente.

## 3. Revisar y ejecutar

En Windows, sustituir `python` por `uv run python` en estos comandos si corresponde.
En una terminal Linux puede usarse `python3`. Primero revisar las
operaciones sin invocar AWS:

```bash
python nube/infra/desplegar.py bucket --dry-run
python nube/infra/desplegar.py subir --fecha-carga 2026-11-17 --dry-run
python nube/infra/desplegar.py cluster --dry-run
python nube/infra/desplegar.py lanzar --corrida completa --dry-run
```

`--dry-run` no necesita credenciales ni AWS CLI. Valida la configuración; `subir`
también verifica archivos y genera un ZIP local. No registra estado ni demuestra
que los permisos AWS sean suficientes.

Con la cuenta propia preparada y las credenciales configuradas:

```bash
python nube/infra/desplegar.py comprobar
python nube/infra/desplegar.py estimar --horas 1
python nube/infra/desplegar.py bucket
python nube/infra/desplegar.py subir --fecha-carga 2026-11-17
python nube/infra/desplegar.py cluster --horas 1 --max-usd 2
python nube/infra/desplegar.py lanzar --corrida completa
python nube/infra/desplegar.py esperar --timeout 3600
python nube/infra/desplegar.py estado
```

Hay dos corridas:

| Corrida | Pasos | Cuándo |
|---|---|---|
| `completa` | Ingesta, Bronze, Silver, Gold, entrenamiento y alertas | Primera carga (histórico) o cuando se decide reentrenar |
| `carga` | Ingesta, Bronze, Silver, Gold y alertas | Cada carga nueva; usa el modelo vigente sin reentrenar |

La ingesta (`paso_00_ingesta`) solo entra cuando `subir` se ejecutó sin
`--fecha-carga`: entonces el clúster descarga las fuentes (sección 6b). Si la carga se
armó y subió desde la laptop, los pasos empiezan en Bronze.

`lanzar` exige `--corrida` a propósito: si la carga de 2024 se lanzara como
`completa`, el modelo se reentrenaría con 2024 y ese año dejaría de servir para
evaluarlo. La corrida `carga` falla si todavía no hay un modelo vigente.

Para no ir paso por paso, `todo` encadena `bucket`, `subir`, `cluster`, `lanzar`,
`esperar` y `catalogo`:

```bash
python nube/infra/desplegar.py todo --fecha-carga 2026-11-17 --corrida completa --horas 1 --max-usd 2
```

Si se corta o falla, se puede repetir el mismo comando: reutiliza el clúster activo
registrado en `estado.json`, no vuelve a subir archivos idénticos y, si los pasos ya
se enviaron, solo retoma la supervisión. Si falla el envío de pasos o la espera,
solicita el apagado del clúster. `comprobar` y `estimar` siguen siendo recomendables
antes de la primera ejecución.

Los pasos se envían juntos y en orden, con concurrencia 1. Cada paso usa
`spark-submit --master yarn --deploy-mode cluster`, código versionado por SHA-256
y `--py-files` para distribuir el paquete `pipeline`. Las capas se escriben en
`s3://<bucket>/datalake/`, sin rutas de Docker ni master local.

Ejecutar los comandos de forma secuencial desde un solo equipo. No ejecutar otro
pipeline contra la misma base ni crear otro archivo de estado para el mismo
clúster. El estado local queda en `output/aws/estado.json`, ignorado por Git. Para
otro bucket/cuenta/región usar una `--salida` diferente en todos los comandos.

## 4. Supervisión, apagado y reintentos

`esperar` consulta todos los pasos enviados, conserva sus estados y, al completarse, descarga
las evidencias agregadas del pipeline. Solicita apagar el clúster tanto al terminar
correctamente como ante fallo, timeout o interrupción de la terminal. Los propios
pasos también solicitan terminar EMR ante un fallo.

La política de autoapagado por inactividad sirve como respaldo si se cierra el
equipo. No es un límite total de duración ni un tope monetario. Si caducan las
credenciales, renovar la sesión para poder consultar y apagar. Si se pierde toda
conectividad, comprobar el clúster en la consola de AWS.

```bash
python nube/infra/desplegar.py estado
python nube/infra/desplegar.py apagar
```

El apagado es asíncrono: confirmar estado `TERMINATED` (o revisar
`TERMINATED_WITH_ERRORS`) en la consola o con `estado`. No interpretar la solicitud
como confirmación de apagado. No se eliminan bucket, datos ni logs; S3 puede seguir
generando cargos. Guardar la estimación y revisar el costo real en Billing/Cost
Explorer cuando se actualice. Revisar volúmenes huérfanos y versiones S3 tras las
pruebas; no borrar las evidencias necesarias para el informe. Los roles y la red se
conservan para reutilizarlos en la siguiente sesión.

Repetir `cluster` reutiliza el clúster activo del estado y evita crear otro.
Repetir `lanzar` después de un envío se rechaza para evitar doble ejecución; usar
`estado` o `esperar`. Si el envío o la creación devuelve un error de red ambiguo,
verificar la consola antes de reintentar: AWS pudo haber recibido la petición.

Repetir la subida del mismo contenido es una operación sin cambios. Si un objeto
de Raw ya existe con otro hash o sin el metadato esperado, se rechaza su reemplazo.
Una carga incompleta debe terminar de subirse antes de enviar los pasos. La carga
queda congelada una vez que se empieza a procesar; no agregar archivos a su fecha.

## 5. Cargar 2024 sobre el histórico

Después de completar el histórico y confirmar su apagado:

```bash
python nube/ingesta/dividir_cargas.py --base data/_nube --parte nueva --fecha-carga 2026-11-18 --dengue data/raw/datos_abiertos_vigilancia_dengue_2000_2024.csv --clima data/raw/clima_nasa/clima_departamentos.csv
python nube/infra/desplegar.py subir --fecha-carga 2026-11-18
python nube/infra/desplegar.py cluster --horas 1 --max-usd 2
python nube/infra/desplegar.py lanzar --corrida carga
python nube/infra/desplegar.py esperar --timeout 3600
python nube/infra/desplegar.py estado
```

La nueva ejecución comparte el data lake y su manifiesto; procesa las cargas
pendientes. Se crea un clúster nuevo si el anterior ya terminó. Conservar el mismo
archivo de estado en todo el recorrido.

## 6. Cargar un año nuevo publicado (2025)

El MINSA publicó `datos_abiertos_vigilancia_dengue_2000_2025_0.csv`, con separador
`,` y comillas (hasta 2024 usaba `;`) y la columna nueva `tipo_dx`. Bronze y
`dividir_cargas.py` detectan el separador por la cabecera. El clima del año
epidemiológico (29/12/2024 a 03/01/2026) se descarga de NASA POWER; los JSON
originales quedan en la misma carga y se suben con ella.

```bash
python nube/ingesta/dividir_cargas.py --base data/_nube --parte nueva --anio-corte 2024 --fecha-carga 2026-11-28 --dengue data/raw/datos_abiertos_vigilancia_dengue_2000_2025_0.csv
python nube/ingesta/descargar_clima.py --base data/_nube --fecha-carga 2026-11-28 --anio 2025
python nube/infra/desplegar.py todo --fecha-carga 2026-11-28 --corrida carga
```

Los años 2000–2024 del CSV nuevo son idénticos al anterior, por eso la carga solo
lleva 2025.

La implementación actual de dengue espera años completos dentro de cada carga
afectada: 2024 y 2025 entraron como años completos. No usar lotes de semanas sueltas
del mismo año ni presentar este alcance como soporte de cualquier corrección
histórica. La generalización del contrato incremental queda fuera del punto 2.

## 6b. Ingesta en la nube, sin la laptop

`paso_00_ingesta` hace en el clúster lo que hacían `dividir_cargas.py` y
`descargar_clima.py`. Basta con no pasar `--fecha-carga`:

```bash
python nube/infra/desplegar.py todo --corrida carga
```

`subir` solo sube el código y el primer paso de EMR:

1. Pide a la API del portal (`package_show`) la URL vigente del CSV de dengue. El
   dataset tiene un solo recurso CSV; si aparecen cero o varios, el paso falla en vez
   de elegir uno. El cliente se identifica como `minsadengue-bigdata/1.0`: el
   firewall del portal rechaza el agente por defecto de curl y urllib (HTTP 418).
2. Descarga la publicación completa y compara su sha256 con el de la última carga
   automática (`fuente_minsa.json`). Si es igual, no crea carga y los pasos
   siguientes no encuentran nada nuevo.
3. Si cambió, la carga lleva el último año que ya está en Silver y los posteriores.
   Silver solo reescribe un año cuyos conteos cambiaron.
4. Descarga de NASA POWER el clima de esos años, una petición por punto, hasta el
   último sábado cerrado con 7 días de margen.
5. Sube todo a `raw/_entrante/` y recién al final lo mueve a
   `raw/clima/fecha_carga=<hoy>` y luego a `raw/dengue/fecha_carga=<hoy>`. Si falla
   a mitad, Bronze no ve una carga incompleta.

`--fecha-ingesta AAAA-MM-DD` fija la `fecha_carga` del paso (por defecto, el día UTC
en el clúster); sirve si ese día ya tiene una carga manual. La fecha real de
descarga queda en `fuente_minsa.json`. Primera corrida real (`--fecha-ingesta
2026-11-29`, clúster `j-01909311KDZ1M0H7F24Z`, 11.5 min): el portal respondió desde
AWS, descarga en 62 s, carga 2025 con 35 853 registros y 7 049 días de clima;
dengue sin años afectados en Silver, 185 alertas, igual que la carga manual.

Repetir el mismo día no descarga de nuevo. Si en Raw queda clima sin dengue para
una fecha, el paso se detiene y pide revisarlo. No necesita permisos nuevos: el rol
EC2 ya escribe en `datalake/*` y la subred pública da salida a internet.

**Límite:** un año en curso entra con las semanas que el MINSA haya publicado y se
reemplaza en cada carga. Hasta ahora los años entraron completos (2024 y 2025); el
caso de un año parcial no se ha corrido en AWS.

## 6c. Corrida semanal con Lambda y EventBridge

```bash
python nube/infra/desplegar.py subir                 # código, sin datos
python nube/infra/desplegar.py programar             # rol, Lambda y regla semanal
python nube/infra/desplegar.py programar --pausar    # deja la regla desactivada
```

`programar` crea el rol `MinsaDengueLambdaSemanal`, la función `minsadengue-semanal`
(Python 3.12) y la regla `cron(0 11 ? * MON *)`, lunes 06:00 en Lima. Se puede repetir:
actualiza función y regla. Usa el código publicado por el último `subir` y se detiene si
el pipeline local cambió desde entonces.

La Lambda no espera a EMR: crea el clúster con los pasos incluidos y
`KeepJobFlowAliveWhenNoSteps=False`, así que EMR lo apaga al terminar o si falla un
paso. Antes comprueba la cuenta, que el código esté en S3 y que no haya otro clúster
del proyecto activo; si uno lleva más de `MAX_HORAS` (3), lo apaga. El rol solo puede
crear EMR con los dos roles del proyecto, apagar clústeres con sus etiquetas, leer
`codigo/*` y escribir sus logs. Athena no necesita repetir `catalogo`: las tablas
usan partition projection.

Invocación manual, por ejemplo para una demostración:

```bash
aws lambda invoke --function-name minsadengue-semanal --cli-binary-format raw-in-base64-out \
  --payload '{"fecha_ingesta": "2026-11-30"}' respuesta.json
```

## 7. Catálogo de Gold en Athena

Con Gold ya escrito en S3, sin clúster encendido:

```bash
python nube/infra/desplegar.py catalogo --dry-run
python nube/infra/desplegar.py catalogo
```

Ejecuta `nube/sql/01_tablas.sql` (base de datos de Glue `GLUE_DATABASE`, por defecto
`minsadengue_gold`, y cinco tablas externas de Gold) y `nube/sql/02_indicadores.sql`
(la vista de hechos semanal y las cuatro vistas de indicadores). `panel_dengue_clima` y
`alertas` usan *partition projection* por `ano`: una carga nueva queda visible sin
`MSCK REPAIR`. Los resultados de Athena se guardan cifrados en
`s3://<bucket>/athena/resultados/`. Al final cuenta las filas de cada tabla y vista y deja
`output/aws/athena/catalogo.json`. Se puede repetir: las tablas usan `IF NOT EXISTS` y
las vistas `CREATE OR REPLACE`.

## 7b. Web pública en S3

La web es un sitio estático (`nube/web/`: HTML, CSS y JS sin dependencias externas) que
lee JSON pequeños. Los genera `paso_06_web`, el último paso de cada corrida, desde Gold:
`datos/resumen.json` (semana más reciente, ranking, serie nacional, desempeño fuera de
entrenamiento, validación y cargas) y `datos/departamentos/<cod_dep>.json` (la serie
semanal de cada departamento). Solo contiene conteos agregados por departamento y semana,
probabilidades y métricas; ningún registro individual.

```bash
python nube/infra/desplegar.py subir             # sube paso_06 con el resto del código
python nube/infra/desplegar.py web --dry-run
python nube/infra/desplegar.py web               # crea o actualiza el sitio e imprime la URL
python nube/infra/desplegar.py programar         # la Lambda semanal usa el código nuevo
```

`web` crea un bucket aparte, `<BUCKET>-web`, y deja el de datos como estaba (privado,
con el bloqueo de acceso público completo). En el bucket del sitio: cifrado SSE-S3, lectura
pública solo por política (`s3:GetObject`; las ACL públicas siguen bloqueadas),
alojamiento de sitio web con `index.html`, y la política del rol EC2 de EMR ampliada para
escribir solo en `<BUCKET>-web/datos/*`. Después sube la web y copia los JSON que ya estén
en `datalake/web/datos`. Se puede repetir. Si la cuenta tiene activado Block Public Access a
nivel de cuenta, el comando se detiene y explica qué opción desactivar; no la cambia por
su cuenta.

Desde entonces, cada corrida (manual o semanal) escribe los JSON en
`datalake/web/datos` y los copia al sitio, así que la web se actualiza sola, sin la
laptop. Si el bucket del sitio todavía no existe, `paso_06_web` solo escribe en el datalake y
lo registra en su evidencia (`sitio_publicado: false`). El sitio usa la URL HTTP de S3
(`http://<BUCKET>-web.s3-website-<región>.amazonaws.com`). Para HTTPS o un dominio propio
se puede poner CloudFront delante, pero no es necesario para el entregable.

Vista previa local, sin Spark (lee Gold de `data/_nube` con pandas, con la misma lógica
que `paso_06_web`):

```bash
python scripts/exportar_web_local.py --base data/_nube
python scripts/servir_web.py --base data/_nube      # http://127.0.0.1:8000/
```

## 8. Benchmark y costo real

```bash
python nube/infra/desplegar.py benchmark --dry-run
python nube/infra/desplegar.py benchmark
python nube/infra/desplegar.py costos --desde 2026-11-26
```

`benchmark` corre la corrida `completa` del histórico (`--fecha-carga`, por defecto
`2026-11-17`) con 2 y 4 nodos totales (`--nodos 2 4`). Cada configuración usa su propia
base vacía, `s3://<bucket>/datalake/benchmark/<id>/n<nodos>/`, así que procesa todo
desde Raw sin tocar el data lake principal ni su manifiesto. Las configuraciones corren
una después de otra y la siguiente espera a que el clúster anterior esté `TERMINATED`:
4 nodos m5.xlarge usan las 16 vCPU de la cuota. Deja `output/aws/benchmark/<id>/resultados.json`
y `resultados.md` con arranque, segundos por paso, vida del clúster y costo estimado.
Una sola repetición por configuración: con este volumen las diferencias pequeñas pueden
ser ruido.

`costos` consulta Cost Explorer (USD 0.01 por consulta) y deja
`output/aws/costo_real.json` por servicio y por día. Cost Explorer se activa una vez en
la consola de Billing y se actualiza con 24 a 48 horas de retraso. Incluye todo lo que
haya en la cuenta, no solo este proyecto.

## 9. Evidencias del entregable

- `output/aws/ejecuciones/<cluster-id>/ejecucion.json`: configuración observada,
  estados y tiempos reportados por EMR, conservados por clúster.
- `output/aws/pipeline/`: JSON agregados descargados de las evidencias del pipeline.
  Se pueden recuperar de nuevo con `python nube/infra/desplegar.py evidencias`.
- S3 `logs/emr/`: logs de EMR/YARN; en deploy mode cluster, revisar el contenedor
  YARN del driver si falla una aplicación.
- Consola S3: comprobar bloqueo de acceso público, cifrado, versionado y las capas.
- Consola EMR: comprobar dos nodos, master YARN en la evidencia del pipeline, cinco (completa) o cuatro (carga)
  pasos `COMPLETED` (uno más si corrió `paso_00_ingesta`) y estado final de apagado.
- Comparar conteos del histórico y carga nueva con la referencia local antes de
  declarar paridad. No reutilizar los tiempos locales como mediciones AWS.

Las evidencias y originales quedan fuera de Git por defecto. Incorporar al informe
solo resultados agregados revisados, sin credenciales ni registros personales.

## Referencias y pruebas

- [Crear un clúster con AWS CLI](https://docs.aws.amazon.com/cli/latest/reference/emr/create-cluster.html).
- [Pasos Spark en EMR](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-submit-step.html).
- [Autoapagado y sus requisitos de permisos/red](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-auto-termination-policy.html).
- [EMR 7.1.0 y versiones de aplicaciones](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-710-release.html).
- [Rol EC2 de EMR y perfil del mismo nombre](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-iam-role-for-ec2.html).
- [Permisos y etiquetas del rol de servicio](https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AmazonEMRServicePolicy_v2.html).
- [AWS Price List Query API](https://docs.aws.amazon.com/cli/latest/reference/pricing/get-products.html).

```bash
python -m unittest discover -s tests -v
```

Estas pruebas usan respuestas simuladas y archivos temporales. No acreditan
permisos efectivos, cuotas, conectividad ni ejecución real en una cuenta AWS.