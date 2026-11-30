# AGENTS.md — TechNova Retail Intelligence 360 (DAY1102_EP3)

Instrucciones para agentes y personas que retomen este repositorio. Leer antes de modificar código:

- [docs/PROJECT_CONTEXT.md](docs/PROJECT_CONTEXT.md): arquitectura, decisiones, contratos y modalidades analíticas.
- [docs/PROJECT_STATUS.md](docs/PROJECT_STATUS.md): fases cerradas, resultados verificados, pendientes y estado de Git.
- [README.md](README.md): pipeline original (baseline 2025, carril Speed y dashboards Dash).
- [simulador/README.md](simulador/README.md) y [simulador/CONTRATOS.md](simulador/CONTRATOS.md): origen sintético 2026.

## Alcance y propiedad

- Proyecto académico, con dos integrantes y pipelines independientes. Comparten infraestructura y una Silver lógica unificada; los dashboards son distintos.
- **Carril comercial (este alcance):** batch/incremental, fuentes externas, Cliente 360, inteligencia comercial y oportunidades.
- **Carril Speed (fuera de alcance; propiedad del compañero):** eventos web, checkout en vivo, dashboards y despliegue. No modificar:
  - **Ingesta y contrato:** `src/tnr/ingest/web_*.py`, `src/tnr/common/stream.py`, `src/tnr/common/eventos_web.py`, `sql/schema_web.sql`.
  - **Receptor, productor y generador de checkout en vivo:** `src/tnr/apps/receptor.py`, `src/tnr/apps/productor.py`, `src/tnr/apps/simulador.py` (`tnr simulate web`; no confundir con el paquete `simulador/` del origen 2026).
  - **Cierre, serving y dashboards:** `src/tnr/gold/web.py` (cierre `checkout_minuto.v2`, `gold_checkout_sesiones`), `src/tnr/apps/dashboard.py`, `src/tnr/apps/consultas.py`.
  - **Despliegue:** `Dockerfile`, `.dockerignore`, `compose.yaml`, `deploy/`.
  - **Pruebas:** `tests/test_fase3_web.py`, `tests/test_checkout_en_vivo.py`.
- **Escritura en tablas de Speed:** solo Speed escribe en `silver_eventos_web`, `stream_recepciones`, `ctl_ventanas_web`, `gold_mart_checkout_minuto` y `gold_checkout_sesiones`. El carril comercial solo las lee; para emitir eventos usa el receptor (`POST /eventos`) y solo en copias aisladas del warehouse.
- **Prefijos de `id_evento`/`id_sesion`:** `SIM-` y `LIVE-` pertenecen a Speed. `TNR26-` está propuesto para el carril comercial, pendiente de coordinación.
- **Despliegue:** el de Speed (Compose/GCE) no debe recibir `.env`, datos de HubSpot ni salidas de nuestros pipelines. No desplegar en GCP sin aprobación.
- `src/tnr/common/batch.py` es infraestructura compartida. Todo cambio debe ser opcional (activado por atributo del adaptador) y no alterar el comportamiento de las fuentes existentes.

## Restricciones permanentes

- No modificar `data/`: son los 16 archivos originales, protegidos por SHA-256 en el manifiesto del baseline.
- No regenerar el simulador ni reconstruir el baseline si sus evidencias siguen válidas.
- No volver a descargar fuentes externas ya archivadas en Bronze con huella válida.
- No introducir tecnologías fuera del stack (Python, Pandas, SQLite, SQLAlchemy, PyArrow/Parquet, Requests, Pytest) sin justificarlo.
- No hacer commit ni push sin aprobación explícita.
- No versionar SQLite, Parquet, Bronze, `.venv`, `simulador/.salidas/`, credenciales ni datos de fila.
- Los datos 2026 son **sintéticos**; las fuentes externas son **reales**. Nunca atribuir causalidad comercial a coincidencias entre ambos.

## Credenciales

- Los tokens HubSpot viven **solo** en `.env`, que está ignorado. `.env.example` lleva los nombres de las variables sin valores.
- Se leen del entorno; nunca se reciben por argumentos de CLI ni se imprimen.
- Nunca deben aparecer en código, logs, excepciones, Bronze, Silver, Parquet, evidencias ni Git.
- Para comprobar `.env`, inspeccionar solo los nombres de las variables. Si un token se expone, recomendar su rotación (procedimiento en PROJECT_CONTEXT).
- La clave de lectura (`INGEST`) se usa para la ingesta y la de escritura (`SEED`) solo para la siembra.
- **No hacer escrituras remotas en HubSpot** (`tnr hubspot seed --ejecutar`, `update_pilot_contacts`) sin aprobación explícita.
  - Ya se ejecutaron las escrituras autorizadas para la fase 5.1: siembra del piloto y 5 modificaciones controladas.
  - Cualquier escritura nueva requiere una aprobación nueva.
- No hacer intentos de escritura con la clave `INGEST`, ni siquiera para comprobar un 403.
- No archivar ni eliminar contactos reales de la cuenta.
- Los contactos preexistentes de la cuenta no se tocan; toda lectura filtra por `tnr_dataset`.

## Foco del proyecto

- El producto final es un dashboard ejecutivo de una sola página en Power BI.
- No incorporar infraestructura, tecnologías, fuentes ni funcionalidades que no aporten directamente a ese objetivo.
- Los eventos `TNR26-DEMO-…` son sintéticos de demostración. Nunca presentarlos como conversión, comportamiento ni atribución real.

## Reglas de datos

- CUT siempre como texto de 5 dígitos.
- T18 es una tienda virtual (e-commerce) y no tiene comuna. CD01 no tiene georreferencia confirmada. No hay coordenadas reales de sucursales.
- Distinguir tres ubicaciones: la del cliente (comuna declarada), la comercial (tienda) y la logística (despacho).
- La ausencia de observación es NULL, nunca cero.
- Ningún cruce puede multiplicar ventas ni alterar importes. Se verifica con `tnr external verify`.
- Respetar la disponibilidad temporal de las fuentes externas (ver modalidades analíticas en PROJECT_CONTEXT).
- El clima actual corresponde a **un único punto de Santiago**, no a cada sucursal.

## Entorno y comandos

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt
.venv/Scripts/python -m pip install -e . --no-deps
.venv/Scripts/python -m pytest -q tests             # suite principal (requiere dash)
.venv/Scripts/python -m pytest -q simulador/tests   # simulador
```

Los warehouses de trabajo viven en `simulador/.salidas/<nombre>/` (ignorado por git). `tnr intelligence` y `tnr external` exigen `--warehouse` explícito; `intelligence` rechaza el warehouse activo.

## Evidencias

Las evidencias sanitizadas se guardan fuera del repositorio, en `../DAY1102_EP3-evidencias/<fase>-<fecha>-<commit>/`, cada carpeta con `LEEME.txt` y `SHA256SUMS.txt`. No incluir rutas absolutas, hostname, datos de fila ni bases.

## Estilo

- Código y mensajes en español, consistentes con el repositorio.
- Cambios mínimos, cubiertos por pruebas. Verificar contra datos reales antes de declarar un resultado.
