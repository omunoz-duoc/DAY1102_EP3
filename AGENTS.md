# AGENTS.md — TechNova Retail Intelligence 360 (DAY1102_EP3)

Instrucciones para agentes y personas que retomen este repositorio. Leer antes de modificar código:

- [docs/PROJECT_CONTEXT.md](docs/PROJECT_CONTEXT.md): arquitectura, decisiones, contratos y modalidades analíticas.
- [docs/PROJECT_STATUS.md](docs/PROJECT_STATUS.md): fases cerradas, resultados verificados, pendientes y estado de Git.
- [README.md](README.md): pipeline original (baseline 2025, carril Speed y dashboards Dash).
- [simulador/README.md](simulador/README.md) y [simulador/CONTRATOS.md](simulador/CONTRATOS.md): origen sintético 2026.

## Alcance y propiedad

- Proyecto académico, con dos integrantes y pipelines independientes. Comparten infraestructura y una Silver lógica unificada; los dashboards son distintos.
- **Carril comercial (este alcance):** batch/incremental, fuentes externas, Cliente 360, inteligencia comercial y oportunidades.
- **Carril Speed (fuera de alcance):** eventos web. No modificar `src/tnr/ingest/web_*.py`, `src/tnr/common/stream.py`, `src/tnr/common/eventos_web.py`, `src/tnr/apps/receptor.py`, `src/tnr/apps/productor.py` ni `sql/schema_web.sql`.
- `src/tnr/common/batch.py` es infraestructura compartida. Todo cambio debe ser opcional (activado por atributo del adaptador) y no alterar el comportamiento de las fuentes existentes.

## Restricciones permanentes

- No modificar `data/`: son los 16 archivos originales, protegidos por SHA-256 en el manifiesto del baseline.
- No regenerar el simulador ni reconstruir el baseline si sus evidencias siguen válidas.
- No volver a descargar fuentes externas ya archivadas en Bronze con huella válida.
- No introducir tecnologías fuera del stack (Python, Pandas, SQLite, SQLAlchemy, PyArrow/Parquet, Requests, Pytest) sin justificarlo.
- No hacer commit ni push sin aprobación explícita.
- No versionar SQLite, Parquet, Bronze, `.venv`, `simulador/.salidas/`, credenciales ni datos de fila.
- Los datos 2026 son **sintéticos**; las fuentes externas son **reales**. Nunca atribuir causalidad comercial a coincidencias entre ambos.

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
