# TechNova Retail Intelligence 360 · Power BI

Generación local del proyecto:

```powershell
.venv/Scripts/python powerbi/generar_pbip.py
```

El generador toma por defecto los Parquet de
`simulador/.salidas/ci-f67/powerbi/vigente/` y crea `powerbi/TechNova360/`.
La ruta queda definida en el parámetro M `RutaParquet` y puede cambiarse en Power BI Desktop.

Abrir `powerbi/TechNova360/TechNova360.pbip`. El proyecto usa modo Importación, nueve tablas,
cinco relaciones unidireccionales, 41 medidas DAX y cinco páginas PBIR.

El diseño es completamente declarativo: tema claro/lavanda, menú lateral con navegación nativa,
tarjetas ejecutivas, gráficos y tablas conectados al modelo Gold. Para regenerar, cerrar Power BI
Desktop y volver a ejecutar el comando; no editar visuales manualmente como fuente de verdad.

La validación final se realizó con TOM para estructura/procesamiento y ADOMD para conciliación DAX.
Los botones del menú requieren `Ctrl+clic` en modo edición de Desktop y clic normal en lectura.

