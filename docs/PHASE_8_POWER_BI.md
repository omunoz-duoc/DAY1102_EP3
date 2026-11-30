# Fase 8 · Power BI

**Estado:** entregable PBIP rediseñado, procesado y validado el 30-11-2026. No realizar commit sin aprobación.

## 1. Recuperación del trabajo previo

- Rama verificada: `feature/commercial-intelligence`.
- Base verificada: `fdad1d5` (`feat(ci): modelo dimensional, KPIs certificados y oportunidades comerciales opp.v1`).
- `git diff` vacío; el único archivo no versionado era `powerbi/TechNova_Theme.json`.
- No existían `generar_pbip.py`, proyecto PBIP, archivos TMDL/PBIR ni resultados de validación de Power BI Desktop.
- Se preservó el tema existente sin modificarlo.
- La publicación de consumo vigente es `ci-2026-11-28-4afac2fc127d`, en
  `simulador/.salidas/ci-f67/powerbi/vigente/`.

## 2. Decisión del modelo

Los datos de consumo contienen nueve Parquet y justifican **nueve tablas físicas**:

1. `fact_ventas`;
2. `dim_fecha`;
3. `dim_producto`;
4. `dim_tienda`;
5. `dim_canal_modalidad`;
6. `dim_cliente`;
7. `kpi`;
8. `comparacion`;
9. `oportunidad`.

La mención previa de once tablas no estaba materializada ni documentada. No se crearán dos tablas
ficticias: la ruta de datos será un parámetro M y las medidas vivirán en el modelo, no como tablas
adicionales. Las cinco relaciones son 1:N, unidireccionales desde cada dimensión hacia
`fact_ventas`. `kpi`, `comparacion` y `oportunidad` permanecen desconectadas.

## 3. Contratos verificados

- Se inspeccionaron `relaciones.json`, `diccionario.json`, `manifiesto.json` y los esquemas reales
  de los nueve Parquet.
- Volúmenes del manifiesto: 76.641 ventas, 730 fechas, 46 productos, 20 ubicaciones, 4
  combinaciones canal-modalidad, 3.302 miembros de cliente, 33 KPI, 20 comparaciones y 1.820
  oportunidades.
- La fecha de corte es 2026-11-28 y la modalidad de Cliente 360 es retrospectiva.
- El informe no debe codificar los resultados de referencia como constantes.

## 4. Entregable generado

- `powerbi/generar_pbip.py` genera de forma determinista el proyecto de texto PBIP/TMDL/PBIR.
- Punto de entrada: `powerbi/TechNova360/TechNova360.pbip`.
- El modelo usa modo Importación, el parámetro M `RutaParquet`, nueve tablas, cinco relaciones y
  41 medidas DAX.
- El informe contiene cinco páginas: Resumen ejecutivo, Cliente 360, Inteligencia territorial,
  Eventos y estacionalidad y Centro de oportunidades.
- `powerbi/TechNova_Theme.json` implementa la estética clara/lavanda de la referencia: fondo
  `#F7F7FA`, superficies blancas, bordes suaves, tipografía Segoe UI y acento `#8264D5`.
- Cada página usa un menú lateral nativo con acciones `PageNavigation`, encabezado, cuatro KPI y
  tarjetas de gráficos consistentes. No se incorporaron visuales personalizados ni imágenes para
  simular datos.
- El generador también deriva campos comerciales legibles para las tablas de eventos y acciones;
  el JSON técnico de evidencia no se presenta al usuario.

## 5. Validación en Power BI Desktop

Power BI Desktop 2.159 abrió el proyecto y validó los esquemas PBIP, TMDL y PBIR. La actualización
completa se ejecutó mediante TOM contra la instancia local de Analysis Services; confirmó nueve
tablas, 41 medidas y cinco relaciones. ADOMD ejecutó consultas DAX de conciliación sobre el modelo
procesado. Las cinco páginas se navegaron en Power BI Desktop y sus visuales cargaron sin errores.

La validación programática también detectó y corrigió dos defectos que no eran visibles en la
estructura de archivos: `sourceColumn` incluía comillas como parte del nombre físico y las medidas
por recencia/comuna reemplazaban el filtro del eje. El generador ahora emite nombres físicos
correctos y usa `KEEPFILTERS` en ambas medidas.

Conciliación visible de los indicadores principales:

| Indicador | Resultado en Power BI |
| --- | ---: |
| Venta neta | $100.473.163.285 |
| Margen | 34,35 % |
| Variación interanual | 17,44 % |
| Clientes activos 12m | 3.132 |
| Identidades maestras | 3.301 |
| Compradores | 3.219 |
| Clientes recurrentes | 3.172 |
| Clientes contactables | 832 |
| Oportunidades contactables | 484 |
| Reactivación contactable | 163 |
| Retención contactable | 321 |
| Clientes para análisis interno | 931 |
| Combinaciones exploratorias | 5 |
| Combinaciones con evidencia insuficiente | 37 |

También se comprobó en la vista de modelo la cardinalidad muchos-a-uno desde `fact_ventas` hacia
las cinco dimensiones. Las tablas auxiliares permanecen desconectadas conforme al contrato.

Las distribuciones conciliadas fueron: recencia `605/225/502/507/1.380` para scores 1 a 5 y ocho
comunas declaradas con `312–314` clientes cada una, sin convertir ausencias en cero.

## 6. Comparación visual y alternativa nativa

Las cinco páginas reales se compararon con la referencia entregada. Se verificaron fondo claro,
menú lateral, jerarquía tipográfica, tarjetas blancas, márgenes compactos, paleta lavanda, densidad
ejecutiva y consistencia de gráficos. La composición se aproxima a una plataforma SaaS premium
sin copiar textos ni métricas de la imagen.

Power BI nativo no reproduce exactamente sombras, estados *hover* ni el comportamiento de una
interfaz web. Se usaron las alternativas nativas más cercanas: bordes claros, esquinas redondeadas,
superficies blancas y botones de navegación de página. En Power BI Desktop, estos botones requieren
`Ctrl+clic` durante la edición; en modo lectura se activan con un clic normal.

## 7. Fuentes de formato

La estructura se basa en la documentación pública de Microsoft para PBIP, TMDL y PBIR. Los
artefactos se validaron con Power BI Desktop 2.159; la validación incluyó carga real, modelo y
revisión visual.

## 8. Reproducción y límites

La regeneración se ejecuta con `.venv/Scripts/python powerbi/generar_pbip.py`. Si cambia la
ubicación de la publicación, debe actualizarse `RutaParquet` o pasarse `--origen`. El generador no
modifica los Parquet, no publica en Power BI Service y no crea un PBIX binario. El artefacto fuente
versionable y revisable es el proyecto PBIP.

No se hizo commit ni push. Tampoco se modificaron archivos del carril Speed, `data/`, el simulador,
HubSpot ni infraestructura de despliegue.

