# Análisis de estadísticas criminales con Apache Spark (Databricks)

Notebook de Databricks (PySpark + Spark SQL) que carga, limpia, transforma, persiste en Delta Lake y visualiza el dataset **SNIC – Estadísticas criminales por departamento (anual)**, publicado por el Sistema Nacional de Información Criminal de Argentina.

## Objetivo

Practicar un flujo de trabajo de ingeniería/análisis de datos de punta a punta sobre un dataset real:

1. Ingesta de un CSV con Spark.
2. Exploración y validación de calidad de datos.
3. Transformaciones y agregaciones con la API de DataFrames y con Spark SQL.
4. Persistencia en formato Delta Lake y verificación de integridad.
5. Visualización e interpretación de resultados.

## Requisitos

- Workspace de Databricks con un clúster (o compute serverless) con Spark 3.x.
- Soporte de Delta Lake y acceso al catálogo `workspace.default` (Unity Catalog).
- Librerías (incluidas en el runtime de Databricks): `pyspark`, `pandas`, `matplotlib`.
- El archivo `snic-departamentos-anual.csv` subido al workspace.

## Configuración

Antes de ejecutar, ajustar en la primera celda la ruta al CSV:

```python
ruta_csv = "/Workspace/Users/<tu_usuario>/TP-7/snic-departamentos-anual.csv"
```

Parámetros de lectura usados: separador `;`, encoding UTF-8, encabezado en la primera fila, inferencia de esquema y `NA` interpretado como nulo.

## Estructura del dataset

Columnas utilizadas por el notebook:

| Columna | Descripción |
|---|---|
| `anio` | Año del registro |
| `provincia_nombre` | Provincia |
| `departamento_id` / `departamento_nombre` | Departamento (partido/comuna) |
| `codigo_delito_snic_nombre` | Tipo de delito según la clasificación SNIC |
| `cantidad_hechos` | Cantidad de hechos delictivos registrados |
| `cantidad_victimas` | Total de víctimas |
| `cantidad_victimas_masc` / `_fem` / `_sd` | Víctimas masculinas / femeninas / sin dato |
| `tasa_hechos`, `tasa_victimas`, `tasa_victimas_masc`, `tasa_victimas_fem` | Tasas por habitante (vienen con coma decimal) |

## Flujo del notebook

### 1. Carga y exploración inicial
- Lectura del CSV, conteo de filas y columnas.
- Vista previa (`display`), esquema (`printSchema`) y estadísticas descriptivas (`describe`).
- Registro de la vista temporal `estadisticas_criminales` para consultar con SQL.

### 2. Limpieza y validación
- **Conversión de tasas:** las columnas de tasa se reemplazan de coma a punto decimal y se castean a `double`.
- **Valores negativos:** se verifica que `cantidad_hechos` no tenga valores < 0.
- **Coherencia de víctimas:** se controla que `cantidad_victimas = masc + fem + sd`; las filas incoherentes se muestran y se excluyen del DataFrame.
- **Nulos:** conteo de nulos por columna y detección de filas totalmente vacías.
- **Columna derivada:** `estado_tasa_victimas` indica si la tasa de víctimas está disponible (`Permitido`) o no (`No permitido`).

### 3. Análisis exploratorio (DataFrame API y Spark SQL)
- Listado y cantidad de provincias; registros por provincia y por departamento.
- Hechos y víctimas totales por provincia.
- Evolución anual: total de hechos y promedio por registro.
- Top 10 de delitos más frecuentes.
- Consultas con CTE + JOIN:
  - Hechos y cantidad de departamentos por provincia.
  - Hechos, víctimas y víctimas por hecho, por año.

### 4. Persistencia en Delta Lake
- Se guarda el DataFrame transformado como tabla Delta: `workspace.default.estadisticas_criminales_delta` (modo `overwrite`).
- Se vuelve a leer y se valida la integridad: misma cantidad de filas, mismas columnas y diferencia de datos igual a cero (`exceptAll` en ambos sentidos).

### 5. Visualizaciones (matplotlib)

| Gráfico | Tipo |
|---|---|
| Top 10 provincias con más hechos | Barras |
| Top 10 tipos de delito más frecuentes | Barras horizontales |
| Evolución de hechos por año | Líneas |
| Víctimas por sexo y año | Líneas (2 series) |

Cada gráfico incluye una celda Markdown con la interpretación.

## Conclusiones del análisis

- Los totales por provincia son cifras **absolutas**, no tasas: Buenos Aires encabeza por su población, por lo que el gráfico indica dónde hay más delitos registrados, no qué provincia es más peligrosa.
- Robos y hurtos dominan los delitos registrados.
- Los hechos crecen de forma sostenida desde 2010, con un pico en 2019, una caída en 2020 y una nueva suba posterior.
- Las víctimas femeninas superan a las masculinas a partir de 2019.

## Limitaciones

- Las comparaciones entre provincias usan conteos, no tasas por habitante; para comparar territorios habría que usar `tasa_hechos` o normalizar por población.
- Los datos reflejan hechos **registrados** (denunciados), no necesariamente los ocurridos.
- Las conclusiones del notebook son descriptivas; no se hicieron pruebas estadísticas ni se analizaron causas.

## Cómo ejecutarlo

1. Importar el notebook en Databricks (`Workspace > Import`).
2. Subir el CSV y ajustar `ruta_csv`.
3. Adjuntar el notebook a un clúster/compute.
4. Ejecutar las celdas en orden (`Run all`). Las celdas dependen unas de otras: la vista `estadisticas_criminales` se recrea después de la limpieza y las consultas posteriores usan esa versión.

## Tecnologías

Apache Spark (PySpark, Spark SQL) · Databricks · Delta Lake · pandas · matplotlib
