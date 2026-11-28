# Databricks notebook source
# Carga de un archivo CSV utilizando Apache Spark
ruta_csv = "/Workspace/Users/tomadinbrian@gmail.com/TP-7/snic-departamentos-anual.csv"

df = (
    spark.read
    .format("csv")
    .option("header", True)
    .option("inferSchema", True)
    .option("encoding", "UTF-8")
    .option("sep", ";") # Definimos el separador de columnas con ;
    .option("nullValue", "NA") # Texto NA tratarlo como nulo
    .load(ruta_csv)
)

print(f"Cantidad de filas: {df.count()}")
print(f"Cantidad de columnas: {len(df.columns)}")

# COMMAND ----------

# Mostrar las primeras 20 filas del dataset
display(df.limit(20))

# COMMAND ----------

# Mostrar nombres de columnas y tipos de datos
df.printSchema()

# COMMAND ----------

# Obtener estadísticas descriptivas de las columnas
display(df.describe())

# COMMAND ----------

# Crear una vista temporal para realizar consultas SQL
df.createOrReplaceTempView("estadisticas_criminales")

# COMMAND ----------

# Consultar los primeros 20 registros mediante Spark SQL
display(
    spark.sql("""
        SELECT *
        FROM estadisticas_criminales
        LIMIT 20
    """)
)

# COMMAND ----------

# Seleccionar todas las columnas para explorar su contenido
display(
    spark.sql("""
        SELECT *
        FROM estadisticas_criminales
    """)
)

# COMMAND ----------

# Eliminar duplicados si hubiera
df.dropDuplicates()

# COMMAND ----------

from pyspark.sql.functions import col

# COMMAND ----------

from pyspark.sql.functions import regexp_replace

# Convertir columnas de tasa a float
columnas_tasa = ["tasa_hechos", "tasa_victimas", "tasa_victimas_fem", "tasa_victimas_masc"]

for c in columnas_tasa:
    df = df.withColumn(c, regexp_replace(col(c), ",", ".").cast("double"))

df.printSchema()

# COMMAND ----------

# Verificar que columna "cantidad_hechos" no tenga valores negativos
print(df.filter(col("cantidad_hechos") < 0).count())

# COMMAND ----------

# Verificar que la columna "cantidad_victimas" tenga valores correcto
incoherentes = df.filter(
    col("cantidad_victimas") !=
    col("cantidad_victimas_masc") + col("cantidad_victimas_fem") + col("cantidad_victimas_sd")
)
print("Incoherencias encontradas: ",incoherentes.count())
display(incoherentes)

# COMMAND ----------

# Sustraer fila de incoherencia detectada anteriormente
df = df.subtract(incoherentes)

# Comprobar que quedo resuelto
print("Incoherencias encontradas: ", df.filter(
    col("cantidad_victimas") !=
    col("cantidad_victimas_masc") + col("cantidad_victimas_fem") + col("cantidad_victimas_sd")
).count())

# COMMAND ----------

from pyspark.sql.functions import sum as suma

# Contar valores nulos por columna
display(
    df.select([
    # Verifica si hay valores nulos y asigna true o false, eso se reemplaza por valores numéricos: 1 para true y 0 para false para poder sumarlos. 
    # columna = nombre de cada columna
        suma(col(columna).isNull().cast("int")).alias(columna)
        for columna in df.columns # Se repite lo anterior para cada columna
    ])
)

# COMMAND ----------

# Verificar filas totalmente nulas
total = df.count()
sin_vacias = df.dropna(how="all").count()
print("Cantidad de filas totalmente nulas: ", total - sin_vacias)

# COMMAND ----------

# Nueva columna que indica la disponibilidad de datos de la tasa de victimas
from pyspark.sql.functions import when

df = df.withColumn(
        "estado_tasa_victimas", 
        when(col("tasa_victimas").isNotNull(), "Permitido").otherwise("No permitido"))

display(df.select("tasa_victimas", "estado_tasa_victimas").limit(20))

# COMMAND ----------

# Filtra las provincias del dataframe
display(df.select("provincia_nombre").distinct().orderBy("provincia_nombre"))
print("Cantidad de provincias: ", df.select("provincia_nombre").distinct().count())

# COMMAND ----------

# Cantidad de registros por provincia
display(df.groupBy("provincia_nombre").count().orderBy("count", ascending=False))

# COMMAND ----------

# filtra cantidad de registros por departamento de Mendoza
df_prov = df.filter(col("provincia_nombre") == "Mendoza")
display(df.groupBy("departamento_nombre").count().orderBy("count", ascending=False))

# COMMAND ----------

# Hechos y victimas por provincia
display(spark.sql("""
    SELECT provincia_nombre,
           SUM(cantidad_hechos) AS total_hechos,
           SUM(cantidad_victimas) AS total_victimas
    FROM estadisticas_criminales
    GROUP BY provincia_nombre
    ORDER BY total_hechos DESC
"""))

# COMMAND ----------

df.createOrReplaceTempView("estadisticas_criminales")

# COMMAND ----------

# Muestra, para cada año, el total de hechos y el promedio de hechos por registro
display(spark.sql("""
    SELECT anio,
           SUM(cantidad_hechos) AS total_hechos,
           ROUND(AVG(cantidad_hechos), 2) AS promedio_por_registro
    FROM estadisticas_criminales
    GROUP BY anio
    ORDER BY anio
"""))

# COMMAND ----------

# Los 10 delitos más frecuentes
display(spark.sql("""
    SELECT codigo_delito_snic_nombre,
           SUM(cantidad_hechos) AS total_hechos,
           COUNT(*) AS cantidad_registros
    FROM estadisticas_criminales
    GROUP BY codigo_delito_snic_nombre
    ORDER BY total_hechos DESC
    LIMIT 10
"""))

# COMMAND ----------

# Hechos y cantidad de departamentos por provincia
display(spark.sql("""
    -- Tabla A: total de hechos de cada provincia
    WITH hechos AS (
        SELECT provincia_nombre,
               SUM(cantidad_hechos) AS total_hechos
        FROM estadisticas_criminales
        GROUP BY provincia_nombre
    ),
    -- Tabla B: cantidad de departamentos distintos de cada provincia
    deptos AS (
        SELECT provincia_nombre,
               COUNT(DISTINCT departamento_id) AS cantidad_departamentos
        FROM estadisticas_criminales
        GROUP BY provincia_nombre
    )
    -- Une A y B: cada provincia queda con sus dos datos en la misma fila
    SELECT h.provincia_nombre,
           h.total_hechos,
           d.cantidad_departamentos
    FROM hechos h
    JOIN deptos d
      ON h.provincia_nombre = d.provincia_nombre
    ORDER BY h.total_hechos DESC
"""))

# COMMAND ----------

# Hechos y cantidad de victimas por año
display(spark.sql("""
    -- Tabla A: total de hechos de cada año
    WITH hechos AS (
        SELECT anio,
               SUM(cantidad_hechos) AS total_hechos
        FROM estadisticas_criminales
        GROUP BY anio
    ),
    -- Tabla B: total de víctimas de cada año
    victimas AS (
        SELECT anio,
               SUM(cantidad_victimas) AS total_victimas
        FROM estadisticas_criminales
        GROUP BY anio
    )
    -- Une A y B por año y calcula cuántas víctimas hubo por cada hecho
    SELECT h.anio,
           h.total_hechos,
           v.total_victimas,
           ROUND(v.total_victimas / h.total_hechos, 2) AS victimas_por_hecho
    FROM hechos h
    JOIN victimas v
      ON h.anio = v.anio
    ORDER BY h.anio
"""))

# COMMAND ----------

# Guardar los datos transformados en formato Delta Lake
delito_tabla = "workspace.default.estadisticas_criminales_delta"
df.write.format("delta").mode("overwrite").saveAsTable(delito_tabla)

# COMMAND ----------

# Leer nuevamente desde Delta Lake
df_delta = spark.read.table(delito_tabla)
display(df_delta.limit(20))

# COMMAND ----------

# Validar la integridad: misma cantidad de filas, mismas columnas y mismos datos
print("Filas originales:", df.count(), "| Filas en Delta:", df_delta.count())
print("Columnas iguales:", df.columns == df_delta.columns)
print("Filas distintas:", df.exceptAll(df_delta).count() + df_delta.exceptAll(df).count())

# COMMAND ----------

# Provincias que concentran más hechos en todo el período
import matplotlib.pyplot as plt

pdf1 = spark.sql("""
    SELECT provincia_nombre,
           SUM(cantidad_hechos) AS total_hechos
    FROM estadisticas_criminales
    GROUP BY provincia_nombre
    ORDER BY total_hechos DESC
    LIMIT 10
""").toPandas()

plt.figure(figsize=(10, 5))
plt.bar(pdf1["provincia_nombre"], pdf1["total_hechos"], color="steelblue")
plt.title("Top 10 provincias con más hechos delictivos")
plt.xlabel("Provincia")
plt.ylabel("Total de hechos")
plt.xticks(rotation=45, ha="right")
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Este gráfico es engañoso, Son cifras absolutas, no tasas. Buenos Aires encabeza sobre todo porque tiene mucha más población. 
# MAGIC Lo llamativo es que Mendoza queda por encima de Santa Fe con bastante menos población. Eso sugiere una tasa por habitante alta.
# MAGIC
# MAGIC Como conclusión podemos decir que este gráfico no sirve para saber qué provincia es más peligrosa, sino que provincia tiene más delitos registrados
# MAGIC

# COMMAND ----------

# Tipo de delito más frecuente
pdf2 = spark.sql("""
    SELECT codigo_delito_snic_nombre,
           SUM(cantidad_hechos) AS total_hechos
    FROM estadisticas_criminales
    GROUP BY codigo_delito_snic_nombre
    ORDER BY total_hechos DESC
    LIMIT 10
""").toPandas()

plt.figure(figsize=(10, 6))
plt.barh(pdf2["codigo_delito_snic_nombre"], pdf2["total_hechos"], color="indianred")
plt.title("Top 10 tipos de delito más frecuentes")
plt.xlabel("Total de hechos")
plt.ylabel("Tipo de delito")
plt.gca().invert_yaxis()
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Los robos y los hurtos son los delitos que dominan en Argentina, entre los dos suman casi la mitad de todo el top 10 de delitos registrados.

# COMMAND ----------

from matplotlib.ticker import FuncFormatter

# COMMAND ----------

# Evolución de hechos por año
pdf3 = spark.sql("""
    SELECT anio,
           SUM(cantidad_hechos) AS total_hechos
    FROM estadisticas_criminales
    GROUP BY anio
    ORDER BY anio
""").toPandas()

plt.figure(figsize=(10, 5))
plt.plot(pdf3["anio"], pdf3["total_hechos"], marker="o", color="steelblue")
plt.title("Evolución de hechos delictivos por año")
plt.xlabel("Año")
plt.ylabel("Total de hechos")
plt.grid(True, alpha=0.3)
plt.gca().yaxis.set_major_formatter(
    FuncFormatter(lambda x, pos: f"{int(x):,}".replace(",", "."))
)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Desde 2010 la suba de crímenes es sostenida, tuvo un pico en 2019, luego una corrección en 2020 y volvió a subir de forma sostenida
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# victimas masculinas y femeninas por año
pdf4 = spark.sql("""
    SELECT anio,
           SUM(cantidad_victimas_masc) AS victimas_masc,
           SUM(cantidad_victimas_fem)  AS victimas_fem
    FROM estadisticas_criminales
    GROUP BY anio
    ORDER BY anio
""").toPandas()

plt.figure(figsize=(10, 5))
plt.plot(pdf4["anio"], pdf4["victimas_masc"], marker="o", label="Masculinas", color="steelblue")
plt.plot(pdf4["anio"], pdf4["victimas_fem"], marker="o", label="Femeninas", color="indianred")
plt.title("Víctimas por sexo y año")
plt.xlabel("Año")
plt.ylabel("Cantidad de víctimas")
plt.legend()
plt.grid(True, alpha=0.3)
plt.gca().yaxis.set_major_formatter(
    FuncFormatter(lambda x, pos: f"{int(x):,}".replace(",", "."))
)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Del 2008 al 2013 los crímenes bajaron, en el 2014 los crímenes contra hombres volvieron a valores del 2008 mientras que los crímenes contra las mujeres se dispararon hasta casi alcanzar los crímenes contra los hombres.
# MAGIC Los crímenes contra los hombres se mantuvieron estables hasta el 2019 mientras que los crímenes contra las mujeres subieron, a partir del 2019 los crímenes contra las mujeres fueron superiores a los crímenes contra los hombres.
# MAGIC

# COMMAND ----------

