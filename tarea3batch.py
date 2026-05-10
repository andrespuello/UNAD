#Importamos librerias necesarias
from pyspark.sql import SparkSession, functions as F
import time
# Inicializa la sesión de Spark
spark = SparkSession.builder.appName('Tarea3').getOrCreate()
# Define la ruta del archivo .csv en HDFS
file_path = 'hdfs://localhost:9000/Tarea3/mcec-87by.csv'
# Lee el archivo .csv
df = spark.read.format('csv').option('header','true').option('inferSchema', 'true').load(file_path)
#imprimimos el esquema
df.printSchema()
# Muestra las primeras filas del DataFrame
df.show()
# Estadisticas básicas
df.summary().show()

# Hallar el valor minimo de vigenciadesde y valor maximo de vigenciahasta
df.select(F.min("vigenciadesde").alias("FechasMasAntigua"),\
          F.max("vigenciahasta").alias("FechaMasReciente")\
          ).show()

# Extraer ano de la column vigencia hasta y crear columna vigenciadesde_ano
df = df.withColumn("vigenciadesde_ano", F.year("vigenciadesde"))
df.show()

df.groupBy("vigenciadesde_ano").agg({"VALOR": "avg"}).sort("vigenciadesde_ano").show()


# Consulta: Filtrar por valor y seleccionar columnas
print("Dias con valor menor a 4000\n")
dias = df.filter(F.col('VALOR') < 4000).select('VALOR','VIGENCIADESDE','VIGENCIAHASTA')
dias.show()
# Ordenar filas por los valores en la columna "VIGENCIAHASTA" en orden ASCENDENTE
print("VIGENCIAHASTA ordenada de menor a mayor\n")
sorted_df = df.sort(F.col("VIGENCIAHASTA").asc())
sorted_df.show(100)
