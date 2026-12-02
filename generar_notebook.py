"""Genera streaming.ipynb (se ejecuta despues con nbconvert)."""
import nbformat as nbf
nb = nbf.v4.new_notebook(); C = []
md = lambda s: C.append(nbf.v4.new_markdown_cell(s))
code = lambda s: C.append(nbf.v4.new_code_cell(s))

md("# Práctica: Streaming en Spark\nMateria: Manejo masivo de datos · Grupo IDIA 222 · Martínez Olmedo Christopher Ian")

md("## Preparación: sesión de Spark y fuente de datos tipo netcat\nSe usan 2 hilos (`local[2]`): uno para recibir y otro para procesar. Como en el contenedor no hay `nc`, `servidor.py` hace lo mismo que `nc -lk 9999`: abre el puerto y envía las líneas que le pasemos.")
code('''import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col
from servidor import Servidor

spark = (SparkSession.builder.master("local[2]").appName("Streaming IABD WordCount")
         .config("spark.ui.port", "4042").config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
srv = Servidor(9999)   # equivale a: nc -lk 9999
def mostrar(tabla, espera=4):
    time.sleep(espera)
    spark.sql(f"select * from {tabla} order by palabra").show()
print("Spark", spark.version)''')

md("## Caso 1: Hola Spark Streaming (WordCount)\nFuente: `readStream` con formato socket. Lógica: `explode` + `split` + `groupBy().count()`. Salida en modo `complete`. Se usa el sink `memory` (tabla consultable) porque la consola del sink `console` sale por la terminal de la JVM y no por el notebook.")
code('''lineasDF = spark.readStream.format("socket").option("host", "localhost").option("port", "9999").load()
palabrasDF = lineasDF.select(explode(split(lineasDF.value, ' ')).alias('palabra'))
cantidadDF = palabrasDF.groupBy("palabra").count()
print("¿Es streaming?", lineasDF.isStreaming)
lineasDF.printSchema()

q1 = cantidadDF.writeStream.format("memory").queryName("caso1").outputMode("complete").start()
time.sleep(3)
srv.enviar("hola spark streaming")
srv.enviar("hola mundo")
mostrar("caso1")
srv.enviar("spark spark spark")
mostrar("caso1")
print("Estado:", q1.status["message"])
q1.stop()''')

md("## Ejercicio: compara los modos de salida\nSe mandan las dos frases del ejercicio: «Esta es la primera frase» y «Enviamos segunda linea primera». Se prueba `complete`, `update` y `append`.")
code('''def prueba(modo):
    print("=== outputMode =", modo, "===")
    srv2 = srv
    q = cantidadDF.writeStream.format("memory").queryName("modo_" + modo).outputMode(modo).start()
    time.sleep(3)
    srv2.enviar("Esta es la primera frase")
    time.sleep(4)
    srv2.enviar("Enviamos segunda linea primera")
    time.sleep(4)
    spark.sql("select * from modo_" + modo + " order by palabra").show(30)
    q.stop()

prueba("complete")''')
md("Con `complete` la tabla final contiene todas las palabras con su conteo acumulado (la palabra «primera» aparece con 2). Ahora `update`:")
code('''prueba("update")''')
md("Con `update` la tabla de memoria acumula solo las filas que cambiaron en cada micro-batch: «primera» aparece primero con 1 y luego otra vez con 2. Ahora `append`:")
code('''try:
    q = cantidadDF.writeStream.format("memory").queryName("modo_append").outputMode("append").start()
except Exception as e:
    print(type(e).__name__)
    print(str(e).split("\\n")[0])''')

md("## Fuentes de datos\n**Rate:** genera filas con `timestamp` y `value` (contador desde 0).")
code('''rateDF = spark.readStream.format("rate").option("rowsPerSecond", 2).load()
rateDF.printSchema()
qr = rateDF.writeStream.format("memory").queryName("rate_t").outputMode("append").start()
time.sleep(6)
spark.sql("select * from rate_t order by value limit 8").show(truncate=False)
print("Filas generadas:", spark.sql("select count(*) from rate_t").collect()[0][0])
qr.stop()''')
md("**Fichero:** lee los CSV que van apareciendo en un directorio. Se escribe un primer archivo, se inicia el stream, y luego se agrega un segundo archivo.")
code('''import os, shutil
from pyspark.sql.types import StructType
d = "/tmp/entrada_csv"; shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
open(d + "/a.csv", "w").write("Ana;30\\nLuis;25\\n")
esquemaUsuario = StructType().add("nombre", "string").add("edad", "integer")
csvDF = spark.readStream.option("sep", ";").schema(esquemaUsuario).csv(d)
qc = csvDF.writeStream.format("memory").queryName("csv_t").outputMode("append").start()
time.sleep(5)
print("Tras a.csv:"); spark.sql("select * from csv_t").show()
open(d + "/b.csv", "w").write("Maria;41\\n")
time.sleep(5)
print("Tras b.csv:"); spark.sql("select * from csv_t").show()
qc.stop()''')

md("## Sinks: fichero (parquet) y consola\nEl sink de fichero necesita `checkpointLocation`. Se escribe el flujo `rate` a parquet y se lee después como DataFrame normal.")
code('''shutil.rmtree("/tmp/salida_pq", ignore_errors=True); shutil.rmtree("/tmp/chk_pq", ignore_errors=True)
qp = (spark.readStream.format("rate").option("rowsPerSecond", 5).load()
      .writeStream.format("parquet").option("path", "/tmp/salida_pq")
      .option("checkpointLocation", "/tmp/chk_pq").start())
time.sleep(8); qp.stop()
res = spark.read.parquet("/tmp/salida_pq")
print("Filas guardadas en parquet:", res.count())
res.orderBy("value").show(5, truncate=False)''')

md("## Transformaciones: sin estado y operaciones no soportadas\n`filter`/`select` son stateless y funcionan en `append`. `count()`, `show()` y `sort` (sin agregación) directos sobre un streaming DataFrame lanzan `AnalysisException`.")
code('''pares = rateDF.filter(col("value") % 2 == 0).select("value")
qs = pares.writeStream.format("memory").queryName("pares").outputMode("append").start()
time.sleep(6); qs.stop()
spark.sql("select * from pares order by value limit 6").show()
for nombre, f in [("count()", lambda: lineasDF.count()), ("show()", lambda: lineasDF.show()), ("sort", lambda: lineasDF.sort("value").writeStream.format("memory").queryName("x").start())]:
    try:
        f(); print(nombre, "-> sin error")
    except Exception as e:
        print(nombre, "->", type(e).__name__, ":", str(e).split("\\n")[0][:110])''')

md("## Ejercicio: Triggers\nSe fija `trigger(processingTime='1 minute')` y se mandan frases espaciadas menos de un minuto. El resultado solo aparece cuando se cumple el intervalo. Se mide el tiempo de aparición.")
code('''q = (cantidadDF.writeStream.format("memory").queryName("trig").outputMode("complete")
     .trigger(processingTime="1 minute").start())
time.sleep(2)   # el primer micro-batch (vacio) corre de inmediato
t0 = time.time()
srv.enviar("Esta es la primera frase")
time.sleep(15); srv.enviar("Enviamos segunda linea primera")
for seg in (5, 20, 40, 55, 70, 80):
    while time.time() - t0 < seg: time.sleep(1)
    n = spark.sql("select count(*) from trig").collect()[0][0]
    print(f"t = {time.time()-t0:5.1f} s -> filas visibles en la tabla: {n}")
spark.sql("select * from trig order by palabra").show()
q.stop()''')

md("## Spark UI\nLa interfaz de Streaming (pestaña *Structured Streaming*) se consulta con `spark_ui_streaming.py`, que deja un WordCount continuo corriendo.")
nb["cells"] = C
nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
nbf.write(nb, "streaming.ipynb"); print("ok")
