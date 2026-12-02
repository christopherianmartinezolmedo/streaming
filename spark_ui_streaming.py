"""WordCount continuo (fuente socket + frases automaticas). Spark UI en http://localhost:4041"""
import time, random, threading
from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split
from servidor import Servidor

spark = (SparkSession.builder.master("local[2]").appName("Streaming-UI")
         .config("spark.ui.port", "4041").config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
srv = Servidor(9999)
def generador():
    pal = ["hola", "mundo", "spark", "streaming", "python", "netcat", "socket", "datos"]
    while True:
        srv.enviar(" ".join(random.choices(pal, k=4))); time.sleep(random.uniform(0.5, 2))
threading.Thread(target=generador, daemon=True).start()

l = spark.readStream.format("socket").option("host", "localhost").option("port", "9999").load()
c = l.select(explode(split(l.value, " ")).alias("palabra")).groupBy("palabra").count()
q = c.writeStream.queryName("wordcount").format("console").outputMode("complete").trigger(processingTime="5 seconds").start()
print("Spark UI lista en http://localhost:4041 (pestana Structured Streaming)", flush=True)
q.awaitTermination()
