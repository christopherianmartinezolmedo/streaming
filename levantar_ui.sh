#!/bin/bash
# Levanta Spark Streaming con la UI en http://localhost:4041 (contenedor en segundo plano)
cd "$(dirname "$0")"
docker rm -f streaming-ui >/dev/null 2>&1
docker run -d --name streaming-ui -p 4041:4041 -v "$PWD":/work dataframes-spark python spark_ui_streaming.py
echo "Abre http://localhost:4041 en ~30 s. Para apagar: docker rm -f streaming-ui"
