export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export SPARK_HOME=/usr/local/spark

export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON=python3

export PATH=$JAVA_HOME/bin:$SPARK_HOME/bin:$PATH

echo "====================================="
echo "RetailPulse Spark Environment"
echo "====================================="
echo "JAVA_HOME  : $JAVA_HOME"
echo "SPARK_HOME : $SPARK_HOME"
echo "Python     : $(python3 --version)"
echo "====================================="