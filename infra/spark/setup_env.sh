#!/usr/bin/env bash
# RetailPulse Spark environment (Member 3).
# Usage (dari root repo, di WSL/Linux):  source infra/spark/setup_env.sh
#
# PySpark diinstal lewat pip (requirements-spark.txt) dan sudah membawa
# Spark 3.5.6 sendiri. SPARK_HOME sengaja di-unset: bila SPARK_HOME menunjuk
# ke instalasi Spark lain (mis. /usr/local/spark 4.2.0), PySpark 3.5.6 akan
# gagal start karena versi JVM-side dan Python-side berbeda.

if [ "$(uname -s)" != "Linux" ]; then
    echo "Script Spark harus dijalankan dari WSL/Linux, bukan Git Bash/PowerShell." >&2
    echo "Jalankan: wsl -d Ubuntu-24.04, lalu cd /mnt/c/.../BigData-Proyek" >&2
    return 1 2>/dev/null || exit 1
fi

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
export RETAILPULSE_VENV="${RETAILPULSE_VENV:-$HOME/venvs/retailpulse}"

if [ ! -f "$RETAILPULSE_VENV/bin/activate" ]; then
    echo "Virtualenv tidak ditemukan: $RETAILPULSE_VENV" >&2
    echo "Buat dengan: python3 -m venv $RETAILPULSE_VENV && \\" >&2
    echo "  $RETAILPULSE_VENV/bin/pip install -r infra/spark/requirements-spark.txt" >&2
    return 1 2>/dev/null || exit 1
fi

# shellcheck disable=SC1091
source "$RETAILPULSE_VENV/bin/activate"

unset SPARK_HOME
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$(command -v python)"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
export PATH="$JAVA_HOME/bin:$PATH"

echo "====================================="
echo "RetailPulse Spark Environment"
echo "====================================="
echo "JAVA_HOME : $JAVA_HOME"
echo "Java      : $(java -version 2>&1 | head -n 1)"
echo "Python    : $(python --version 2>&1)"
echo "PySpark   : $(python -c 'import pyspark; print(pyspark.__version__)' 2>&1)"
echo "Venv      : $RETAILPULSE_VENV"
echo "====================================="
