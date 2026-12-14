import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

# Iceberg runtime phải khớp chính xác nhánh Spark 4.1 và Scala 2.13
ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"


def configure_java_for_spark() -> None:
    """Ưu tiên Java 21 LTS do Homebrew cài trên macOS

    Máy có thể vẫn dùng Java 25 làm mặc định cho ứng dụng khác. Spark/Hadoop
    hiện cần Java 17 hoặc 21, vì vậy chỉ thay JAVA_HOME trong tiến trình Python
    này và các Spark child processes, không sửa cấu hình Java toàn hệ thống
    """

    java_21_candidates = (
        Path("/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"),
        Path("/usr/local/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"),
    )

    java_home = next((path for path in java_21_candidates if path.exists()), None)

    # Linux và CI có thể đã cấu hình JAVA_HOME hợp lệ nên không cần thay đổi
    if java_home is None:
        return

    os.environ["JAVA_HOME"] = str(java_home)

    java_bin = str(java_home / "bin")
    current_path = os.environ.get("PATH", "")
    os.environ["PATH"] = f"{java_bin}{os.pathsep}{current_path}"


def configure_python_for_spark() -> None:
    """Bắt driver và worker dùng cùng Python virtual environment"""

    # Không dùng setdefault: terminal có thể còn PYSPARK_PYTHON của .venv-1
    # hoặc `python3` hệ thống đang là 3.14 trong khi project dùng 3.13
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def build_spark(project_root: Path) -> SparkSession:
    """
    Tạo một SparkSession chạy local trên Mac

    local[2]:
        Chỉ dùng hai task song song
        Hạn chế CPU và số partition xử lý đồng thời

    driver.memory=2g:
        Giới hạn heap JVM của Spark driver
        Không có nghĩa toàn tiến trình chỉ dùng đúng 2 GB,
        vì JVM và Python vẫn có một phần memory overhead
    """

    # Phải đặt JAVA_HOME trước khi PySpark mở Java gateway
    configure_java_for_spark()
    configure_python_for_spark()

    warehouse = (project_root / "data" / "lakehouse" / "warehouse").resolve()

    spark_tmp = (project_root / "data" / "tmp" / "week5" / "spark").resolve()

    ivy_cache = (project_root / "data" / "tmp" / "week5" / "ivy").resolve()

    warehouse.mkdir(parents=True, exist_ok=True)
    spark_tmp.mkdir(parents=True, exist_ok=True)
    ivy_cache.mkdir(parents=True, exist_ok=True)

    # Tránh lỗi hostname hoặc blink network trên macOS
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    spark = (
        SparkSession.builder.appName("urban-mobility-bronze")
        .master("local[2]")
        # Iceberg JAR được maven tải ở lần chạy đầu
        .config("spark.driver.memory", "2g")
        .config("spark.driver.maxResultSize", "256m")
        .config("spark.executor.memory", "1g")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.files.maxPartitionBytes", "64m")
        .config("spark.local.dir", str(spark_tmp))
        # Tắt Spark UI để giảm một ít tài nguyên và port nền
        .config("spark.ui.enabled", "false")
        # Tất cả timestamp trong Spark session được hiểu theo UTC
        .config("spark.sql.session.timeZone", "UTC")
        # Bật Adaptive Query Execution
        .config("spark.sql.adaptive.enabled", "true")
        # Chỉ khai báo tên package ở hằng số là chưa đủ
        # spark.jars.packages yêu cầu Spark tải Iceberg runtime từ Maven
        # trong lần chạy đầu và đưa JAR vào classpath của driver
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        # Giữ JAR đã tải bên trong project để lần chạy sau không tải lại
        # và không làm bẩn ~/.ivy2 của máy
        .config("spark.jars.ivy", str(ivy_cache))
        # Iceberg SQL extensions
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # Hadoop catalog local, không cần server catalog riêng
        .config(
            "spark.sql.catalog.local",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config("spark.sql.catalog.local.type", "hadoop")
        .config(
            "spark.sql.catalog.local.warehouse",
            warehouse.as_uri(),
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark
