
from pyspark.sql.functions import col, when

def detect_machine_alerts(machine_stream):

    alerts = machine_stream.withColumn(
        "alert_type",
        when(col("temperature") > 90, "HIGH_TEMPERATURE")
        .when(col("vibration") > 8, "HIGH_VIBRATION")
        .when(col("pressure") < 2, "LOW_PRESSURE")
        .otherwise("NORMAL")
    )

    return alerts.filter(col("alert_type") != "NORMAL")
