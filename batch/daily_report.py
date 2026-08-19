import pymysql
from datetime import date

# ============================================================
# MYSQL CONFIGURATION
# ============================================================

MYSQL_HOST = "localhost"
MYSQL_PORT = 3307
MYSQL_DATABASE = "greenhouse_db"
MYSQL_USER = "greenhouse"
MYSQL_PASSWORD = "greenhouse123"


# ============================================================
# HEALTH STATUS LOGIC
# ============================================================

def calculate_health(abnormal_percentage):

    if abnormal_percentage <= 5:
        return "Healthy"

    elif abnormal_percentage <= 15:
        return "Warning"

    elif abnormal_percentage <= 30:
        return "Critical"

    else:
        return "Severe"


# ============================================================
# CONNECT TO MYSQL
# ============================================================

connection = pymysql.connect(
    host=MYSQL_HOST,
    port=MYSQL_PORT,
    user=MYSQL_USER,
    password=MYSQL_PASSWORD,
    database=MYSQL_DATABASE,
    autocommit=False
)

cursor = connection.cursor()


# ============================================================
# REPORT DATE
# ============================================================

report_date = date.today()


print()
print("=" * 70)
print("              GREENHOUSE DAILY REPORT")
print("=" * 70)
print(f"Report Date: {report_date}")
print()


# ============================================================
# GET ZONE-WISE SENSOR STATISTICS
# ============================================================

query = """
SELECT
    zone,

    COUNT(*) AS total_readings,

    SUM(
        CASE
            WHEN temperature_status != 'Normal'
              OR humidity_status != 'Normal'
              OR co2_status != 'Normal'
              OR light_status != 'Normal'
              OR voc_status != 'Normal'
            THEN 1
            ELSE 0
        END
    ) AS abnormal_readings,

    ROUND(AVG(temperature), 2) AS avg_temperature,
    ROUND(AVG(humidity), 2) AS avg_humidity,
    ROUND(AVG(co2), 2) AS avg_co2,
    ROUND(AVG(light), 2) AS avg_light,
    ROUND(AVG(voc), 2) AS avg_voc

FROM sensor_readings

WHERE DATE(timestamp) = %s

GROUP BY zone

ORDER BY zone
"""

cursor.execute(query, (report_date,))
zones = cursor.fetchall()


# ============================================================
# DAILY SUMMARY
# ============================================================

print("DAILY SUMMARY")
print("-" * 70)


if not zones:

    print("No sensor data found for today.")

else:

    # Remove today's previous summary
    cursor.execute(
        "DELETE FROM zone_summary WHERE summary_date = %s",
        (report_date,)
    )

    cursor.execute(
        "DELETE FROM daily_summary WHERE summary_date = %s",
        (report_date,)
    )

    for row in zones:

        (
            zone,
            total_readings,
            abnormal_readings,
            avg_temperature,
            avg_humidity,
            avg_co2,
            avg_light,
            avg_voc
        ) = row

        # ====================================================
        # ABNORMAL PERCENTAGE
        # ====================================================

        abnormal_percentage = (
            abnormal_readings / total_readings
        ) * 100 if total_readings > 0 else 0

        abnormal_percentage = round(abnormal_percentage, 2)

        # ====================================================
        # ALERT COUNT
        # ====================================================

        alert_query = """
        SELECT COUNT(*)
        FROM alerts
        WHERE zone = %s
        AND DATE(timestamp) = %s
        """

        cursor.execute(
            alert_query,
            (zone, report_date)
        )

        alert_count = cursor.fetchone()[0]

        # ====================================================
        # HEALTH STATUS
        # ====================================================

        health_status = calculate_health(abnormal_percentage)

        # ====================================================
        # PRINT REPORT
        # ====================================================

        print(
            f"{zone}: "
            f"Temp={avg_temperature}°C | "
            f"Humidity={avg_humidity}% | "
            f"CO2={avg_co2} | "
            f"Light={avg_light} | "
            f"VOC={avg_voc}"
        )

        print(
            f"Total Readings: {total_readings} | "
            f"Abnormal Readings: {abnormal_readings} | "
            f"Abnormal %: {abnormal_percentage}%"
        )

        print(
            f"Alerts: {alert_count} | "
            f"Health Status: {health_status}"
        )

        print()

        # ====================================================
        # INSERT INTO zone_summary
        # ====================================================

        insert_zone = """
        INSERT INTO zone_summary
        (
            summary_date,
            zone,
            avg_temperature,
            avg_humidity,
            avg_co2,
            avg_light,
            avg_voc,
            total_alerts,
            health_status
        )
        VALUES
        (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s
        )
        """

        cursor.execute(
            insert_zone,
            (
                report_date,
                zone,
                avg_temperature,
                avg_humidity,
                avg_co2,
                avg_light,
                avg_voc,
                alert_count,
                health_status
            )
        )

        # ====================================================
        # INSERT INTO daily_summary
        # ====================================================

        insert_daily = """
        INSERT INTO daily_summary
        (
            summary_date,
            zone,
            avg_temperature,
            avg_humidity,
            avg_co2,
            avg_light,
            avg_voc,
            alert_count
        )
        VALUES
        (
            %s, %s, %s, %s,
            %s, %s, %s, %s
        )
        """

        cursor.execute(
            insert_daily,
            (
                report_date,
                zone,
                avg_temperature,
                avg_humidity,
                avg_co2,
                avg_light,
                avg_voc,
                alert_count
            )
        )


# ============================================================
# COMMIT
# ============================================================

connection.commit()


# ============================================================
# CLOSE CONNECTION
# ============================================================

cursor.close()
connection.close()


print("=" * 70)
print("Daily summary successfully saved to MySQL.")
print("=" * 70)