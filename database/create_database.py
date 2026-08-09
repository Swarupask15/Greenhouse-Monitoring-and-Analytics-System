import mysql.connector
#import pymysql

# Connect to MySQL Server
connection = mysql.connector.connect(
    host="localhost",
    user="greenhouse",
    password="greenhouse123",
    port=3307
)

cursor = connection.cursor()

print("Connected to MySQL!")

# Create Database
cursor.execute("CREATE DATABASE IF NOT EXISTS greenhouse_db")
cursor.execute("USE greenhouse_db")

print("Database selected!")

# Sensor Readings Table
cursor.execute("""
CREATE TABLE IF NOT EXISTS sensor_readings(
    id INT AUTO_INCREMENT PRIMARY KEY,
    timestamp DATETIME,
    zone VARCHAR(20),
    temperature FLOAT,
    humidity FLOAT,
    co2 FLOAT,
    light FLOAT,
    voc FLOAT
)
""")

print("sensor_readings table created!")

# Alerts Table
cursor.execute("""
CREATE TABLE IF NOT EXISTS alerts(
    id INT AUTO_INCREMENT PRIMARY KEY,
    timestamp DATETIME,
    zone VARCHAR(20),
    parameter VARCHAR(30),
    value FLOAT,
    message VARCHAR(255)
)
""")

print("alerts table created!")

connection.commit()

cursor.close()
connection.close()

print("Database setup completed successfully!")