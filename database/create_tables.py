import mysql.connector
#import pymysql

connection = mysql.connector.connect(
    host="localhost",
    user="greenhouse",
    password="greenhouse123",
    port=3307
)

print("Connected to MySQL Successfully!")

cursor = connection.cursor()

cursor.execute("""
CREATE DATABASE IF NOT EXISTS greenhouse_db
""")

cursor.execute("USE greenhouse_db")

connection.commit()

cursor.close()

connection.close()

print("Database created successfully!")