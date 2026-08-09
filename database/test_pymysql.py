import pymysql

try:
    connection = pymysql.connect(
        host="localhost",
        port=3307,
        user="greenhouse",
        password="greenhouse123",
        database="greenhouse_db"
    )

    print("=" * 60)
    print("CONNECTED TO MYSQL SUCCESSFULLY")
    print("=" * 60)

    cursor = connection.cursor()

    cursor.execute("SHOW TABLES")

    tables = cursor.fetchall()

    print("\nTables:")
    for table in tables:
        print(table[0])

    cursor.close()
    connection.close()

except Exception as e:
    print("MYSQL CONNECTION FAILED")
    print("Error:", e)