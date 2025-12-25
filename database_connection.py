

from weather import df

from psycopg2 import DATETIME

# Connection to the database

api_data = response.json()


# Преобразуем hourly в DataFrame


print(df.head())

conn = psycopg2.connect(
    dbname="Weather",
    user="postgres",
    password="1",
    host="localhost",
    port="5432"
)

cur = conn.cursor()

cur.execute("""
    CREATE TABLE IF NOT EXISTS weather(
        time TIMESTAMP PRIMARY KEY,
        temperature FLOAT,
        humidity SMALLINT,
        wind_speed FLOAT
);
""")

for _, row in df.iterrows():
    cur.execute(
        "INSERT INTO weather (time, temperature, humidity, wind_speed) VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING" ,
        (row["time"] if hasattr(row["time"], "time") else row["time"],
         row["temperature_2m"],
         row["relative_humidity_2m"],
         row["wind_speed_10m"])
    )

cur.execute("""
CREATE TABLE IF NOT EXISTS weather_daily ( 
date DATE PRIMARY KEY, avg_temp FLOAT, max_wind FLOAT, avg_humidity FLOAT 
);
""")

cur.execute("""INSERT INTO weather_daily(date, avg_temp, max_wind, avg_humidity) 
    SELECT DATE(time) as date, 
           ROUND(AVG(temperature)::numeric,2), 
           MAX(wind_speed), 
           ROUND(AVG(humidity):: numeric,2) 
           FROM weather 
           GROUP BY date
           ON CONFLICT (date) DO UPDATE SET avg_temp = EXCLUDED.avg_temp, 
           max_wind = EXCLUDED.max_wind, 
           avg_humidity = EXCLUDED.avg_humidity

""")


conn.commit()
cur.close()
conn.close()