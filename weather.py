import json
import os
from dataclasses import dataclass
import logging
from typing import TextIO

import pandas as pd
import requests
from datetime import date
import psycopg2
from psycopg2.extras import execute_values
import sqlite3
from tkinter import *

import time
from functools import wraps


def retry(times=3, delay=1, exceptions=(Exception,)):
    """
    Повторяет выполнение функции, если она выбрасывает исключение.

    :param times: сколько раз пробовать
    :param delay: задержка между попытками (сек)
    :param exceptions: какие исключения перехватывать
    """

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            attempt = 1
            while attempt <= times:
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    logging.log(1, "There is no connection to the API")
                    if attempt == times:
                        raise
                    time.sleep(delay)
                    attempt += 1

        return wrapper

    return decorator


@dataclass
class Config:
    # --- API ---
    latitude: float = 52.52
    longitude: float = 13.41
    api_base_url: str = "https://api.open-meteo.com/v1/forecast"
    api_params: str = (
        "current=temperature_2m,wind_speed_10m&"
        "hourly=temperature_2m,relative_humidity_2m,wind_speed_10m"
    )

    # --- Paths ---
    raw_data_dir: str = "D:/PythonProject/Weather/raw"
    log_file: str = "D:/PythonProject/Weather/"

    # --- Database ---
    db_name: str = "Weather"
    db_user: str = "postgres"
    db_password: str = "1"
    db_host: str = "localhost"
    db_port: str = "5432"

    @property
    def api_url(self) -> str:
        return f"{self.api_base_url}?latitude={self.latitude}&longitude={self.longitude}&{self.api_params}"

    @property
    def raw_json_path(self) -> str:
        today = date.today().strftime("%Y-%m-%d")
        return os.path.join(self.raw_data_dir, f"weather_{today}.json")

    @property
    def raw_parquet_path(self) -> str:
        today = date.today().strftime("%Y-%m-%d")
        return os.path.join(self.raw_data_dir, f"weather_{today}.parquet")

    @property
    def log_path(self) -> str:
        today = date.today().strftime("%Y-%m-%d")
        return os.path.join(self.raw_data_dir, f"log_weather_{today}.txt")

    @property
    def db_connection_params(self) -> dict:
        return {
            "dbname": self.db_name,
            "user": self.db_user,
            "password": self.db_password,
            "host": self.db_host,
            "port": self.db_port,
        }


class WeatherAPIClient:
    def __init__(self, config):
        self.config = config

    retry()

    def fetch_weather(self):
        response = requests.get(self.config.api_url)
        response.raise_for_status()
        return response.json()

    def save(self, data, format):
        fmt = format.lower()
        if fmt == 'json':
            self.save_raw_json(data)
        elif fmt == 'parquet':
            self.save_raw_parquet(data)
        else:
            raise ValueError(f"Unsupported format: {format}")

    def json_to_dataframe(self, data):
        if not isinstance(data, dict):
            raise TypeError("Expected data to be a dict (parsed JSON), got: " + repr(type(data)))
        if "hourly" not in data:
            raise KeyError("'hourly' key not found in API response")
        return pd.DataFrame(data["hourly"])

    def save_raw_json(self, data):
        path = self.config.raw_json_path
        log_path = self.config.log_path
        try:
            with open(path, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=4)
        except Exception as e:
            logging.exception("Error saving JSON to %s", log_path)
            print('Error in JSON file saving process:', e)
        else:
            print('JSON file written successfully')

    def save_raw_parquet(self, data):
        path = self.config.raw_parquet_path
        try:
            df = self.json_to_dataframe(data)
            # записываем напрямую через pandas (без ручного открытия файла)
            df.to_parquet(path, engine='pyarrow', index=False)
        except Exception as e:
            logging.exception("Error saving Parquet to %s", log_path)
            print('Error in Parquet file saving process:', e)
        else:
            print('Parquet file written successfully')


class WeatherTransformer:

    @staticmethod
    def prepare_hourly(df: pd.DataFrame) -> pd.DataFrame:
        # Копия, чтобы не менять исходник
        df = df.copy()

        # Преобразуем время
        if 'time' in df.columns:
            df['time'] = pd.to_datetime(df['time'])
            df = df.sort_values('time')
            df = df.drop_duplicates(subset='time', keep='last')
            df = df.set_index('time')
        else:
            raise KeyError("Ожидается колонка 'time' в hourly данных")

        # Переименование колонок (по желанию)
        rename_map = {
            'temperature_2m': 'temperature',
            'relative_humidity_2m': 'humidity',
            'wind_speed_10m': 'wind_speed'
        }
        df = df.rename(columns={k: v for k, v in rename_map.items() if k in df.columns})

        # Приведение типов
        for col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')

        # Обработка пропусков: простая интерполяция по времени
        df = df.interpolate(method='time', limit=3)

        # Добавим удобные колонки
        df['date'] = df.index.date
        df['hour'] = df.index.hour

        return df


    @staticmethod
    def prepare_daily(df: pd.DataFrame) -> pd.DataFrame:
        # Ожидаем DatetimeIndex
        if not isinstance(df.index, pd.DatetimeIndex):
            if 'time' in df.columns:
                df = df.set_index(pd.to_datetime(df['time']))
            else:
                raise ValueError("Ожидается DatetimeIndex или колонка 'time'")

        # Выбираем колонки, которые хотим агрегировать
        cols = {
            'temperature': ['mean', 'min', 'max'],
            'humidity': ['mean'],
            'wind_speed': ['mean']
        }

        agg_dict = {}
        for col, funcs in cols.items():
            if col in df.columns:
                agg_dict[col] = funcs

        daily = df.resample('D').agg(agg_dict)

        # Переименование колонок в удобный формат
        # После многократной агрегации pandas создаёт MultiIndex колонок
        daily.columns = [
            f"{col}_{func}" for col, func in daily.columns.to_flat_index()
        ]

        # Сделаем колонку date (без времени)
        daily = daily.reset_index()
        daily['date'] = daily['time'].dt.date if 'time' in daily.columns else daily['time'].dt.date
        # Уберём лишнюю колонку time, если она есть
        if 'time' in daily.columns:
            daily = daily.drop(columns=['time'])

        # Приведение типов и порядок колонок
        # Например: date, temperature_mean, temperature_min, temperature_max, humidity_mean, wind_speed_mean
        cols_order = ['date'] + sorted([c for c in daily.columns if c != 'date'])
        daily = daily[cols_order]

        return daily


class WeatherDatabase:

    def __init__(self, config):
        self.config = config
        self.log_path = self.config.log_path

    def create_tables(self):

        conn = psycopg2.connect(
            **self.config.db_connection_params
        )

        cur = conn.cursor()

        try:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS weather(
                    date DATE,
                    hour SMALLINT CHECK (hour >= 0 AND hour <= 23),
                    PRIMARY KEY (date, hour),
                    temperature FLOAT,
                    humidity SMALLINT,
                    wind_speed FLOAT
            );
            """)
        except Exception as e:
            logging.exception("Error creating weather table to %s", self.log_path )
            print('Error in weather table creating process:', e)
        else:
            print('Weather table successfully created')

        try:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS weather_daily ( 
                    date DATE PRIMARY KEY, 
                    temperature_min DECIMAL(5,2), 
                    temperature_max DECIMAL(5,2),
                    temperature_mean DECIMAL(5,2),
                    wind_speed_mean DECIMAL(5,2), 
                    humidity_mean DECIMAL(5,2) 
                );
                """)
        except Exception as e:
            logging.exception("Error creating weather_daily table to %s", self.log_path )
            print('Error in weather_daily table creating process:', e)
        else:
            print('Weather weather_daily successfully created')

        self.close(conn, cur)



    def insert_hourly(self, df: pd.DataFrame):
        # ожидаем, что df уже содержит колонки: date (date), hour (int), temperature, humidity, wind_speed
        import pandas as pd
        if not isinstance(df, pd.DataFrame):
            raise TypeError("df must be a pandas DataFrame")

        df = df.copy()
        # убедимся в нужных колонках
        required = ['date', 'hour', 'temperature', 'humidity', 'wind_speed']
        missing = [c for c in required if c not in df.columns]
        if missing:
            raise KeyError(f"Missing columns for insert_hourly: {missing}")

        values = [tuple(x) for x in df[required].to_numpy()]

        conn = psycopg2.connect(**self.config.db_connection_params)
        try:
            with conn.cursor() as cur:
                sql = """
                INSERT INTO weather (date, hour, temperature, humidity, wind_speed)
                VALUES %s
                ON CONFLICT (date, hour) DO NOTHING
                """
                execute_values(cur, sql, values)
            conn.commit()
        except Exception:
            conn.rollback()
            logging.exception("Error filling weather table to %s", self.log_path)
            raise
        finally:
            conn.close()

    def update_daily(self, df: pd.DataFrame):
        # ожидаем колонки: date, temperature_min, temperature_max, temperature_mean, wind_speed_mean, humidity_mean
        required = ['date', 'temperature_min', 'temperature_max', 'temperature_mean', 'wind_speed_mean',
                    'humidity_mean']
        missing = [c for c in required if c not in df.columns]
        if missing:
            raise KeyError(f"Missing columns for update_daily: {missing}")

        values = [tuple(x) for x in df[required].to_numpy()]

        conn = psycopg2.connect(**self.config.db_connection_params)
        try:
            with conn.cursor() as cur:
                sql = """
                INSERT INTO weather_daily(date, temperature_min, temperature_max, temperature_mean, wind_speed_mean, humidity_mean)
                VALUES %s
                ON CONFLICT (date) DO UPDATE
                  SET temperature_min = EXCLUDED.temperature_min,
                      temperature_max = EXCLUDED.temperature_max,
                      temperature_mean = EXCLUDED.temperature_mean,
                      wind_speed_mean = EXCLUDED.wind_speed_mean,
                      humidity_mean = EXCLUDED.humidity_mean
                """
                execute_values(cur, sql, values)
            conn.commit()
        except Exception:
            conn.rollback()
            logging.exception("Error filling weather_daily table to %s", self.log_path)
            raise
        finally:
            conn.close()

    def close(self, conn, cur):
        conn.commit()
        cur.close()
        conn.close()

def main():

    config = Config()

    api_client = WeatherAPIClient(config)
    data = api_client.fetch_weather()
    api_client.save(data, 'json')
    api_client.save(data, 'parquet')

    hourly = WeatherAPIClient.json_to_dataframe(api_client, data)
    hourly_clean = WeatherTransformer.prepare_hourly(hourly)
    daily = WeatherTransformer.prepare_daily(hourly_clean)

    db = WeatherDatabase(config)
    db.create_tables()
    db.insert_hourly(hourly_clean)
    db.update_daily(daily)

if __name__ == "__main__":
    main()
