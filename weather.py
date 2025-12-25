import json
import os
from dataclasses import dataclass
import logging
from typing import TextIO

import pandas as pd
import requests
from datetime import date
import psycopg2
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

    @retry
    def fetch_weather(self):
        response = requests.get(self.config.api_url())
        response.raise_for_status()
        return response.json()

    def save(self, data, format):
        if format.lower() == 'json':
            self.save_raw_json(data)
        elif format.lower() == 'parquet':
            self.save_raw_parquet(data)

    def json_to_dataframe(self):
        return pd.DataFrame(self.config["hourly"])

    def save_raw_json(self, data):
        path = self.config.raw_json_path
        try:
            with open(path, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=4)
        except:
            print('Error in JSON file saving process ')
        else:
            print('JSON file written successfully')

    def save_raw_parquet(self, data):
        path = self.config.raw_parquet_path
        df = self.json_to_dataframe()
        try:
            with open(path, 'wb', encoding='utf-8') as f:
                df.to_parquet(f, engine='pyarrow')
        except:
            print('Error in Parquet file saving process')
        else:
            print('Parquet file written successfully')






class WeatherTransformer:

    def json_to_dataframe(api_data):
        return pd.DataFrame(api_data["hourly"])

    def prepare_hourly(df):
        pass

    def prepare_daily(df):
        pass

class WeatherDatabase:
    def create_tables():
        pass

    def insert_hourly(df):
        pass

    def update_daily():
        pass

    def close():
        pass

def main():
    config = Config()
    api_client = WeatherAPIClient(config)
    api_client.save(api_client.fetch_weather(), 'json')
    api_client.save(api_client.fetch_weather(), 'parquet')


    WeatherFile(api_data, config).save('parquet')

if __name__ == "__main__":
    main()





