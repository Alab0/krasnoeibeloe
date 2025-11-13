import os
import random
import time
import traceback
from abc import ABC, abstractmethod
from datetime import timedelta
from functools import wraps

import schedule
from curl_cffi import requests

from .config_krasnoeibeloe import get_config
from .database_krasnoeibeloe import Database
from .logger import get_logger
from .notifier import Notifier


def error_handler(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        cls = args[0]
        start_time = time.time()
        while True:
            try:
                cls.logger.info("Парсер запущен")
                result = func(*args, **kwargs)
                cls.logger.success(
                    f"Парсер завершил работу! Время работы: {str(timedelta(seconds=time.time() - start_time))}"
                )
                cls.database.close()
                return result
            except KeyboardInterrupt:
                raise
            except Exception:
                msg = f"Неизвестная ошибка в работе парсера\n{traceback.format_exc()}"
                cls.logger.error(msg)
                cls.notifier.add_error(msg)
            time.sleep(5)

    return wrapper


class ParserBase(ABC):
    def __init__(
        self, sku_valid_for: str = "30 days", prices_valid_for: str = "12 hours", geo_valid_for: str = "30 days"
    ) -> None:
        self.logger = get_logger()
        self.config = get_config()
        self.parser_name = self.config["parser_name"]
        self.sku_valid_for = sku_valid_for
        self.prices_valid_for = prices_valid_for
        self.geo_valid_for = geo_valid_for
        self.init_database()
        self.notifier = self.get_notifier()
        os.system(f"title {self.parser_name}")

    def init_database(self) -> None:
        self.database = Database(
            self.parser_name,
            self.sku_valid_for,
            self.prices_valid_for,
            self.geo_valid_for,
        )

    @error_handler
    @abstractmethod
    def main(self) -> None:
        pass

    def get_notifier(self) -> Notifier:
        telegram_settings = self.config.get("telegram", {})
        bot_token = telegram_settings.get("bot_token")
        chat_id = telegram_settings.get("chat_id")
        return Notifier(
            bot_token=bot_token,
            chat_id=chat_id,
            retail_name=self.parser_name,
            max_errors=10,
        )

    def get_session(self) -> requests.Session:
        if not hasattr(self, "session"):
            requests_settings = self.config.get("requests", {})
            headers = requests_settings.get("headers", {})
            cookies = requests_settings.get("cookies", {})
            self.session = requests.Session()
            self.session.headers.update(headers)
            self.session.cookies.update(cookies)
        return self.session

    def make_request(self, url: str, method: str = "GET", get_json: bool = False, **kwargs) -> requests.Response | dict:
        requests_settings = self.config.get("requests", {})
        delay = requests_settings.get("delay", [1, 2])
        retries = requests_settings.get("retries", 3)
        session = self.get_session()
        for n in range(retries):
            try:
                time.sleep(random.uniform(*delay))
                r = session.request(method=method, url=url, timeout=30, **kwargs)
                if get_json:
                    return r.json()
                else:
                    return r
            except KeyboardInterrupt:
                raise
            except:  # noqa
                self.logger.error(f"[{n + 1} / {retries}] Ошибка при запросе {url}\n{traceback.format_exc()}")

    def run(self, days: int, _time: str) -> None:
        self.main()
        schedule.every(days).days.at(_time).do(self.main)
        while True:
            schedule.run_pending()
            time.sleep(5)
