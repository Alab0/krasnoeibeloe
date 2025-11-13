import json
import zlib
from contextlib import closing
from datetime import datetime

import psycopg2
from loguru import logger


class Database:
    def __init__(
        self, store_name: str, sku_valid_for="30 days", prices_valid_for="12 hours", geo_valid_for="30 days"
    ) -> None:
        self.sku_valid_for = sku_valid_for
        self.prices_valid_for = prices_valid_for
        self.geo_valid_for = geo_valid_for
        self.dbname = store_name
        self._conn = self.conn(self.dbname)
        self.sku_items = self.select_from_sku()
        self.geo_items = self.select_from_geo()
        self.prices_items = self.select_from_prices()

    def conn(self, dbname: str):
        try:
            return psycopg2.connect(
                dbname=dbname,
                user="postgres",
                password="postgres",
                host="localhost",
                client_encoding="UTF-8",
            )
        except:  # noqa
            conn = self.conn("postgres")
            conn.autocommit = True
            with closing(conn.cursor()) as cur:
                cur.execute(f"CREATE DATABASE {self.dbname}")  # noqa
                conn.close()
            logger.success(f"Создана база {self.dbname!r}")
            return self.conn(self.dbname)
        
    def close(self):
        try:
            if self._conn:
                self._conn.close()
                logger.info("Соединение с БД закрыто.")
        except Exception:
            pass
            
    def _ensure_connection(self):
        try:
            with self._conn.cursor() as cur:
                cur.execute("SELECT 1")
        except Exception:
            logger.warning("Соединение потеряно. Переподключаюсь...")
            try:
                self._conn.close()
            except:
                pass
            self._conn = self.conn(self.dbname)
            logger.success("Соединение восстановлено.")
                

    def execute(self, query: str, params: list = None) -> tuple[bool, list]:
        params = params or []
        is_updated = False
        query_type = query.strip().upper().split()[0]
        table_name = query.strip().split()[2]
        self._ensure_connection()
        conn = self._conn
        with closing(conn.cursor()) as cur:
            method = cur.executemany if params and isinstance(params[0], (list, tuple)) else cur.execute
            if query_type == "INSERT" and "ON CONFLICT" in query.upper():
                modified_query = query.replace(";", "") + " RETURNING (xmax = 0) AS is_inserted;"
                getattr(cur, method.__name__)(modified_query, params)
                try:
                    results = cur.fetchall()
                    inserted_count = sum(1 for row in results if row[0])
                    is_updated = inserted_count > 0
                    if is_updated:
                        logger.success(f"Записей в таблицу '{table_name}' добавлено: {inserted_count}")
                except psycopg2.ProgrammingError:
                    pass
            elif query_type in ("INSERT", "UPDATE", "DELETE"):
                getattr(cur, method.__name__)(query, params)
                is_updated = cur.rowcount > 0
                if is_updated:
                    action = (
                        "добавлено" if query_type == "INSERT" else "изменено" if query_type == "UPDATE" else "удалено"
                    )
                    logger.success(f"Записей в таблицу '{table_name}' {action}: {cur.rowcount}")
            elif query_type == "SELECT":
                getattr(cur, method.__name__)(query, params)
                return is_updated, cur.fetchall()
            elif query_type == "CREATE":
                getattr(cur, method.__name__)(query, params)
            conn.commit()
            return is_updated, []

    @staticmethod
    def get_current_date() -> str:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    @staticmethod
    def compress_data(data: dict) -> bytes:
        json_data = json.dumps(data, ensure_ascii=False).encode("utf-8")
        return zlib.compress(json_data)

    @staticmethod
    def decompress_data(compressed_data: bytes) -> dict | None:
        if compressed_data is None:
            return
        json_data = zlib.decompress(compressed_data)
        return json.loads(json_data.decode("utf-8"))

    def insert(self, table: str, **kwargs: dict) -> bool:
        keys = kwargs.get("keys", [])
        attributes_list = kwargs.get("attributes_list", [])
        sku_keys = kwargs.get("sku_keys", [])
        geo_keys = kwargs.get("geo_keys", [])
        max_len = max(len(keys), len(attributes_list), len(sku_keys), len(geo_keys))
        keys += [None] * (max_len - len(keys))
        attributes_list += [None] * (max_len - len(attributes_list))
        sku_keys += [None] * (max_len - len(sku_keys))
        geo_keys += [None] * (max_len - len(geo_keys))
        records = []
        for key, attributes, sku_key, geo_key in zip(keys, attributes_list, sku_keys, geo_keys):
            attributes = self.compress_data(attributes) if attributes else None
            record = {
                k: v
                for k, v in zip(
                    ["key", "attributes", "sku_key", "geo_key"],
                    [key, attributes, sku_key, geo_key],
                )
                if v is not None
            }
            records.append(record)
        placeholders = ", ".join(["%s" for _ in range(len(records[0]))])
        query = f"""
            INSERT INTO {table} ({", ".join(records[0].keys())})
        """
        if table == "prices":
            columns = ", ".join(records[0].keys())
            placeholders_per_row = "(" + ", ".join(["%s"] * len(records[0])) + ")"
            all_placeholders = ", ".join([placeholders_per_row for _ in records])
            query += f"""
                VALUES {all_placeholders}
            """
            table_values = []
            for record in records:
                table_values.extend(list(record.values()))

            # query += f"""
            #     SELECT {placeholders}
            #     WHERE NOT EXISTS (
            #         SELECT 1 FROM {table}
            #         WHERE sku_key = %s::text AND geo_key::text = %s AND updated_at > (NOW() - INTERVAL '{self.prices_valid_for}')
            #     )
            # """
            # table_values = []
            # for record in records:
            #     record_values = list(record.values())
            #     record_values.append(record["sku_key"])
            #     record_values.append(record["geo_key"])
            #     table_values.append(record_values)

        else:
            if table == "sku":
                valid_for = self.sku_valid_for
            elif table == "geo":
                valid_for = self.geo_valid_for
            query += f"""
                VALUES ({placeholders})
                ON CONFLICT(key) DO UPDATE SET
                    updated_at = NOW(),
                    {", ".join(f"{k} = excluded.{k}" for k in records[0].keys())}
                WHERE {table}.updated_at < (NOW() - INTERVAL '{valid_for}')
            """
            table_values = [list(record.values()) for record in records]
        is_updated, _ = self.execute(query, table_values)
        return is_updated

    def create_sku_table(self) -> None:
        query = """
            CREATE TABLE IF NOT EXISTS sku (
                id SERIAL PRIMARY KEY,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                key TEXT UNIQUE NOT NULL,
                attributes BYTEA NOT NULL
            )
        """
        self.execute(query)
        self._sku_table_created = True

    def select_from_sku(self) -> dict:
        if not hasattr(self, "_sku_table_created"):
            self.create_sku_table()
        query = f"""
            SELECT updated_at, key FROM sku
            WHERE updated_at > (NOW() - INTERVAL '{self.sku_valid_for}')
        """
        _, result = self.execute(query)
        return {record[1]: record[0] for record in result}

    def insert_to_sku(self, keys: list[str], attributes_list: list[dict]) -> None:
        if not keys or not attributes_list or len(keys) != len(attributes_list):
            return
        if not hasattr(self, "_sku_table_created"):
            self.create_sku_table()
        updated = self.insert("sku", keys=keys, attributes_list=attributes_list)
        if updated:
            updated_at = self.get_current_date()
            for key in keys:
                self.sku_items[key] = updated_at

    def create_prices_table(self) -> None:
        query = """
            CREATE TABLE IF NOT EXISTS prices (
                id SERIAL PRIMARY KEY,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                sku_key TEXT NOT NULL,
                geo_key TEXT,
                attributes BYTEA NOT NULL
            )
        """
        self.execute(query)
        self._prices_table_created = True

    def select_from_prices(self) -> dict:
        if not hasattr(self, "_prices_table_created"):
            self.create_prices_table()
        query = f"""
            SELECT updated_at, sku_key, geo_key FROM prices
            WHERE updated_at > (NOW() - INTERVAL '{self.prices_valid_for}')
        """
        _, result = self.execute(query)
        return {f"{record[1]}_{record[2]}": record[0] for record in result}

    def insert_to_prices(self, sku_keys: list[str], geo_keys: list[str], attributes_list: list[dict]) -> None:
        if (
            not sku_keys
            or not geo_keys
            or not attributes_list
            or len(sku_keys) != len(geo_keys)
            or len(sku_keys) != len(attributes_list)
        ):
            return
        if not hasattr(self, "_prices_table_created"):
            self.create_prices_table()
        updated = self.insert(
            "prices",
            sku_keys=sku_keys,
            geo_keys=geo_keys,
            attributes_list=attributes_list,
        )
        if updated:
            updated_at = self.get_current_date()
            for sku_key, geo_key in zip(sku_keys, geo_keys):
                self.prices_items[f"{sku_key}_{geo_key}"] = updated_at

    def create_geo_table(self) -> None:
        query = """
            CREATE TABLE IF NOT EXISTS geo (
                id SERIAL PRIMARY KEY,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                key TEXT UNIQUE NOT NULL,
                attributes BYTEA NOT NULL
            )
        """
        self.execute(query)
        self._geo_table_created = True

    def select_from_geo(self) -> dict:
        if not hasattr(self, "_geo_table_created"):
            self.create_geo_table()
        query = """
            SELECT updated_at, key FROM geo
        """
        _, result = self.execute(query)
        return {record[1]: record[0] for record in result}

    def insert_to_geo(self, keys: list[str], attributes_list: list[dict]) -> None:
        if not keys or not attributes_list or len(keys) != len(attributes_list):
            return
        if not hasattr(self, "_geo_table_created"):
            self.create_geo_table()
        updated = self.insert("geo", keys=keys, attributes_list=attributes_list)
        if updated:
            updated_at = self.get_current_date()
            for key in keys:
                self.geo_items[key] = updated_at
