"""Shared MySQL connection helper for Airflow IoT DAGs."""

import os
import pymysql


def get_mysql_connection() -> pymysql.connections.Connection:
    """Create a PyMySQL connection to the IoT factory warehouse."""
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "mysql"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "iot_user"),
        password=os.getenv("MYSQL_PASSWORD", "iot_pass"),
        database=os.getenv("MYSQL_DATABASE", "iot_factory"),
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=False,
    )
