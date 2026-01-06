import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from dashboard.config import POSTGRES_CONFIG


def create_postgres_engine() -> Engine:
    cfg = POSTGRES_CONFIG

    db_url = (
        f"postgresql://{cfg['user']}:{cfg['password']}"
        f"@{cfg['host']}:{cfg['port']}/{cfg['database']}"
    )

    return create_engine(db_url)

#Lấy dữ liệu
def load_table(table_name: str) -> pd.DataFrame:

    engine = create_postgres_engine()
    query = f"SELECT * FROM {table_name}"

    return pd.read_sql(query, engine)


def load_table_safe(table_name: str) -> pd.DataFrame:

    try:
        return load_table(table_name)
    except Exception as e:
        raise RuntimeError(
            f"Cannot load table `{table_name}`: {e}"
        )
print(create_engine)