"""
Financial ETL DAG
매일 오전 9시(KST) 주식 데이터 + 거시경제 지표를 수집·검증·변환·적재합니다.
"""
from __future__ import annotations

import os
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# 공통 설정
# ---------------------------------------------------------------------------
DB_CONN = {
    "host": os.getenv("ETL_DB_HOST", "etl_postgres"),
    "port": int(os.getenv("ETL_DB_PORT", 5432)),
    "dbname": os.getenv("ETL_DB_NAME", "financial_etl"),
    "user": os.getenv("ETL_DB_USER", "etl_user"),
    "password": os.getenv("ETL_DB_PASSWORD", "etl_pass"),
}

DEFAULT_ARGS = {
    "owner": "kimyeun",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# ---------------------------------------------------------------------------
# Task 함수
# ---------------------------------------------------------------------------

def extract_stocks(**context):
    import yfinance as yf
    import pandas as pd

    end = context["ds"]  # DAG 실행 날짜 (YYYY-MM-DD)
    start = (datetime.strptime(end, "%Y-%m-%d") - timedelta(days=365)).strftime("%Y-%m-%d")

    tickers = ["AAPL", "MSFT", "GOOGL", "AMZN", "META"]
    logger.info(f"Extracting stocks {tickers} from {start} to {end}")

    raw = yf.download(tickers, start=start, end=end, auto_adjust=True, progress=False)
    if isinstance(raw.columns, pd.MultiIndex):
        raw.columns = ["_".join(col).strip() for col in raw.columns]

    records = []
    for ticker in tickers:
        cols = {
            "date": raw.index,
            "ticker": ticker,
            "open": raw.get(f"Open_{ticker}"),
            "high": raw.get(f"High_{ticker}"),
            "low": raw.get(f"Low_{ticker}"),
            "close": raw.get(f"Close_{ticker}"),
            "volume": raw.get(f"Volume_{ticker}"),
        }
        df = pd.DataFrame(cols).dropna(subset=["close"])
        records.append(df)

    result = pd.concat(records, ignore_index=True)
    result["date"] = pd.to_datetime(result["date"]).dt.strftime("%Y-%m-%d")
    logger.info(f"Extracted {len(result)} stock rows")

    context["ti"].xcom_push(key="stock_data", value=result.to_json())


def extract_macro(**context):
    import requests
    import pandas as pd

    end = context["ds"]
    start = (datetime.strptime(end, "%Y-%m-%d") - timedelta(days=365 * 3)).strftime("%Y-%m-%d")
    api_key = os.getenv("FRED_API_KEY")

    series = {
        "GDP": "GDP",
        "CPI": "CPIAUCSL",
        "UNEMPLOYMENT": "UNRATE",
        "FED_FUNDS_RATE": "FEDFUNDS",
        "10Y_TREASURY": "DGS10",
    }

    frames = []
    for name, series_id in series.items():
        resp = requests.get(
            "https://api.stlouisfed.org/fred/series/observations",
            params={"series_id": series_id, "api_key": api_key,
                    "file_type": "json", "observation_start": start, "observation_end": end},
            timeout=10,
        )
        resp.raise_for_status()
        obs = resp.json().get("observations", [])
        df = pd.DataFrame(obs)[["date", "value"]]
        df["series_id"] = series_id
        df["indicator_name"] = name
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        frames.append(df)
        logger.info(f"Fetched {len(df)} rows for {name}")

    result = pd.concat(frames, ignore_index=True)
    result.rename(columns={"value": "indicator_value"}, inplace=True)
    logger.info(f"Extracted {len(result)} macro rows")

    context["ti"].xcom_push(key="macro_data", value=result.to_json())


def validate_stocks(**context):
    import pandas as pd

    raw = context["ti"].xcom_pull(key="stock_data", task_ids="extract_stocks")
    df = pd.read_json(raw)

    failures = []
    for col in ["date", "ticker", "close"]:
        if df[col].isnull().any():
            failures.append(f"Null values in {col}")
    if (df["close"] <= 0).any():
        failures.append("Invalid close price (<= 0)")
    if (df["volume"] < 0).any():
        failures.append("Negative volume")
    if (df["high"] < df["low"]).any():
        failures.append("high < low")

    if failures:
        raise ValueError(f"Stock validation failed: {failures}")
    logger.info("Stock validation PASSED")


def validate_macro(**context):
    import pandas as pd

    raw = context["ti"].xcom_pull(key="macro_data", task_ids="extract_macro")
    df = pd.read_json(raw)

    null_pct = df["indicator_value"].isna().mean() * 100
    if null_pct > 30:
        raise ValueError(f"Too many null indicator values: {null_pct:.1f}%")
    logger.info("Macro validation PASSED")


def transform_and_load_stocks(**context):
    import pandas as pd
    import numpy as np
    from sqlalchemy import create_engine, text

    raw = context["ti"].xcom_pull(key="stock_data", task_ids="extract_stocks")
    df = pd.read_json(raw)

    if df.empty:
        logger.warning("Empty stock data, skipping")
        return

    df["date"] = pd.to_datetime(df["date"])
    df.sort_values(["ticker", "date"], inplace=True)
    df.reset_index(drop=True, inplace=True)

    # 파생 지표
    df["daily_return"] = df.groupby("ticker")["close"].pct_change()
    df["ma_7"] = df.groupby("ticker")["close"].transform(lambda x: x.rolling(7, min_periods=1).mean())
    df["ma_30"] = df.groupby("ticker")["close"].transform(lambda x: x.rolling(30, min_periods=1).mean())
    df["volatility_30d"] = df.groupby("ticker")["daily_return"].transform(
        lambda x: x.rolling(30, min_periods=5).std()
    )

    float_cols = ["open", "high", "low", "close", "daily_return", "ma_7", "ma_30", "volatility_30d"]
    for col in float_cols:
        if col in df.columns:
            df[col] = df[col].round(6)

    df["date"] = df["date"].dt.date

    # DB 적재
    conn = DB_CONN
    engine = create_engine(
        f"postgresql+psycopg2://{conn['user']}:{conn['password']}@{conn['host']}:{conn['port']}/{conn['dbname']}"
    )
    rows = df.to_dict(orient="records")
    with engine.begin() as c:
        for row in rows:
            c.execute(text("""
                INSERT INTO stock_prices (date, ticker, open, high, low, close, volume,
                    daily_return, ma_7, ma_30, volatility_30d)
                VALUES (:date, :ticker, :open, :high, :low, :close, :volume,
                    :daily_return, :ma_7, :ma_30, :volatility_30d)
                ON CONFLICT (date, ticker) DO UPDATE SET
                    open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low,
                    close=EXCLUDED.close, volume=EXCLUDED.volume,
                    daily_return=EXCLUDED.daily_return, ma_7=EXCLUDED.ma_7,
                    ma_30=EXCLUDED.ma_30, volatility_30d=EXCLUDED.volatility_30d,
                    updated_at=NOW()
            """), {k: (None if (isinstance(v, float) and np.isnan(v)) else v) for k, v in row.items()})

    logger.info(f"Upserted {len(rows)} stock rows")


def transform_and_load_macro(**context):
    import pandas as pd
    import numpy as np
    from sqlalchemy import create_engine, text

    raw = context["ti"].xcom_pull(key="macro_data", task_ids="extract_macro")
    df = pd.read_json(raw)

    if df.empty:
        logger.warning("Empty macro data, skipping")
        return

    df["date"] = pd.to_datetime(df["date"])
    df.sort_values(["indicator_name", "date"], inplace=True)
    df["indicator_value"] = df.groupby("indicator_name")["indicator_value"].transform(
        lambda x: x.ffill(limit=3)
    )
    df["yoy_change"] = df.groupby("indicator_name")["indicator_value"].transform(
        lambda x: x.pct_change(periods=12)
    )
    df.dropna(subset=["indicator_value"], inplace=True)
    df[["indicator_value", "yoy_change"]] = df[["indicator_value", "yoy_change"]].round(6)
    df["date"] = df["date"].dt.date

    conn = DB_CONN
    engine = create_engine(
        f"postgresql+psycopg2://{conn['user']}:{conn['password']}@{conn['host']}:{conn['port']}/{conn['dbname']}"
    )
    rows = df.to_dict(orient="records")
    with engine.begin() as c:
        for row in rows:
            c.execute(text("""
                INSERT INTO macro_indicators (date, series_id, indicator_name, indicator_value, yoy_change)
                VALUES (:date, :series_id, :indicator_name, :indicator_value, :yoy_change)
                ON CONFLICT (date, series_id) DO UPDATE SET
                    indicator_value=EXCLUDED.indicator_value,
                    yoy_change=EXCLUDED.yoy_change,
                    updated_at=NOW()
            """), {k: (None if (isinstance(v, float) and np.isnan(v)) else v) for k, v in row.items()})

    logger.info(f"Upserted {len(rows)} macro rows")


def notify_success(**context):
    import requests

    webhook = os.getenv("SLACK_WEBHOOK_URL")
    if not webhook:
        logger.warning("SLACK_WEBHOOK_URL not set, skipping")
        return

    run_id = context["run_id"]
    ds = context["ds"]
    requests.post(webhook, json={
        "text": f":white_check_mark: Financial ETL 완료\n날짜: {ds}\nrun_id: {run_id}"
    }, timeout=5)


# ---------------------------------------------------------------------------
# DAG 정의
# ---------------------------------------------------------------------------
with DAG(
    dag_id="financial_etl",
    default_args=DEFAULT_ARGS,
    description="주식 + 거시경제 데이터 ETL 파이프라인",
    schedule="0 0 * * 1-5",  # 평일 오전 9시 KST (UTC 0시)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["finance", "etl"],
) as dag:

    t_extract_stocks = PythonOperator(task_id="extract_stocks", python_callable=extract_stocks)
    t_extract_macro = PythonOperator(task_id="extract_macro", python_callable=extract_macro)
    t_validate_stocks = PythonOperator(task_id="validate_stocks", python_callable=validate_stocks)
    t_validate_macro = PythonOperator(task_id="validate_macro", python_callable=validate_macro)
    t_load_stocks = PythonOperator(task_id="transform_and_load_stocks", python_callable=transform_and_load_stocks)
    t_load_macro = PythonOperator(task_id="transform_and_load_macro", python_callable=transform_and_load_macro)
    t_notify = PythonOperator(task_id="notify_success", python_callable=notify_success)

    # 의존성 정의
    t_extract_stocks >> t_validate_stocks >> t_load_stocks
    t_extract_macro >> t_validate_macro >> t_load_macro
    [t_load_stocks, t_load_macro] >> t_notify
