#!/usr/bin/env python

import pandas as pd
from sqlalchemy import create_engine
from tqdm.auto import tqdm
import click


DTYPE = {
    "VendorID": "Int64",
    "passenger_count": "Int64",
    "trip_distance": "float64",
    "RatecodeID": "Int64",
    "store_and_fwd_flag": "string",
    "PULocationID": "Int64",
    "DOLocationID": "Int64",
    "payment_type": "Int64",
    "fare_amount": "float64",
    "extra": "float64",
    "mta_tax": "float64",
    "tip_amount": "float64",
    "tolls_amount": "float64",
    "improvement_surcharge": "float64",
    "total_amount": "float64",
    "congestion_surcharge": "float64",
}

PARSE_DATES = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
]


@click.command()
@click.option("--user", default="root", help="PostgreSQL user")
@click.option("--password", default="root", help="PostgreSQL password")
@click.option("--host", default="localhost", help="PostgreSQL host")
@click.option("--port", default=5432, type=int, help="PostgreSQL port")
@click.option("--db", default="ny_taxi", help="PostgreSQL database name")
@click.option("--table", default="yellow_taxi_data", help="Target table name")
@click.option(
    "--url",
    default="https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow/yellow_tripdata_2021-01.csv.gz",
    help="CSV URL",
)
@click.option("--chunksize", default=100_000, help="Rows per chunk")
def ingest_data(user, password, host, port, db, table, url, chunksize):
    """
    Stream NYC Taxi data from CSV into Postgres.
    """

    engine = create_engine(
        f"postgresql://{user}:{password}@{host}:{port}/{db}"
    )

    df_iter = pd.read_csv(
        url,
        dtype=DTYPE,
        parse_dates=PARSE_DATES,
        iterator=True,
        chunksize=chunksize,
    )

    first = True

    for df_chunk in tqdm(df_iter, desc="Ingesting data"):
        if first:
            df_chunk.head(0).to_sql(
                name=table,
                con=engine,
                if_exists="replace",
            )
            first = False

        df_chunk.to_sql(
            name=table,
            con=engine,
            if_exists="append",
            method="multi",
        )

    print("✅ Ingestion completed successfully")


if __name__ == "__main__":
    ingest_data()
