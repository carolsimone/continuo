"""Builds both projects as production does: the team's dbt and the runtime
write every table with rows."""
import os
from pathlib import Path

import boto3

import python_project
from commands import dbt, runtime
from warehouse import Warehouse

PRODUCTION_SCHEMA = python_project.SCHEMA
RAW_SCHEMA = "identity_raw"


class Production:
    def __init__(self, engine: str, warehouse: Warehouse, folder: Path) -> None:
        self._engine = engine
        self._warehouse = warehouse
        self._folder = folder
        self._runs = 0
        self._python = python_project.write(folder / "app")
        self.drop()
        for schema in (PRODUCTION_SCHEMA, RAW_SCHEMA):
            warehouse.create_schema(schema)
        warehouse.query(
            f"CREATE TABLE {RAW_SCHEMA}.orders (id integer, customer integer, country varchar(2), city varchar(20), free varchar, "
            f"cents integer, big bigint, price decimal(10,2), rate {warehouse.double}, ok boolean, day date, seen_at timestamp(6))")
        self._insert({1: "DE", 2: "FR", 3: "GB"})
        boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"]).put_object(
            Bucket=python_project.CSV_BUCKET, Key=python_project.CSV_KEY, Body=python_project.CSV.encode())

    def drop(self) -> None:
        for schema in (PRODUCTION_SCHEMA, RAW_SCHEMA):
            self._warehouse.drop_schema(schema)

    def add_rows(self) -> None:
        """Two new orders, and another country for the first one."""
        self._insert({4: "DE", 5: "FR"})
        self._warehouse.query(f"UPDATE {RAW_SCHEMA}.orders SET country = 'FR' WHERE id = 1")

    def run(self) -> None:
        """Run every node once, but for the models that no engine creates."""
        self._runs += 1
        self._load_seeds()
        dbt(["dbt", "build", "--exclude", "resource_type:seed", "tag:refused"], self._folder)
        for node in python_project.NODES:
            runtime(["run"], {
                "NODE_ID": f"{PRODUCTION_SCHEMA}.{node.table}", "TABLE_NAME": node.table, "TARGET_SCHEMA": PRODUCTION_SCHEMA,
                "CONTRACT_DIR": str(self._python / "contracts"), "APP_ROOT": str(self._python)})

    def run_model(self, model: str) -> None:
        """Run one dbt model alone."""
        dbt(["dbt", "run", "--select", model], self._folder)

    def _load_seeds(self) -> None:
        """Load the seeds as a seed's task does: on Trino through continuo-dbt's
        seed load macro (execution-controller/adapters/recipes/seed_macros.go),
        elsewhere with the team's dbt alone. continuo-dbt copies the project into
        its workdir and refuses one that holds its macro already, so each run has
        its own."""
        command = ["dbt", "seed"]
        if self._engine == "trino":
            command = ["continuo-dbt", f"--workdir={self._folder / f'seeds-{self._runs}'}", "--seed-load=trino", "--", *command]
        dbt(command, self._folder)

    def _insert(self, countries: dict[int, str]) -> None:
        self._warehouse.query(f"INSERT INTO {RAW_SCHEMA}.orders VALUES " + ", ".join(
            f"({i}, {i % 3}, '{country}', 'Berlin', 'some free text', {i * 100}, {i * 10**10}, cast({i}.25 as decimal(10,2)), 0.5, "
            f"true, date '2024-01-0{i}', timestamp '2024-01-0{i} 10:00:00')" for i, country in countries.items()))
