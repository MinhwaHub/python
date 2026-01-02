from pyspark.sql import SparkSession, DataFrame
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Optional, List
import boto3
from .decorators import timing_decorator
from base import BaseConfig
import pandas as pd


@dataclass
class DBConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str


class BaseDBReader(ABC):
    def __init__(self, spark: SparkSession, config: DBConfig):
        self.spark = spark
        self.config = config
        self.jdbc_url = self._create_jdbc_url()

    @property
    @abstractmethod
    def jdbc_prefix(self) -> str:
        """Return JDBC URL prefix for the specific database"""
        pass

    @property
    def driver(self) -> str:
        """Return JDBC driver class name"""
        pass

    @abstractmethod
    def _generate_time_query_part(
        self,
        table_name: str,
        time_field: str,
        start_date: Optional[str],
        end_date: Optional[str],
        mode: str,
    ) -> str:
        """Generate the database-specific part of the query related to time filtering and selection."""
        pass

    def _create_jdbc_url(self) -> str:
        return f"{self.jdbc_prefix}://{self.config.host}:{self.config.port}/{self.config.dbname}"

    @timing_decorator
    def read_table(
        self,
        table_name: str,
        time_field: Optional[str] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        select_field: Optional[str] = "*",
        query: Optional[str] = None,
        options: Optional[dict] = None,
        mode: str = "append",
    ) -> DataFrame:
        """
        Read table from database with optional additional options
        """
        print(">>>")
        print(f"Reading table: {table_name.split(' ')[0]} \n")
        print(">>>")
        reader = (
            self.spark.read.format("jdbc")
            .option("url", self.jdbc_url)
            .option("user", self.config.user)
            .option("password", self.config.password)
            .option("driver", self.driver)
            .option("numPartitions", 1)  ## spark sql의 numPartitions
        )

        if options:
            for key, value in options.items():
                reader = reader.option(key, value)

        if (
            time_field
        ):  # select columns, dt_utc, dt_kst, ts_utc, ts_kst from table where time>= and time <= {and A = ... }
            time_select_part, time_where_clause = self._generate_time_query_part(
                table_name, time_field, start_date, end_date, mode
            )
            final_query = (
                f"SELECT {select_field} {time_select_part} FROM {table_name} WHERE"
            )
            if query:
                final_query += f" {query} AND {time_where_clause}"
            else:
                final_query += f" {time_where_clause}"

            final_query = final_query.format(start_date=start_date, end_date=end_date)
            print(f"Execute Query: {final_query} \n")
            reader = reader.option("query", final_query)
        else:  # do not have time query
            if query:
                if "start_date" in query:  ## 쿼리 순서 바꾸고 싶을 때
                    query = query.format(start_date=start_date, end_date=end_date)
                final_query = f"SELECT {select_field} FROM {table_name} WHERE {query}"
                print(f"Excute Query: {final_query} \n")
                reader = reader.option(
                    "query",
                    final_query,
                )
            elif select_field != "*":
                final_query = f"SELECT {select_field} FROM {table_name}"  # select A,B,C from table
                print(f"Excute Query: {final_query} \n")
                reader = reader.option(
                    "query",
                    final_query,
                )
            else:
                print("Attach Table")
                reader = reader.option("dbtable", table_name)

        return reader.load()

    @timing_decorator
    def query_table(
        self,
        query: str,
        options: Optional[dict] = {
            "numPartitions": 1,  # 파티션 수 제한
        },
    ) -> DataFrame:
        reader = (
            self.spark.read.format("jdbc")
            .option("url", self.jdbc_url)
            .option("user", self.config.user)
            .option("password", self.config.password)
            .option("driver", self.driver)
            .option("query", query)
        )

        if options:
            for key, value in options.items():
                reader = reader.option(key, value)

        return reader.load()


class PostgreSQLReader(BaseDBReader):
    @property
    def jdbc_prefix(self) -> str:
        return "jdbc:postgresql"

    @property
    def driver(self) -> str:
        return "org.postgresql.Driver"

    def _generate_time_query_part(
        self,
        table_name: str,
        time_field: str,
        start_date: Optional[str],
        end_date: Optional[str],
        mode: str,
    ) -> str:
        time_select_part = f",{time_field} AT TIME ZONE 'UTC' as ts_utc, DATE({time_field}  AT TIME ZONE 'UTC') AS dt_utc, {time_field} AT TIME ZONE 'KST' AS ts_kst, DATE({time_field} AT TIME ZONE 'KST') AS dt_kst "
        if mode == "overwrite":
            time_where_clause = (
                f" DATE({time_field}  AT TIME ZONE 'UTC') < '{end_date}'"
            )
        else:
            time_where_clause = f" DATE({time_field}  AT TIME ZONE 'UTC') >= '{start_date}'  AND DATE({time_field}  AT TIME ZONE 'UTC') < '{end_date}'"

        return time_select_part, time_where_clause


class MySQLReader(BaseDBReader):
    @property
    def jdbc_prefix(self) -> str:
        return "jdbc:mysql"

    @property
    def driver(self) -> str:
        return "com.mysql.cj.jdbc.Driver"

    def _generate_time_query_part(
        self,
        table_name: str,
        time_field: str,
        start_date: Optional[str],
        end_date: Optional[str],
        mode: str,
    ) -> str:
        time_select_part = f",FROM_UNIXTIME({time_field}) AS ts_utc, DATE(FROM_UNIXTIME({time_field})) AS dt_utc, DATE_ADD(FROM_UNIXTIME({time_field}), INTERVAL 9 HOUR) AS ts_kst, DATE(DATE_ADD(FROM_UNIXTIME({time_field}), INTERVAL 9 HOUR)) AS dt_kst "
        if mode == "overwrite":
            time_where_clause = f" {time_field} < UNIX_TIMESTAMP('{end_date} 00:00:00')"
        else:
            time_where_clause = f" {time_field} >= UNIX_TIMESTAMP('{start_date} 00:00:00') AND {time_field} < UNIX_TIMESTAMP('{end_date} 00:00:00')"

        return time_select_part, time_where_clause


class S3Handler:
    def __init__(self, profile_name: str = "s3"):
        # self.session = boto3.Session(profile_name=profile_name)
        # self.credentials = self.session.get_credentials()

        # # 액세스 키, 비밀 키, 세션 토큰 가져오기
        # aws_access_key = self.credentials.access_key
        # aws_secret_key = self.credentials.secret_key
        # aws_token = self.credentials.token

        # # S3 리소스를 생성하여 S3 객체에 접근
        # self.s3_resource = self.session.resource(
        #     "s3",
        #     aws_access_key_id=aws_access_key,
        #     aws_secret_access_key=aws_secret_key,
        #     aws_session_token=aws_token,
        # )
        self.s3_client = boto3.client(profile_name)

    def _get_partition_cols(
        self, table_name: str, partition_cols: Optional[List[str]]
    ) -> Optional[List[str]]:
        """
        Determine partition columns based on table name and provided partition_cols.

        Args:
            table_name: Name of the table
            partition_cols: Explicitly provided partition columns (None, [], or list of columns)

        Returns:
            List of partition columns or None if no partitioning should be applied
        """
        if partition_cols == []:
            return None
        elif partition_cols is not None:
            return partition_cols
        else:
            # Default partition logic based on table name
            if (
                table_name.endswith("_d")
                or table_name.endswith("_m")
                or table_name.endswith("_d_v2")
                or table_name.endswith("_w")
            ):
                return ["bdate"]
            else:
                return ["dt_utc"]

    def _get_s3_path(self, schema_name: str, data_layer: str, table_name: str) -> str:
        """Generate S3 path for the table"""
        table_name = table_name.split(" ")[0]
        return f"{BaseConfig.S3_PATH}results/{schema_name}/{data_layer}/{data_layer}_{table_name}/"

    @timing_decorator
    def write_table(
        self,
        df: DataFrame,
        data_layer: str,
        schema_name: str,
        table_name: str,
        partition_cols: Optional[List[str]],
        mode: str = "append",
        format: str = "parquet",
    ) -> None:
        """
        Write the DataFrame to S3 with partitioning support.

        Args:
            df: DataFrame to save.
            path: S3 path where the data should be saved.
            partition_cols: List of columns to partition by.
            mode: Write mode ('append', 'overwrite', etc.) * append is delete and append data
            format: Data format ('parquet', 'csv', etc.)
        """
        partition_cols = self._get_partition_cols(table_name, partition_cols)

        def delete_partition_data(path: str, partition_values: List[str]) -> None:
            bucket = BaseConfig.S3_BUCKET
            prefix = path.split(bucket + "/")[1]

            time_partition = (
                "bdate"
                if prefix.endswith("_d/")
                or prefix.endswith("_m/")
                or prefix.endswith("_d_v2/")
                or prefix.endswith("_w/")
                else "dt_utc"
            )  # default

            # Determine target prefix(es) to delete
            prefixes = (
                [f"{prefix}{time_partition}={value}/" for value in partition_values]
                if partition_values
                else [prefix]
            )

            for target_prefix in prefixes:
                response = self.s3_client.list_objects_v2(
                    Bucket=bucket, Prefix=target_prefix
                )
                if "Contents" in response:
                    objects = [{"Key": obj["Key"]} for obj in response["Contents"]]
                    if objects:
                        self.s3_client.delete_objects(
                            Bucket=bucket, Delete={"Objects": objects}
                        )
                        print(f"Deleted objects under: {target_prefix}")

        def save_with_partition(
            df: DataFrame,
            partition_cols: List[str],
            data_layer: str,
            schema_name: str,
            table_name: str,
            format: str = "parquet",
            mode: str = "append",
        ):
            """
            Save DataFrame to S3 with partitioning.

            Args:
                df: DataFrame to save.
                partition_cols: List of partition columns.
                path: S3 path where the data should be saved.
                format: Data format ('parquet', 'csv', etc.)
                mode: Write mode ('append', 'overwrite', etc.)
            """
            # Extract bucket name from path
            path = self._get_s3_path(schema_name, data_layer, table_name)

            writer = df.write.format(format).mode(mode)
            if partition_cols:
                print(f"partition_cols: {partition_cols}")

                partition_values_map = {}
                for col in partition_cols:
                    values = [row[col] for row in df.select(col).distinct().collect()]
                    partition_values_map[col] = values
                    delete_partition_data(path, values)

                writer = writer.partitionBy(*partition_cols)
                print(f"Appended data to partition: {partition_values_map} \n")
            elif mode != "overwrite":
                delete_partition_data(path, None)

            ## TEMP
            path = path.replace("s3://", "s3a://")
            ##
            # Save to S3
            print(f" data will be {mode} to {path} \n")

            writer.save(path)

        # Start saving the DataFrame with partitioning
        save_with_partition(
            df=df,
            partition_cols=partition_cols,
            data_layer=data_layer,
            schema_name=schema_name,
            table_name=table_name,
            format=format,
            mode=mode,
        )

    def table_manager(
        self,
        spark: SparkSession,
        schema_name: str,
        table_name: str,
        batch_bdate: str,
        start_date: str,
        end_date: str,
        status: bool = 0,
        mode: str = "append",
        format: str = "parquet",
    ):
        table_name = table_name.split(" ")[0]
        # table_name = table_name.split(".")[-1]
        base_dict = {
            "schema_name": schema_name,
            "table_name": table_name,
            "batch_bdate": batch_bdate[:10],
            "batch_ts": batch_bdate,
            "start_date": start_date,
            "end_date": end_date,
            "status": status,
        }

        df = spark.createDataFrame([base_dict])
        df.write.format(format).mode(mode).partitionBy("batch_bdate").save(
            f"{BaseConfig.ETL_STATUS}"
        )

    def append_table(
        self,
        df: DataFrame,
        data_layer: str,
        schema_name: str,
        table_name: str,
        partition_cols: Optional[List[str]] = None,
        mode: str = "append",
        format: str = "parquet",
    ):
        """Append DataFrame to S3 without deleting existing data"""
        partition_cols = self._get_partition_cols(table_name, partition_cols)
        path = self._get_s3_path(schema_name, data_layer, table_name)

        writer = df.write.format(format).mode(mode)
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)

            partition_values = {
                col: [row[col] for row in df.select(col).distinct().collect()]
                for col in partition_cols
            }
            print(f"Appending data to partitions: {partition_values}")

        print(f"Appending data to {path}")
        writer.save(path)


# class BigQueryReader():
#     from google.oauth2 import service_account
#     from google.cloud import bigquery

#     def __init__(
#         self, spark: SparkSession, config: DBConfig, project_id, credentials_path
#     ):
#         self.project_id = project_id
#         self.creds = service_account.Credentials.from_service_account_file(credentials_path)

#     def read_query(self, query):
#         client = bigquery.Client(project=self.project_id, credentials=self.creds)

#         job = client.query(query)
#         df=  job.to_dataframe(create_bqstorage_client=True)

#         return df
