import time
import boto3
from pyspark.sql import SparkSession
from base import BaseConfig
from datetime import datetime
from botocore.config import Config
import random
from botocore.exceptions import ClientError

bucket_name = BaseConfig.S3_BUCKET
glue_role = BaseConfig.GLUE_ROLE


def get_s3_subfolders(s3, bucket: str, prefix: str) -> list:
    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, Delimiter="/")
    return [obj["Prefix"].split("/")[-2] for obj in response.get("CommonPrefixes", [])]


# service 리스트 가져오기
def get_service_list(s3) -> list:
    service_list = get_s3_subfolders(s3, bucket_name, "results/")

    return service_list


def get_crawler_state(glue, crawler_name: str, status: str = None) -> str:
    if status == "last":
        try:
            response = glue.get_crawler(Name=crawler_name)
            last_run_status = (
                response.get("Crawler", {})
                .get("LastCrawl", {})
                .get("Status", "UNKNOWN")
            )
            return last_run_status
        except glue.exceptions.EntityNotFoundException:
            return "NOT_FOUND"
    else:
        try:
            response = glue.get_crawler(Name=crawler_name)
            return response.get("Crawler", {}).get("State", "UNKNOWN")
        except glue.exceptions.EntityNotFoundException:
            return "NOT_FOUND"


def create_database(glue, service_name: str) -> bool:
    """create database if not exists"""
    try:
        glue.get_database(Name=service_name)
        # print(f"Database '{service_name}' already exists. \n")
        return False
    except glue.exceptions.EntityNotFoundException:
        database_input = {"Name": service_name}

        glue.create_database(DatabaseInput=database_input)

        print(f"Database '{service_name}' created successfully. \n")


def create_crawler_if_not_exists(
    glue,
    crawler_name: str,
    s3_path: str,
    database_name: str,
    role: str,
    existing_crawlers: list = [],
) -> bool:
    """create crawler if not exists"""
    if crawler_name in existing_crawlers:
        print(f"Crawler '{crawler_name}' already exists. SKIP! \n")
        return False
    else:
        try:
            glue.create_crawler(
                Name=crawler_name,
                Role=role,
                DatabaseName=database_name,
                Targets={"S3Targets": [{"Path": s3_path}]},
                SchemaChangePolicy={
                    "UpdateBehavior": "UPDATE_IN_DATABASE",
                    "DeleteBehavior": "DEPRECATE_IN_DATABASE",
                },
            )
            print(
                f"Crawler '{crawler_name}' successfully created! (S3 path: {s3_path}) \n"
            )
            time.sleep(5)
            crawler_status = get_crawler_state(glue, crawler_name)
            while crawler_status != "READY":
                print("wait 5 seconds ...")
                time.sleep(5)
                crawler_status = get_crawler_state(glue, crawler_name)

            return True
        except:
            pass


def create_crawler(glue, s3, existing_crawlers: list) -> None:
    # table case - 서비스별 테이블에 대한 전체 크롤러 생성
    service_list = get_service_list(s3)
    for service in service_list:
        create_database(glue, service)
        response = s3.list_objects_v2(
            Bucket=bucket_name, Prefix=f"results/{service}/", Delimiter="/"
        )
        middle_dirs = [
            obj["Prefix"].split("/")[-2] for obj in response.get("CommonPrefixes", [])
        ]
        for mid in middle_dirs:
            table_list = get_s3_subfolders(s3, bucket_name, f"results/{service}/{mid}/")
            for table in table_list:
                crawler_name = f"crawler_{service}_{table}"
                s3_path = f"s3://{bucket_name}/results/{service}/{mid}/{table}/"
                create_crawler_if_not_exists(
                    glue, crawler_name, s3_path, service, glue_role, existing_crawlers
                )

    # etl-batch-status에 대한 크롤러 생성
    crawler_name = "crawler_etl_batch_status"
    # Check if the crawler already exists before trying to create it
    if crawler_name not in existing_crawlers:
        s3_path = f"s3://{bucket_name}/etl-batch-status/"
        create_crawler_if_not_exists(
            glue,
            crawler_name,
            s3_path,
            "table_monitoring",
            glue_role,
            existing_crawlers,
        )


# 크롤러 생성
def create_crawler_and_start(
    spark, schema: str, data_layer: str, table_name: str
) -> None:
    try:
        print("Call glue client...")
        glue = boto3.client(
            "glue",
            region_name="ap-northeast-2",
            config=Config(
                retries={
                    "max_attempts": 10,  # 기본은 4
                    "mode": "adaptive",  # 또는 'standard'
                }
            ),
        )

        def get_all_glue_crawlers():  # 모든 크롤러 확인
            crawlers = []

            # 최초 호출
            response = glue.list_crawlers(MaxResults=100)
            crawlers.extend(response.get("CrawlerNames", []))

            # NextToken 반복 처리
            while "NextToken" in response:
                response = glue.list_crawlers(
                    MaxResults=100, NextToken=response["NextToken"]
                )
                crawlers.extend(response.get("CrawlerNames", []))

            return crawlers

        def get_crawler_exists(glue, name: str) -> bool:  # 특정 크롤러가 있는지 확인
            delay = 1.0
            for _ in range(6):
                try:
                    glue.get_crawler(Name=name)
                    return True
                except glue.exceptions.EntityNotFoundException:
                    return False
                except ClientError as e:
                    code = e.response.get("Error", {}).get("Code")
                    if code in (
                        "ThrottlingException",
                        "Throttling",
                        "TooManyRequestsException",
                    ):
                        time.sleep(delay + random.uniform(0, delay / 2))
                        delay = min(delay * 2, 30)
                        continue
                    raise
            # 마지막 재시도 후에도 계속 Throttling이면 실패 처리
            raise

        # AWS 클라이언트 설정
        print("Call s3 client...")
        s3 = boto3.client("s3")

        crawler_name = f"crawler_{schema}_{data_layer}_{table_name}"
        print(f"[{datetime.now()}] calling list_crawlers()...")
        # existing_crawlers = get_all_glue_crawlers()

        # if crawler_name in existing_crawlers:
        #     spark.sql(f"REFRESH TABLE {schema}.{data_layer}_{table_name}")
        #     print(f"REFRESH TABLE {schema}.{data_layer}_{table_name}")
        #     print(f"Crawler '{crawler_name}' already exists. SKIP! \n")
        #     return
        if get_crawler_exists(glue, crawler_name):
            spark.sql(f"REFRESH TABLE {schema}.{data_layer}_{table_name}")
            print(f"REFRESH TABLE {schema}.{data_layer}_{table_name}")
            print(f"Crawler '{crawler_name}' already exists. SKIP! \n")
        else:
            # if crawler_name not in existing_crawlers:
            print(f"Crawler '{crawler_name}' not exists. CREATING... \n")
            # 크롤러 생성
            s3_path = f"s3://{bucket_name}/results/{schema}/{data_layer}/{data_layer}_{table_name}/"
            create_crawler_if_not_exists(
                glue, crawler_name, s3_path, schema, glue_role, []
            )

        glue.start_crawler(Name=crawler_name)
        print(f"crawler_name: {crawler_name} STARTED")
        # 크롤러 상태 확인
        crawler_status = get_crawler_state(glue, crawler_name)
        print(f"crawler_status: {crawler_status}")

        while crawler_status != "READY":
            print("wait 5 seconds ...")
            time.sleep(5)
            crawler_status = get_crawler_state(glue, crawler_name)

        print(f"Crawler '{crawler_name}' RUN SUCCESS \n")

    except Exception as e:
        print(f"Error: {str(e)}")
        raise e


def repair_glue_partitions(
    spark: SparkSession,
    schema: str,
    data_layer: str,
    table_name: str,
    partition_cols: list = None,
) -> None:
    """Repair Glue catalog partitions for the specified table

    Args:
        partition_cols: 파티션 컬럼 리스트.
            - None: 기존 동작 (MSCK 시도 후 실패시 크롤러)
            - []: 파티션 없음 (REFRESH TABLE만 수행)
            - ['col1', ...]: 파티션 있음 (MSCK REPAIR TABLE 수행)
    """
    try:
        table_name = table_name.split(" ")[0] if " " in table_name else table_name
        full_table_name = f"{schema}.{data_layer}_{table_name.replace('.', '_')}"
        print(">> \n")

        # partition_cols가 명시적으로 빈 리스트인 경우 (파티션 없는 테이블)
        if partition_cols is not None and len(partition_cols) == 0:
            print(f"REFRESH TABLE {full_table_name}")
            spark.sql(f"REFRESH TABLE {full_table_name}")
            print(f">>> Refresh Table '{full_table_name}' SUCCESS \n")
        else:
            # 파티션이 있거나 partition_cols가 None인 경우 (기존 동작)
            print(f"MSCK REPAIR TABLE {full_table_name}")
            spark.sql(f"MSCK REPAIR TABLE {full_table_name}")
            print(f">>> Repair Glue Partition '{full_table_name}' SUCCESS \n")

    except Exception as e:
        print(f">>> Repair/Refresh FAILED: {e}, \n")
        create_crawler_and_start(spark, schema, data_layer, table_name)
