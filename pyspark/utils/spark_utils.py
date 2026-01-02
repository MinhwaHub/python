from pyspark.sql.functions import *
from pyspark.sql import DataFrame, SparkSession
from functools import reduce
from .glue_utils import repair_glue_partitions
from datetime import datetime
from .date_utils import get_date
from .db_utils import S3Handler
from .slack_utils import SlackMessenger
from pyspark.sql.types import DateType, StructType, StructField, StringType, DecimalType
import boto3
import logging
from decimal import Decimal, getcontext
from datetime import timedelta


def filter_by_time(
    sdf: DataFrame, start_date: str, end_date: str, timefield: str = "dt_utc"
) -> DataFrame:
    """Filter DataFrame by single time field"""
    return sdf.filter(
        (col(timefield) >= start_date) & (col(timefield) < end_date)
    ).withColumn(timefield, col(timefield).cast(DateType()))


def filter_by_time_end(sdf: DataFrame, end_date: str, timefield: str = "dt_utc"):
    """Filter DataFrame by single time field"""
    return sdf.filter((col(timefield) < end_date)).withColumn(
        timefield, col(timefield).cast(DateType())
    )


def filter_by_timezone(
    sdf: DataFrame, timezone: str, start_date: str, end_date: str
) -> DataFrame:
    """Filter DataFrame by timezone with start and end date"""
    other_timezone = "dt_kst" if timezone == "utc" else "dt_utc"
    return (
        sdf.filter(
            (col(f"dt_{timezone}") >= start_date) & (col(f"dt_{timezone}") < end_date)
        )
        .withColumn("timezone_type", lit(f"{timezone}"))
        .withColumnRenamed(f"dt_{timezone}", "bdate")
        .withColumn("bdate", col("bdate").cast(DateType()))
        .drop(other_timezone)
    )


def filter_by_timezone_end(sdf: DataFrame, timezone: str, end_date: str) -> DataFrame:
    """Filter DataFrame by timezone with only end date"""
    other_timezone = "dt_kst" if timezone == "utc" else "dt_utc"
    return (
        sdf.filter(col(f"dt_{timezone}") < end_date)
        .withColumn("timezone_type", lit(f"{timezone}"))
        .withColumnRenamed(f"dt_{timezone}", "bdate")
        .withColumn("bdate", col("bdate").cast(DateType()))
        .drop(other_timezone)
    )


def union_dataframe(*dfs: DataFrame) -> DataFrame:
    valid_dfs = [df for df in dfs if isinstance(df, DataFrame)]

    if not valid_dfs:
        print("No valid DataFrames to union.")
        return None

    if len(valid_dfs) == 1:
        return valid_dfs[0]

    return reduce(lambda df1, df2: df1.unionByName(df2), valid_dfs)


def get_job_info(file_name: str) -> dict:
    """Get job information from file name and dates"""
    data_layer = file_name.split("_")[0]
    table_name = file_name.split(f"{data_layer}_")[1].split(".py")[0]
    start_date, end_date = get_date()
    batch_bdate = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    return {
        "data_layer": data_layer,
        "table_name": table_name,
        "start_date": start_date,
        "end_date": end_date,
        "batch_bdate": batch_bdate,
    }


def write_to_s3(
    spark: SparkSession,
    df: DataFrame,
    job_info: dict,
    partition_cols: list = None,
    mode: str = "append",
) -> None:
    """Write DataFrame to S3 and manage table metadata"""
    s3_writer = S3Handler()
    try:
        if df.count() > 0:
            print(f">>> df rows: {df.count()}")
            s3_writer.write_table(
                df=df,
                data_layer=job_info["data_layer"],
                schema_name=job_info["schema_name"],
                table_name=job_info["table_name"],
                partition_cols=partition_cols,
                mode=mode,
            )
            print(f">>> S3 write SUCCESS \n")

            repair_glue_partitions(
                spark,
                job_info["schema_name"],
                job_info["data_layer"],
                job_info["table_name"],
            )

        s3_writer.table_manager(
            spark=spark,
            schema_name=job_info["schema_name"],
            table_name=job_info["table_name"],
            batch_bdate=job_info["batch_bdate"],
            start_date=job_info["start_date"],
            end_date=job_info["end_date"],
            status=1,
        )
        print(f">>> Table Manager SUCCESS \n")

    except Exception as e:
        print(f">>> S3 write FAILED: {e}")
        s3_writer.table_manager(
            spark=spark,
            schema_name=job_info["schema_name"],
            table_name=job_info["table_name"],
            batch_bdate=job_info["batch_bdate"],
            start_date=job_info["start_date"],
            end_date=job_info["end_date"],
            status=0,
        )
        print(f">>> Table Manager SUCCESS \n")
        raise Exception("fail")


def _get_log_from_s3(S3_BUCKET: str, S3_PATH: str) -> str:
    s3_client = boto3.client("s3")
    try:
        response = s3_client.get_object(Bucket=S3_BUCKET, Key=S3_PATH)
        return response["Body"].read().decode("utf-8")
    except:
        return ""


def _append_log_to_s3(s3_client, bucket: str, key: str, content: str) -> None:
    """S3에 로그 내용을 업데이트합니다."""
    try:
        s3_client.put_object(Bucket=bucket, Key=key, Body=content.encode("utf-8"))
    except Exception as e:
        print(f"Warning: Failed to update log to S3: {str(e)}")


def run_pipeline(
    spark: SparkSession,
    STEPS: list,
    S3_BUCKET: str,
    S3_PATH: str,
    pipeline_name: str = "Pipeline",
    restart_steps: list = None,
) -> None:
    """
    데이터 파이프라인을 순차적으로 실행하고, 장애 발생 시 재실행을 위해 진행 상황을 S3에 저장합니다.

    Args:
        spark: SparkSession 객체
        STEPS: (step_name, step_function) 튜플의 리스트
        S3_BUCKET: 로그를 저장할 S3 버킷
        S3_PATH: 로그 파일의 S3 경로
        pipeline_name: 파이프라인 이름 (슬랙 알림에 사용)
        restart_steps: 이 리스트에 포함된 스텝이 실패하면 처음부터 재시작 (예: ["dl_count_check"])
    """
    if restart_steps is None:
        restart_steps = []

    s3_client = boto3.client("s3")
    slack = SlackMessenger()

    current_datetime = datetime.now() + timedelta(hours=9)
    run_id = current_datetime.strftime("%Y%m%d_%H%M%S")
    current_date = current_datetime.strftime("%Y%m%d")

    # S3에서 이전 로그 가져오기
    log_content = _get_log_from_s3(S3_BUCKET, S3_PATH)

    last_step = None
    last_status = None
    last_run_date = None

    # 가장 최근 실행 결과 찾기 (역순으로 검색)
    if log_content:
        for line in reversed(log_content.split("\n")):
            # run_id 추출 (형식: [YYYYMMDD_HHMMSS])
            if "[" in line and "]" in line and " - " in line:
                try:
                    run_id_in_line = line.split("[")[2].split("]")[0]
                    if len(run_id_in_line) >= 8:
                        last_run_date = run_id_in_line[:8]  # YYYYMMDD
                except:
                    pass

            if " - Completed: " in line or " - Failed: " in line:
                for step_name, _ in STEPS:
                    if f" - Completed: {step_name}" in line:
                        last_step = step_name
                        last_status = "Completed"
                        break
                    elif f" - Failed: {step_name}" in line:
                        last_step = step_name
                        last_status = "Failed"
                        break
                if last_step:
                    break

    # 실행 시작 지점 결정
    steps_to_run = STEPS

    # 날짜가 다르면 무조건 처음부터 시작
    if last_run_date and last_run_date != current_date:
        print(
            f"[{run_id}] Previous run date({last_run_date}) differs from current date({current_date}). Starting fresh."
        )

        # 전날이 미완료 상태면 슬랙 경고 알림
        if last_status == "Failed" or (last_step and last_step != STEPS[-1][0]):
            warning_msg = f"Previous date({last_run_date}) pipeline incomplete!\nLast status: {last_step} - {last_status}"
            slack.send_slack(
                text=warning_msg,
                color="#FFA500",  # orange
                alert_text=f"*[{pipeline_name}]* Previous day incomplete",
            )
            print(
                f"[{run_id}] Slack warning sent: Previous date({last_run_date}) incomplete"
            )

        steps_to_run = STEPS
    elif last_step:
        if last_step == STEPS[-1][0] and last_status == "Completed":
            # Last step completed successfully, start fresh
            print(f"[{run_id}] Previous run completed. Starting fresh.")
            steps_to_run = STEPS
        else:
            # 중간에 실패했거나 중단된 경우 해당 스텝부터 재실행
            for i, (step_name, _) in enumerate(STEPS):
                if step_name == last_step:
                    if last_status == "Failed":
                        # 특정 스텝(restart_steps)이 실패한 경우 처음부터 재시작
                        if last_step in restart_steps:
                            steps_to_run = STEPS
                            print(
                                f"[{run_id}] Step '{last_step}' failed. Restarting from beginning. (restart_step)"
                            )
                        else:
                            # 일반 스텝 실패: 실패한 스텝부터 재실행
                            steps_to_run = STEPS[i:]
                            print(
                                f"[{run_id}] Step '{last_step}' failed. Resuming from this step."
                            )
                    else:
                        # 완료된 스텝의 다음부터 실행
                        steps_to_run = STEPS[i + 1 :]
                        print(
                            f"[{run_id}] Step '{last_step}' completed. Resuming from next step."
                        )
                    break
    else:
        print(f"[{run_id}] No previous run found. Starting fresh.")

    # 새로운 실행 시작 로그 추가
    log_message = f"\n{'='*80}\n[{run_id}] Pipeline Start - Total {len(steps_to_run)} steps\n{'='*80}\n"
    _append_log_to_s3(s3_client, S3_BUCKET, S3_PATH, log_content + log_message)

    # 각 스텝 실행
    for step_name, step_func in steps_to_run:
        try:
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            print(f"[{run_id}] Starting: {step_name}")

            # 시작 로그
            start_log = f"[{timestamp}] [{run_id}] - Starting: {step_name}\n"
            current_log = _get_log_from_s3(S3_BUCKET, S3_PATH)
            _append_log_to_s3(s3_client, S3_BUCKET, S3_PATH, current_log + start_log)

            # 스텝 실행
            step_func(spark)

            # 완료 로그
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            complete_log = f"[{timestamp}] [{run_id}] - Completed: {step_name}\n"
            current_log = _get_log_from_s3(S3_BUCKET, S3_PATH)
            _append_log_to_s3(s3_client, S3_BUCKET, S3_PATH, current_log + complete_log)

            print(f"[{run_id}] Completed: {step_name}")

        except Exception as e:
            timestamp = (datetime.now() + timedelta(hours=9)).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            error_msg = (
                f"[{timestamp}] [{run_id}] - Failed: {step_name} - Error: {str(e)}\n"
            )

            # 실패 로그 저장
            current_log = _get_log_from_s3(S3_BUCKET, S3_PATH)
            _append_log_to_s3(s3_client, S3_BUCKET, S3_PATH, current_log + error_msg)

            # 실패 슬랙 알림
            fail_msg = (
                f"*step:* {step_name}\n*time:* {timestamp}\n*error log:* {str(e)[:200]}"
            )
            slack.send_slack(
                text=fail_msg,
                color="#FF0000",  # 빨간색
                alert_text=f"*[{pipeline_name}]*",
            )

            print(f"[{run_id}] Failed: {step_name}")
            raise

    # 전체 파이프라인 완료 로그
    timestamp = (datetime.now() + timedelta(hours=9)).strftime("%Y-%m-%d %H:%M:%S")
    final_log = (
        f"[{timestamp}] [{run_id}] - Pipeline Completed Successfully\n{'='*80}\n"
    )
    current_log = _get_log_from_s3(S3_BUCKET, S3_PATH)
    _append_log_to_s3(s3_client, S3_BUCKET, S3_PATH, current_log + final_log)

    print(f"[{run_id}] Pipeline Completed Successfully")


def compare_bdate_df(
    spark, df1: DataFrame, df2: DataFrame, df1_col: str, df2_col: str
) -> bool:
    df1_max = spark.table(df1).agg(max(df1_col).alias("max_date")).collect()[0][0]
    df2_max = spark.table(df2).agg(max(df2_col).alias("max_date")).collect()[0][0]

    return df1_max == df2_max


def create_date_range(
    spark, start_date: str, end_date: str, column_name: str = "bdate"
) -> DataFrame:
    timezone_df = spark.createDataFrame(
        data=[("utc",), ("kst",)],
        schema=StructType([StructField("timezone_type", StringType(), True)]),
    )

    return spark.sql(
        f"SELECT explode(sequence(to_date('{start_date}'), date_sub(to_date('{end_date}'), 1), interval 1 day)) as {column_name}"
    ).crossJoin(timezone_df)


def create_month_range(
    spark, start_date: str, end_date: str, column_name: str = "bdate_m"
) -> DataFrame:
    """
    Create a DataFrame with monthly date ranges in yyyy-mm-01 format (end_date exclusive)

    Args:
        spark: SparkSession
        start_date: Start date in 'yyyy-mm-dd' format (inclusive)
        end_date: End date in 'yyyy-mm-dd' format (exclusive)
        column_name: Name of the date column (default: 'bdate_m')

    Returns:
        DataFrame with monthly dates and timezone columns
    """
    timezone_df = spark.createDataFrame(
        data=[("utc",), ("kst",)],
        schema=StructType([StructField("timezone_type", StringType(), True)]),
    )

    return (
        spark.sql(
            f"""
        SELECT explode(
            sequence(
                date_trunc('month', to_date('{start_date}')),
                date_trunc('month',date_sub(to_date('{end_date}'), 1)),
                interval 1 month
            )
        ) as {column_name}
    """
        )
        .withColumn(column_name, col(column_name).cast(DateType()))
        .crossJoin(timezone_df)
    )


def hex_to_decimal(hex_value, precision=20):
    """
    16진수를 10진수로 정밀도 손실 없이 변환
    hex_value: '0x...' 형태의 16진수 문자열 또는 '...' 형태
    precision: 소수점 자릿수 (기본 20자리)
    """
    if hex_value is None:
        return None

    getcontext().prec = 50  # 정밀도 증가

    # 문자열로 변환
    hex_str = str(hex_value).strip()

    # '0x' 접두사 제거
    if hex_str.startswith("0x") or hex_str.startswith("0X"):
        hex_str = hex_str[2:]

    # 16진수를 10진수로 변환
    decimal_value = int(hex_str, 16)

    # Decimal로 변환하여 정확한 표현
    result = Decimal(decimal_value)

    # precision이 0이면 정수로 반환, 아니면 소수점 형태로 반환
    if precision == 0:
        return str(result)
    else:
        return f"{result:.{precision}f}"


def high_precision_decimal(value, precision=20):
    """
    고정밀도 decimal 변환 - 항상 20자리까지 표시
    precision: 소수점 자릿수 (기본 20자리)
    """
    if value is None:
        return None
    # Decimal을 사용하여 정확한 20자리 표시 - STRING으로 반환

    getcontext().prec = 50  # 정밀도 증가

    decimal_value = Decimal(str(value))
    formatted = f"{decimal_value:.20f}"
    return formatted  # float 대신 string 반환


def decimal_multiply_divide(value, multiply, divide):
    """
    Decimal을 사용한 정확한 곱셈/나눗셈
    """
    if value is None:
        return None

    getcontext().prec = 50  # 정밀도 증가

    decimal_value = Decimal(str(value))
    result = decimal_value * multiply / divide
    return f"{result:.20f}"


def decimal_add_three(a, b, c):
    """
    Decimal을 사용한 정확한 3개 값 덧셈
    """
    if a is None and b is None and c is None:
        return None

    getcontext().prec = 50  # 정밀도 증가

    # None 값들을 0으로 처리
    a = a if a is not None else 0
    b = b if b is not None else 0
    c = c if c is not None else 0

    decimal_a = Decimal(str(a))
    decimal_b = Decimal(str(b))
    decimal_c = Decimal(str(c))
    result = decimal_a + decimal_b + decimal_c
    return f"{result:.20f}"


def decimal_add_wei_to_eth(wei_a, wei_b, wei_c):
    """
    wei 값들을 eth로 변환 후 정확한 덧셈
    """
    if wei_a is None and wei_b is None and wei_c is None:
        return None

    getcontext().prec = 50  # 정밀도 증가

    # None 값들을 0으로 처리
    wei_a = wei_a if wei_a is not None else 0
    wei_b = wei_b if wei_b is not None else 0
    wei_c = wei_c if wei_c is not None else 0

    # wei를 eth로 변환 - 더 정확한 계산
    eth_a = Decimal(str(wei_a)) / Decimal("1000000000000000000")
    eth_b = Decimal(str(wei_b)) / Decimal("1000000000000000000")
    eth_c = Decimal(str(wei_c)) / Decimal("1000000000000000000")

    result = eth_a + eth_b + eth_c
    return f"{result:.20f}"


def decimal_wei_to_eth_single(wei_value):
    """
    단일 wei 값을 eth로 정확한 변환
    """
    if wei_value is None:
        return None
    getcontext().prec = 50

    wei_decimal = Decimal(str(wei_value))
    eth_decimal = wei_decimal / Decimal("1000000000000000000")
    return f"{eth_decimal:.20f}"
