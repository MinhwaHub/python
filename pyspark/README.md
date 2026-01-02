# 🌿 PySpark Utils & Validators

AWS 환경에서 효율적인 PySpark ETL 작업을 위한 유틸리티 및 검증 모듈입니다.

## 📁 프로젝트 구조

```
pyspark/
├── utils/
│   ├── account_utils.py      # AWS Secrets Manager 연동
│   ├── date_utils.py         # 날짜 처리 유틸리티
│   ├── db_utils.py           # DB 연결 및 S3 핸들링
│   ├── decorators.py         # 실행 시간 측정 데코레이터
│   ├── glue_utils.py         # AWS Glue 크롤러/파티션 관리
│   ├── google_spread_sheet_utils.py  # Google Sheets 연동
│   ├── slack_utils.py        # Slack 알림
│   └── spark_utils.py        # PySpark 데이터 처리 함수
└── validators/
    ├── count_val.py          # 데이터 카운트 검증
    └── rules/
        └── dl_count_check.py # DL 카운트 체크 규칙
```

## 🛠 Utils 모듈

### `account_utils.py`
AWS Secrets Manager에서 비밀 정보를 안전하게 가져옵니다.
```python
from utils import get_secret
secret = get_secret("my-secret-name")
```

### `date_utils.py`
ETL 작업용 날짜 범위를 자동 계산합니다 (15시 기준 일자 변경).
```python
from utils import get_date
start_date, end_date = get_date()
```

### `db_utils.py`
데이터베이스 연결 및 S3 데이터 핸들링을 위한 클래스들을 제공합니다.
- `DBConfig`: DB 연결 설정
- `MySQLReader` / `PostgreSQLReader`: JDBC를 통한 DB 읽기 (시간 필터링, 타임존 변환 지원)
- `S3Handler`: S3 파티션 데이터 쓰기 및 삭제

```python
from utils import MySQLReader, DBConfig, S3Handler

# DB에서 데이터 읽기
reader = MySQLReader(spark, db_config)
df = reader.read_table("my_table", time_field="created_at", start_date="2025-01-01", end_date="2025-01-02")

# S3에 파티션별 저장
s3 = S3Handler()
s3.write_table(df, data_layer="dl", schema_name="my_service", table_name="my_table")
```

### `decorators.py`
함수 실행 시간을 측정하고 로깅합니다.
```python
from utils import timing_decorator

@timing_decorator
def my_etl_job():
    ...
```

### `glue_utils.py`
AWS Glue 크롤러 생성/실행 및 테이블 파티션 복구를 자동화합니다.
```python
from utils import repair_glue_partitions, create_crawler_and_start

# 파티션 복구 (MSCK REPAIR TABLE)
repair_glue_partitions(spark, "my_schema", "dl", "my_table")
```

### `google_spread_sheet_utils.py`
Google Sheets와 Spark DataFrame 간 데이터를 읽고 쓸 수 있습니다.
```python
from utils import GoogleSheetsManager

gs = GoogleSheetsManager()
gs.append_df_to_sheet("Sheet Name", "Worksheet", df, anchor_a1="B1")
```

### `slack_utils.py`
ETL 결과를 Slack 채널로 알림합니다.
```python
from utils import SlackMessenger

slack = SlackMessenger()
slack.send_slack(text="ETL 완료!", color="#36a64f")
```

### `spark_utils.py`
PySpark 데이터 처리를 위한 다양한 유틸리티 함수들:
- `filter_by_time()` / `filter_by_timezone()`: 시간/타임존 기반 필터링
- `union_dataframe()`: 여러 DataFrame 병합
- `write_to_s3()`: S3 저장 + Glue 파티션 복구 + 상태 관리
- `run_pipeline()`: 파이프라인 실행 및 재시작 관리 (S3 로그 기반)
- `hex_to_decimal()`, `decimal_wei_to_eth_single()`: 블록체인 데이터 변환

## ✅ Validators 모듈

### `count_val.py`
DB, S3, Glue Catalog 간 데이터 정합성을 검증합니다.
```python
from validators import CountValidator

validator = CountValidator(spark, config)
result = validator.validate_count()
# {'db_count': 1000, 's3_count': 1000, 'catalog_count': 1000}
```

### `rules/dl_count_check.py`
DL(Data Lake) 테이블의 카운트 검증을 실행하고 Slack으로 결과를 전송합니다.

---

## 🚀 주요 기능

| 기능 | 설명 |
|------|------|
| **DB → S3 ETL** | MySQL/PostgreSQL에서 S3로 자동 파티셔닝 저장 |
| **타임존 처리** | UTC/KST 자동 변환 및 파티션 생성 |
| **파이프라인 관리** | S3 로그 기반 재시작/복구 지원 |
| **데이터 검증** | DB-S3-Catalog 카운트 정합성 체크 |
| **알림** | Slack을 통한 ETL 결과 알림 |

## 📌 사용 환경
- AWS EMR / Glue
- PySpark 3.x
- Python 3.8+

