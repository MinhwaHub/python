import boto3
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import time
from utils import SlackMessenger

aws_account_id = "182399705855"
aws_region = "ap-northeast-2"
session = boto3.Session(region_name=aws_region)

qs_client = session.client("quicksight")

datasets = qs_client.list_data_sets(AwsAccountId=aws_account_id)["DataSetSummaries"]
spice_datasets = [
    d for d in datasets if d["ImportMode"] == "SPICE" and d["Name"].startswith("bi_")
]
custom_datasets = [
    d
    for d in datasets
    if d["ImportMode"] == "SPICE" and not d["Name"].startswith("bi_")
]


def quicksight_refresh_dataset():
    def refresh_dataset(dataset):
        dataset_id = dataset["DataSetId"]
        name = dataset["Name"]
        ingestion_id = f"manual-refresh-{uuid.uuid4()}"

        print(f" {name} 시작 (ID: {dataset_id})")

        qs_client.create_ingestion(
            AwsAccountId=aws_account_id, DataSetId=dataset_id, IngestionId=ingestion_id
        )

        while True:
            status = qs_client.describe_ingestion(
                AwsAccountId=aws_account_id,
                DataSetId=dataset_id,
                IngestionId=ingestion_id,
            )["Ingestion"]["IngestionStatus"]

            if status in ["COMPLETED", "FAILED", "CANCELLED"]:
                print(f"(O) {name}: {status}")
                return (dataset_id, status)
            time.sleep(10)

    print("멀티스레드로 리프레시 시작!\n")

    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(refresh_dataset, d) for d in spice_datasets]

        for future in as_completed(futures):
            dataset_id, result = future.result()

    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(refresh_dataset, d) for d in custom_datasets]

        for future in as_completed(futures):
            dataset_id, result = future.result()

    messenger = SlackMessenger()
    messenger.send_slack(text=" *FINISH REFRESH QUICKIGHT DATASET*", color="#36a64f")
