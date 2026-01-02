import json
import boto3
import urllib.request
import os
import logging
import base64
import gzip
from datetime import datetime, timedelta
from layer.slack_sdk import WebClient

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Initialize CloudWatch Logs client
logs_client = boto3.client("logs")

# Environment variables
SLACK_BOT_TOKEN = os.environ["SLACK_BOT_TOKEN"]
SLACK_CHANNEL = os.environ["SLACK_CHANNEL"]
SLACK_CHANNEL_DE_USER = os.environ.get(
    "SLACK_CHANNEL_DE_USER", SLACK_CHANNEL
)  # de_user용 별도 채널
SLOW_QUERY_THRESHOLD = float(os.environ.get("SLOW_QUERY_THRESHOLD", "1.0"))

# Initialize Slack client
slack_client = WebClient(token=SLACK_BOT_TOKEN)


def parse_cloudwatch_logs_event(event):
    """
    CloudWatch Logs 구독 필터 event를 파싱
    """
    # event data는 base64로 인코딩되고 gzip으로 압축되어 있음
    compressed_payload = base64.b64decode(event["awslogs"]["data"])
    uncompressed_payload = gzip.decompress(compressed_payload)
    log_data = json.loads(uncompressed_payload)
    # print("****",log_data)

    return log_data


def is_slow_query(message):
    """
    메시지가 슬로우 쿼리인지 확인
    """
    # Query_time이 포함되어 있는지 확인
    if "Query_time" not in message:
        return False

    # Query_time 값 추출 (예: "# Query_time: 1.234567")
    try:
        # Query_time: 숫자 형태를 찾음
        import re

        match = re.search(r"Query_time:\s*([\d.]+)", message)
        if match:
            query_time = float(match.group(1))
            return query_time >= SLOW_QUERY_THRESHOLD
    except:
        pass

    # Query_time이 있으면 일단 슬로우 쿼리로 간주
    return True


def extract_slow_queries(log_data):
    """
    로그 데이터에서 슬로우 쿼리 추출
    일반 쿼리와 de_user 쿼리를 분리해서 반환
    """
    slow_queries = []
    de_user_queries = []

    log_group = log_data.get("logGroup", "Unknown")
    log_stream = log_data.get("logStream", "Unknown")
    log_events = log_data.get("logEvents", [])

    logger.info(f"Processing {len(log_events)} log events from {log_group}")

    for event in log_events:
        message = event.get("message", "")
        timestamp = event.get("timestamp", 0)

        # 슬로우 쿼리인지 확인
        if is_slow_query(message):
            query_data = {
                "log_group": log_group,
                "log_stream": log_stream,
                "message": message,
                "timestamp": timestamp,
            }

            # de_user가 포함된 쿼리는 별도로 분리
            if "de_user" in message:
                de_user_queries.append(query_data)
                logger.debug(f"Found de_user slow query")
            else:
                slow_queries.append(query_data)

    return slow_queries, de_user_queries


def lambda_handler(event, context):
    """
    AWS Lambda function that detects slow queries from CloudWatch Logs trigger and sends alerts to Slack.
    CloudWatch Logs 구독 필터로부터 직접 트리거됨
    """
    try:
        logger.info("Lambda triggered by CloudWatch Logs")
        logger.info(f"Event: {json.dumps(event)}")

        # CloudWatch Logs event 파싱
        log_data = parse_cloudwatch_logs_event(event)

        log_group = log_data.get("logGroup", "Unknown")
        logger.info(f"Processing logs from: {log_group}")

        # 슬로우 쿼리 추출 (일반 쿼리와 de_user 쿼리 분리)
        slow_queries, de_user_queries = extract_slow_queries(log_data)

        # 슬로우 쿼리가 없으면 종료
        if not slow_queries and not de_user_queries:
            logger.info("No slow queries detected.")
            return {"statusCode": 200, "body": json.dumps("No slow queries found.")}

        logger.info(
            f"Found {len(slow_queries)} slow queries and {len(de_user_queries)} de_user queries"
        )

        # 일반 슬로우 쿼리를 기본 채널로 전송
        if slow_queries:
            send_to_slack_realtime(slow_queries, SLACK_CHANNEL)

        # de_user 쿼리를 별도 채널로 전송
        if de_user_queries:
            send_to_slack_realtime(de_user_queries, SLACK_CHANNEL_DE_USER)

        return {
            "statusCode": 200,
            "body": json.dumps(
                f"Found {len(slow_queries)} slow queries and {len(de_user_queries)} de_user queries. Alerts sent to Slack."
            ),
        }

    except Exception as e:
        logger.error(f"Error: {str(e)}", exc_info=True)
        return {"statusCode": 500, "body": json.dumps(f"Error: {str(e)}")}


def send_to_slack_realtime(slow_queries, channel=None):
    """
    실시간으로 감지된 슬로우 쿼리를 Slack으로 전송 (CloudWatch Logs 트리거용)
    """
    if channel is None:
        channel = SLACK_CHANNEL

    count = len(slow_queries)
    log_group = slow_queries[0]["log_group"] if slow_queries else "Unknown"

    # 헤더 메시지
    message_blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f"⚠️ Slow Database Queries Detected ({count})",
                "emoji": True,
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Log Group:* {log_group}\n*Detected at:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n*Detection Mode:* Real-time (CloudWatch Logs Trigger)",
            },
        },
        {"type": "divider"},
    ]

    # 각 슬로우 쿼리 추가
    for i, query in enumerate(slow_queries):
        message = query["message"]
        timestamp = query["timestamp"]
        log_stream = query["log_stream"]

        # Truncate message if too long
        if len(message) > 800:
            message = message[:800] + "... (truncated)"

        # Format timestamp
        try:
            ts = datetime.fromtimestamp(timestamp / 1000)
            formatted_time = ts.strftime("%Y-%m-%d %H:%M:%S")
            kst_time = (ts + timedelta(hours=9)).strftime("%Y-%m-%d %H:%M:%S")
        except:
            formatted_time = str(timestamp)
            kst_time = str(timestamp)

        # Add this slow query to the message
        message_blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Query {i+1}:*\n*Time (UTC):* {formatted_time}\n*Time (KST):* {kst_time}\n*LogStream:* {log_stream}\n```{message}```",
                },
            }
        )

        # Add a divider after each message except the last one
        if i < len(slow_queries) - 1:
            message_blocks.append({"type": "divider"})

    # Add a link to CloudWatch console
    region = os.environ.get("AWS_REGION", "ap-northeast-2")
    console_url = f"https://console.aws.amazon.com/cloudwatch/home?region={region}#logsV2:log-groups/log-group/{log_group}"

    message_blocks.append(
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"<{console_url}|View in CloudWatch Console>",
            },
        }
    )

    try:
        # Send the message to Slack
        response = slack_client.chat_postMessage(channel=channel, blocks=message_blocks)
        logger.info(f"Message sent to Slack channel {channel}: {response}")
        return response
    except Exception as e:
        logger.error(f"Error sending to Slack: {str(e)}")
        raise e


def send_to_slack(results, count, log_group_name, start_time, end_time):
    """
    Format and send slow query results to Slack using the Slack Bot token.
    """
    # Format the slow query results for Slack
    message_blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f"⚠️ Slow Database Queries Detected ({count})",
                "emoji": True,
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Log Group:* {log_group_name}\n*Detected at:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n*Time Range(UTC):* {start_time} ~ {end_time}\n*Time Range(KST):* {start_time+timedelta(hours=9)} ~ {end_time+timedelta(hours=9)}",
            },
        },
        {"type": "divider"},
    ]

    # Add each slow query as a section
    for i, result in enumerate(results):
        # Extract fields from the result
        message = next(
            (field["value"] for field in result if field["field"] == "@message"),
            "No message",
        )
        timestamp = next(
            (field["value"] for field in result if field["field"] == "@timestamp"),
            "No timestamp",
        )
        logstream = next(
            (field["value"] for field in result if field["field"] == "@logStream"),
            "No logstream",
        )

        # Truncate message if too long
        if len(message) > 800:
            message = message[:800] + "... (truncated)"

        # Format timestamp
        try:
            ts = datetime.fromtimestamp(float(timestamp) / 1000)
            formatted_time = ts.strftime("%Y-%m-%d %H:%M:%S")
        except:
            formatted_time = timestamp

        # Add this slow query to the message
        message_blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Query {i+1}:*\n*Time:* {formatted_time}\n*LogStream:* {logstream}\n```{message}```",
                },
            }
        )

        # Add a divider after each message except the last one
        if i < len(results) - 1:
            message_blocks.append({"type": "divider"})

    # Add a link to CloudWatch console
    region = os.environ.get("AWS_REGION", "ap-northeast-2")
    console_url = f"https://console.aws.amazon.com/cloudwatch/home?region={region}#logsV2:log-groups/log-group/{log_group_name}"

    message_blocks.append(
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"<{console_url}|View in CloudWatch Console>",
            },
        }
    )

    try:
        # Send the message to Slack using the Slack Bot token
        response = slack_client.chat_postMessage(
            channel=SLACK_CHANNEL, blocks=message_blocks
        )
        logger.info(f"Message sent to Slack: {response}")
        return response
    except Exception as e:
        logger.error(f"Error sending to Slack: {str(e)}")
        raise e


def send_to_slack_multiple(all_results, start_time, end_time):
    """
    여러 로그 그룹의 slow query 결과를 Slack으로 전송
    """
    total_count = sum([r["count"] for r in all_results])

    # 헤더 메시지
    message_blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f"⚠️ Slow Database Queries Detected ({total_count} queries in {len(all_results)} log groups)",
                "emoji": True,
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Detected at:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n*Time Range(UTC):* {start_time} ~ {end_time}\n*Time Range(KST):* {start_time+timedelta(hours=9)} ~ {end_time+timedelta(hours=9)}",
            },
        },
        {"type": "divider"},
    ]

    # 각 로그 그룹별로 결과 추가
    for group_idx, group_result in enumerate(all_results):
        log_group_name = group_result["log_group_name"]
        results = group_result["results"]
        count = group_result["count"]

        # 로그 그룹 헤더
        message_blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*📁 Log Group:* `{log_group_name}` ({count} queries)",
                },
            }
        )

        # 각 slow query 추가
        for i, result in enumerate(results):
            # Extract fields from the result
            message = next(
                (field["value"] for field in result if field["field"] == "@message"),
                "No message",
            )
            timestamp = next(
                (field["value"] for field in result if field["field"] == "@timestamp"),
                "No timestamp",
            )
            logstream = next(
                (field["value"] for field in result if field["field"] == "@logStream"),
                "No logstream",
            )

            # Truncate message if too long
            if len(message) > 800:
                message = message[:800] + "... (truncated)"

            # Format timestamp
            try:
                ts = datetime.fromtimestamp(float(timestamp) / 1000)
                formatted_time = ts.strftime("%Y-%m-%d %H:%M:%S")
            except:
                formatted_time = timestamp

            # Add this slow query to the message
            message_blocks.append(
                {
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": f"*Query {i+1}:*\n*Time:* {formatted_time}\n*LogStream:* {logstream}\n```{message}```",
                    },
                }
            )

        # CloudWatch 콘솔 링크 추가
        region = os.environ.get("AWS_REGION", "ap-northeast-2")
        console_url = f"https://console.aws.amazon.com/cloudwatch/home?region={region}#logsV2:log-groups/log-group/{log_group_name}"

        message_blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"<{console_url}|View {log_group_name} in CloudWatch Console>",
                },
            }
        )

        # 마지막 로그 그룹이 아니면 구분선 추가
        if group_idx < len(all_results) - 1:
            message_blocks.append({"type": "divider"})

    try:
        # Send the message to Slack using the Slack Bot token
        response = slack_client.chat_postMessage(
            channel=SLACK_CHANNEL, blocks=message_blocks
        )
        logger.info(f"Message sent to Slack: {response}")
        return response
    except Exception as e:
        logger.error(f"Error sending to Slack: {str(e)}")
        raise e
