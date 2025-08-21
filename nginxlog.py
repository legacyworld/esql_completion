import random
import datetime
from elasticsearch import Elasticsearch
from elasticsearch.exceptions import NotFoundError # <- 変更点: NotFoundErrorをインポート

from dotenv import load_dotenv
import os
load_dotenv()

# Elasticsearch 設定
if "cloud_id" in os.environ:
    cloud_id = os.environ['cloud_id']
    esapi_key = os.environ['esapi_key']
else:
    print("Define cloud_id and esapi_key in your .env file")
    exit()

# Elasticsearch クライアント (初期化を1つに統一)
es = Elasticsearch(
    cloud_id=cloud_id,
    api_key=esapi_key,
    request_timeout=10
)

# --- ここからが追加されたコード ---

def setup_ingest_pipeline():
    """
    'agent' という名前の Ingest Pipeline を作成または確認します。
    存在しない場合は作成し、存在する場合はメッセージを表示します。
    """
    pipeline_id = "agent"
    pipeline_body = {
        "description": "Parses user agent string and enriches the document",
        "processors": [
            {
                "user_agent": {
                    "field": "user_agent",
                    "ignore_failure": True
                }
            }
        ]
    }

    try:
        # Pipelineの存在を確認
        es.ingest.get_pipeline(id=pipeline_id)
        print(f"Ingest pipeline '{pipeline_id}' already exists. Continuing.")
    except NotFoundError:
        # Pipelineが存在しない場合、作成する
        print(f"Ingest pipeline '{pipeline_id}' not found. Creating...")
        try:
            # put_pipelineの引数として、processorsやdescriptionを直接渡す
            es.ingest.put_pipeline(
                id=pipeline_id,
                processors=pipeline_body["processors"],
                description=pipeline_body["description"]
            )
            print(f"Ingest pipeline '{pipeline_id}' created successfully.")
        except Exception as e:
            print(f"Failed to create ingest pipeline '{pipeline_id}': {e}")
            # パイプライン作成に失敗した場合は終了する
            exit()
    except Exception as e:
        print(f"An error occurred while checking for ingest pipeline '{pipeline_id}': {e}")
        # パイプラインの確認に失敗した場合も終了する
        exit()

# --- ここまでが追加されたコード ---


# 100種類のIPを事前生成
IP_POOL = [
    f"{random.randint(1,255)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(0,255)}"
    for _ in range(100)
]

# User-Agent テンプレート
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{major}.0.{minor}.110 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_{mac_ver}) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{major}.0.{minor}.121 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:{major}.0) Gecko/20100101 Firefox/{major}.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_{mac_ver}; rv:{major}.0) Gecko/20100101 Firefox/{major}.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_{mac_ver}) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/{ios_ver}.1 Safari/605.1.15",
    "Mozilla/5.0 (iPhone; CPU iPhone OS {ios_ver}_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/{ios_ver}.0 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{major}.0.{minor}.72 Safari/537.36 Edg/{major}.0.{minor}.72",
    "Mozilla/5.0 (Linux; Android {android_ver}; Pixel 6) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{major}.0.{minor}.101 Mobile Safari/537.36",
]


def random_user_agent():
    """多様な User-Agent を生成"""
    template = random.choice(USER_AGENTS)
    # .format()で存在しないキーを指定するとエラーになるため、必要な値のみ渡す
    return template.format(
        major=random.randint(90, 120),
        minor=random.randint(1000, 5000),
        mac_ver=random.randint(11, 15),
        ios_ver=random.randint(12, 17),
        android_ver=f"{random.randint(10,13)}"
    )

def generate_nginx_log_entry():
    """疑似Nginxログエントリ生成"""
    now = datetime.datetime.now()
    timestamp_log = now.strftime("%d/%b/%Y:%H:%M:%S %z")
    ip_address = random.choice(IP_POOL)
    http_method = random.choice(["GET", "POST", "PUT", "DELETE"])
    endpoint = f"/page-{random.randint(1, 20)}.html"
    http_version = "HTTP/1.1"
    status_code = random.choice([200, 301, 404, 500])
    response_size = random.randint(500, 5000)
    referer = "-"
    user_agent = random_user_agent()

    log_entry = {
        "@timestamp": now.astimezone(datetime.timezone.utc).isoformat(),
        "ip": ip_address,
        "method": http_method,
        "endpoint": endpoint,
        "http_version": http_version,
        "status": status_code,
        "response_size": response_size,
        "referer": referer,
        "user_agent": user_agent
    }

    # nginx形式の文字列 (より現実に近い形式に修正)
    log_text = f'{ip_address} - - [{timestamp_log}] "{http_method} {endpoint} {http_version}" {status_code} {response_size} "{referer}" "{user_agent}"'

    return log_entry, log_text

def send_to_elasticsearch(log_entry):
    """Elasticsearchに投入"""
    es.index(index="logs-nginx", document=log_entry, pipeline="agent")

def main(num_entries=10):
    # 変更点: ログ投入前にパイプラインのセットアップを実行
    setup_ingest_pipeline()

    print(f"\nGenerating and sending {num_entries} log entries...")
    for i in range(num_entries):
        log_entry, log_text = generate_nginx_log_entry()
        print(f"[{i+1}/{num_entries}] {log_text}")  # 標準出力
        send_to_elasticsearch(log_entry)
    print("Done.")


if __name__ == "__main__":
    main(50)  # 50件のログを投入
