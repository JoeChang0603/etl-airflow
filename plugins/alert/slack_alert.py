from config.env_config import Env

import requests
import json

# 你的 Slack Webhook URL (在 Slack 建立 App 後可取得)
WEBHOOK_URL = Env.SLACK_POSITION_ALERT_CHANNEL

def send_slack_message(text: str, channel: str = None, username: str = "ETL Bot"):
    payload = {"text": text, "username": username}
    if channel:
        payload["channel"] = channel  # 可以指定頻道（可選）
    headers = {"Content-Type": "application/json"}
    response = requests.post(WEBHOOK_URL, data=json.dumps(payload), headers=headers)
    if response.status_code != 200:
        raise ValueError(f"Request to Slack returned an error {response.status_code}, the response is:\n{response.text}")
