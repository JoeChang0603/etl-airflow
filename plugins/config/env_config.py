import os
from dotenv import load_dotenv

load_dotenv()


class Env:
    # MongoDB
    LOCAL_MONGO_URI = os.getenv("LOCAL_MONGO_URI")
    CLOUD_MONGO_URI = os.getenv("CLOUD_MONGO_URI")

    # Slack Url
    SLACK_POSITION_ALERT_CHANNEL = os.getenv("SLACK_POSITION_ALERT_CHANNEL")
    # Slack API
    SLACK_BOT_GHOST = os.getenv("SLACK_BOT_GHOST")
    SLACK_CHANNEL_ALL_KAIROS = os.getenv("SLACK_CHANNEL_ALL_KAIROS")
    SLACK_CHANNEL_CRITICAL = os.getenv("SLACK_CHANNEL_CRITICAL")
    SLACK_CHANNEL_CTA_SIGNAL = os.getenv("SLACK_CHANNEL_CTA_SIGNAL")

    SNAPSHOT_INTERVAL = os.getenv("SNAPSHOT_INTERVAL")

    @classmethod
    def validate(cls):
        required_vars = {
            "LOCAL_MONGO_URI": cls.LOCAL_MONGO_URI,
            "CLOUD_MONGO_URI": cls.CLOUD_MONGO_URI,
            "SLACK_POSITION_ALERT_CHANNEL": cls.SLACK_POSITION_ALERT_CHANNEL,
            "SLACK_BOT_GHOST": cls.SLACK_BOT_GHOST,
            "SLACK_CHANNEL_ALL_KAIROS": cls.SLACK_CHANNEL_ALL_KAIROS,
            "SLACK_CHANNEL_CRITICAL": cls.SLACK_CHANNEL_CRITICAL,
            "SLACK_CHANNEL_CTA_SIGNAL": cls.SLACK_CHANNEL_CTA_SIGNAL,
            "SNAPSHOT_INTERVAL": cls.SNAPSHOT_INTERVAL,
        }

        missing_vars = [var for var, value in required_vars.items() if not value]
        if missing_vars:
            raise ValueError(
                f"Missing required environment variables: {', '.join(missing_vars)}"
            )


Env.validate()
