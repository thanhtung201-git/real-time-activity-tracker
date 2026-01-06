from datetime import datetime
from typing import Optional
from ingestion_layer.schema import GitHubEventSchema


#Hàm chuyển thời gian từ api github - create_at
def parse_github_time(ts: str) -> datetime:
    return datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")

#Lọc những event  cần thiết
def is_supported_event(event_type: str) -> bool:
    SUPPORTED_EVENTS = {
        "PushEvent",
        "PullRequestEvent",
        "IssuesEvent",
        "WatchEvent",
        "ForkEvent",
        "CreateEvent",
        "DeleteEvent"
    }
    return event_type in SUPPORTED_EVENTS

def extract_action(payload: dict) -> Optional[str]:
    return payload.get("action")


def extract_ref_type(payload: dict) -> Optional[str]:
    return payload.get("ref_type")
def parse_event(raw: dict) -> Optional[GitHubEventSchema]:

    try:
        if not isinstance(raw, dict):
            raise TypeError(
                f"parse_event expects dict, got {type(raw)}"
            )

        event_type = raw.get("type")

        if not is_supported_event(event_type):
            return None

        payload = raw.get("payload", {})

        parsed_event = GitHubEventSchema(
            event_id=raw["id"],
            event_type=event_type,

            actor_login=raw["actor"]["login"],
            actor_id=raw["actor"]["id"],

            repo_name=raw["repo"]["name"],
            repo_id=raw["repo"]["id"],

            action=extract_action(payload),
            ref_type=extract_ref_type(payload),

            created_at=parse_github_time(raw["created_at"]),
            ingestion_time=datetime.utcnow()
        )

        return parsed_event

    except (KeyError, TypeError, ValueError):
        return None