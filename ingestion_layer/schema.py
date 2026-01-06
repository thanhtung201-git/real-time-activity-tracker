# schema.py
from dataclasses import dataclass
from datetime import datetime
from typing import Optional , Dict , Any


@dataclass
class GitHubEventSchema:

    # ===== Event identity =====
    event_id: str                 # GitHub event id
    event_type: str               # PushEvent, PullRequestEvent, IssuesEvent...

    # ===== Actor =====
    actor_login: str              # username
    actor_id: int                 # GitHub user id

    # ===== Repository =====
    repo_name: str                # owner/repo
    repo_id: int                  # GitHub repo id

    # ===== Event details (optional) =====
    action: Optional[str]         # opened, closed, created, deleted...
    ref_type: Optional[str]       # branch / tag (CreateEvent, DeleteEvent)

    # ===== Time =====
    created_at: datetime          # event time from GitHub
    ingestion_time: datetime      # time event ingested to system

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "actor_login": self.actor_login,
            "actor_id": self.actor_id,
            "repo_name": self.repo_name,
            "repo_id": self.repo_id,
            "action": self.action,
            "ref_type": self.ref_type,
            "created_at": self.created_at.isoformat(),
            "ingestion_time": self.ingestion_time.isoformat()
        }