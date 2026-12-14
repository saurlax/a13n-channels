"""PostgreSQL ownership for outbound channel listeners."""

import asyncio
from dataclasses import dataclass
from secrets import token_hex

from a13n_channels.database import QuerySession

LEASE_SECONDS = 15
RENEW_SECONDS = 3
# Give a cancelled transport time to close before another process can acquire its lease.
CLOSE_MARGIN_SECONDS = 2


@dataclass(frozen=True)
class Lease:
    channel_id: str
    token: str

    @classmethod
    def new(cls, channel_id: str) -> "Lease":
        return cls(channel_id, token_hex(16))

    async def owns(self, db: QuerySession) -> bool:
        result = await db.execute(
            """SELECT 1 FROM @listener_leases WHERE channel_id = ? AND token = ?
               AND expires_at > clock_timestamp() FOR SHARE""",
            (self.channel_id, self.token),
        )
        return result.first() is not None


@dataclass
class Listener:
    lease: Lease
    generation: str
    task: asyncio.Task
    deadline: asyncio.TimerHandle

    def renewed(self, checked_at: float) -> None:
        self.deadline.cancel()
        loop = asyncio.get_running_loop()
        self.deadline = loop.call_at(checked_at + LEASE_SECONDS - CLOSE_MARGIN_SECONDS, self.task.cancel)
