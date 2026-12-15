import asyncio
import os
import sys

import pytest
from a13n_service.distribution import OSS
from a13n_service.infra.db import Storage, transaction
from a13n_service.migrations import apps, runner
from a13n_service.migrations.scratch import scratch_database
from a13n_service.settings import Database
from pydantic import SecretStr
from sqlalchemy import text

from a13n_channels.database import database

if sys.platform == "win32":
    # psycopg async connections require a selector loop on Windows.
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


@pytest.fixture(scope="session")
def channels_database_url():
    url = os.environ.get("A13N_DATABASE__URL", "postgresql+psycopg:///postgres")
    with scratch_database(Database(url=SecretStr(url))) as settings:
        runner.upgrade(settings, OSS)
        apps.upgrade(settings, OSS, database)
        yield settings.url.get_secret_value()


@pytest.fixture
def channel_storage(channels_database_url):
    storage = Storage(channels_database_url)

    async def clear():
        async with transaction(storage) as session:
            tables = ", ".join(database.metadata.tables)
            await session.execute(text(f"TRUNCATE {tables} RESTART IDENTITY"))
        await storage.close()

    try:
        yield storage
    finally:
        asyncio.run(storage.close())
        asyncio.run(clear())
