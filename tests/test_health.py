# CrateDB Kubernetes Operator
#
# Licensed to Crate.IO GmbH ("Crate") under one or more contributor
# license agreements.  See the NOTICE file distributed with this work for
# additional information regarding copyright ownership.  Crate licenses
# this file to you under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.  You may
# obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  See the
# License for the specific language governing permissions and limitations
# under the License.
#
# However, if you have executed another commercial license agreement
# with Crate these terms will supersede the license and you may use the
# software solely pursuant to the terms of the relevant commercial agreement.

import asyncio
import json
from unittest import mock

import kopf
import pytest
import pytest_asyncio
from aiohttp import web
from kopf._cogs.clients import watching

from crate.operator import health
from crate.operator.config import config

NAME = "watcher for cratedbs.v1.cloud.crate.io@None"


@pytest.fixture(autouse=True)
def clean_state():
    with (
        mock.patch.dict(health._watchers, clear=True),
        mock.patch.dict(health._last_activity, clear=True),
    ):
        yield


@pytest_asyncio.fixture
async def start_task():
    tasks = []

    def _start(coro, name=NAME):
        tasks.append(asyncio.create_task(coro, name=name))
        return tasks[-1]

    yield _start
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def _consume(*events, error=None):
    @health.track_activity
    async def stream():
        for event in events:
            yield event
        if error:
            raise error
        await asyncio.sleep(3600)

    async for _ in stream():
        pass


async def _get_health():
    response = await health.healthz(mock.Mock())
    return response.status, json.loads(response.body)["broken_watchers"]


async def test_active_watcher_is_healthy(start_task):
    start_task(_consume("event"))
    await asyncio.sleep(0.01)
    assert NAME in health._watchers
    assert await _get_health() == (200, {})


async def test_connecting_and_events_count_as_activity(start_task):
    queue: asyncio.Queue = asyncio.Queue()

    @health.track_activity
    async def stream():
        while True:
            yield await queue.get()

    async def consume():
        async for _ in stream():
            pass

    start_task(consume())
    await asyncio.sleep(0.01)
    connected = health._last_activity[NAME]

    await queue.put("event")
    await asyncio.sleep(0.01)
    assert health._last_activity[NAME] > connected


async def test_dead_watcher_is_unhealthy(start_task):
    start_task(_consume(error=RuntimeError("storage is (re)initializing")))
    await asyncio.sleep(0.01)
    status, broken = await _get_health()
    assert status == 503
    assert "storage is (re)initializing" in broken[NAME]


async def test_stuck_watcher_is_unhealthy(start_task):
    start_task(_consume("event"))
    await asyncio.sleep(0.01)
    health._last_activity[NAME] -= config.HEALTH_STALE_AFTER_SECONDS + 1
    status, broken = await _get_health()
    assert status == 503
    assert "no activity for 601s" in broken[NAME]


async def test_cancelled_watcher_is_forgotten(start_task):
    task = start_task(_consume("event"))
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert await _get_health() == (200, {})
    assert health._watchers == {}


async def test_other_tasks_are_ignored(start_task):
    start_task(_consume("event"), name="resource observer")
    await asyncio.sleep(0.01)
    assert health._watchers == {}


async def test_tracks_the_watchers_of_kopf(aiohttp_server):
    """
    Run an actual Kopf operator, as the tracking relies on Kopf's internals.

    If this fails after upgrading Kopf, ``crate.operator.health`` needs to be
    adjusted, or the liveness probe will not notice broken watchers anymore.
    """
    connected = asyncio.Event()

    async def kubernetes_api(request):
        def resource(kind, namespaced):
            return {
                "name": f"{kind.lower()}s",
                "singularName": kind.lower(),
                "kind": kind,
                "namespaced": namespaced,
                "verbs": ["list", "watch", "patch"],
            }

        path = request.path
        if path == "/api":
            return web.json_response({"versions": ["v1"]})
        if path == "/apis":
            return web.json_response({"groups": []})
        if path == "/api/v1":
            resources = [resource("Namespace", False), resource("Secret", True)]
            return web.json_response({"resources": resources})
        if "watch" not in request.query:
            return web.json_response({"items": [], "metadata": {"resourceVersion": 1}})
        response = web.StreamResponse()
        await response.prepare(request)
        connected.set()
        await asyncio.sleep(3600)

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", kubernetes_api)
    api = await aiohttp_server(app)

    registry = kopf.OperatorRegistry()

    @kopf.on.login(registry=registry)
    async def login(**_):
        return kopf.ConnectionInfo(server=str(api.make_url("/")))

    @kopf.on.startup(registry=registry)
    async def startup(settings, **_):
        settings.scanning.disabled = True

    @kopf.on.event("", "v1", "secrets", registry=registry)
    async def on_event(**_):
        pass

    with mock.patch.multiple(
        watching,
        continuous_watch=health.track_activity(watching.continuous_watch),
        watch_objs=health.track_activity(watching.watch_objs),
    ):
        operator = asyncio.create_task(
            kopf.operator(registry=registry, clusterwide=True, standalone=True)
        )
        try:
            await asyncio.wait_for(connected.wait(), timeout=10)
            assert list(health._watchers) == ["watcher for secrets.v1@None"]
            assert await _get_health() == (200, {})
        finally:
            operator.cancel()
            await asyncio.gather(operator, return_exceptions=True)


async def test_health_server(unused_tcp_port):
    port = unused_tcp_port
    originals = {
        "continuous_watch": watching.continuous_watch,
        "watch_objs": watching.watch_objs,
    }
    with (
        mock.patch.multiple(watching, **originals),
        mock.patch.object(config, "HEALTH_PORT", port),
    ):
        runner = await health.start_health_server()
        try:
            assert watching.continuous_watch is not originals["continuous_watch"]
            assert watching.watch_objs is not originals["watch_objs"]
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /healthz HTTP/1.0\r\n\r\n")
            assert b" 200 OK" in await reader.readline()
            writer.close()
        finally:
            await runner.cleanup()
