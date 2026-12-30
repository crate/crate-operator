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

"""
Health endpoint that fails once the operator stops watching a resource.

Kopf runs one watcher task per watched resource. When such a task dies or gets
stuck, the operator ignores all changes to that resource, while timers keep
running and make the process look healthy. Kopf's own ``--liveness`` endpoint
always responds with HTTP 200, so it cannot be used to detect this.

``/healthz`` responds with HTTP 503 in that case, for a Kubernetes
``livenessProbe`` to restart the operator.
"""

import asyncio
import contextlib
import functools
import logging
import time
from typing import Any, AsyncIterator, Callable, Dict

from aiohttp import web
from kopf._cogs.clients import watching

from crate.operator.config import config

logger = logging.getLogger(__name__)

WATCHER_TASK_PREFIX = "watcher for "

_watchers: Dict[str, asyncio.Task] = {}
_last_activity: Dict[str, float] = {}


def _record_activity() -> None:
    task = asyncio.current_task()
    if task is None or not task.get_name().startswith(WATCHER_TASK_PREFIX):
        return
    _watchers[task.get_name()] = task
    _last_activity[task.get_name()] = time.monotonic()


def track_activity(stream_fn: Callable[..., AsyncIterator]) -> Callable:
    """
    Wrap one of Kopf's stream functions to record the activity of its watcher.

    (Re-)connecting counts as activity as well. There can be no events for a
    resource for days, but Kopf still reconnects every few minutes.
    """

    @functools.wraps(stream_fn)
    async def _tracked(**kwargs: Any) -> AsyncIterator:
        _record_activity()
        async with contextlib.aclosing(stream_fn(**kwargs)) as stream:  # type: ignore
            async for item in stream:
                _record_activity()
                yield item

    return _tracked


def get_broken_watchers() -> Dict[str, str]:
    """
    Return the watchers that died or are stuck, along with the reason.
    """
    broken = {}
    for name, task in list(_watchers.items()):
        age = time.monotonic() - _last_activity[name]
        if task.cancelled():
            # Stopped by Kopf on purpose, e.g. because the CRD was removed.
            del _watchers[name], _last_activity[name]
        elif task.done():
            broken[name] = f"died: {task.exception()!r}"
        elif age > config.HEALTH_STALE_AFTER_SECONDS:
            broken[name] = f"no activity for {age:.0f}s"
    return broken


async def healthz(request: web.Request) -> web.Response:
    broken = get_broken_watchers()
    for name, reason in broken.items():
        logger.error("Health check failed, %s: %s", name, reason)
    return web.json_response(
        {"healthy": not broken, "broken_watchers": broken},
        status=503 if broken else 200,
    )


async def start_health_server() -> web.AppRunner:
    """
    Start tracking the watchers and serve ``/healthz``.

    Needs to be called before Kopf starts watching, i.e. on startup.
    """
    # Kopf has no public hook for this. ``continuous_watch`` lists the resources
    # and then calls ``watch_objs`` for every connection.
    watching.continuous_watch = track_activity(watching.continuous_watch)
    watching.watch_objs = track_activity(watching.watch_objs)

    app = web.Application()
    app.router.add_get("/healthz", healthz)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, port=config.HEALTH_PORT).start()
    logger.info("Serving /healthz on port %s", config.HEALTH_PORT)
    return runner
