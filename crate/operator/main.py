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

import datetime
import logging
import os

import kopf
from prometheus_client import start_http_server

from crate.operator.config import config
from crate.operator.constants import (
    API_GROUP,
    CLUSTER_UPDATE_ID,
    KOPF_STATE_STORE_PREFIX,
    LABEL_MANAGED_BY,
    LABEL_PART_OF,
    LABEL_USER_PASSWORD,
    RESOURCE_CRATEDB,
    SQL_EXPORTER_AUTO_UPDATE_ANNOTATION,
)
from crate.operator.handlers.handle_create_cratedb import create_cratedb
from crate.operator.handlers.handle_create_grand_central import create_grand_central
from crate.operator.handlers.handle_delete_cratedb import delete_cratedb
from crate.operator.handlers.handle_notify_external_ip_changed import (
    external_ip_changed,
)
from crate.operator.handlers.handle_ping_cratedb_status import ping_cratedb_status
from crate.operator.handlers.handle_restore_backup import restore_backup
from crate.operator.handlers.handle_update_allowed_cidrs import (
    update_service_allowed_cidrs,
)
from crate.operator.handlers.handle_update_backup_schedule import update_backup_schedule
from crate.operator.handlers.handle_update_cratedb import update_cratedb
from crate.operator.handlers.handle_update_user_password_secret import (
    update_user_password_secret,
)
from crate.operator.handlers.handle_upgrade_grand_central import upgrade_grand_central
from crate.operator.health import start_health_server
from crate.operator.kube_auth import login_via_kubernetes_asyncio
from crate.operator.operations import (
    DELAY_CRONJOB,
    DELAY_CRONJOB_START,
    ensure_cronjob_reenabled,
    get_total_nodes_count,
    is_namespace_terminating,
)
from crate.operator.restore_backup import is_valid_snapshot
from crate.operator.sql_exporter import (
    sql_exporter_auto_update_enabled,
    sql_exporter_update_skipped,
    update_sql_exporter,
)
from crate.operator.utils import crate
from crate.operator.webhooks import webhook_client

NO_VALUE = object()


async def raise_on_namespace_terminating(namespace: str):
    # Ensure the namespace is not terminating. Otherwise end with a permanent error.
    if await is_namespace_terminating(namespace):
        raise kopf.PermanentError(
            "The namespace for the target operation is terminating"
        )


@kopf.on.startup()
async def startup(settings: kopf.OperatorSettings, **_kwargs):
    config.load()
    if (
        config.WEBHOOK_PASSWORD is not None
        and config.WEBHOOK_URL is not None
        and config.WEBHOOK_USERNAME is not None
    ):
        webhook_client.configure(
            config.WEBHOOK_URL, config.WEBHOOK_USERNAME, config.WEBHOOK_PASSWORD
        )

    settings.persistence.diffbase_storage = kopf.AnnotationsDiffBaseStorage(
        prefix=KOPF_STATE_STORE_PREFIX, key="last", v1=False
    )
    settings.persistence.finalizer = f"operator.{API_GROUP}/finalizer"
    settings.persistence.progress_storage = kopf.AnnotationsProgressStorage(
        prefix=KOPF_STATE_STORE_PREFIX, v1=False
    )

    # Timeout passed along to the Kubernetes API as timeoutSeconds=x
    settings.watching.server_timeout = 300
    # Total number of seconds for a whole watch request per aiohttp:
    # https://docs.aiohttp.org/en/stable/client_reference.html#aiohttp.ClientTimeout.total
    settings.watching.client_timeout = (
        310  # slightly higher to avoid early disconnection
    )
    # Timeout for attempting to connect to the peer per aiohttp:
    # https://docs.aiohttp.org/en/stable/client_reference.html#aiohttp.ClientTimeout.sock_connect
    settings.watching.connect_timeout = 30
    # Wait for that many seconds between watching events
    settings.watching.reconnect_backoff = 2.0

    # Post the log messages of the handlers as Kubernetes events, for them to show
    # up in ``kubectl describe cratedb``. Kopf stopped doing so by default in 1.44.
    settings.posting.loggers = True

    # Only start the health and prometheus servers in non-testing mode.
    if not config.TESTING:
        await start_health_server()
        start_http_server(config.PROMETHEUS_PORT)


@kopf.on.login()
async def login(**kwargs):
    return await login_via_kubernetes_asyncio(**kwargs)


def annotation_filter():
    """
    If running in parallel testing mode, filter the cratedbs to only match those that
    have the "testing" annotation set to the current PID.

    This allows running several operators in parallel in each xdist worker.
    """
    if not config.TESTING or not config.PARALLEL_TESTING:
        return

    return {"testing": f"{os.getpid()}"}


@kopf.on.create(API_GROUP, "v1", RESOURCE_CRATEDB, annotations=annotation_filter())
@crate.on.error(error_handler=crate.send_create_failed_notification)
@crate.timeout(timeout=float(config.BOOTSTRAP_TIMEOUT))
async def cluster_create(
    namespace: str,
    meta: kopf.Meta,
    spec: kopf.Spec,
    patch: kopf.Patch,
    status: kopf.Status,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles creation of CrateDB Clusters.
    """
    await raise_on_namespace_terminating(namespace)
    await create_cratedb(namespace, meta, spec, patch, status, logger)


@kopf.on.resume(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    annotations=annotation_filter(),
    when=lambda **_: sql_exporter_auto_update_enabled(),
    timeout=float(config.ROLLING_RESTART_TIMEOUT),
)
async def sql_exporter_update(
    namespace: str,
    name: str,
    annotations: kopf.Annotations,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Brings the SQL exporter of clusters that exist when the operator starts
    to the image and configuration the operator ships.
    """
    if sql_exporter_update_skipped(annotations):
        logger.info(
            "Skipping the SQL exporter update, %s is false.",
            SQL_EXPORTER_AUTO_UPDATE_ANNOTATION,
        )
        return
    await raise_on_namespace_terminating(namespace)
    await update_sql_exporter(namespace, name, logger)


@kopf.on.delete(API_GROUP, "v1", RESOURCE_CRATEDB, annotations=annotation_filter())
async def cluster_delete(
    namespace: str,
    name: str,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles deletion of CrateDB Clusters.

    Cleans up cluster-scoped resources that cannot be garbage-collected
    via owner references (e.g. OpenShift SecurityContextConstraints).
    """
    await delete_cratedb(namespace, name, logger)


@kopf.on.update(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    id=CLUSTER_UPDATE_ID,
    annotations=annotation_filter(),
)
@crate.on.error(error_handler=crate.send_update_failed_notification)
async def cluster_update(
    namespace: str,
    name: str,
    patch: kopf.Patch,
    body: kopf.Body,
    status: kopf.Status,
    diff: kopf.Diff,
    started: datetime.datetime,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles updates to the CrateDB resource.
    """
    await raise_on_namespace_terminating(namespace)
    await update_cratedb(namespace, name, patch, body, status, diff, started, logger)


@kopf.on.update(
    "",
    "v1",
    "secrets",
    labels={LABEL_USER_PASSWORD: "true"},
    field="data",
)
async def secret_update(
    namespace: str,
    name: str,
    diff: kopf.Diff,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles changes to the password for a CrateDB cluster.
    """
    await raise_on_namespace_terminating(namespace)
    await update_user_password_secret(namespace, name, diff, logger)


@kopf.on.field(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    field="spec.cluster.restoreSnapshot",
    when=is_valid_snapshot,
    annotations=annotation_filter(),
)
@crate.timeout(timeout=float(config.RESTORE_BACKUP_TIMEOUT))
async def cluster_restore(
    namespace: str,
    name: str,
    diff: kopf.Diff,
    new: kopf.Body,
    patch: kopf.Patch,
    status: kopf.Status,
    started: datetime.datetime,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles field changes which trigger restoring data from a backup.
    """

    await raise_on_namespace_terminating(namespace)
    await restore_backup(namespace, name, diff, new, patch, status, started, logger)


@kopf.on.field(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    field="spec.cluster.allowedCIDRs",
    annotations=annotation_filter(),
)
async def service_cidr_changes(
    namespace: str,
    name: str,
    diff: kopf.Diff,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles updates to the list of allowed CIDRs, and updates the relevant k8s Service.
    """
    await raise_on_namespace_terminating(namespace)
    await update_service_allowed_cidrs(namespace, name, diff, logger)


@kopf.on.field(
    "",
    "v1",
    "services",
    labels={LABEL_PART_OF: "cratedb", LABEL_MANAGED_BY: "crate-operator"},
    field="status.loadBalancer.ingress",
    timeout=3600,
)
async def service_external_ip_update(
    name: str,
    namespace: str,
    diff: kopf.Diff,
    meta: dict,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handle new IP addresses being assigned to LoadBalancer-type services.

    This gets posted to the backend for further handling as a webhook
    (if webhooks are enabled).
    """
    await raise_on_namespace_terminating(namespace)
    await external_ip_changed(namespace, diff, meta, logger)


@kopf.on.field(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    field="spec.backups.aws.cron",
    annotations=annotation_filter(),
)
async def service_backup_schedule_update(
    namespace: str,
    name: str,
    diff: kopf.Diff,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles updates to the backup schedule for AWS S3 / Azure Storage backups.
    """
    await raise_on_namespace_terminating(namespace)
    await update_backup_schedule(namespace, name, diff, logger)


@kopf.on.field(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    field="spec.grandCentral.backendImage",
    annotations=annotation_filter(),
)
async def grand_central_upgrade(
    namespace: str,
    name: str,
    diff: kopf.Diff,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles updates to the backend image of grand central.
    """
    await raise_on_namespace_terminating(namespace)
    await upgrade_grand_central(namespace, name, diff, logger)


@kopf.on.field(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    field="spec.grandCentral",
    annotations=annotation_filter(),
)
async def grand_central_create(
    namespace: str,
    name: str,
    old: kopf.Body,
    new: kopf.Body,
    logger: logging.Logger,
    **_kwargs,
):
    """
    Handles deployments of grand central backend.
    """
    await raise_on_namespace_terminating(namespace)
    await create_grand_central(namespace, name, old, new, logger)


@kopf.timer(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    interval=config.CRATEDB_STATUS_CHECK_INTERVAL,  # check interval
    idle=15,  # Initial delay, CrateDB very unlikely to be up in less than 15s
    annotations=annotation_filter(),
)
async def ping_cratedb(
    namespace: str,
    name: str,
    spec: kopf.Spec,
    patch: kopf.Patch,
    logger: logging.Logger,
    **_kwargs,
):
    # The health check is gated on the total number of *data* nodes: the
    # cluster is treated as suspended (and the ping skipped) only when all data
    # nodes are at 0. Summing across data groups avoids assuming a group named
    # "hot" and works regardless of dedicated masters.
    desired_instances = get_total_nodes_count(spec["nodes"], "data")
    await ping_cratedb_status(
        namespace, name, spec["cluster"]["name"], desired_instances, patch, logger
    )


@kopf.timer(
    API_GROUP,
    "v1",
    RESOURCE_CRATEDB,
    field=f"status.{DELAY_CRONJOB}",
    value=True,
    interval=2 if config.TESTING else 60 * 5,
)
@crate.on.error(error_handler=crate.send_update_failed_notification)
@crate.timeout(timeout=float(config.AFTER_UPDATE_TIMEOUT))
async def enable_cronjob_after_delay(
    namespace: str,
    name: str,
    spec: kopf.Spec,
    patch: kopf.Patch,
    status: kopf.Status,
    logger: logging.Logger,
    **_kwargs,
):
    # Delay cronjob after resuming or upgrading a cluster
    delay_start_time = status.get(DELAY_CRONJOB_START)
    if delay_start_time:
        delay = (
            datetime.datetime.now(datetime.timezone.utc)
            - datetime.timedelta(
                seconds=5 if config.TESTING else config.RE_ENABLING_CRONJOB_DELAY
            )
        ).timestamp()
        if delay_start_time <= delay:
            patch.status[DELAY_CRONJOB] = False
            await ensure_cronjob_reenabled(namespace, name, logger, status)
