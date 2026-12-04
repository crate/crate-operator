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

import enum

API_GROUP = "cloud.crate.io"
RESOURCE_CONFIGMAP = "configmaps"
RESOURCE_CRATEDB = "cratedbs"

LABEL_COMPONENT = "app.kubernetes.io/component"
LABEL_MANAGED_BY = "app.kubernetes.io/managed-by"
LABEL_NAME = "app.kubernetes.io/name"
LABEL_PART_OF = "app.kubernetes.io/part-of"
LABEL_NODE_NAME = f"{API_GROUP}/node-name"
# Whether a node serves data (and thus client traffic). "false" on dedicated
# master nodes; the client-facing service selects on "true" to keep masters
# out of the load-balancer pool.
LABEL_NODE_DATA = f"{API_GROUP}/node-data"
LABEL_USER_PASSWORD = f"operator.{API_GROUP}/user-password"

SQL_EXPORTER_CONTAINER = "sql-exporter"
#: Set to ``"false"`` on a CrateDB resource to keep the SQL exporter auto
#: update away from that cluster.
SQL_EXPORTER_AUTO_UPDATE_ANNOTATION = f"operator.{API_GROUP}/sql-exporter-auto-update"
#: ConfigMap key holding a hash over the SQL exporter configuration files.
SQL_EXPORTER_CONFIG_HASH_KEY = "config-hash"
#: Pod annotation holding the hash of the configuration the SQL exporter of
#: that pod has loaded.
SQL_EXPORTER_CONFIG_HASH_ANNOTATION = f"operator.{API_GROUP}/sql-exporter-config-hash"
#: Set on a pod while its exporter image change is unverified; holds the image to
#: revert to.
SQL_EXPORTER_ROLLOUT_ANNOTATION = f"operator.{API_GROUP}/sql-exporter-rollout-from"
#: Set on the SQL exporter ConfigMap; holds the data it had before the last
#: update, as JSON.
SQL_EXPORTER_PREVIOUS_CONFIG_ANNOTATION = (
    f"operator.{API_GROUP}/sql-exporter-previous-config"
)

# external-dns v0.22.0 changed its default annotation prefix from
# "external-dns.alpha.kubernetes.io/" to "external-dns.kubernetes.io/" with no
# fallback, so both are set until all external-dns controllers are on v0.22.0+.
# Drop the alpha one afterwards.
ANNOTATION_EXTERNAL_DNS_HOSTNAME_ALPHA = "external-dns.alpha.kubernetes.io/hostname"
ANNOTATION_EXTERNAL_DNS_HOSTNAME = "external-dns.kubernetes.io/hostname"

SYSTEM_USERNAME = "system"
GC_USERNAME = "gc_admin"
GC_USER_SECRET_NAME = "user-gc-{name}"

CONNECT_TIMEOUT = 10.0

KOPF_STATE_STORE_PREFIX = f"operator.{API_GROUP}"

CLUSTER_UPDATE_ID = "cluster_update"
CLUSTER_CREATE_ID = "cluster_create"

BACKUP_METRICS_DEPLOYMENT_NAME = "backup-metrics-{name}"
DATA_NODE_NAME = "hot"
DATA_PVC_NAME_PREFIX = "data"

SHARED_NODE_SELECTOR_KEY = "cratedb"
SHARED_NODE_SELECTOR_VALUE = "shared"
SHARED_NODE_TOLERATION_EFFECT = "NoSchedule"
SHARED_NODE_TOLERATION_KEY = "cratedb"
SHARED_NODE_TOLERATION_VALUE = "shared"

GRAND_CENTRAL_RESOURCE_PREFIX = "grand-central"
GRAND_CENTRAL_INIT_CONTAINER = "wait-for-crate"
GRAND_CENTRAL_BACKEND_API_PORT = 5050
GRAND_CENTRAL_PROMETHEUS_PORT = 8000

TERMINATION_GRACE_PERIOD_SECONDS = 1200
DECOMMISSION_TIMEOUT = "720s"

# Port on which the crate-control sidecar listens.
CRATE_CONTROL_PORT = 5050

# dcutil fileserver URL for dynamic architecture detection
DCUTIL_FILESERVER_URL = "http://dc-util-fileserver.dcutil.svc.cluster.local/latest"

INTERNAL_TABLES = [
    "gc.alembic_version",
    "gc.scheduled_jobs_state",
    "gc.scheduled_jobs_log",
    "gc.scheduled_jobs",
    "gc.jwt_refresh_token",
]

LUCENE_MIN_VERSION_MAP = {
    5: "7.%",  # upgrading to CrateDB 5 - Lucene 7.x
    6: "8.%",  # upgrading to CrateDB 6 - Lucene 8.x
    7: "9.%",  # future: upgrading to CrateDB 7 - Lucene 9.x
}


class Exposure(str, enum.Enum):
    LOADBALANCER = "loadbalancer"
    TRAEFIK = "traefik"
    CLUSTERIP = "clusterip"

    def __str__(self) -> str:
        # Python 3.12 formats a str mixin enum as "Exposure.X". Log the value.
        return self.value

    @classmethod
    def of(cls, spec) -> "Exposure":
        """
        Return ``spec.cluster.exposure``, or the default when it is unset.
        """
        return cls(spec.get("cluster", {}).get("exposure", cls.LOADBALANCER))

    @property
    def uses_load_balancer(self) -> bool:
        return self is Exposure.LOADBALANCER

    @property
    def uses_traefik(self) -> bool:
        return self is Exposure.TRAEFIK


class CloudProvider(str, enum.Enum):
    AWS = "aws"
    AZURE = "azure"
    GCP = "gcp"
    OPENSHIFT = "openshift"
    STACKIT = "stackit"


class Port(enum.Enum):
    HTTP = 4200
    JMX = 6666
    PROMETHEUS = 7071
    POSTGRES = 5432
    TRANSPORT = 4300


class SnapshotRestoreType(enum.Enum):
    ALL = "all"
    METADATA = "metadata"
    TABLES = "tables"
    SECTIONS = "sections"
    PARTITIONS = "partitions"


class Nodepool(str, enum.Enum):
    SHARED = "shared"
    DEDICATED = "dedicated"


class BackupStorageProvider(str, enum.Enum):
    AWS = "aws"
    AZURE_BLOB = "azure_blob"


DEFAULT_BACKUP_STORAGE_PROVIDER = BackupStorageProvider.AWS


class OperationType(str, enum.Enum):
    UPGRADE = "upgrade"
    SCALE = "scale"
    CREATE = "create"
    SUSPEND = "suspend"
    RESUME = "resume"
    CHANGE_COMPUTE = "change_compute"
    CHANGE_EXPOSURE = "change_exposure"
    UNKNOWN = "unknown"
