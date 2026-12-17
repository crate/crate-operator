Graceful Node Shutdown on Self-Hosted Installations
===================================================

The CrateDB pods that the operator creates run ``dc_util`` in a ``preStop``
and a ``postStart`` hook. ``dc_util`` drains a node before Kubernetes stops
its pod. See :ref:`concepts-dc-util` for what it does.

The hooks download ``dc_util`` when they run. By default, they download it
from a location that only exists in CrateDB Cloud. On self-hosted
installations, the download fails and the hooks do nothing.

Crate.io doesn't publish ``dc_util`` binaries. This page describes how to
build ``dc_util``, host it, and configure the operator to use it.

.. note::

   You need the operator in a version that has the
   :envvar:`DCUTIL_BASE_URL` setting. Older versions download ``dc_util``
   from a fixed location only.


1. Build dc_util
----------------

``dc_util`` and the operator work together during a rolling restart. Build
``dc_util`` from the same release tag as the operator you run. You need Go
(see ``utils/dc_util/go.mod`` for the version) and ``sha256sum``.

.. code-block:: console

   $ git clone https://github.com/crate/crate-operator.git
   $ cd crate-operator
   $ git checkout <operator version>
   $ cd utils/dc_util
   $ GOOS=linux GOARCH=amd64 go build -o dc_util-linux-x86_64 dc_util.go
   $ GOOS=linux GOARCH=arm64 go build -o dc_util-linux-aarch64 dc_util.go
   $ for f in dc_util-linux-x86_64 dc_util-linux-aarch64; do sha256sum "$f" > "$f.sha256"; done

The file names must end in the output of ``uname -m`` on your Kubernetes
nodes. That is ``x86_64`` or ``aarch64``, not ``amd64`` or ``arm64``. If all
your nodes have the same architecture, you only need the files for it.


2. Host the files
-----------------

Put the binaries and their ``.sha256`` files in the same directory on a
server that the CrateDB pods can reach without authentication, for example an
internal artifact repository, an object storage bucket, or a web server. The
hooks download them with ``curl``:

.. code-block:: text

   <base URL>/dc_util-linux-x86_64
   <base URL>/dc_util-linux-x86_64.sha256

Use a new directory for every version, e.g. ``.../dc_util/<operator
version>``, so that pods never download a ``dc_util`` that doesn't match the
operator.


3. Configure the operator
-------------------------

Set :envvar:`DCUTIL_BASE_URL` to the base URL. With the Helm chart:

.. code-block:: yaml

   env:
     CRATEDB_OPERATOR_DCUTIL_BASE_URL: "https://artifacts.example.com/dc_util/2.70.0"

The operator writes the hooks when it creates a StatefulSet. New clusters,
and new node groups of existing clusters, use the new URL. It chooses
``http`` or ``https`` for ``dc_util`` from the TLS setting of the cluster.


4. Update existing clusters
---------------------------

The operator doesn't change the hooks of existing StatefulSets. Update them
once for every StatefulSet of a cluster (``crate-data-<node name>-<cluster
name>``, and ``crate-master-<cluster name>`` if the cluster has dedicated
master nodes):

.. code-block:: console

   $ kubectl edit statefulset -n <namespace> <statefulset>

Replace the ``lifecycle`` section of the ``crate`` container with the
following. Set the base URL, and use ``--proto https`` in both hooks if the
cluster has TLS enabled:

.. code-block:: yaml

   lifecycle:
     postStart:
       exec:
         command:
         - /bin/sh
         - -c
         - |-
           DCUTIL_BASE_URL=https://artifacts.example.com/dc_util/2.70.0 &&
           ARCH=$(uname -m) &&
           curl -fsSLO "${DCUTIL_BASE_URL}/dc_util-linux-${ARCH}" &&
           curl -fsSLO "${DCUTIL_BASE_URL}/dc_util-linux-${ARCH}.sha256" &&
           sha256sum -c dc_util-linux-${ARCH}.sha256 &&
           chmod +x dc_util-linux-${ARCH} &&
           ./dc_util-linux-${ARCH} --reset-routing --proto http || true
     preStop:
       exec:
         command:
         - /bin/sh
         - -c
         - |-
           DCUTIL_BASE_URL=https://artifacts.example.com/dc_util/2.70.0 &&
           ARCH=$(uname -m) &&
           curl -fsSLO "${DCUTIL_BASE_URL}/dc_util-linux-${ARCH}" &&
           curl -fsSLO "${DCUTIL_BASE_URL}/dc_util-linux-${ARCH}.sha256" &&
           sha256sum -c dc_util-linux-${ARCH}.sha256 &&
           chmod +x dc_util-linux-${ARCH} &&
           ./dc_util-linux-${ARCH} --min-availability PRIMARIES --timeout 720s --proto http || true

The StatefulSets use the ``OnDelete`` update strategy, so the change doesn't
restart any pods. A pod gets the new hooks when it is recreated. A running
pod still uses the hooks it was created with, also when it stops. So during
the next rolling restart, each pod stops with its old hooks, and comes back
with the new ones. To have the new hooks in place before an upgrade, restart
the pods before it, one at a time, and wait for the cluster to be ``GREEN``
again in between. :ref:`kubernetes-maintenance` describes a safe way to do
this.


5. Verify
---------

Each run of ``dc_util`` writes a log to ``/resource/heapdump/dc_util.log`` in
the pod. After a pod restarts, the log shows the ``postStart`` run of the new
pod and the ``preStop`` run of the pod before it:

.. code-block:: console

   $ kubectl exec -n <namespace> <pod> -c crate -- cat /resource/heapdump/dc_util.log

A ``preStop`` run that worked logs the decommission of the node. In the CrateDB
logs of the stopping node, look for the decommission and for the node waiting
for running queries to finish.

If the hooks fail, the pods still start and stop, but without a graceful
decommission. Kubernetes doesn't report this, as the hooks always exit
successfully. If the log file is missing or empty, check that the pods can
reach the base URL:

.. code-block:: console

   $ kubectl exec -n <namespace> <pod> -c crate -- curl -fsSI <base URL>/dc_util-linux-x86_64
