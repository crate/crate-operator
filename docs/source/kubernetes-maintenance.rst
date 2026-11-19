.. _kubernetes-maintenance:

Kubernetes Node Maintenance
===========================

This page describes how to upgrade or replace the Kubernetes worker nodes that
run CrateDB pods without the cluster turning red, and without needless shard
recovery while nodes restart.

It applies to maintenance that you start from outside the operator, for
example a node image upgrade, a Kubernetes version upgrade or a node pool
replacement. Restarts that the operator performs itself (version upgrades,
scaling, compute changes) already follow a safe sequence and need none of this.

The commands on this page use the shell variables from `Before you start`_.

.. warning::

   Do not start node maintenance while the operator is running an operation on
   the cluster, such as an upgrade, a scale or a restart, and do not change the
   ``CrateDB`` resource until the maintenance is done. The operator restarts
   pods and manages ``cluster.routing.allocation.enable`` during those
   operations, and it would do so in the middle of your steps.

   During a restart, the operator sets the ``dc-util-routing-owner`` label on
   the cluster's StatefulSets (operator 2.63.0 and later). Check before each
   pod that the column is empty, and look at the operator logs for the cluster:

   .. code-block:: console

      $ kubectl -n $NAMESPACE get statefulsets \
          -l app.kubernetes.io/name=$NAME -L dc-util-routing-owner


Why a ``PodDisruptionBudget`` is not enough
-------------------------------------------

The operator creates a ``PodDisruptionBudget`` with ``maxUnavailable: 1``, but
it does not make a node drain safe for CrateDB. A pod counts as available as
soon as it is Ready, while CrateDB may still be recovering shards, so the next
drain can take down a primary and its only replica together.

If the cluster has several node definitions in ``spec.nodes`` (for example
dedicated master nodes), each has its own budget, so one drain can evict a pod
from each of them at once. Clusters created before operator 2.63.0 have a
budget for the first node definition only, and the others have none. Check
that every node definition has one:

.. code-block:: console

   $ kubectl -n $NAMESPACE get pdb -o wide

Where a node definition has no budget, ``kubectl drain`` and the upgrades of
managed node pools can evict all its pods at once. Do not use them for nodes
that run such pods.

The operator also adds a ``preStop`` hook that stops CrateDB gracefully, and a
``postStart`` hook that resets the routing allocation that the ``preStop``
hook changed. They do nothing on OpenShift, when the pod cannot download their
helper binary ``dc_util``, or when the StatefulSet has the label
``dc-util-disabled=true``, and they report no error. Clusters created before
operator 2.44.0 have no hooks and the default termination grace period of 30
seconds, and clusters created before 2.54.0 have no ``postStart`` hook. The
operator writes the hooks only when it creates a StatefulSet, so check what a
cluster has:

.. code-block:: console

   $ kubectl -n $NAMESPACE get statefulsets -l app.kubernetes.io/name=$NAME \
       -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.template.spec.terminationGracePeriodSeconds}{"\t"}{.spec.template.spec.containers[?(@.name=="crate")].lifecycle}{"\n"}{end}'

The procedure below does the steps of the hooks by hand.


Before you start
----------------

The examples use these shell variables:

.. code-block:: console

   $ NAMESPACE=<namespace of the cluster>
   $ NAME=<name of the CrateDB resource>
   $ SELECTOR="app.kubernetes.io/component=cratedb,app.kubernetes.io/name=$NAME"

``NAME`` is the ``NAME`` column of ``kubectl get cratedbs``, not
``CLUSTERNAME``. SQL statements are run with the client of your choice, for
example ``crash``, connected to the cluster.

All settings and statements on this page apply to the whole cluster, so they
can be sent to any node that is up. Do not send them to the pod you are about
to decommission, or to one that is still restarting. A connection through the
cluster's Kubernetes service can end up on such a pod. When in doubt, connect
to a specific healthy pod, for example with ``kubectl port-forward``.

Check the following first:

- The cluster is green, and no shard is unassigned or relocating. Query the
  cluster itself, using :ref:`sys.health <cratedb:sys-health>` and
  :ref:`sys.shards <cratedb:sys-shards>`:

  .. code-block:: sql

     SELECT health FROM sys.health ORDER BY severity DESC LIMIT 1;
     SELECT count(*) FROM sys.shards WHERE state <> 'STARTED';

  The health must be ``GREEN`` and the count ``0``. A cluster without tables
  returns no row for the first query, which also counts as green. The health
  that the operator reports on the ``CrateDB`` resource is refreshed only
  periodically, by default every 60 seconds, and can be out of date. Use it
  as a hint, not as the gate.

- Every table and partition has at least one replica, also tables that allow
  a range such as ``0-1``, which can have no replica at all. Without replicas
  the data is lost when its node goes away, unless the volume follows the pod
  (see below). The query returns the tables and partitions that can have none:

  .. code-block:: sql

     SELECT table_schema, table_name, NULL AS partition_ident, number_of_replicas
     FROM information_schema.tables
     WHERE table_schema NOT IN ('sys', 'information_schema', 'pg_catalog')
       AND (number_of_replicas = '0' OR number_of_replicas LIKE '0-%')
     UNION ALL
     SELECT table_schema, table_name, partition_ident, number_of_replicas
     FROM information_schema.table_partitions
     WHERE number_of_replicas = '0' OR number_of_replicas LIKE '0-%';

- You know the current graceful stop and allocation settings, because the
  procedure overrides them and resets them at the end:

  .. code-block:: sql

     SELECT settings['cluster']['graceful_stop'],
            settings['cluster']['routing']['allocation']['enable']
     FROM sys.cluster;

  ``RESET GLOBAL`` removes transient and persistent values alike, and the query
  does not show which of the two a value is. Note the values that you had set
  with ``SET GLOBAL PERSISTENT``, so that you can set them again afterwards.

- You have a recent snapshot.
- The cluster has more than one node. A single-node cluster cannot be
  decommissioned and is unavailable while its pod restarts.
- There is room for the pods to move. The operator allows only one pod of a
  cluster on each Kubernetes node, and a pod whose volume is bound to a zone
  can only run in that zone. Every zone with a node to replace needs at least
  one schedulable node, outside the nodes that you cordon, that runs no pod of
  this cluster. Create the new nodes or node pool first. Otherwise the pod that
  you delete in step 4 stays ``Pending``, and the shards that it held run on a
  single copy until a node is available.
- No change to the StatefulSets is waiting to be rolled out. The StatefulSets
  use the ``OnDelete`` update strategy, so a pod that you delete comes back
  with the current template, for example with the CrateDB image of an upgrade
  that did not finish. Every pod must carry the ``updateRevision`` of its
  StatefulSet in the ``controller-revision-hash`` column:

  .. code-block:: console

     $ kubectl -n $NAMESPACE get statefulsets -l app.kubernetes.io/name=$NAME \
         -o custom-columns=NAME:.metadata.name,REVISION:.status.updateRevision
     $ kubectl -n $NAMESPACE get pods -l $SELECTOR -L controller-revision-hash

  If they differ, let the operator finish its operation first, or plan for the
  pods to come back with the change.


Choose the stop guarantee
-------------------------

:ref:`cluster.graceful_stop.min_availability
<cratedb:cluster.graceful_stop.min_availability>` controls what CrateDB makes
sure of before a node may stop (see also :ref:`Graceful stop
<cratedb:conf_graceful_stop>`). The right value depends on where the data lives:

``PRIMARIES``
   Use it when the data volume follows the pod to its new node, such as EBS,
   Azure Disk or Persistent Disk. The data is not lost with the node, CrateDB
   only has to make sure that every primary has another copy available while
   the pod restarts.

``FULL``
   Use it when the data is on disks local to the node. The data is gone once
   the node is replaced, so every shard must be moved elsewhere first. This
   takes much longer and needs enough free disk space on the remaining nodes.
   Do not restrict shard allocation for it (step 2 is skipped): with
   allocation limited to ``primaries``, CrateDB stops the node without moving
   the replicas away, and the guarantee does not hold. The volume of a pod on a
   local disk is also tied to its node, which step 4 takes care of.


Procedure
---------

1. **Cordon all nodes that you are going to replace**, before draining any of
   them. Otherwise a pod that is evicted from one node can be scheduled onto
   another node that is about to be drained, and is restarted a second time.

   .. code-block:: console

      $ kubectl cordon <node> [<node> ...]

   Then handle one Kubernetes node at a time, and within it one CrateDB pod at
   a time. The steps 2 to 6 are repeated for each CrateDB pod on the node. Do
   not decommission pods of different node definitions in parallel. List the
   pods of this cluster that run on a node with:

   .. code-block:: console

      $ kubectl -n $NAMESPACE get pods -l $SELECTOR -o wide \
          --field-selector spec.nodeName=<node>

   If other CrateDB clusters also have pods on the node, repeat the steps 2 to
   6 for each of them before you drain it. Check for them with:

   .. code-block:: console

      $ kubectl get pods -A -l app.kubernetes.io/component=cratedb -o wide \
          --field-selector spec.nodeName=<node>

2. **For** ``PRIMARIES`` **only: allow only primaries to be allocated** (see
   :ref:`cluster.routing.allocation.enable
   <cratedb:cluster.routing.allocation.enable>`) while a node is down. This avoids
   building replicas on the remaining nodes for a node that is about to
   return:

   .. code-block:: sql

      SET GLOBAL TRANSIENT "cluster.routing.allocation.enable" = 'primaries';

   Use ``primaries`` and not ``new_primaries``, which the `CrateDB rolling
   upgrade guide`_ uses. ``new_primaries`` also stops the primaries of the
   returning node from being recovered.

   With ``FULL``, skip this step, and instead make sure that allocation is not
   restricted. The ``preStop`` hook of a pod that was deleted before can have
   left it at ``primaries``:

   .. code-block:: sql

      SELECT settings['cluster']['routing']['allocation']['enable']
      FROM sys.cluster;

   If the value is not ``all``, run step 5 before you continue.

3. **Decommission the pod.** The CrateDB node name is the node definition
   name followed by the pod's ordinal, for example ``data-hot-0`` for the
   first pod of a ``hot`` data node definition, or ``master-1``. It is not the
   pod name. List the names from :ref:`sys.nodes <cratedb:sys-nodes>` with:

   .. code-block:: sql

      SELECT name FROM sys.nodes ORDER BY name;

   With ``FULL``, first keep shards off the node. The node restarts empty after
   the decommission and rejoins the cluster, and without the exclusion CrateDB
   can move shards back onto it. Exclude it by its ID, which it keeps across
   the restart, and not by its name, which the replacement pod reuses:

   .. code-block:: sql

      SELECT id FROM sys.nodes WHERE name = 'data-hot-0';
      SET GLOBAL TRANSIENT "cluster.routing.allocation.exclude._id" = '<id>';

   Then run :ref:`ALTER CLUSTER DECOMMISSION
   <cratedb:alter_cluster_decommission>`:

   .. code-block:: sql

      SET GLOBAL TRANSIENT "cluster.graceful_stop.min_availability" = 'PRIMARIES';
      SET GLOBAL TRANSIENT "cluster.graceful_stop.timeout" = '720s';
      SET GLOBAL TRANSIENT "cluster.graceful_stop.force" = false;
      ALTER CLUSTER DECOMMISSION 'data-hot-0';

   Use ``FULL`` instead of ``PRIMARIES`` for node-local disks. The
   decommission statement returns immediately. When the decommission has
   finished, the CrateDB process exits. Watch it with:

   .. code-block:: console

      $ kubectl -n $NAMESPACE logs -f <pod> -c crate

   Set :ref:`cluster.graceful_stop.timeout
   <cratedb:cluster.graceful_stop.timeout>` explicitly, because its default is
   2 hours. ``720s`` is the value that the operator's ``preStop`` hook uses. It
   can be too short when the node holds a lot of data, so size the timeout to
   the data on the node. For ``FULL``, size it to the time that moving all the
   data takes, which can be hours. The pod's termination grace period (20
   minutes, 15 on clusters created by older operator versions, and 30 seconds
   on clusters created before 2.44.0) does not limit a decommission that you
   start with SQL, but it does limit the graceful stop that runs when you
   delete the pod in step 4.

   With ``force`` set to ``false``, a decommission that runs into the timeout
   does not stop the node: the process keeps running and the shards stay where
   they are. If that happens, check the free disk space on the other nodes and
   the shards on the node, and run the decommission again with a longer
   timeout. Do not delete the pod while the process is still running.

4. **Move the pod.** After the process has exited, the kubelet restarts the
   container on the same node, even though the node is cordoned, and the node
   joins the cluster again. Delete the pod right away, so that the StatefulSet
   creates it on another node, and wait for it to become Ready:

   .. code-block:: console

      $ kubectl -n $NAMESPACE delete pod <pod>
      $ kubectl -n $NAMESPACE wait --for=create pod/<pod> --timeout=5m
      $ kubectl -n $NAMESPACE wait --for=condition=Ready pod/<pod> --timeout=20m

   The first ``wait`` covers the moment before the StatefulSet has created the
   pod again, in which waiting for ``Ready`` fails with ``NotFound``. It needs
   kubectl 1.31 or later. With an older kubectl, repeat the second command
   until it no longer reports ``NotFound``.

   If the node cannot be left running until the pod is deleted, drain only
   this pod, which honours the ``PodDisruptionBudget``. A drain without the
   selector would also evict CrateDB pods that you have not handled yet:

   .. code-block:: console

      $ kubectl drain <node> --ignore-daemonsets --delete-emptydir-data \
          --pod-selector statefulset.kubernetes.io/pod-name=<pod>

   The ``postStart`` hook resets ``cluster.routing.allocation.enable`` when it
   finds a lock file that a ``preStop`` hook of the pod left behind. The
   restart after a decommission that you started with SQL runs no ``preStop``
   hook, so it normally keeps the setting. A lock file from an earlier stop can
   still trigger a reset. With ``PRIMARIES``, check the setting straight after
   the restart, before you delete the pod, and set ``primaries`` again if it
   changed. A reset when the new pod starts does no harm, because step 5
   resets the setting anyway:

   .. code-block:: sql

      SET GLOBAL TRANSIENT "cluster.routing.allocation.enable" = 'primaries';

   With node-local disks (``FULL``), the pod's volumes are bound to this node,
   and a new pod cannot start elsewhere with them. Before you delete them, wait
   until the node has rejoined after the restart, and make sure that no shard
   is left on it and that every shard has all its copies elsewhere:

   .. code-block:: sql

      SELECT name FROM sys.nodes WHERE name = 'data-hot-0';
      SELECT count(*) FROM sys.shards WHERE node['name'] = 'data-hot-0';
      SELECT health FROM sys.health ORDER BY severity DESC LIMIT 1;
      SELECT count(*) FROM sys.shards WHERE state <> 'STARTED';

   Continue only if the first query returns the node, both counts are ``0``
   and the health is ``GREEN``. A shard that is not assigned to any node
   does not show up in the first count, and a node that has not rejoined yet
   has no shards in it at all. If the node still holds shards, run the
   decommission again.

   Each pod has several claims: one per data disk (``data0-<pod>``,
   ``data1-<pod>``, …) and ``debug-<pod>``. List them, and check which are
   bound to a volume on this node (``spec.nodeAffinity`` of the
   ``PersistentVolume``):

   .. code-block:: console

      $ kubectl -n $NAMESPACE get pod <pod> \
          -o jsonpath='{.spec.volumes[*].persistentVolumeClaim.claimName}'
      $ kubectl -n $NAMESPACE get pvc <claim> -o jsonpath='{.spec.volumeName}'
      $ kubectl get pv <volume> -o jsonpath='{.spec.nodeAffinity}'

   Delete every claim that is bound to this node together with the pod. Any
   one that is left keeps the new pod ``Pending`` on the cordoned node. This
   destroys the data on this node, which ``FULL`` has moved elsewhere.
   Depending on the storage class, the ``PersistentVolume`` has to be deleted
   too:

   .. code-block:: console

      $ kubectl -n $NAMESPACE delete pvc <claim> [<claim> ...] --wait=false
      $ kubectl -n $NAMESPACE delete pod <pod>

   When the new pod is Ready, remove the exclusion from step 3:

   .. code-block:: sql

      RESET GLOBAL "cluster.routing.allocation.exclude._id";

5. **Allow allocation again.** With ``PRIMARIES`` this undoes step 2. With
   ``FULL`` it undoes the ``primaries`` that the pod's ``preStop`` hook can
   have set when you deleted the pod:

   .. code-block:: sql

      RESET GLOBAL "cluster.routing.allocation.enable";

   Use ``RESET GLOBAL`` and not ``SET GLOBAL TRANSIENT ... = 'all'``. A
   transient ``all`` hides a persistent value underneath, which then comes
   back when the cluster loses its transient settings, for example after a
   full cluster restart. If you had set a persistent value yourself, set it
   again once the maintenance is done.

6. **Wait for green** before the next pod, and do not rely on the pod being
   Ready. With allocation limited to ``primaries`` the cluster stays yellow
   after the node returned, until you did step 5. Run the queries from "Before
   you start" again:

   .. code-block:: sql

      SELECT health FROM sys.health ORDER BY severity DESC LIMIT 1;
      SELECT count(*) FROM sys.shards WHERE state <> 'STARTED';

   The cluster is ready for the next step when the health is ``GREEN`` and the
   count is ``0``. Recovery after a restart can take a while on large tables;
   do not shorten it.

7. **Drain the node** once no CrateDB pod of any cluster is left on it, for the
   remaining workloads:

   .. code-block:: console

      $ kubectl drain <node> --ignore-daemonsets --delete-emptydir-data \
          --pod-selector 'app.kubernetes.io/component!=cratedb'

   The selector keeps the drain from evicting a CrateDB node pod that you have
   not handled yet, for example one of another cluster, without the graceful
   stop. Other pods of the clusters, such as backup pods, are drained as usual.

   Then upgrade or remove the node, and continue with the next one.

When the last node is done, remove the graceful stop overrides from step 3,
and verify that ``cluster.routing.allocation.enable`` is ``all`` and no node is
excluded any more:

.. code-block:: sql

   RESET GLOBAL "cluster.graceful_stop.min_availability",
                "cluster.graceful_stop.timeout",
                "cluster.graceful_stop.force";
   SELECT settings['cluster']['routing']['allocation']['enable'],
          settings['cluster']['routing']['allocation']['exclude'],
          settings['cluster']['graceful_stop'] FROM sys.cluster;

``RESET GLOBAL`` removes transient and persistent values, so the settings fall
back to the node configuration or the CrateDB defaults. Set any value that you
noted in "Before you start" again, with ``SET GLOBAL PERSISTENT`` or ``SET
GLOBAL TRANSIENT`` as before.


Managed node pool upgrades
--------------------------

The rolling upgrades of managed Kubernetes services (EKS, AKS, GKE and others)
drain nodes without regard to the state of CrateDB, and give up on the
``PodDisruptionBudget`` after a provider-specific time. Prefer to create a new
node pool, move to it node by node with the procedure above, and delete the old
pool. If you must use the provider's upgrade, use the smallest surge and
parallelism, and pause it whenever the cluster is not green.


If something goes wrong
-----------------------

- If a pod does not become Ready, leave allocation as it is, do not drain
  further nodes, and look at ``kubectl describe pod`` and the namespace events.
  Pods with a zone-bound volume can only run on nodes in that zone.
- If the cluster turned red, stop all maintenance. Do not delete pods or
  volumes. Restore the nodes that were removed if possible, since the missing
  primaries are on their volumes.


.. _CrateDB rolling upgrade guide: https://cratedb.com/docs/guide/admin/upgrade/rolling.html
