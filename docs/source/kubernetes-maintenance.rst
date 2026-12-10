.. _kubernetes-maintenance:

Kubernetes Node Maintenance
===========================

The Kubernetes nodes that run a CrateDB cluster need maintenance from time to
time: a new node image, a Kubernetes upgrade, or a move to a new node pool.
Kubernetes does this by draining nodes, but a drain does not know where
CrateDB keeps its shards. It can stop a node that holds the only available copy
of some data, and the cluster turns red.

This page describes how to replace nodes safely. In short: cordon the old
nodes, then move the CrateDB pods off them one at a time. For each pod, CrateDB
first makes sure that its data stays available, then the pod moves to a new
node, and you wait for the cluster to be green again before you continue. Once
a node runs no CrateDB pods, you drain and replace it as usual.

Restarts that the operator performs itself (version upgrades, scaling, compute
changes) do not need this procedure. The operator restarts one pod at a time
and waits for the cluster to be healthy in between. It relies on the
``preStop`` hook to drain each node first, though, and where that hook does
nothing (see below), the node stops without draining.

The commands on this page use the shell variables from `Before you start`_.

.. warning::

   Do not start node maintenance while the operator is running an operation on
   the cluster, such as an upgrade, a scale or a restart, and do not change the
   ``CrateDB`` resource until the maintenance is done. The operator restarts
   pods and manages ``cluster.routing.allocation.enable`` during those
   operations, and would interfere with your steps.

   During a restart, the operator sets the ``dc-util-routing-owner`` label on
   the cluster's StatefulSets (operator 2.63+). Before each pod,
   check that this column is empty, and look at the operator logs for the
   cluster:

   .. code-block:: console

      $ kubectl -n $NAMESPACE get statefulsets \
          -l app.kubernetes.io/name=$NAME -L dc-util-routing-owner


Why a ``PodDisruptionBudget`` is not enough
-------------------------------------------

The operator creates a ``PodDisruptionBudget`` with ``maxUnavailable: 1``, but
that does not make a node drain safe for CrateDB. A pod counts as available as
soon as it is Ready, while CrateDB may still be recovering shards, so the next
drain can take down a primary and its only replica together.

If the cluster has several node definitions in ``spec.nodes`` (for example
dedicated master nodes), each has its own budget, so a single drain can evict
one pod from each of them at once. Clusters created before operator 2.63.0
have a budget for the first node definition only. Check that every node
definition has one:

.. code-block:: console

   $ kubectl -n $NAMESPACE get pdb -o wide

Without a budget, ``kubectl drain`` and managed node pool upgrades can evict
all pods of a node definition at once. Do not use them on nodes that run such
pods.

Even where a budget exists, it does not protect the pods in every case:

- A budget only limits evictions. ``kubectl delete pod``, ``kubectl drain
  --disable-eviction``, a failed node and the reclaim of a spot or preemptible
  node all stop pods without asking it.
- ``maxUnavailable: 1`` lets a drain evict the only pod of a node definition
  that has one replica, for example a single-node cluster.

The operator also adds a ``preStop`` hook that stops CrateDB gracefully, and a
``postStart`` hook that resets the routing allocation changed by the
``preStop`` hook (see :ref:`concepts-dc-util`). The hooks silently do nothing:

- on OpenShift.
- on self-hosted installations, unless :envvar:`DCUTIL_BASE_URL` points to a
  ``dc_util`` that you host yourself (see :doc:`dc-util`).
- for the ``preStop`` hook, on pods of node definitions other than the
  ``hot`` data nodes, such as dedicated master nodes.

The procedure below does the work of the hooks by hand, so it works whether
they run or not.


Before you start
----------------

The examples use these shell variables:

.. code-block:: console

   $ NAMESPACE=<namespace of the cluster>
   $ NAME=<name of the CrateDB resource>
   $ SELECTOR="app.kubernetes.io/component=cratedb,app.kubernetes.io/name=$NAME"

``NAME`` is the ``NAME`` column of ``kubectl get cratedbs``, not
``CLUSTERNAME``. Run the SQL statements with any client, for example
``crash``.

All settings and statements on this page apply to the whole cluster, so you
can send them to any node that is up, except the pod you are about to
decommission or one that is still restarting. A connection through the
cluster's Kubernetes service can land on such a pod. If in doubt, connect to a
specific healthy pod, for example with ``kubectl port-forward``.

Check the following first:

- The cluster has more than one node. A single-node cluster cannot be
  decommissioned and is unavailable while its pod restarts.

- The cluster is green, and no shard is unassigned or relocating. Ask the
  cluster itself, with :ref:`sys.health <cratedb:sys-health>` and
  :ref:`sys.shards <cratedb:sys-shards>`:

  .. code-block:: sql

     SELECT health FROM sys.health ORDER BY severity DESC LIMIT 1;
     SELECT count(*) FROM sys.shards WHERE state <> 'STARTED';

  The health must be ``GREEN`` and the count ``0``. A cluster without tables
  returns no row for the first query, which also counts as green. Do not rely
  on the health shown on the ``CrateDB`` resource: the operator only refreshes
  it periodically, by default every 60 seconds.

- Every table and partition has at least one replica. This includes tables
  with a range such as ``0-1``, which can end up with none. Without a replica,
  the data is lost when its node goes away, unless the volume follows the pod
  (see `Choose the stop guarantee`_). This query lists the tables and
  partitions that can have no replica:

  .. code-block:: sql

     SELECT table_schema, table_name, NULL AS partition_ident, number_of_replicas
     FROM information_schema.tables
     WHERE table_schema NOT IN ('sys', 'information_schema', 'pg_catalog')
       AND (number_of_replicas = '0' OR number_of_replicas LIKE '0-%')
     UNION ALL
     SELECT table_schema, table_name, partition_ident, number_of_replicas
     FROM information_schema.table_partitions
     WHERE number_of_replicas = '0' OR number_of_replicas LIKE '0-%';

- You have noted the current graceful stop and allocation settings. The
  procedure changes them and resets them at the end:

  .. code-block:: sql

     SELECT settings['cluster']['graceful_stop'],
            settings['cluster']['routing']['allocation']['enable'],
            settings['cluster']['routing']['allocation']['exclude']
     FROM sys.cluster;

  The procedure uses ``RESET GLOBAL``, which removes transient and persistent
  values alike, so that no transient value is left hiding a persistent one.
  The query does not tell the two apart. Note the values that you set
  yourself, so that you can restore them afterwards.

- You have a recent snapshot.
- There is room for the pods to move. The operator runs at most one pod of a
  cluster on each Kubernetes node, and a pod whose volume is bound to a zone
  can only run in that zone. So every zone with a node to replace needs at
  least one schedulable node that is not cordoned and runs no pod of this
  cluster. Create the new nodes or node pool first. Otherwise the pod that you
  delete in step 4 stays ``Pending``, and its shards are down to a single copy
  until a node becomes available.

- No change to the StatefulSets is waiting to be rolled out. The StatefulSets
  use the ``OnDelete`` update strategy, so a pod that you delete comes back
  with the current template, for example with the CrateDB image of an
  unfinished upgrade. Every pod must show the ``updateRevision`` of its
  StatefulSet in the ``controller-revision-hash`` column:

  .. code-block:: console

     $ kubectl -n $NAMESPACE get statefulsets -l app.kubernetes.io/name=$NAME \
         -o custom-columns=NAME:.metadata.name,REVISION:.status.updateRevision
     $ kubectl -n $NAMESPACE get pods -l $SELECTOR -L controller-revision-hash

  If they differ, let the operator finish its operation first, or expect the
  pods to come back with the change.

  If you only updated the hooks as described in :doc:`dc-util`, the
  difference is expected, and the procedure rolls it out.


Choose the stop guarantee
-------------------------

:ref:`cluster.graceful_stop.min_availability
<cratedb:cluster.graceful_stop.min_availability>` decides what CrateDB must
ensure before a node is allowed to stop (see also :ref:`Graceful stop
<cratedb:conf_graceful_stop>`). The right value depends on where the data
lives:

``PRIMARIES``
   Use it when the data volume follows the pod to its new node, as with EBS,
   Azure Disk or Persistent Disk. The data survives the node, so CrateDB only
   has to keep every primary available on another node while the pod
   restarts.

``FULL``
   Use it when the data is on disks local to the node. The data is gone once
   the node is replaced, so every shard has to move elsewhere first. This
   takes much longer and needs enough free disk space on the remaining nodes.
   Skip step 2 and do not restrict shard allocation: with allocation limited
   to ``primaries``, CrateDB stops the node without moving its replicas away,
   and the guarantee does not hold. Step 4 also covers the volumes, which are
   tied to the node.


Procedure
---------

Expect this to take a while: one pod after another stops gracefully, starts on
a new node, and waits for its shards to recover.

1. **Cordon all nodes that you are going to replace**, before you drain any of
   them. Otherwise a pod evicted from one node can land on another node that is
   about to be drained, and has to restart a second time.

   .. code-block:: console

      $ kubectl cordon <node> [<node> ...]

   Then work through the nodes one at a time, and through the CrateDB pods on
   each node one at a time. Repeat steps 2 to 6 for every pod. List the pods
   of this cluster on a node with:

   .. code-block:: console

      $ kubectl -n $NAMESPACE get pods -l $SELECTOR -o wide \
          --field-selector spec.nodeName=<node>

   If pods of other CrateDB clusters run on the node as well, repeat steps 2 to
   6 for them before you drain it. Find them with:

   .. code-block:: console

      $ kubectl get pods -A -l app.kubernetes.io/component=cratedb -o wide \
          --field-selector spec.nodeName=<node>

2. **For** ``PRIMARIES`` **only: allow only primaries to be allocated** (see
   :ref:`cluster.routing.allocation.enable
   <cratedb:cluster.routing.allocation.enable>`). This keeps CrateDB from
   rebuilding the replicas of a node that is only gone for a short time:

   .. code-block:: sql

      SET GLOBAL TRANSIENT "cluster.routing.allocation.enable" = 'primaries';

   The `CrateDB rolling upgrade guide`_ uses the same value. Do not use
   ``new_primaries``: it also keeps the primaries of the returning node from
   being recovered.

   With ``FULL``, skip this step, but make sure that allocation is not
   restricted. The ``preStop`` hook of an earlier pod may have left it at
   ``primaries``:

   .. code-block:: sql

      SELECT settings['cluster']['routing']['allocation']['enable']
      FROM sys.cluster;

   If the value is not ``all``, run step 5 before you continue.

3. **Decommission the pod.** The CrateDB node name is the node definition name
   followed by the pod's ordinal, for example ``data-hot-0`` for the first pod
   of a ``hot`` data node definition, or ``master-1``. It differs from the pod
   name. List the node names from :ref:`sys.nodes <cratedb:sys-nodes>`:

   .. code-block:: sql

      SELECT name FROM sys.nodes ORDER BY name;

   With ``FULL``, first exclude the node from shard allocation. After the
   decommission, the node restarts empty and rejoins the cluster, and CrateDB
   could otherwise move shards back onto it. Exclude it by its ID, which
   survives the restart, not by its name, which the replacement pod reuses:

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

   For node-local disks, use ``FULL`` instead of ``PRIMARIES``. The statement
   returns immediately, and the CrateDB process exits once the decommission is
   done. Follow it with:

   .. code-block:: console

      $ kubectl -n $NAMESPACE logs -f <pod> -c crate

   Always set :ref:`cluster.graceful_stop.timeout
   <cratedb:cluster.graceful_stop.timeout>`, because its default is 2 hours.
   ``720s`` is a starting point. Adjust it to the amount of data on the node,
   and for ``FULL`` to the time it takes to move all of it, which can be
   hours. The pod's termination grace period does not limit a decommission
   started with SQL.

   With ``force`` set to ``false``, a decommission that hits the timeout does
   not stop the node: the process keeps running, and the shards stay where
   they are. In that case, check the free disk space on the other nodes and
   the shards left on this one, and run the decommission again with a longer
   timeout. Do not delete the pod while the process is still running.

4. **Move the pod.** Once the process has exited, the kubelet restarts the
   container on the same node (cordoning does not prevent this), and the node
   rejoins the cluster. Do the checks below for your stop guarantee, then
   delete the pod, so that the StatefulSet recreates it on another node.

   With ``PRIMARIES``, check ``cluster.routing.allocation.enable`` after the
   container has restarted, because the ``postStart`` hook can reset it. If it
   is no longer ``primaries``, set it again:

   .. code-block:: sql

      SET GLOBAL TRANSIENT "cluster.routing.allocation.enable" = 'primaries';

   With ``FULL``, the pod's volumes are bound to this node, and a new pod cannot
   use them elsewhere. Before you delete them, wait until the node has rejoined,
   and make sure that no shard is left on it and that every shard has all its
   copies elsewhere:

   .. code-block:: sql

      SELECT name FROM sys.nodes WHERE name = 'data-hot-0';
      SELECT count(*) FROM sys.shards WHERE node['name'] = 'data-hot-0';
      SELECT health FROM sys.health ORDER BY severity DESC LIMIT 1;
      SELECT count(*) FROM sys.shards WHERE state <> 'STARTED';

   Continue only if the first query returns the node, both counts are ``0``,
   and the health is ``GREEN``. If the node still holds shards, run the
   decommission again.

   Each pod has several claims: one per data disk (``data0-<pod>``,
   ``data1-<pod>``, …) and ``debug-<pod>``. List them, and find the ones bound
   to a volume on this node (``spec.nodeAffinity`` of the
   ``PersistentVolume``):

   .. code-block:: console

      $ kubectl -n $NAMESPACE get pod <pod> \
          -o jsonpath='{.spec.volumes[*].persistentVolumeClaim.claimName}'
      $ kubectl -n $NAMESPACE get pvc <claim> -o jsonpath='{.spec.volumeName}'
      $ kubectl get pv <volume> -o jsonpath='{.spec.nodeAffinity}'

   Delete all of these claims along with the pod. A claim that is left behind
   keeps the new pod ``Pending`` on the cordoned node. This destroys the data
   on this node, which ``FULL`` has already moved elsewhere. Depending on the
   storage class, you may have to delete the ``PersistentVolume`` too. Mark
   the claims for deletion first. Kubernetes removes them once the pod is
   gone:

   .. code-block:: console

      $ kubectl -n $NAMESPACE delete pvc <claim> [<claim> ...] --wait=false

   Then, with either guarantee, delete the pod and wait for it to become Ready:

   .. code-block:: console

      $ kubectl -n $NAMESPACE delete pod <pod>
      $ kubectl -n $NAMESPACE wait --for=create pod/<pod> --timeout=5m
      $ kubectl -n $NAMESPACE wait --for=condition=Ready pod/<pod> --timeout=20m

   With ``PRIMARIES``, if you cannot keep the node running until you delete
   the pod, drain just this pod instead. The drain respects the
   ``PodDisruptionBudget``. Without the selector, it would also evict CrateDB
   pods that you have not handled yet:

   .. code-block:: console

      $ kubectl drain <node> --ignore-daemonsets --delete-emptydir-data \
          --pod-selector statefulset.kubernetes.io/pod-name=<pod>

   With ``FULL``, once the new pod is Ready, remove the exclusion from step 3.
   If you noted an exclusion in `Before you start`_, set that one again
   instead:

   .. code-block:: sql

      RESET GLOBAL "cluster.routing.allocation.exclude._id";

5. **Allow allocation again.** With ``PRIMARIES``, this undoes step 2. With
   ``FULL``, it undoes the ``primaries`` that the pod's ``preStop`` hook may
   have set when you deleted the pod:

   .. code-block:: sql

      RESET GLOBAL "cluster.routing.allocation.enable";

   Use ``RESET GLOBAL``, not ``SET GLOBAL TRANSIENT ... = 'all'``. If you
   noted a value in `Before you start`_, set it again when the maintenance is
   done.

6. **Wait for green** before you move on to the next pod. A Ready pod is not
   enough: while allocation is limited to ``primaries``, the cluster stays
   yellow until step 5. Run the queries from `Before you start`_ again:

   .. code-block:: sql

      SELECT health FROM sys.health ORDER BY severity DESC LIMIT 1;
      SELECT count(*) FROM sys.shards WHERE state <> 'STARTED';

   Continue when the health is ``GREEN`` and the count is ``0``. On large
   tables, recovery can take a while. Let it finish: it is what keeps the next
   pod from taking down the last copy of a shard.

7. **Drain the node** once no CrateDB pod of any cluster is left on it, to
   move the remaining workloads:

   .. code-block:: console

      $ kubectl drain <node> --ignore-daemonsets --delete-emptydir-data \
          --pod-selector 'app.kubernetes.io/component!=cratedb'

   The selector keeps the drain from evicting a CrateDB pod that you have not
   handled yet, for example one of another cluster, without a graceful stop.
   Other pods of the clusters, such as backup pods, are drained as usual.

   Then upgrade or remove the node, and continue with the next one.

When the last node is done, remove the graceful stop settings from step 3, and
check that ``cluster.routing.allocation.enable`` is ``all`` and that no node is
excluded any more:

.. code-block:: sql

   RESET GLOBAL "cluster.graceful_stop.min_availability",
                "cluster.graceful_stop.timeout",
                "cluster.graceful_stop.force";
   SELECT settings['cluster']['routing']['allocation']['enable'],
          settings['cluster']['routing']['allocation']['exclude'],
          settings['cluster']['graceful_stop'] FROM sys.cluster;

Then restore any value that you noted in `Before you start`_.


Managed node pool upgrades
--------------------------

The rolling upgrades of managed Kubernetes services (EKS, AKS, GKE and others)
drain nodes regardless of the state of CrateDB. When the
``PodDisruptionBudget`` blocks a drain for too long, some providers evict the
pods anyway after a timeout, while others fail the upgrade unless you force it,
which leaves a partly upgraded node pool. Where you can, create a new node
pool instead, move to it node by node with the procedure above, and delete the
old pool. If you have to use the provider's upgrade, set surge and parallelism
as low as possible, and pause it whenever the cluster is not green.

To keep a provider's upgrade or any other drain from evicting CrateDB pods,
set ``maxUnavailable`` of each budget to ``0``:

.. code-block:: console

   $ kubectl -n $NAMESPACE get pdb
   $ kubectl -n $NAMESPACE patch pdb <budget> --type merge \
       -p '{"spec":{"maxUnavailable":0}}'

This also blocks the drains in the procedure above, so set it back to ``1``
before you move pods yourself. The operator creates the budgets only when it
creates the cluster or a node definition, and does not reset them, so a value
of ``0`` stays until you change it. A provider that forces evictions after a
timeout still evicts the pods, and one that does not leaves the upgrade
stuck.


If something goes wrong
-----------------------

Stop before you change anything else. A problem is much easier to fix with one
node out than with several.

- If a pod does not become Ready, leave allocation as it is, do not drain any
  more nodes, and check ``kubectl describe pod`` and the namespace events. A
  pod with a zone-bound volume can only run on nodes in that zone.
- If the cluster turns red, stop all maintenance, and do not delete any pods
  or volumes. If possible, bring back the nodes that were removed: the
  missing primaries are on their volumes.


.. _CrateDB rolling upgrade guide: https://docs.cratedb.com/projects/guide/admin/upgrade/rolling.html
