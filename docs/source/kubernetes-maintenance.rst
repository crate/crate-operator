.. _kubernetes-maintenance:

Kubernetes Node Maintenance
===========================

This page describes how to replace or upgrade the Kubernetes nodes under a
CrateDB cluster without losing availability. A plain ``kubectl drain`` does not
know where CrateDB keeps its shards, and can stop the node that holds the only
available copy of some data.

In short: cordon the old nodes, then move the CrateDB pods one at a time. For
each pod, decommission the CrateDB node, delete the pod, and wait for the
cluster to be healthy again. Drain a node once it runs no CrateDB pods.

Restarts by the operator itself (upgrades, scaling, compute changes) do not need
this procedure.

.. warning::

   Do not start while the operator is working on the cluster, and do not change
   the ``CrateDB`` resource until the maintenance is done. The operator restarts
   pods and changes ``cluster.routing.allocation.enable`` too. During a restart,
   it sets the ``dc-util-routing-owner`` label (operator 2.63+). Check that the
   label is empty before moving each pod. ``$NAMESPACE`` is the namespace of the
   cluster, and ``$NAME`` the name of the ``CrateDB`` resource, not its
   ``CLUSTERNAME``:

   .. code-block:: console

      $ kubectl -n $NAMESPACE get statefulsets \
          -l app.kubernetes.io/name=$NAME -L dc-util-routing-owner


Why a PodDisruptionBudget is not enough
---------------------------------------

The operator creates a ``PodDisruptionBudget`` with ``maxUnavailable: 1`` for
each node definition. It does not make a drain safe:

- A pod counts as available once it is Ready, while CrateDB may still be
  recovering shards. The next drain can then take down the last copy.
- With several node definitions, a drain can evict one pod of each at once.
- It only limits evictions, not ``kubectl delete pod``, node failures or spot
  reclaims.
- It does not protect a node definition with a single replica.

The ``preStop`` and ``postStart`` hooks (see :ref:`concepts-dc-util`) do not
close this gap. They do nothing on OpenShift, or on self-hosted installations
without :envvar:`DCUTIL_BASE_URL`, and ``preStop`` only works on ``hot`` data
nodes. The procedure below works with or without them.

Clusters created before operator 2.63.0 only have a budget for the first node
definition. Check with ``kubectl -n $NAMESPACE get pdb``, and create the missing
ones, for example for a data node definition named ``hot``:

.. code-block:: yaml

   apiVersion: policy/v1
   kind: PodDisruptionBudget
   metadata:
     name: crate-data-hot-<name>
     namespace: <namespace>
   spec:
     maxUnavailable: 1
     selector:
       matchLabels:
         app.kubernetes.io/component: cratedb
         app.kubernetes.io/name: <name>
         cloud.crate.io/node-name: hot

For dedicated master nodes, use the name ``crate-master-<name>`` and the
``node-name`` value ``master``. Delete these budgets yourself when you delete
the cluster.


Choose the stop guarantee
-------------------------

:ref:`cluster.graceful_stop.min_availability
<cratedb:cluster.graceful_stop.min_availability>` decides what CrateDB ensures
before a node stops (see :ref:`Graceful stop <cratedb:conf_graceful_stop>`):

``PRIMARIES``
   For volumes that follow the pod to its new node, such as EBS, Azure Disk or
   Persistent Disk. Every primary stays available on another node.

``FULL``
   For disks local to the node. All shards move to other nodes first, which can
   take hours and needs enough free disk space there.


Before you start
----------------

.. code-block:: console

   $ NAMESPACE=<namespace of the cluster>
   $ NAME=<name of the CrateDB resource, not its CLUSTERNAME>
   $ SELECTOR="app.kubernetes.io/component=cratedb,app.kubernetes.io/name=$NAME"

Run all SQL as the ``crate`` superuser. ``ALTER CLUSTER DECOMMISSION`` requires
it, and for other users the checks silently leave out tables they have no
privileges on. ``crate`` can only connect from inside a pod. Use any pod except
the one you are moving:

.. code-block:: console

   $ kubectl -n $NAMESPACE exec -it <pod> -c crate -- \
       crash --username crate --verify-ssl=false --hosts https://localhost:4200

Use ``http`` if ``spec.cluster.ssl`` is not set. If you cannot ``exec`` into
pods, use ``kubectl port-forward`` to port 4200 instead.

Then check the following:

.. _kubernetes-maintenance-health:

**Health.** The cluster has more than one node, and these queries return
``GREEN`` (or no row, if there are no tables), ``0``, and the number of CrateDB
pods including masters. Do not rely on the health of the ``CrateDB`` resource,
which lags behind.

.. code-block:: sql

   SELECT health FROM sys.health ORDER BY severity DESC LIMIT 1;
   SELECT count(*) FROM sys.shards WHERE state <> 'STARTED';
   SELECT count(*) FROM sys.nodes;

**Replicas.** Every table and partition has at least one replica. Tables listed
here can have none, and are unavailable or, with node-local disks, at risk of
data loss when a node stops unexpectedly:

.. code-block:: sql

   SELECT table_schema, table_name, NULL AS partition_ident, number_of_replicas
   FROM information_schema.tables
   WHERE table_schema NOT IN ('sys', 'information_schema', 'pg_catalog')
     AND (number_of_replicas = '0' OR number_of_replicas LIKE '0-%')
   UNION ALL
   SELECT table_schema, table_name, partition_ident, number_of_replicas
   FROM information_schema.table_partitions
   WHERE number_of_replicas = '0' OR number_of_replicas LIKE '0-%';

.. _kubernetes-maintenance-full-check:

**Room for the shards** (``FULL`` only). No shard has a copy on every data node.
Such a copy has nowhere to go, and the decommission ends without moving it.
Replace ``3`` with the number of data nodes:

.. code-block:: sql

   SELECT schema_name, table_name, partition_ident, id, count(*) AS copies
   FROM sys.shards
   GROUP BY schema_name, table_name, partition_ident, id
   HAVING count(*) >= 3;

Ignore tables with a range such as ``0-all`` or ``1-all``: CrateDB drops the
extra copy once the node is excluded in step 3. For any other table, add a data
node, or temporarily lower ``number_of_replicas``, but not below one. A cluster
with two data nodes needs a third.

**Room for the pods.** Each zone has a free node for every pod that has to move
within it: schedulable, and without a pod of this cluster. One per zone is
enough if you upgrade nodes in place and uncordon each before you move the next
pod. For ``nodepool: shared``, several pods can share a node, but new nodes need
the label ``cratedb=shared`` and the same taint as the old ones.

Only if :envvar:`CLOUD_PROVIDER` is ``aws``, ``azure``, ``gcp`` or ``stackit``:
keep the new nodes in the same zones as the old ones, because the operator then
enforces an even spread of the pods across zones.

**Backups.** There is a recent snapshot, and none is running: CrateDB does not
move a primary while it is being snapshotted. Suspend the backup ``CronJob``, if
there is one and it is not suspended already:

.. code-block:: console

   $ kubectl -n $NAMESPACE get cronjobs,jobs \
       -l app.kubernetes.io/component=backup,app.kubernetes.io/name=$NAME
   $ kubectl -n $NAMESPACE patch cronjob <cronjob> -p '{"spec":{"suspend":true}}'

Wait until no backup job is active and this query returns no rows:

.. code-block:: sql

   SELECT stmt FROM sys.jobs
   WHERE stmt ILIKE '%CREATE SNAPSHOT%' AND stmt NOT ILIKE '%sys.jobs%';

**Settings.** Note the values that you have set yourself. The procedure resets
them, both transient and persistent:

.. code-block:: sql

   SELECT settings['cluster']['graceful_stop'],
          settings['cluster']['routing']['allocation']['enable'],
          settings['cluster']['routing']['allocation']['exclude']
   FROM sys.cluster;

**Pending changes.** A deleted pod comes back with the current StatefulSet
template, including any change that is not rolled out yet. Every pod's
``controller-revision-hash`` should match the revision of its StatefulSet,
unless you know the difference and want to roll it out, such as the node count
after scaling, or updated :doc:`hooks <dc-util>`:

.. code-block:: console

   $ kubectl -n $NAMESPACE get statefulsets -l app.kubernetes.io/name=$NAME \
       -o custom-columns=NAME:.metadata.name,REVISION:.status.updateRevision
   $ kubectl -n $NAMESPACE get pods -l $SELECTOR -L controller-revision-hash


Procedure
---------

1. **Cordon all nodes that you are going to replace**, so that no pod lands on
   a node that is up next:

   .. code-block:: console

      $ kubectl cordon <node> [<node> ...]

   List the CrateDB pods on a node, including those of other clusters, and run
   steps 2 to 6 for one pod at a time:

   .. code-block:: console

      $ kubectl get pods -A -l app.kubernetes.io/component=cratedb -o wide \
          --field-selector spec.nodeName=<node>

2. **Set the shard allocation.** With ``PRIMARIES``, keep CrateDB from
   rebuilding the replicas of a node that is only gone for a short time. Do not
   use ``new_primaries``, which also blocks the recovery of existing primaries:

   .. code-block:: sql

      SET GLOBAL TRANSIENT "cluster.routing.allocation.enable" = 'primaries';

   With ``FULL``, allocation must be ``all``, or CrateDB stops the node without
   moving its replicas. A ``preStop`` hook may have changed it, so reset it:

   .. code-block:: sql

      RESET GLOBAL "cluster.routing.allocation.enable";

3. **Decommission the node.** Its CrateDB name is not the pod name, but for
   example ``data-hot-0`` or ``master-1`` (see ``sys.nodes``).

   With ``FULL``, first exclude it from allocation, so that no shards move back
   when it restarts. Use the ID, because the replacement pod reuses the name.
   Include any IDs that were already excluded (``'<noted id>,<id>'``):

   .. code-block:: sql

      SELECT id FROM sys.nodes WHERE name = 'data-hot-0';
      SET GLOBAL TRANSIENT "cluster.routing.allocation.exclude._id" = '<id>';

   Then decommission it, with ``FULL`` instead of ``PRIMARIES`` for node-local
   disks:

   .. code-block:: sql

      SET GLOBAL TRANSIENT "cluster.graceful_stop.min_availability" = 'PRIMARIES';
      SET GLOBAL TRANSIENT "cluster.graceful_stop.timeout" = '720s';
      SET GLOBAL TRANSIENT "cluster.graceful_stop.force" = false;
      ALTER CLUSTER DECOMMISSION 'data-hot-0';

   The statement can block until the shards have moved. If your client times out,
   the decommission continues. Follow it with ``kubectl logs -f <pod> -c crate``.
   The process exits when it is done, and the kubelet restarts the container on
   the same node.

   Adjust the timeout to the amount of data. If it is reached, the node keeps
   running: find out what is holding it up, and decommission again with a longer
   timeout. Do not delete the pod while the old process is still running.

   .. warning::

      Before CrateDB 6.4.4, the node can stop at the timeout despite ``force =
      false``. The exit of the process does not prove that the decommission
      succeeded, so do not skip the checks in step 4.

4. **Move the pod.** Wait until the node is back in ``sys.nodes``, then check
   what is left on it:

   .. code-block:: sql

      SELECT count(*) FROM sys.nodes WHERE name = 'data-hot-0';
      SELECT count(*) AS shards, count(*) FILTER (WHERE "primary") AS primaries
      FROM sys.shards
      WHERE node['name'] = 'data-hot-0';
      SELECT health FROM sys.health ORDER BY severity DESC LIMIT 1;

   - ``PRIMARIES``: ``primaries`` must be ``0`` and the health not ``RED``.
   - ``FULL``: ``shards`` must be ``0`` and the health ``GREEN``.

   Otherwise decommission again. If that does not help with ``FULL``, the shards
   have nowhere to go: see :ref:`Room for the shards
   <kubernetes-maintenance-full-check>`.

   With ``PRIMARIES``, also repeat step 2, because the ``postStart`` hook can
   reset the allocation. Delete the pod soon after the check: once the replicas
   have recovered, primaries can move back onto the node.

   **Node-local volumes.** A claim that is bound to this node keeps the new pod
   ``Pending``. Check all claims of the pod, also with ``PRIMARIES``, because
   ``debug-<pod>`` can use a different storage class than the data. A volume is
   local if its ``nodeAffinity`` names the node, not just a zone:

   .. code-block:: console

      $ kubectl -n $NAMESPACE get pod <pod> \
          -o jsonpath='{.spec.volumes[*].persistentVolumeClaim.claimName}'
      $ kubectl -n $NAMESPACE get pvc <claim> -o jsonpath='{.spec.volumeName}'
      $ kubectl get pv <volume> -o jsonpath='{.spec.nodeAffinity}'

   Delete the local claims. This destroys their data, so delete data claims only
   after the ``FULL`` checks above. They are removed once the pod is gone.
   Depending on the storage class, delete the ``PersistentVolume`` too:

   .. code-block:: console

      $ kubectl -n $NAMESPACE delete pvc <claim> [<claim> ...] --wait=false

   Then delete the pod:

   .. code-block:: console

      $ kubectl -n $NAMESPACE delete pod <pod>
      $ kubectl -n $NAMESPACE wait --for=create pod/<pod> --timeout=5m
      $ kubectl -n $NAMESPACE wait --for=condition=Ready pod/<pod> --timeout=20m

5. **Reset the allocation** once the new pod is Ready:

   .. code-block:: sql

      RESET GLOBAL "cluster.routing.allocation.enable";

   With ``FULL``, also remove the exclusion, or set it back to the IDs that you
   noted:

   .. code-block:: sql

      RESET GLOBAL "cluster.routing.allocation.exclude._id";

6. **Wait until the cluster is healthy.** Repeat the :ref:`health queries
   <kubernetes-maintenance-health>` until they return the expected values several
   times in a row, because the health can be stale just after a node rejoins. Do
   not touch the next pod before that. If a node is missing, the next one can
   cost you the quorum or the last copy of a shard.

7. **Drain the node** once no CrateDB pod is left on it. The selector protects
   any that you missed:

   .. code-block:: console

      $ kubectl drain <node> --ignore-daemonsets --delete-emptydir-data \
          --pod-selector 'app.kubernetes.io/component!=cratedb'

   Upgrade or remove the node. After an in-place upgrade, run ``kubectl uncordon
   <node>`` before you continue.

When all nodes are done, reset the graceful stop settings:

.. code-block:: sql

   RESET GLOBAL "cluster.graceful_stop.min_availability",
                "cluster.graceful_stop.timeout",
                "cluster.graceful_stop.force";

Then restore the settings that you noted and any ``number_of_replicas`` that you
lowered, and resume the backup ``CronJob`` if you suspended it.


Managed node pool upgrades
--------------------------

The rolling upgrades of EKS, AKS, GKE and others drain nodes regardless of the
state of CrateDB. If a budget blocks them for too long, they either evict the
pods anyway or fail. Create a new node pool instead where you can, move to it
with the procedure above, and delete the old one. Otherwise, set surge and
parallelism as low as possible, and pause the upgrade whenever the cluster is
not green.

To block evictions of CrateDB pods, set ``maxUnavailable`` of every budget to
``0``. This only works if every node definition has a budget (see `Why a
PodDisruptionBudget is not enough`_), and not against providers that force
evictions:

.. code-block:: console

   $ kubectl -n $NAMESPACE patch pdb <budget> --type merge \
       -p '{"spec":{"maxUnavailable":0}}'

``kubectl delete pod`` still works, so you can follow the procedure. Set the
budgets back to ``1`` afterwards, because the operator does not.


.. _kubernetes-maintenance-openshift:

OpenShift
---------

The Machine Config Operator drains and reboots the nodes of a
``MachineConfigPool`` by itself, for example during a cluster upgrade or after
you apply the ``Tuned`` resource from :doc:`openshift`. Let it pick the nodes,
but move the CrateDB pods yourself:

1. Pause the pool before you start the change. Keep its ``maxUnavailable`` at
   ``1``:

   .. code-block:: console

      $ oc patch machineconfigpool <pool> --type merge -p '{"spec":{"paused":true}}'

2. Go through `Before you start`_, and set the budgets of all CrateDB clusters in
   the pool to ``0`` (see `Managed node pool upgrades`_).
3. Start the change, and set ``paused`` back to ``false``. The Machine Config
   Operator cordons a node and keeps trying to drain it, but the budgets block
   it.
4. Run steps 2 to 6 for each CrateDB pod on that node. The Machine Config
   Operator then reboots and uncordons the node, and goes on to the next one.
5. When all nodes are updated, finish the procedure as usual, and set the budgets
   back to ``1``.

A pod can land on a node that is still to be updated, and then has to move
again.


If something goes wrong
-----------------------

Stop, and do not touch any more nodes.

- If a pod does not become Ready, leave the allocation as it is, and check
  ``kubectl describe pod`` and the namespace events.
- If the cluster turns red, do not delete any pods or volumes. If possible, bring
  back the removed nodes: the missing primaries are on their volumes.
