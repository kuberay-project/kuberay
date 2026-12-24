# Kubernetes Workload-Aware Scheduling

This guide explains how to use KubeRay's Kubernetes Workload-Aware Scheduling (WAS). It gang schedules an entire
RayCluster — the head and all worker groups — as a single atomic unit by integrating RayCluster pods with the in-tree
Kubernetes `scheduling.k8s.io` Workload and PodGroup APIs and the default Kubernetes scheduler.

> **Scope of this guide.** This release targets the `scheduling.k8s.io/v1alpha3` API served by Kubernetes 1.38.

## Overview

Distributed AI/ML workloads on Kubernetes can suffer from partial scheduling. Some pods in a group get scheduled and
hold expensive nodes idle while waiting for the remaining pods, or partially scheduled groups block other workloads
indefinitely. Gang scheduling solves this by treating a group of pods as an atomic unit.

Kubernetes WAS uses the in-tree Kubernetes `scheduling.k8s.io` Workload and PodGroup APIs.
Unlike Volcano, YuniKorn, or other external schedulers, it keeps pods on the Kubernetes default scheduler and sets
`spec.schedulingGroup` on each pod to connect it to its PodGroup.

## Prerequisites

- Kubernetes 1.38, which serves `scheduling.k8s.io/v1alpha3`.
- `scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true` in the kube-apiserver runtime config. KubeRay uses
  v1alpha3, while kube-scheduler's GenericWorkload integration requires v1beta1 to be served as well.
- `GenericWorkload=true` on the kube-apiserver, kube-controller-manager, and kube-scheduler.

## Enable Kubernetes WAS

Kubernetes WAS is gated by the KubeRay `KubernetesWAS` feature gate (alpha, disabled by default). **Enabling the
feature gate is all that is required to turn it on** — no other operator configuration is needed.

With Helm, add the feature gate:

```yaml
# values.yaml
featureGates:
  - name: KubernetesWAS
    enabled: true
```

```bash
helm install kuberay-operator helm-chart/kuberay-operator \
  --set 'featureGates[0].name=KubernetesWAS' \
  --set 'featureGates[0].enabled=true'
```

With operator flags, pass:

```bash
--feature-gates=KubernetesWAS=true
```

Kubernetes WAS is mutually exclusive with KubeRay's external batch scheduler integrations (Volcano, YuniKorn, KAI,
scheduler-plugins); enable only one at a time.

### Opt in per RayCluster

While the feature gate is enabled operator-wide, gang scheduling is applied to a RayCluster only when it carries the
opt-in label:

```yaml
metadata:
  labels:
    ray.io/gang-scheduling-enabled: "true"
```

This is the same label used by KubeRay's other gang-scheduling integrations. RayClusters without the label are
scheduled normally, pod by pod.

## Behavior

Without a topology annotation, a RayCluster is scheduled as a single PodGroup:

- **All-or-nothing.** Without autoscaling, the head pod and every worker-group pod are scheduled together. If the cluster
  cannot fit in full, none of its pods start — they stay `Pending` until there is room for the entire cluster. This avoids
  partial startups that hold expensive nodes idle.
- **What counts toward the gang.** One head pod plus the desired replicas of every worker group. A multi-host group
  contributes `replicas × numOfHosts` pods. Suspended worker groups contribute nothing.
- **Default scheduler.** Pods are placed by the standard Kubernetes scheduler; there is no separate scheduler to
  install or run.
- **Editing and scaling.** Changing worker groups or replica counts is picked up automatically — the gang size is
  updated in place on the existing Workload and PodGroup.
- **Autoscaling.** Autoscaling RayClusters (`enableInTreeAutoscaling: true`) are gang scheduled at a floor of
  one head pod plus the sum of `minReplicas × numOfHosts` across non-suspended worker groups. The autoscaler can
  then add pods above that floor; those extra pods schedule individually once the gang is initially scheduled
  and capacity is available.
- **Suspend and resume.** Suspending a RayCluster deletes its pods but keeps the Workload and PodGroup in place;
  resuming reuses them so the recreated pods rejoin the same gang.
- **Cleanup.** The scheduling resources are garbage collected automatically when the RayCluster is deleted.

You can confirm a cluster is being gang scheduled by checking that its pods carry a scheduling group:

```bash
kubectl get pods -n <namespace> -l ray.io/cluster=<raycluster-name> \
  -o custom-columns=NAME:.metadata.name,GROUP:.spec.schedulingGroup.podGroupName
```

## Topology-aware worker groups

To keep each worker group within its own topology domain, enable `TopologyAwareWorkloadScheduling=true` and
`CompositePodGroup=true` on kube-apiserver and kube-scheduler, in addition to the prerequisites above.
These Kubernetes 1.38 features are disabled by default. KubeRay's annotation interface remains alpha.

Add the `ray.io/topology-key` annotation to the Pod template of each worker group to co-locate when creating
the RayCluster:

```yaml
metadata:
  labels:
    ray.io/gang-scheduling-enabled: "true"
spec:
  workerGroupSpecs:
  - groupName: training
    numOfHosts: 4
    template:
      metadata:
        annotations:
          ray.io/topology-key: example.com/rack
  - groupName: data
    template:
      metadata:
        annotations:
          ray.io/topology-key: topology.kubernetes.io/zone
          ray.io/topology-scope: worker-group
```

The value is a **node label key**, not a label value. The pods covered by the scope must share one value of that
key; Kubernetes chooses the domain. This is a hard placement constraint, not a preference. Different worker groups
can use different keys and different domains. The annotations are not supported on the head Pod template.

The optional `ray.io/topology-scope` annotation sets which pods share a domain:

- `replica` (default): each multi-host replica. Different replicas can use different domains. Requires
  `numOfHosts` greater than 1.
- `worker-group`: every pod in the worker group.

KubeRay creates one Workload with this hierarchy:

```text
<raycluster>-cluster               CompositePodGroup: admits all participating groups together
  <raycluster>.head                PodGroup: one head pod, no topology constraint
  <raycluster>.wg-training         CompositePodGroup: admits the training replicas together
    <raycluster>.wg-training.<id>  PodGroup: one training replica, same rack
  <raycluster>.wg-data             PodGroup: data workers, same zone
```

Every worker group gets its own PodGroup, including groups without the annotation, which have no topology
constraint. A group with replica scope gets a CompositePodGroup instead, and KubeRay creates and deletes a
PodGroup per replica as replicas are added and removed. Pods reference their leaf PodGroup; neither the head
nor the root constrains the whole RayCluster to one domain. Without the annotation on any worker group, the
existing single-PodGroup behavior is unchanged.

### Topology limitations

- At most seven participating worker groups are supported, plus the head (the API allows eight child templates).
- Participating worker group names must be lowercase DNS labels of at most 60 characters, or 52 with replica scope.
- A worker group's gang floor is `replicas × numOfHosts`, or `minReplicas × numOfHosts` with autoscaling. With
  replica scope it is counted in replicas. Suspended and zero-floor groups keep their PodGroup but do not hold
  back the rest of the RayCluster.
- The worker groups, their order, topology keys, and scopes are fixed at creation. Recreate the RayCluster to
  change them or switch between flat and composite layouts.
- Replica changes within that layout update the gang sizes in place. With worker-group scope, additional pods
  remain constrained to their group's domain and can stay `Pending` even if another domain has spare capacity.
- Suspend/resume retains the hierarchy, as in flat mode, including for individual worker groups. Deleting the
  RayCluster garbage collects it.
- Missing APIs, invalid annotations, and detected dropped topology constraints stop reconciliation rather than
  silently falling back to ordinary scheduling. KubeRay cannot discover kube-scheduler's feature gates;
  administrators must enable both gates there.

## Preemption policy

By default a scheduled gang can preempt lower-priority pods to make room (`PreemptLowerPriority`). You can also mark a
gang as non-preempting (`Never`) so it waits for capacity rather than evicting other workloads.

This is controlled through a Kubernetes `PriorityClass`: KubeRay copies the head pod's `priorityClassName` onto the
Workload and PodGroup, along with an explicitly set `preemptionPolicy`. If the policy is omitted, Kubernetes admission
resolves it on the PodGroup from the PriorityClass; the Workload template's policy remains unset. Kubernetes admission
also resolves the PodGroup's numeric priority and validates any explicit policy against the class.
In topology mode, the same settings apply to every CompositePodGroup and PodGroup in the hierarchy.
To use it:

1. Create a `PriorityClass` with the desired policy:

   ```yaml
   apiVersion: scheduling.k8s.io/v1
   kind: PriorityClass
   metadata:
     name: ray-no-preemption
   value: 1000
   preemptionPolicy: Never
   ```

2. Assign it to **all** Ray pods (the head and every worker group):

   ```yaml
   # In each RayCluster pod template (head and workers):
   spec:
     priorityClassName: ray-no-preemption
   ```

All pods in the gang must use the **same** `PriorityClass` — the Kubernetes scheduler requires every pod in a PodGroup
to have the PodGroup's priority and preemption policy.

## Limitations

- This release is tied to the Kubernetes `scheduling.k8s.io/v1alpha3` alpha API served by Kubernetes 1.38.
- The entire RayCluster is scheduled as one gang. Without autoscaling, partial scheduling of a subset of worker groups
  is not supported; if the cluster cannot be scheduled in full, none of its pods are scheduled.
- `spec.schedulingGroup` on pods is immutable. If you add the opt-in label to an already-running RayCluster, existing
  pods will not get a scheduling group until they are recreated.
- **Alpha upgrade limitation.** Existing autoscaling RayClusters whose pods were created while WAS was skipped are
  not automatically migrated. Recreate these clusters after upgrading the operator to avoid mixed PodGroup membership
  that can leave new pods `Pending`.
- Priority fields are fixed when scheduling resources are created. Recreate the RayCluster to change its PriorityClass.

## Troubleshooting

### Pods stay Pending

If a cluster's pods never leave `Pending`, the gang may not have enough members or capacity to meet `minCount`.
Check that the cluster fits (enough nodes and resources for the head plus all minimum workers when autoscaling is
enabled, or all desired workers otherwise) and inspect pod events:

```bash
kubectl describe pod <pod-name> -n <namespace>
```

If pods are gated even though there appears to be capacity, confirm the cluster meets the [prerequisites](#prerequisites)
(the alpha API is served and `GenericWorkload` is enabled on the control plane).
For topology mode, also check both topology feature gates and that each constrained group's gang floor fits
within a single domain carrying the requested node label key.

### A running RayCluster did not start gang scheduling

The pod scheduling group is set at pod creation and is immutable. If you add the `ray.io/gang-scheduling-enabled` label
to an already-running RayCluster, existing pods are not affected — they pick up gang scheduling only when recreated.

### The gang's preemption policy is not applied

If a gang still preempts when you expected `Never`, check that **every** Ray pod (head and all worker groups)
references the same `PriorityClass` with `preemptionPolicy: Never`. Pods in a gang must have matching priorities and
preemption policies.

If the PodGroup's `preemptionPolicy` is unset, check that the cluster runs Kubernetes 1.38 and has the `Priority`
admission controller enabled. An unset policy in the Workload template is expected when the head template omits it.
