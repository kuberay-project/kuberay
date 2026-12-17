# Kubernetes Workload-Aware Scheduling

This guide explains how to use KubeRay's Kubernetes Workload-Aware Scheduling (WAS). It gang schedules an entire
RayCluster — the head and all worker groups — as a single atomic unit by integrating RayCluster pods with the in-tree
Kubernetes `scheduling.k8s.io` Workload and PodGroup APIs and the default Kubernetes scheduler.

> **Scope of this guide.** This release targets the `scheduling.k8s.io/v1alpha3` API served by Kubernetes 1.37.

## Overview

Distributed AI/ML workloads on Kubernetes can suffer from partial scheduling. Some pods in a group get scheduled and
hold expensive nodes idle while waiting for the remaining pods, or partially scheduled groups block other workloads
indefinitely. Gang scheduling solves this by treating a group of pods as an atomic unit.

Kubernetes WAS uses the in-tree Kubernetes `scheduling.k8s.io` Workload and PodGroup APIs.
Unlike Volcano, YuniKorn, or other external schedulers, it keeps pods on the Kubernetes default scheduler and sets
`spec.schedulingGroup` on each pod to connect it to its PodGroup.

## Prerequisites

- Kubernetes 1.37, which serves `scheduling.k8s.io/v1alpha3`.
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

Once enabled and opted in, a RayCluster is scheduled as a single gang:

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

## Limitations

- This release is tied to the Kubernetes `scheduling.k8s.io/v1alpha3` alpha API served by Kubernetes 1.37.
- The entire RayCluster is scheduled as one gang. Without autoscaling, partial scheduling of a subset of worker groups
  is not supported; if the cluster cannot be scheduled in full, none of its pods are scheduled.
- `spec.schedulingGroup` on pods is immutable. If you add the opt-in label to an already-running RayCluster, existing
  pods will not get a scheduling group until they are recreated.
- **Alpha upgrade limitation.** Existing autoscaling RayClusters whose pods were created while WAS was skipped are
  not automatically migrated. Recreate these clusters after upgrading the operator to avoid mixed PodGroup membership
  that can leave new pods `Pending`.
- **Do not set `priorityClassName` or `preemptionPolicy` on the pod templates of a gang-scheduled RayCluster.**
  KubeRay does not yet propagate them to the Workload or PodGroup (tracked in
  [#5422](https://github.com/kuberay-project/kuberay/pull/5422)), and kube-scheduler requires every pod in a gang to
  have the same priority as its PodGroup, so mismatched priorities leave pods `Pending`.

## Troubleshooting

### Inspect scheduling events

KubeRay records an event on the RayCluster each time it creates, updates, or deletes the Workload or PodGroup,
and a `Warning` event when one of those operations fails or a same-named Workload or PodGroup is owned by
another object. List them with:

```bash
kubectl get events.events.k8s.io -n <namespace> \
  --field-selector regarding.name=<raycluster-name>,reportingController=batch-scheduler
```

| Reason | Type | Meaning |
| --- | --- | --- |
| `CreatedWorkload`, `CreatedPodGroup` | Normal | Scheduling resource created. |
| `UpdatedWorkload`, `UpdatedPodGroup` | Normal | Gang `minCount` patched in place, or the PodGroup protection finalizer removed. |
| `DeletedWorkload`, `DeletedPodGroup` | Normal | Scheduling resource deleted, for example after gang scheduling is disabled. |
| `FailedToCreateWorkload`, `FailedToCreatePodGroup` | Warning | Creation failed, or a same-named resource is not owned by this RayCluster. |
| `FailedToUpdateWorkload`, `FailedToUpdatePodGroup` | Warning | Patch or finalizer removal failed. |
| `FailedToDeleteWorkload`, `FailedToDeletePodGroup` | Warning | Deletion failed. |

### Pods stay Pending

If a cluster's pods never leave `Pending`, the gang may not have enough members or capacity to meet `minCount`.
Check that the cluster fits (enough nodes and resources for the head plus all minimum workers when autoscaling is
enabled, or all desired workers otherwise) and inspect pod events:

```bash
kubectl describe pod <pod-name> -n <namespace>
```

If pods are gated even though there appears to be capacity, confirm the cluster meets the [prerequisites](#prerequisites)
(the alpha API is served and `GenericWorkload` is enabled on the control plane).

### A running RayCluster did not start gang scheduling

The pod scheduling group is set at pod creation and is immutable. If you add the `ray.io/gang-scheduling-enabled` label
to an already-running RayCluster, existing pods are not affected — they pick up gang scheduling only when recreated.
