<!-- markdownlint-disable MD013 -->
# KubeRay Release Process

## Release Rules

* Every release tag should be on the release branch, and every version bump should also live in the release
  branch without updating the KubeRay master branch (except for the test version update in Step 8 below).
* In the [kuberay-helm](https://github.com/kuberay-project/kuberay-helm) repo it is the opposite: `main` always
  holds the newest chart version. The newest version is merged into `main` first and the release branch is cut
  from it. See Step 7.
* For PRs merged into `master` after the release branch is cut, open a cherry-pick PR to the release branch if
  they need to be included in the release. Example PR [#5163](https://github.com/kuberay-project/kuberay/pull/5163).
* Ideally we will release a release candidate 1 week before the formal minor release for the community to
  provide feedback.
* Bigger features should be included in a minor release (e.g. `1.7`, `1.8`). Patch releases (e.g. `1.8.1`) are
  only for bug fixes.

## Prerequisite

You need write access to the [KubeRay repo](https://github.com/kuberay-project/kuberay). Cutting a release branch
requires admin access because `release-*` branches are protected. Ask a committer with admin access to create
the branch if you do not have it.

## Overview

> [!Warning]
> For push commands, we use `{version}` as a placeholder for the target version to prevent accidentally
> copy-pasting and pushing to an unexpected branch.

Each KubeRay minor release series (e.g., `v1.3.X`, `v1.3.0-rc.0`) is maintained on its own release branch.
For example, the `v1.3.X` releases and `v1.3.0-rc.X` release candidates are cut from the `release-1.3` branch.
Patch releases (e.g., `v1.3.1`) involve cherry-picking commits onto the corresponding release branch.

The high-level steps for a new minor or patch release are:

1. For new minor releases, create a release branch (e.g., `release-1.4`) from `master` if it doesn't exist.
2. Update KubeRay version references in the release branch.
3. Create and push a new git tag based on the target release version (e.g., `v1.4.0`).
4. Publish container images by running the `release-image-build` GitHub Actions workflow.
5. Publish kubectl plugin binaries by running the `release-kubectl-plugin` GitHub Actions workflow.
6. Publish the Python client to PyPI by running the `release-python-client` GitHub Actions workflow.
7. Update the [kuberay-helm](https://github.com/kuberay-project/kuberay-helm) repository to publish the new Helm chart versions.
8. Validate the release artifacts (images, charts).
9. Write the release note and ask maintainers to review it.
10. Publish the release notes on GitHub Releases.
11. Update Ray documentation to refer to the new KubeRay version.

See the next section for more details on each step.

## Steps

*(Example commands use `v1.4.0` as the target release and `release-1.4` as the branch.)*

---

### Step 1: Create or Prepare the Release Branch

> [!Note]
> This part will need admin access to the [KubeRay repo](https://github.com/kuberay-project/kuberay). Ask a
> committer with admin access to do it. Make sure to replace `{version}` in the following commands with the target release
> version.

**For a new minor release (e.g., `v1.4.0` from `master`):**

1. Ensure your local `master` branch is up-to-date:

    ```bash
    # Ensure you are on the master branch
    git checkout master
    # Fetch the latest changes from upstream
    git fetch upstream
    # Reset your local master to match the upstream master
    git reset --hard upstream/master
    # Or, if you have local changes you need to manage carefully:
    # git pull --rebase upstream master
    ```

2. Create the release branch (e.g., `release-1.4`) from `upstream/master`:

    ```bash
    # Create the branch locally from the latest upstream master
    git checkout -b release-1.4 upstream/master
    ```

3. Push the new release branch to the `upstream` repository, replacing `{version}` with your version:

    ```bash
    # e.g. git push upstream release-1.4
    git push upstream release-{version}
    ```

4. Set the upstream tracking branch locally to avoid accidentally merging `master` later:

    ```bash
    git branch --set-upstream-to upstream/release-1.4
    ```

5. **Verify CI:** GitHub Actions workflows run on `master` and all `release-*` branches. Check the [Actions tab](https://github.com/kuberay-project/kuberay/actions) for the `kuberay` repository and ensure all workflows are passing on the newly created `release-1.4` branch.

6. Update Ray CI to trigger nightly tests against the new kuberay release branch. See [example PR #65496](https://github.com/ray-project/ray/pull/65496).

---

### Step 2: Update KubeRay Version References

Check out a new branch (e.g. `kuberay-v1.4.0-rc.0`) from the release branch (`release-1.4` in this example),
and update all references to the KubeRay version number (e.g., `1.4.0-rc.0` for a release candidate or `1.4.0`
for a formal release).

Update the version in the following files:

* `helm-chart/kuberay-apiserver/Chart.yaml` (chart version)
* `helm-chart/kuberay-apiserver/values.yaml` (image tag)
* `helm-chart/kuberay-apiserver/README.md.gotmpl` (version references)
* `helm-chart/kuberay-operator/Chart.yaml` (chart version)
* `helm-chart/kuberay-operator/values.yaml` (image tag)
* `helm-chart/kuberay-operator/README.md.gotmpl` (version references)
* `helm-chart/ray-cluster/Chart.yaml` (chart version)
* `helm-chart/ray-cluster/README.md.gotmpl` (version references)
* `ray-operator/config/default/kustomization.yaml` (image tag)
* `ray-operator/config/default-with-webhooks/kustomization.yaml` (image tag)
* `ray-operator/controllers/ray/utils/constant.go` (`KUBERAY_VERSION` constant)

`README.md` files are generated from `README.md.gotmpl` by helm-docs. Update the `.gotmpl` files, then run
`make -C helm-chart helm-docs` (or `pre-commit`) to regenerate the `README.md` files so the `helm-docs-built`
CI check passes.

> [!Important]
> Carefully review the `version` field in all three `Chart.yaml` files. The kuberay-helm CI creates the chart
> tag from this version (see Step 7), and an existing tag will not be re-published.

Open a PR to the release branch with these changes.
Refer to a previous version bump PR for guidance, like [PR #5176](https://github.com/kuberay-project/kuberay/pull/5176/files).

---

### Step 3: Create and Push the Git Tag

1. Ensure you are on the correct release branch and it includes the version bump commit:

    ```bash
    git checkout release-1.4
    git pull --rebase upstream release-1.4
    ```

2. Verify the latest commit is the version bump commit:

    ```bash
    git log -1
    # Check the commit message and changes:
    # git show
    ```

3. Create the git tag (using the `vX.Y.Z` format, e.g., `v1.4.0`):

    ```bash
    # Create a tag
    git tag v1.4.0
    ```

4. Push the tag to the `upstream` repository:

    ```bash
    # e.g. git push upstream v1.4.0
    git push upstream v{version}
    ```

---

### Step 4: Publish Release Images

Trigger the [`release-image-build`](https://github.com/kuberay-project/kuberay/actions/workflows/image-release.yaml) workflow to build and publish the KubeRay container images.

1. Navigate to the workflow page: [https://github.com/kuberay-project/kuberay/actions/workflows/image-release.yaml](https://github.com/kuberay-project/kuberay/actions/workflows/image-release.yaml)
2. Click the **"Run workflow"** dropdown button.
3. Set the parameters:
    * **Use workflow from:** Select **`Tags`** and choose the tag you just pushed (e.g., **`v1.4.0`**).
4. Click **"Run workflow"**.

**Verification:** Monitor the workflow run. Once completed successfully, check that the corresponding image tags are available on [quay.io](https://quay.io/repository/kuberay/operator?tab=tags).

---

### Step 5: Publish Kubectl Plugin Release

Trigger the [`release-kubectl-plugin`](https://github.com/kuberay-project/kuberay/actions/workflows/kubectl-plugin-release.yaml) workflow to build and publish the `kubectl-ray` binary.

1. Navigate to the workflow page: [https://github.com/kuberay-project/kuberay/actions/workflows/kubectl-plugin-release.yaml](https://github.com/kuberay-project/kuberay/actions/workflows/kubectl-plugin-release.yaml)
2. Click the **"Run workflow"** dropdown button.
3. Set the parameters:
    * **Use workflow from:** Select **`Tags`** and choose the tag for the release (e.g., **`v1.4.0`**).
4. Click **"Run workflow"**.

**Verification:**

* Monitor the workflow run for success.
* Check the [KubeRay Releases page](https://github.com/kuberay-project/kuberay/releases). A published GitHub release for the tag `v1.4.0` should have been created (or updated if it existed) with the plugin binaries attached as assets. Release candidates are marked as pre-release automatically.
* The workflow should automatically open a Pull Request in the [krew-index repository](https://github.com/kubernetes-sigs/krew-index) to update the plugin version for `kubectl krew`. Check for this PR and ensure it looks correct. It might require manual approval/merge by krew maintainers.

---

### Step 6: Publish Python Client to PyPI

Trigger the [`release-python-client`](https://github.com/kuberay-project/kuberay/actions/workflows/python-client-release.yaml) workflow to build the `kuberay-client` package and publish it to [PyPI](https://pypi.org/project/kuberay-client/).
The package version is taken from the tag. For example, `v1.4.0` becomes `1.4.0`, and `v1.4.0-rc.0` becomes the pre-release `1.4.0rc0`.

1. Navigate to the workflow page: [https://github.com/kuberay-project/kuberay/actions/workflows/python-client-release.yaml](https://github.com/kuberay-project/kuberay/actions/workflows/python-client-release.yaml)
2. Click the **"Run workflow"** dropdown button.
3. Set the parameters:
    * **Use workflow from:** Select **`Tags`** and choose the tag for the release (e.g., **`v1.4.0`**).
4. Click **"Run workflow"**.
5. The **Publish Python Client to PyPI** job waits for approval because it deploys to the `pypi` environment. A reviewer of that environment approves it with **"Review deployments"**.

**Verification:** Once the workflow succeeds, check that the new version is listed on [PyPI](https://pypi.org/project/kuberay-client/#history), then install it in a clean virtual environment:

```bash
pip install kuberay-client==1.4.0
```

---

### Step 7: Publish KubeRay Helm Charts

> [!Note]
> Members of `kuberay-project` have write access to this repo. Remember to replace `{version}` in the following
> commands with your target release version.

Helm charts are published via the [kuberay-project/kuberay-helm](https://github.com/kuberay-project/kuberay-helm)
repository. See [helm-chart.md](../release/helm-chart.md) for the end-to-end workflow.

In `kuberay-helm`, `main` always holds the newest chart version. Pick the target branch for your PR:

| Release | `main` is on | PR target | After merge |
| --- | --- | --- | --- |
| First release of a new minor (e.g. `v1.4.0-rc.0`) | older minor | `main` | cut `release-1.4` from `main` (step 4a) |
| Later release of the same minor (e.g. `v1.4.1`) | `1.4.x` | `main` | sync `release-1.4` from `main` (step 4b) |
| Patch of an older minor (e.g. `v1.4.2`) | `1.5.x` or newer | `release-1.4` | nothing (step 4c) |

Only the first release of a minor uses step 4a. After that, `release-1.4` already exists, so later releases of
the same minor (the formal release after an RC, more RCs, and patches) use step 4b.

The `chart-release` workflow skips chart versions that already have a GitHub release, so the same version
landing on both `main` and `release-1.4` is published only once.

1. **Sync Helm Charts:**
    * Ensure your local `kuberay` repository is on the release branch (`release-1.4`) and up-to-date (including the version bump from Step 2).

        ```bash
        cd kuberay
        git checkout release-1.4
        git pull --rebase upstream release-1.4
        cd ..
        ```

    * Copy the updated Helm charts from the `kuberay` repo to the `kuberay-helm` repo. *This assumes `kuberay` and `kuberay-helm` are in the same parent directory.*

        ```bash
        cd kuberay-helm
        # Set up the upstream remote if you haven't already
        # git remote add upstream git@github.com:kuberay-project/kuberay-helm.git
        git fetch upstream

        # Branch from the PR target in the table above. Pick ONE:
        # (a) first release of a new minor, or a later release of the same minor
        git checkout --no-track -b kuberay-v1.4.0 upstream/main
        # (b) patch of an older minor
        git checkout --no-track -b kuberay-v1.4.2 upstream/release-1.4

        # Remove old charts first to handle deleted files
        rm -rf helm-chart/
        # Copy the updated charts from the kuberay repo
        cp -R ../kuberay/helm-chart/ ./helm-chart/
        ```

2. **Commit and Create Pull Request:**

    ```bash
    git status # Verify changes
    git add helm-chart/
    git commit -s -m "Update Helm charts to KubeRay v1.4.0"
    # Example assuming 'origin' remote points to your fork
    # e.g. git push origin kuberay-v1.4.0
    git push origin kuberay-v{version}
    ```

    Open a Pull Request from your fork against the PR target from the table above (main or release branch). See [example PR #11](https://github.com/kuberay-project/kuberay-helm/pull/11/files).

3. **Merge and Verify:**
    * Once the PR is reviewed and merged, monitor the GitHub Actions workflows in the `kuberay-helm` repository:
        * [`chart-release`](https://github.com/kuberay-project/kuberay-helm/actions/workflows/chart-release.yaml)
        * [`pages-build-deployment`](https://github.com/kuberay-project/kuberay-helm/actions/workflows/pages/pages-build-deployment)
    * Verify that both workflows succeed. This indicates the charts have been packaged and added to the Helm repository index hosted via GitHub Pages.

4. **Cut or Sync the Release Branch:** follow the "After merge" column of the table above.

    * 4a. First release of a new minor (`release-1.4` does not exist yet): cut `release-1.4` from `main`.

        ```bash
        cd kuberay-helm
        git fetch upstream
        git checkout -b release-1.4 upstream/main
        # e.g. git push upstream release-1.4
        git push upstream release-{version}
        cd ..
        ```

        Pushing the branch triggers `chart-release` again, but it reports "No chart changes detected" and publishes nothing.

    * 4b. Later release of the same minor (`release-1.4` already exists): bring `release-1.4` up to date with
      `main`. In `kuberay-helm`, open a PR that merges `main` into `release-1.4`. Merge it once CI passes.
      `chart-release` runs on `release-1.4` but publishes nothing because the version is already released.
      See [example PR #12](https://github.com/kuberay-project/kuberay-helm/pull/12).

    * 4c. Patch of an older minor: nothing to do.

---

### Step 8: Validate the Release and Update the Upgrade Test Version

Perform basic validation to ensure the released artifacts work together.

1. Update your local Helm repository:

    ```bash
    helm repo add kuberay https://kuberay-project.github.io/kuberay-helm/
    helm repo update kuberay
    ```

2. Search for the new chart versions:

    ```bash
    helm search repo kuberay/kuberay-operator --versions
    helm search repo kuberay/ray-cluster --versions
    # Verify that version 1.4.0 (or your target version) appears

    # For pre-release (release candidate)
    helm search repo kuberay/kuberay-operator --versions --devel
    helm search repo kuberay/ray-cluster --versions --devel
    ```

3. Install KubeRay using the new chart versions on a test cluster (e.g., Kind, Minikube):

    ```bash
    # Example using Kind
    kind create cluster

    # Install the operator using the specific version
    helm install kuberay-operator kuberay/kuberay-operator --version <new-version>

    # Install a sample RayCluster using the specific chart version
    helm install raycluster kuberay/ray-cluster --version <new-version>
    ```

4. Check the pods and basic functionality:

    ```bash
    kubectl get pods
    ```

    You should see the kuberay-operator pod in `Running` state and 1 active RayCluster.

5. Validate Go modules are published:

    ```bash
    go install github.com/ray-project/kuberay/ray-operator@v1.4.0
    ```

6. Open a PR to the master branch to update the version for KubeRay upgrade tests and make sure all tests pass. Example PR: [#3825](https://github.com/kuberay-project/kuberay/pull/3825)

---

### Step 9: Write a release note

Draft the release note and ask maintainers to review it. Include any additional release highlights, bug fixes,
known issues, etc. Not needed for release candidates (e.g. `v1.7.0-rc.0`).

Example: <https://github.com/kuberay-project/kuberay/releases/tag/v1.7.0>

---

### Step 10: Publish Release Notes

1. Go to the [KubeRay Releases page](https://github.com/kuberay-project/kuberay/releases).
2. Find the release that was published automatically in Step 5 (it is not a draft), or create a new one if
   needed, targeting the tag `v1.4.0`.
3. Click **"Edit"** on the release.
4. Delete the `## Changelog` commit list pre-populated by GoReleaser, select the previous version tag, and click
   **"Generate release notes"**. This avoids ending up with both `## Changelog` and `## What's Changed`.
5. Paste the release note from Step 9 above the generated `## What's Changed` section. Skip this for release
   candidates.
6. Ensure the correct tag (`v1.4.0`) is selected.
7. Verify the attached assets (kubectl plugins) are correct.
8. Mark the release as **"Latest release"** if appropriate (usually for the newest stable release). Release
   candidates are already marked as **"Pre-release"**.
9. Click **"Update release"**.

Announce the new release in the [kuberay Slack channel](https://ray.slack.com/archives/C01CKH05XBN).

---

### Step 11: Update ray.io documentation

Update all references to the KubeRay version in the ray.io documentation (e.g., Helm chart
versions and `kubectl` install commands). Example PR:
[ray#65498](https://github.com/ray-project/ray/pull/65498/changes)

Note: sample YAML URLs should point to `master` rather than a pinned version, so they do not need to be
updated during a release. If you find any that still pin a version, update them to `master` as part of this
step.
See [this discussion](https://github.com/ray-project/ray/pull/65708#discussion_r3916793765).
