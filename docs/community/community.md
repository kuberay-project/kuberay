# KubeRay Community Guidelines

There are 5 roles in the KubeRay community: contributor, triager, reviewer, committer, and technical steering
committee. For formal descriptions and mechanisms, see [GOVERNANCE.md](../../GOVERNANCE.md).

## Guidelines

### Becoming a Contributor

To become a KubeRay contributor, you can contribute to KubeRay through code, documentation, PR reviews,
answering questions, and more.
It's helpful to join the KubeRay channel `#kuberay` on the [Ray Slack workspace](https://github.com/ray-project/ray?tab=readme-ov-file#getting-involved)
to get started. You can also read [ray-project/kuberay#1059](https://github.com/ray-project/kuberay/issues/1059)
for tips on getting involved in the KubeRay community.

In addition, you can add the
[Ray / KubeRay OSS community LFX calendar](https://zoom-lfx.platform.linuxfoundation.org/meetings/ray?view=week)
to your calendar and join the weekly KubeRay community meetings.

### Becoming a Triager

A triager helps manage issues and PRs by assigning them to the appropriate people and adding labels to categorize them.
To become a triager, you should demonstrate a basic understanding of the overall KubeRay project
so you can determine whether an issue or PR is valid and how to categorize it.

### Becoming a Reviewer

To become a KubeRay reviewer, you should demonstrate a deep understanding of certain features
or components of the KubeRay project.
A reviewer should be able to review PRs and provide constructive feedback to help the author
improve the PR. Ideally, committers should feel confident merging a PR if you have approved it.

### Becoming a Committer

A committer is a trusted member of the KubeRay community with a long-term commitment who has the ownership to
offload the community's workloads and make KubeRay thrive. To elaborate,

* **Offload community’s workloads:** A committer should be able to deliver high-quality code which doesn’t require a lot
  of code reviews, uphold high-quality code reviews, answer questions on GitHub and Slack, and release new KubeRay
  releases to offload the community’s workloads.
* **Make KubeRay thrive:** There are two main indicators that define the vibrancy of the KubeRay community:
  (1) active contributors and (2) user adoptions.
  * **Involve more contributors:** A committer should be able to involve more contributors by providing mentorship or
    reviewing PRs.
  * **Increase user adoptions:** A committer should be able to find user pain points and unlock new use cases by
    delivering new features, help users by answering questions and fixing bugs, author blogs, and give talks.

If contributors commit to the above two areas with long-term contributions, they will be nominated as KubeRay committers.
The following paragraphs provide methods and more details about how to contribute to the two areas, and the order does not
indicate importance.
A contributor doesn't need to contribute to all of them to be a committer, and nothing is strictly required to be a
committer, but all of them will be considered together.

* **Code contribution:**
  * Deliver high-quality code that committers are comfortable merging without a lot of back-and-forth on PR reviews.
  * End-to-end ownership of new features is also important; that is, writing user guides and advertising new features
    after PRs are merged to ensure users can actually use them in production.
* **PR reviews:**
  * Uphold high-quality code reviews, and committers are confident in merging the PR if you approve it.
* **Answer questions:**
  * Answer questions on Slack and GitHub issues to unblock users.
* **Mentorship:**
  * Mentor contributors to be involved in the community.
* **Advocacy:**
  * Improve KubeRay's awareness within the AI infrastructure and cloud-native communities by speaking at conferences and
    writing blogs.
* **KubeRay releases:**
  * Help KubeRay releases ensure high-quality and stable KubeRay releases.
* **Understand user pain points and propose new projects:**
  * Chat with users to understand their pain points and propose new projects or documents to unlock new use cases.

## Adding Triagers, Reviewers, and Committers

After an appointment is approved under [GOVERNANCE.md](../../GOVERNANCE.md), use the corresponding GitHub team
to grant access to `kuberay-project/kuberay`:

| Role | GitHub team | Repository permission | Approval counts toward required reviews | Merge to protected branches |
| ---- | ----------- | --------------------- | --------------------------------------- | --------------------------- |
| Triager | [kuberay-triagers](https://github.com/orgs/kuberay-project/teams/kuberay-triagers) | Triage | No | No |
| Reviewer | [kuberay-reviewers](https://github.com/orgs/kuberay-project/teams/kuberay-reviewers) | Write | Yes | No |
| Committer | [kuberay-committers](https://github.com/orgs/kuberay-project/teams/kuberay-committers) | Maintain | Yes | Yes, when merge requirements are met |

Reviewers need Write permission for their approvals to count toward required reviews. Branch protection for
`master` and `release-*` restricts updates, including PR merges, to `kuberay-committers`.
Keep that team as the merge allowlist rather than adding individual committers or the Reviewers team.
Repository admins and organization owners may have additional permissions, including bypassing branch protection.

1. **Confirm the appointment.** Follow the role-specific approval process in `GOVERNANCE.md` and open a PR updating
   [PEOPLE.md](PEOPLE.md) with the contributor's name, GitHub ID, organization, and approved role.
2. **Invite the contributor to the organization if needed.** Ask a `kuberay-project` organization owner or someone
   with organization invitation permissions to invite them from the organization's
   [People page](https://github.com/orgs/kuberay-project/people), selecting the Member role and the appropriate team.
   The contributor must accept the invitation. Repository Admin permission alone does not grant organization
   invitation permissions, and outside collaborators cannot join teams.
3. **Add existing organization members to the team.** An organization owner or a maintainer of the target team can
   open the team's Members page and select **Add a member**. Use the team Member role; contributors do not need to
   become team maintainers to receive repository permissions.
4. **Verify access before removing old grants.** Confirm active team membership, the team's repository permission,
   and the contributor's effective access. For a promotion, add the new team first, then remove membership in the
   previous role team. A committer does not also need membership in `kuberay-reviewers`.
   Once the team grants the intended access, a repository admin can remove redundant individual grants from
   [Collaborators and teams](https://github.com/kuberay-project/kuberay/settings/access).
   Remove individual push-allowlist entries as well, so merge access follows Committers team membership.
   Check for other access sources before assuming removal from a team revokes a permission.
5. **Confirm the result and notify the contributor.** Check that triagers can assign and label issues and PRs,
   reviewers' approvals count toward required reviews, and merge access matches the table above.
   Notify the contributor of their appointment and point them to the responsibilities in this document.

For GitHub's invitation and team-management instructions, see
[Inviting users to join your organization](https://docs.github.com/en/organizations/managing-membership-in-your-organization/inviting-users-to-join-your-organization)
and [Adding organization members to a team](https://docs.github.com/en/organizations/organizing-members-into-teams/adding-organization-members-to-a-team).
