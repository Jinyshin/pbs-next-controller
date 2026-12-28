# A4: native PBS HA user/host authorization

## Root cause and chosen trust boundary

In this lab, jobs submitted with an ordinary user's JWT have an owner such
as rocky@pbs-next-second. PBS separately checks whether the requesting host
and execution user are authorized. With flatuid unset, a valid JWT does not
establish this equivalence. The previous live A/B experiment on Master
showed 15007 when rocky's same-user ruserok for Master was denied, and
successful deletion once both exact host entries were temporarily allowed.
15023 can similarly reject a submission from an untrusted host.

PBS Professional 2024.1 Administrator's Guide, chapter 20, and 2025.2
Installation & Upgrade Guide, section 2.1.7.2, describe the native user/host
authorization and ruserok checks. The actual installed PBS 2026.1 server
remains the final authority. References:

- https://help.altair.com/2024.1.0/PBS%20Professional/PBSAdminGuide2024.1.pdf
- https://help.altair.com/pbs%20professional/pbs2025.2.0.pdf

No flatuid change, hosts.equiv change, global ACL, manager/operator JWT,
source-host spoofing, request forwarding service, or automatic authorization
fallback. This PoC assumes the two controller processes are co-located with
the two PBS hosts and use their real canonical endpoint/request host names.
Other topologies (proxies, NAT, separate controller hosts) need explicit site
design. A physical PBS server failover has not yet been tested.

## One-time site policy and account provisioning

Only use the same-user trust approach if the administrator approves it for
these two specifically trusted PBS servers and consistent local or directory
accounts. .rhosts is a native host trust file: its entries can influence
other legacy authentication services, and authorization also applies to
native PBS jobs of the same user, not only PBS NEXT placeholders. Do not
enable this on untrusted or inconsistently authenticated hosts. Review DNS
and reverse lookup, rsh/rlogin/rexec/socket activation, PAM, SSH host-based
authentication (including Match blocks), and access to both servers.
The helper does not enable, disable or reconfigure any of those services.
Its listener/sshd checks are conservative additional checks, not proof of
the whole security posture.

Use the existing account/namespace provisioning mechanism on both hosts.
The optional administrator tool scripts/pbs-next-host-trust implements one
step of that workflow. It is not run by the controller, kubelet, a timer,
or a workload, and does not enumerate accounts. Run verified copies on
each PBS server. For our current lab:

    sudo /usr/bin/python3 -I -B scripts/pbs-next-host-trust check \
      --hosts pbs-next-master,pbs-next-second \
      --user rocky --user pbsworks --user chanmin

Read-only check, exit 2 when any matrix entry is denied. Compare UID/GID
between both hosts and confirm the names match PBS Job_Owner/Submit_Host.
A user's own local host also needs to be authorized; the previous test
demonstrated that trusting only the remote peer is insufficient.

Where trust is denied, the site administrator may explicitly use apply,
on both hosts, **after** reviewing the site policy and numeric identities:

    sudo /usr/bin/python3 -I -B scripts/pbs-next-host-trust apply \
      --hosts pbs-next-master,pbs-next-second \
      --account alice:2001:2001 --ack-host-trust

The apply mode checks expected UID/GID for every selected account before
changes, conservatively checks legacy TCP listeners and base sshd settings,
rejects complex global host policy without editing it, and checks both native
ruserok results before and after. It forks and
permanently drops to the selected user's UID/GID before opening any user
home files. Only missing exact host/user lines are appended, no broad
wildcard or cross-user trust, no changes to existing lines/modes. It refuses
unsafe files, hardlinks, symlinks, nonregular files, complex deny/netgroup/
wildcard policy or concurrent file drift. Existing files are backed up as the
user before append. No automatic rollback of user-owned files; keep backup
and review exact changes before removal. If permissions, NSS, DNS, or an
existing global deny prevent successful ruserok, stop and resolve via native
site policy. Do not bypass the refusal with root or manager privileges.
A shared home may require only one append; check both servers regardless.

A site already using an independently approved native authorization policy may
use its own provisioning and validation mechanism; no global PBS settings
are required to change for PBS NEXT. The built-in helper's check uses
ruserok, so does not certify flatuid-based and other alternate policies.

Only once BOTH checks are ALLOW for both origins, with matching approved UID
and GID, may the trusted grant writer set the HA attestation:

    haHosts: pbs-next-master,pbs-next-second

Use the canonical sorted names derived from the two GraphQL endpoints.
For the optional admin adapter on Master, after checking actual peer results:

    sudo /usr/bin/python3 -I -B scripts/pbs-next-user add alice \
      --ha-hosts pbs-next-master,pbs-next-second --ha-verified

The adapter also checks local ruserok, existing namespace UID, NSS and
RBAC. --ha-verified is the administrator's assertion of peer verification,
not a live remote proof. A site's existing account provisioning automation
can run the check/apply on both hosts and write the grant only after both
succeed. No ordinary user must run this tool on each Pod. The adapter
does not remotely provision an NSS account or grant Kubernetes access.
The legacy base account (pbsworks in this lab) must also pass both host
checks before rollout, even though it does not use a JIT tenant grant.

## Runtime behavior

When JIT is enabled with two PBS endpoints, new personal-namespace submissions
require the live grant's haHosts to equal the configured canonical host
pair. Missing/stale attestation keeps the Pod gated. No JWT mint or PBS
mutation for that unapproved new submit. Single-server JIT does not require
an HA field. File-based mode and legacy namespaces retain their previous
credential path. Existing job recovery and cleanup still use the original
user's credential even if the HA attestation is missing; no switch to an
administrator identity, no forced finalizer removal. PBS remains authoritative:
the grant is not an access bypass, and trust can drift after provisioning.
The existing definitive 15023 failure and 15007 release-block behavior remain.
No background peer polling or new per-request remote trust diagnostic.

Changing peer host names or the account's UID/GID requires site review,
not automatic trust expansion. Drain before removing native trust and
the account/grant. Because .rhosts controls native PBS operations too,
revoke after confirming any native jobs needing that equivalence are resolved;
do not blindly restore backups over new user changes.

## Live verification before calling A4 complete

1. Check same user, both origins, on both PBS hosts, plus actual independent
   Kubernetes user authentication and authorization. Confirm unexpected
   cross-account request denies (no native policy accidentally grants it).
2. Apply A1-A4 together with existing JIT RBAC and grants; keep rollback
   binaries and previous token files. Do not remove the base PBS or
   Kubernetes credential renewal tasks.
3. Submit as an authorized user while Master leads and PBS is active on
   Master. Verify actual Job_Owner and allocation identity, then transfer
   only controller leadership to Second; delete the same Pod, verify PBS
   F/Released and restored CPUs. Repeat the reverse direction. Verify with
   cold JIT peer token issuance; do not manually delete PBS jobs to make
   the test pass.
4. Test the physical PBS server failover separately in a maintenance window,
   including running placeholders and unchanged job IDs. Do not claim
   server HA merely from Kubernetes lease transfers.
5. Confirm a missing grant/host attestation blocks new submits, while
   removing the approval field does not prevent cleanup of existing jobs
   if native authorization still permits it.

## A7 optional policy for sites already using flatuid

Existing haHosts grants still require native trust checks during provisioning.
For a site with centrally controlled accounts and trusted submission hosts,
an administrator can instead approve a new tenant with:

    scripts/pbs-next-user add alice --flatuid-hosts pbs-next-master,pbs-next-second --dry-run

Remove --dry-run only after verifying both peers and site policy. This writes
flatuidHosts instead of haHosts. Never mix fields. An old HA controller will
not accept the new grant for submissions. Use check with the same option.
The adapter and controller never write PBS configuration or host trust.
Every submit authorization for these grants verifies qstat -Bf -F json on
demand. There is no idle polling or cached positive policy decision.
Unknown, absent or disabled flatuid blocks new work. Cleanup still uses
the original tenant and remains subject to PBS permissions. Before changing
site policy drain affected tenants and finish their jobs. Confirm the
active PBS host, UID/GID mapping and native job isolation after failover.
