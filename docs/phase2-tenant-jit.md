# A3: on-demand PBS tenant authorization (opt-in)

This change removes the runtime dependency on per-user JWT files and periodic
enrollment for personal namespaces. It does **not** create Kubernetes identities,
grant ordinary users cluster-wide privileges, or change how PBS authenticates
native jobs. A trusted site account/namespace provisioner must already bind its
Kubernetes identity to the corresponding PBS/NSS account. Personal namespaces
are the delegation boundary: all actors allowed to create Pods/Jobs in a
personal namespace act as its approved PBS account. Do not grant that access
to unrelated users or groups. The legacy pbs-next and pbs-next-user namespaces
continue to use the base identity and are not JIT tenants.

## Installation prerequisites (read A4 HA procedure before deployment)

1. Apply config/rbac/tenant-jit.yaml as cluster administrator. The dedicated
   pbs-tenant-authz namespace is outside the managed Pod prefix. Ensure no
   ordinary user or service account can create, update, patch, or delete its
   ConfigMaps, or grant that authority. Review actual identity-provider group
   memberships, not only impersonation as a bare username. The controller can
   get individual grants and namespaces, not list/edit grants. Only the
   explicitly trusted site-provisioning identity/admin may write the grants.
2. For each existing private namespace, the site provisioner creates one
   administrator-owned ConfigMap in pbs-tenant-authz. This is non-secret
   authoritative binding data, not a pass-through of a Pod label:

       apiVersion: v1
       kind: ConfigMap
       metadata:
         name: alice
         namespace: pbs-tenant-authz
       data:
         user: alice
         uid: "2001"
         gid: "2001"
         namespaceUID: "<actual UID of pbs-next-alice>"
         state: enabled
         # Required in the co-located HA setup, after both native checks:
         haHosts: pbs-next-master,pbs-next-second

   See phase2-tenant-ha.md for native host trust and HA attestation.
   Integrate creation of this record with the existing site identity/RBAC
   provisioning flow. No per-user PBS token generation or controller restart.
   For the existing PoC, scripts/pbs-next-user is an optional admin migration
   adapter for an already-provisioned namespace and exact four RBAC objects:
   add --dry-run, add, check, list, disable. It does not create accounts,
   namespaces, RoleBindings or user kubeconfigs. Its check is local, not
   proof of remote NSS/login. Verify both hosts resolve the same UID/GID. Do
   not run the old enrollment helper after switching; it expects startup logs.
3. Enable on both controllers only after all active personal namespaces have
   valid grants and the previous source/binary is backed up. Add a root-owned
   systemd drop-in for the existing lab:

       [Service]
       Environment=PBS_TENANT_JIT_ENABLED=true
       Environment=PBS_TENANT_JIT_KEY_DIR=/mnt/pbs-ha/pbs/certs
       Environment=PBS_TENANT_JIT_REQUIRED_MOUNT=/mnt/pbs-ha
       LimitCORE=0

   Requires existing workload identity validation. PBS_BIN_DIR and the key
   directory/mount are administrator configuration, never sourced from Pods.
   The controller is already a root host service; this deliberately uses
   the existing host signing facility and its trust boundary. It does not
   mount a PBS signing key into a workload or Kubernetes Secret. Treat that
   service and signing key as privileged. Deploying a separately privileged
   signing service is a later hardening option if needed. Do not use the
   signing key directory from an untrusted mount. JIT fails closed without
   an eligible NSS account or when a required mount is unavailable at issuance.
4. After both peers run the same JIT binary, install the new helper (the old
   helper must not restart either controller), disable the obsolete
   pbs-next-enroll.timer on Second, and migrate legacy tenant-file renewal
   out of the refresh job. Keep base PBS credential and Kubernetes
   ServiceAccount credential renewal active. Do not remove old files until
   rollback/drain policy is confirmed. These are rollout tasks, not performed
   by applying this patch.

## Runtime and authorization

Each first use reads one grant by name and one live namespace by name, checks
the namespace UID and the local NSS UID/GID (including reverse UID lookup),
then runs hpcgentoken with the fixed ordinary-user type and a one-hour TTL.
The per-process cache is bounded to 256 identities; renewals are on demand
only, five minutes before expiry. No account scan, per-user timer, distribution
protocol or JWT on disk. No manager/administrator token or old-file fallback
for JIT namespaces. Existing file-based operation remains the default until
the explicit opt-in. Local JWT claim validation checks subject, issuer and
expiry; PBS performs signature verification and authorization. Grant checks
are repeated at submission and cleanup; authorization and PBS mutation are
not a distributed atomic transaction, so an already in-flight submit may
finish during revocation. NSS delays depend on the site's identity service. For directory-backed
accounts, build with CGO_ENABLED=1 (without the osusergo build tag) so Go uses
the host's NSS implementation; verify the site's directory accounts on both
peers before production.

To stop new work, set state to draining (optional helper disable). Do not
delete the grant or change namespace UID/account mapping until all intents and
jobs are resolved. Draining permits only the original identity's recovery and
deletion, including a cold HA peer. Existing held/running jobs are not
cancelled by revocation; the user or admin can delete their Pods/jobs under
existing authorization. Never force finalizers or recycle accounts before
drain. Removing a grant completely stops credential issuance/use on the
next lookup, but does not revoke an already issued JWT inside PBS. For a
compromised credential, use the site's PBS token revocation process.

A new Linux user alone cannot submit a Kubernetes Pod without the site's
existing authenticated Kubernetes identity/namespace permissions. This
change is the PBS credential path, not an IdP or account provisioning system.
If the site has no identity integration, first choose its existing
account/namespace provisioning hook; do not grant automatic cross-user
access on the basis of a Linux username or Pod annotation.

## Rollout tests deferred until A4

- Same live controller admits newly provisioned authorized tenant on first
  request without a JWT file, restart, per-user scan or timer.
- Deny unrelated subject's Pod creation/deletion and grant write access;
  unauthenticated or unapproved tenant never issues a PBS mutation.
- Verify actual Job_Owner, wrong UID/GID rejection on both peers, and
  namespace UID recreation rejection. Test actual user login, not solely
  admin impersonation.
- Verify renewal on demand and cold peer cleanup while draining; ensure
  PBS native cross-host authorization (A4) before claiming end-to-end HA.
