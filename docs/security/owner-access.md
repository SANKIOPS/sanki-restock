# Owner access and safe activation

The only full Owner is the exact configured `OWNER_USER` (default `gaganlambasanki`).
No employee may create/promote an Owner or Admin, remove/rename/delete the Owner,
or use the administrative password-reset route to replace an enrolled Owner's credentials.

## Rollout

1. Back up the existing persistent user store and signing/encryption key through the hosting console.
   Keep those backups outside the employee-accessible application and restrict hosting administration
   to the Owner. Never put credentials or recovery codes in Git, tickets or chat.
2. Run one application writer with its persistent volume. The existing atomic JSON user store is
   not a multi-replica database. Coordinate deployments; do not run simultaneous writers against it.
3. Confirm the HTTP ingress trust boundary and configure `SECURITY_TRUST_PROXY` with verified proxy
   CIDRs accepted by Express. Do not guess a hop count or trust every IP. Confirm `req.ip` reflects
   the actual end-user IP from two independent networks and cannot be selected by an external client.
   If the provider cannot supply that boundary, use a controlled authenticated ingress before enabling
   IP-based approvals. Restrict private-network/TCP paths as well as the public HTTP path.
4. `PUBLIC_APP_ORIGIN` defaults to `https://sanki-ops.up.railway.app`. Set it to the exact official
   HTTPS origin if the app moves. Origin validation must not depend on an unconfigured proxy protocol.
5. From the existing Owner session, open `/admin-users.html` → **Security, authenticator & login history**.
   Enter the Owner password. Scan the locally generated QR in Google Authenticator. Save all ten
   recovery codes separately from the phone, then enter a new authenticator code and one complete saved
   recovery code. This verifies the backup and leaves nine one-use codes. Setup expires after ten minutes.
   Starting replacement does not disable the old authenticator; only successful confirmation replaces it.
6. Test recovery on an independent Owner browser while retaining the original session. A recovery code
   plus the Owner password permits only the authenticator replacement flow, not ordinary business access.
   Confirming a replacement revokes previous Owner sessions and replaces previous recovery codes.
7. Inventory callers of the old shared Basic/API key. On activation those general Admin fallbacks are
   disabled. Shopify/Velocity/Telegram public webhook exceptions remain protected by their own existing
   verification. Migrate any legitimate API automation to explicitly scoped service credentials before
   activation; never restore a general Admin bypass around the employee checks.
8. After these checks, use **Activate approved security policy** with the Owner password and a fresh
   authenticator code. Activation retains the verified Owner session, changes the agreed staff roles,
   revokes staff sessions, and starts approval for every new IP/browser/device pair. A prior permission
   snapshot is retained in the protected user store for incident investigation; there is no staff-accessible
   disable or restore shortcut.

The app deliberately does not activate these restrictions on deployment or merely after QR generation.
Activation requires verified MFA, a verified saved recovery code, proxy configuration and Owner verification.
Do not declare production activation complete until the above live checks have passed.

## Recovery

- Sign in using the Owner username, password and one unused saved recovery code instead of the six-digit
  authenticator code. The code is consumed immediately and cannot be reused.
- The restricted recovery session can enrol a replacement authenticator using the Owner password.
  It cannot manage users, approve staff logins, change business records or activate security controls.
- Save and verify the replacement recovery codes. Previous Owner sessions and old recovery codes stop working.
- A code is proof of possession linked to the Owner account, not proof of someone's physical identity.
  Someone possessing both the password and an unused recovery code can recover the account.
- Losing both the authenticator and every saved recovery code has no automatic recovery route in this release.
  Recovery then requires an independently verified, Owner-controlled hosting recovery procedure. Do not
  ask an employee to reset the Owner account or add a public bypass.
- SMS/phone recovery is **not configured** and is not presented as an available fallback. A verified Owner
  number, provider integration, delivery tests and rate limits are required before enabling that option.

## Login approvals and history

A known device is an opaque secure HttpOnly cookie plus its browser signature, approved for one user and
one IP. An employee changing IP or browser must sign in and wait for Owner approval. Requests expire in
15 minutes, bind to that browser/IP and password version, and cannot be redeemed from another browser.
The Owner approves each particular request using a password and a fresh one-use TOTP. An Owner logging
in from a new IP/device verifies their own authenticator or recovery code, avoiding a circular approval lockout.

Logged-in sessions are checked server-side on every request. Password reset invalidates previous sessions
and pending approvals. Revoke ends staff sessions and removes trusted device/IP approvals. Role changes
are read afresh. Final accounting approval and named export/download routes are Owner-only after activation.
Departmental bookkeeping grants do not grant Personal accounting or application administration.

The protected append-only `security-activity.jsonl` records successful/failed logins, MFA requirements,
new-device requests, decisions, recovery, logout, security changes, important API mutations and named
export/evidence downloads, including time/IP/browser and approximate offline country location. Request
bodies, passwords, OTPs, QR secrets, cookies and recovery codes are excluded. The Owner history table
supports search and Older history pagination. It is an application log, not an immutable external audit
service: hosting administrators can modify files. Configure protected backups, retention and disk monitoring.
Past complete login history cannot be reconstructed from earlier financial audit records.

Device labels identify a browser profile, not a hardware serial or an exact computer. IP country location is
approximate and sometimes unavailable. Mobile/VPN IP changes will require fresh approval. Access controls
limit the data a user can see/export; they cannot prevent screenshots or copying data legitimately displayed.

GeoIP attribution: This product includes GeoLite2 data created by MaxMind, available from
https://www.maxmind.com. No employee IP is sent to an external geolocation service by this feature.

## Verification

Use `test/login-security.test.js` with synthetic users and an isolated persistent directory. It exercises
Owner enrolment, backup verification, sole-Owner enforcement, partial rollout, exact browser/IP approval,
IP changes, API-key bypass prevention, password reset revocation, one-use recovery and secret-free history.
Run existing permission and reconciliation regression tests as well. Do not use real employee passwords,
Owner secrets or production accounting data in tests.

## Focused sign-in review

Security history defaults to Sign-ins & security. Choose an employee and an India-time date to see
recorded sign-ins without image thumbnails. Files loaded retains individual proof requests; Background
checks contains automatic SOP reminder polling. Data-change requests remain separate, including rejected
requests. Request counts are not counts of individual human actions.

The login summary scans the retained audit file for the selected date and reports its coverage. If no
login was recorded, it must not conclude that an older session was definitely used. Older events have
no authentication-source metadata; their session start may be unknowable. New events distinguish recorded
sessions, legacy signed sessions, shared Basic credentials and service API keys. Legacy start times
estimated from signed expiry are explicitly labelled as estimates. Safe hashed references correlate
sessions without logging cookies or bearer credentials. New accounting requests carry audit IDs and
record references for drill-down, while the accounting audit remains the source of before/after details.

Changing the verified client-IP source during rollout must not lock out the Owner: activation reissues
the already-verified Owner session using the current validated context before returning its response.

## Railway public HTTPS edge rollout

`SECURITY_CLIENT_IP_SOURCE=railway-http-edge` is the reviewed provider-specific option. It does not enable
Express trust-all forwarding. It requires the public HTTPS forwarding fields, one valid public `X-Real-IP`,
the expected official host, Railway edge/request markers, and exact reviewed project/service/environment
IDs. Missing/mismatched evidence never grants a staff or Owner session once restrictions are active.

Before opting in, audit the production environment for untrusted private callers and public TCP ingress.
The reviewed deployment has one application service, no TCP proxy and an environment-isolated private
network. The trust is in Railway's public HTTP edge and the Owner-controlled cloud environment; HTTP
headers themselves are not signed proof of client identity. Re-audit this boundary before adding private
services, alternate ingress, a TCP proxy or cloud administrators. Hosting administrators already control
the application and its credential store.

Set the expected identity values using `SECURITY_RAILWAY_PROJECT_ID`, `SECURITY_RAILWAY_SERVICE_ID` and
`SECURITY_RAILWAY_ENVIRONMENT_ID`, matching Railway's corresponding automatic environment variables.
Initially set `SECURITY_RAILWAY_EDGE_CONFIRMED=false`. In this observation stage, candidate edge metadata
is available in the Owner-only audit records but is not used as an approved IP source. Run controlled
unknown-account login checks through the public domain, including caller-supplied forwarding fields;
confirm the provider replaces those fields and identifies a real public address. Only then set
`SECURITY_RAILWAY_EDGE_CONFIRMED=true`. No user credentials or roles are changed by this network setting.

The authenticated Owner status page must then show the login IP check ready. Final activation still
requires the Owner password and a fresh authenticator code. It revokes all prior staff sessions, prior
trusted-device approvals and pending requests; it reissues the verified Owner session for the current
IP so the ingress correction does not sign out the activating Owner. Existing recovery codes remain valid.

If provider metadata or the reviewed boundary changes, active authentication fails closed. Restore the
reviewed ingress through the Owner-controlled hosting account; do not disable MFA, restore shared Admin
credentials or trust arbitrary visitor forwarding headers as a shortcut. Recovery codes recover the
authenticator, not a broken hosting network. Monitor ingress and keep the cloud Owner recovery route
available separately from the phone.
