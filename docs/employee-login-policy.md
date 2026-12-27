# Employee login policy

`SECURITY_STAFF_LOGIN_APPROVAL_REQUIRED=false` allows employees to sign in with
their own username and password from a new IP or device. Employee sessions can
continue across IP changes, but retain their signed server-side session, device
cookie, browser signature, expiry, disabled-account check and revocation version.

This deployment setting does not disable `loginSecurity.enabled`, Owner MFA,
Owner recovery restrictions, role permissions, accounting approvals, login
history, or the rejection of legacy shared Basic/API-key access. Owner session
IP binding remains enabled. The verified ingress configuration remains required.

Unset the variable, or set it to any value other than the exact string `false`,
to restore employee IP/device approval. Existing pending requests do not become
approved automatically when approval is disabled: the employee must sign in again
with their password. Session revocation continues to work in either mode.

The Owner authorized disabling employee IP/device approval in the December 2026
security workflow. Manage changes through the deployment account; never edit
passwords, MFA seeds, recovery codes or session cookies to change this policy.

## Owner password-only login

`SECURITY_OWNER_LOGIN_MFA_REQUIRED=false` removes the authenticator prompt from
Owner sign-in only. The Owner explicitly requested this separately from the
employee policy. Owner passwords remain mandatory. The enrolled authenticator
and recovery codes remain stored; sensitive security changes still call the
existing password-plus-authenticator verification. Owner session checks and
login history remain active. Unset the variable to require MFA on login again.
