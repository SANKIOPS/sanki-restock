// ═══════════════════════════════════════════════════════════════
// modules/auth-users.js — Phase 0: per-person logins + roles
//
// Turns the single shared password into a real multi-user system.
// Each employee gets their own username + password; their ROLE decides
// which departments (pages) they can open. Only the configured Owner manages access from /admin-users.html.
//
// No new dependencies and no database — users live in a JSON file on the
// same /data volume the rest of the app uses (survives redeploys).
// Session cookies remain signed; login-security.js records session/device
// approval and revocation on the persistent volume.
//
// NO-LOCKOUT MIGRATION: on boot, if there are no users yet, we seed the
// first Admin from the existing DASH_USER / DASH_PASS env vars. So the
// credentials you already use keep working — now via the login page — and
// the raw Basic-auth header still works for scripts/automation (gate.js).
//
// Exports:
//   router            → login/logout/me + admin user-management endpoints
//   seedAdminIfEmpty  → call once at boot
//   verifySession     → (req) -> {username, role} | null   (used by auth.js)
//   roleCanAccessPath → (role, path) -> bool               (used by auth.js)
//   landingFor        → (role) -> path                     (used by auth.js)
//   ROLES             → [{id,label}] for the admin UI
// ═══════════════════════════════════════════════════════════════
const express = require('express');
const path    = require('path');
const fs      = require('fs');
const crypto  = require('crypto');

const router = express.Router();

// ── Paths & secret (on the persistent volume) ────────────────────
const DATA_DIR = process.env.DATA_PATH ? path.dirname(process.env.DATA_PATH) : path.join(__dirname, '..');
const USERS_PATH = process.env.USERS_PATH || path.join(DATA_DIR, 'users.json');
const SECRET_PATH = path.join(DATA_DIR, 'session_secret.key');
const SESSION_TTL_MS = 12 * 60 * 60 * 1000; // 12h
const COOKIE = 'sanki_session';
const OWNER_USER = process.env.OWNER_USER || 'gaganlambasanki';
const PRASHANT_USER = 'prashant';
const PRASHANT_PAGES = [
  '/daily-sop.html',
  '/inventory-care.html',
  '/procurement.html', '/purchase-image-review.html', '/fresh-procurement.html', '/size-tracker.html',
  '/pnl.html', '/compact-reports.html', '/rentals.html', '/expenses.html', '/salary.html', '/incentives.html',
  '/model-calendar.html', '/content-production.html'
];
// Per-user switches are intentionally separate from roles. Roles decide which
// modules a person can open; these switches grant access to sensitive data
// inside an allowed module. Add future switches here so the Owner gets one
// consistent on/off panel instead of username-specific exceptions.
const USER_PERMISSION_CATALOG = [
  {id:'businessAccounting', label:'Business accounting — prepare and reconcile', description:'Operate SANKI and VARDHAN books within assigned roles. No Personal access or final Owner approvals.'},
  {id: 'contentPOA', label: 'Content — create & manage Daily POA', description: 'Create and assign daily content plans. Requires Content & Posting access. Default access: Owner and Janvi.'},
  {
    id: 'personalAccounting',
    label: 'Personal accounting — full access',
    description: 'View and operate all PERSONAL expenses, accounts, ledgers, transfers and reconciliations.'
  },
  {
    id: 'metaAds',
    label: 'Meta Ads — full access',
    description: 'View and operate the Meta Ads section, including campaigns, creatives, imports, results and change history.'
  }
];
const USER_PERMISSION_IDS = USER_PERMISSION_CATALOG.map(x => x.id);
// Emergency owner recovery token requested on 6 September 2026. Only the
// SHA-256 digest is shipped; the bearer token itself is opened directly for
// the owner and never stored in the repository. The persisted redemption id
// makes the link single-use across restarts and deploys.
const OWNER_RESET_TOKEN_HASH = '15431f35e3594e8034cae955547be7fc43bda07c510ae3ddd61a353bb11fddfc';
const OWNER_RESET_TOKEN_ID = 'owner-recovery-2026-09-06';
const OWNER_RESET_EXPIRES_AT = Date.parse('2026-09-08T18:29:59.000Z');

// Session-signing secret: prefer env; else persist a random one on the
// volume so it stays stable across restarts (a changed secret just logs
// everyone out — safe, not destructive).
const SECRET = (function () {
  if (process.env.SESSION_SECRET) return process.env.SESSION_SECRET;
  // Railway may briefly serve more than one instance during a deploy, and a
  // volume-backed random key is not guaranteed to be identical in every
  // instance. The existing bootstrap credentials are stable deployment
  // secrets, so derive a dedicated session key from them when no explicit
  // SESSION_SECRET is configured. No credential value is stored in the token.
  if (process.env.DASH_USER && process.env.DASH_PASS) {
    return crypto.createHash('sha256')
      .update('sanki-session-v1\0' + process.env.DASH_USER + '\0' + process.env.DASH_PASS)
      .digest('hex');
  }
  try { const s = fs.readFileSync(SECRET_PATH, 'utf8').trim(); if (s) return s; } catch { /* none yet */ }
  const s = crypto.randomBytes(32).toString('hex');
  try { fs.writeFileSync(SECRET_PATH, s); } catch (e) { console.error('[auth] could not persist session secret:', e.message); }
  return s;
})();

// ── Roles → which pages each role may open, and where they land ──
const ROLES = [
  { id: 'image_reviewer', label: 'Image Reviewer (review, upload and submit only)' },
  { id: 'content_team', label: 'Content team (shoot, edit and post)' },
  { id: 'admin',       label: 'Legacy Admin (not assignable)', assignmentHidden:true },
  { id: 'owner',       label: 'Owner (Gagan only)', assignmentHidden:true },
  { id: 'inventory',   label: 'Inventory' },
  { id: 'sales',       label: 'Sales' },
  { id: 'procurement', label: 'Fresh Procurement' },
  { id: 'accounting',  label: 'Accounting' },
  { id: 'model_calendar', label: 'Creator bookings (calendar and profiles; no payments)' },
  { id: 'samast_accounting', label: 'VARDHAN Accounting' },
  { id: 'personal_claimant', label: 'Personal Expense Submitter (Owner approval only)' },
  { id: 'claimant',    label: 'Claimant (log expenses only)' },
  { id: 'revenue',     label: 'Revenue / Accounts' },
  { id: 'warehouse',   label: 'Warehouse / Rack' },
  { id: 'special_access', label: 'Special access only', assignmentHidden: true },
  // Keep the stable role id so existing assigned users continue to work, but
  // present the role by its operational name in Users & Roles.
  { id: 'stocksearch', label: 'Stylists (Stock Search — view only)' }
];
const ROLE_IDS = ROLES.map(r => r.id);

// Role fallback homes are used only when Stock Search is not among that
// user's permitted pages.
const ROLE_HOME = {
  image_reviewer: '/image-review.html',
  content_team: '/content-production.html',
  admin:       '/dashboard.html',
  owner:       '/owner.html',
  inventory:   '/dashboard.html',
  sales:       '/dashboard.html',
  procurement: '/dashboard.html',
  accounting:  '/dashboard.html',
  model_calendar: '/content-production.html',
  samast_accounting: '/expenses.html',
  personal_claimant: '/expenses.html',
  claimant:    '/expenses.html',
  revenue:     '/dashboard.html',
  warehouse:   '/dashboard.html',
  stocksearch: '/rack-locations.html',
  special_access: '/dashboard.html'
};
// '*' = all pages. Otherwise an allow-list of exact page paths. This is the
// DEFAULT (seed) map — the admin can override it per role (persisted in the
// user store under `rolePages`); admin always stays '*'.
const DEFAULT_ROLE_PAGES = {
  image_reviewer: ['/image-review.html'],
  content_team: ['/content-production.html'],
  admin:       '*',
  owner:       '*',
  inventory:   ['/showroom-replenishment.html', '/inventory-stats.html', '/rack-locations.html', '/procurement.html'],
  sales:       ['/sales-orders.html', '/orders.html', '/sales.html', '/analytics.html', '/velocity.html'],
  procurement: ['/procurement.html'],
  accounting:  ['/accounting.html', '/pnl.html', '/expenses.html', '/procurement.html'],
  model_calendar: ['/model-calendar.html'],
  samast_accounting: ['/expenses.html'],
  personal_claimant: ['/expenses.html'],
  claimant:    ['/expenses.html'],
  revenue:     ['/orders.html', '/coming-soon.html'],
  warehouse:   ['/orders.html', '/rack-locations.html'],
  stocksearch: ['/rack-locations.html'],
  special_access: ['/dashboard.html']
};

// The module registry pushes its catalog here at boot (avoids a circular
// require). Used to (a) seed each role's default pages from the modules that
// list that role, and (b) build the admin permissions grid.
let MODULE_CATALOG = [];
function registerModules(mods) { MODULE_CATALOG = Array.isArray(mods) ? mods : []; }
function modulePath(href) { return String(href || '').split('#')[0]; }
// Deduped catalog of pages the admin can grant, from the module registry.
function pageCatalog() {
  const seen = {}, out = [];
  MODULE_CATALOG.forEach(m => {
    if (m.navigationOnly) return;
    const p = modulePath(m.href);
    if (!p || seen[p]) return;
    seen[p] = 1;
    out.push({ path: p, label: m.title || p, section: m.section || '' });
  });
  return out;
}
// Default pages for a role = its DEFAULT_ROLE_PAGES entry UNION every module
// path that lists the role. Reproduces current access + tiles before any edit.
function seedPagesForRole(role) {
  const set = new Set(Array.isArray(DEFAULT_ROLE_PAGES[role]) ? DEFAULT_ROLE_PAGES[role] : []);
  MODULE_CATALOG.forEach(m => { if ((m.roles || []).includes(role)) set.add(modulePath(m.href)); });
  return Array.from(set);
}
// The effective role→pages map (admin overrides layered over the seed).
function getRolePages() {
  const store = loadUsers();
  const overrides = store.rolePages || {};
  const out = {};
  ROLE_IDS.forEach(r => {
    if (r === 'admin' || r === 'owner') { out[r] = '*'; return; }
    // Stylists have a fixed browsing allow-list, including existing accounts.
    // Stored overrides cannot grant cleaning or other operational pages.
    if (r === 'image_reviewer') { out[r] = ['/image-review.html']; return; }
    if (r === 'stocksearch') { out[r] = ['/rack-locations.html']; return; }
    out[r] = Array.isArray(overrides[r]) ? overrides[r] : seedPagesForRole(r);
  });
  return out;
}

// ── Multi-role helpers ───────────────────────────────────────────
// A user may hold SEVERAL roles; their access is the UNION. We keep a single
// `role` (the primary, = admin if held else the first) for legacy checks that
// still read one role, plus the full `roles` array.
function normalizeRoles(u) {
  let roles = Array.isArray(u.roles) ? u.roles.slice() : (u.role ? [u.role] : []);
  roles = roles.filter(r => ROLE_IDS.includes(r) && (r !== 'owner' || u.username === OWNER_USER) && (r !== 'admin' || !security.enabled() || u.username === OWNER_USER));
  return roles.length ? Array.from(new Set(roles)) : [];
}
function primaryRole(roles) { return roles.includes('owner') ? 'owner' : (roles.includes('admin') ? 'admin' : (roles[0] || '')); }
function repairMissingRoles(store, u) {
  let roles = normalizeRoles(u);
  // The confirmed founder must retain the distinct Owner role. Owner is a
  // superuser and unlocks the private Money Picture / OD dashboard.
  if (u.username === OWNER_USER && !roles.includes('owner')) {
    roles = Array.from(new Set(['owner'].concat(roles.filter(r => r !== 'admin'))));
    u.roles = roles.slice();
    delete u.role;
    saveUsers(store);
    console.warn('[auth] restored owner role');
    return roles;
  }
  if (roles.length) return roles;
  // Legacy users created before role enforcement can exist with a blank or
  // obsolete role. Restore the configured owner as admin; give every other
  // such account the least-privileged useful role instead of elevating it.
  roles = [u.username === OWNER_USER ? 'owner' : (!security.enabled() && u.username === process.env.DASH_USER ? 'admin' : 'claimant')];
  u.roles = roles.slice();
  delete u.role;
  saveUsers(store);
  console.warn('[auth] repaired missing role for an existing user');
  return roles;
}
function rolesOf(user) {
  if (!user) return [];
  if (Array.isArray(user.roles) && user.roles.length) return user.roles;
  return user.role ? [user.role] : [];
}
function normalizeUserPermissions(user) {
  const source = user && user.permissions && typeof user.permissions === 'object' ? user.permissions : {};
  return Object.fromEntries(USER_PERMISSION_IDS.map(id => [id, (source[id] === true || (id === 'contentPOA' && !Object.prototype.hasOwnProperty.call(source,id) && String(user?.username||'').toLowerCase() === 'janvi'))]));
}
function hasUserPermission(user, permission) {
  return normalizeUserPermissions(user)[permission] === true;
}

function landingFor(role) { return ROLE_HOME[role] || '/dashboard.html'; }
function allowedPagesFor(role) { const a = getRolePages()[role]; return a === '*' ? '*' : (a || []); }
function roleCanAccessPath(role, p) {
  if(role==='image_reviewer')return p==='/image-review.html';
  if(role==='content_team')return p==='/content-production.html';
  if (['/dashboard.html','/index.html','/manage.html'].includes(p)) return role === 'owner';
  const a = getRolePages()[role];
  if (a === '*') return true;
  if (!a) return false;
  return a.includes(p);
}
// Union access across all of a user's roles.
function isPrashant(user) { return String(user && user.username || '').trim().toLowerCase() === PRASHANT_USER; }
function userCanAccessPath(user, p) {
  if(p==='/content-production.html'&&rolesOf(user).includes('model_calendar'))return true;
  // Business navigation hubs are private; Prashant keeps his existing rules.
  if (['/dashboard.html','/index.html','/manage.html'].includes(p) && !isPrashant(user) && !rolesOf(user).includes('owner')) return false;
  // The Inventory Control Centre contains the complete commercial inventory
  // picture. Keep the route Owner-only even if an Admin role or a persisted
  // role-page override would otherwise grant broad access.
  if (p === '/security.html' || p === '/admin-users.html') return user && user.username === OWNER_USER && rolesOf(user).includes('owner');
  if (p === '/inventory.html') return rolesOf(user).includes('owner');
  if (p === '/daily-sop.html') return isPrashant(user) || rolesOf(user).includes('owner');
  if(rolesOf(user).length===1&&rolesOf(user)[0]==='image_reviewer')return p==='/image-review.html';
  if(rolesOf(user).length===1&&rolesOf(user)[0]==='content_team')return p==='/content-production.html';
  if (p === '/manage.html') {
    // This is only a filtered navigation hub, never a grant to its linked
    // pages or APIs. Do not add it to role-page grants or Prashant's fixed
    // operational list. Pure submitters and view-only Stylists have no tools.
    const roles = rolesOf(user);
    if (!roles.some(r => !['claimant', 'personal_claimant', 'stocksearch'].includes(r))) return false;
    const allowed = allowedPagesForUser(user);
    return allowed === '*' || MODULE_CATALOG.some(m => {
      if (m.status !== 'live' || m.navigationOnly || ['pl', 'stock-search'].includes(m.key)) return false;
      if (m.key === 'expenses' && !roles.some(r => ['owner', 'admin', 'accounting', 'samast_accounting'].includes(r))) return false;
      if (m.key === 'inventory-dashboard' && !roles.some(r => ['owner', 'admin', 'inventory', 'warehouse'].includes(r))) return false;
      return Array.isArray(allowed) && allowed.includes(modulePath(m.href));
    });
  }
  if (isPrashant(user)) return PRASHANT_PAGES.includes(p);
  return rolesOf(user).some(r => roleCanAccessPath(r, p));
}
function allowedPagesForUser(user) {
  if(rolesOf(user).length===1&&rolesOf(user)[0]==='content_team')return ['/content-production.html'];
  if (isPrashant(user)) return PRASHANT_PAGES.slice();
  const roles = rolesOf(user);
  if (roles.some(r => getRolePages()[r] === '*')) return '*';
  const set = new Set();
  roles.forEach(r => { const a = getRolePages()[r]; if (Array.isArray(a)) a.forEach(x => set.add(x)); });
  if(roles.includes('model_calendar'))set.add('/content-production.html');
  return Array.from(set).filter(p => !['/dashboard.html','/index.html','/manage.html'].includes(p));
}

// Prefer Stock Search only when this exact user is already allowed to use it.
// Otherwise preserve the role's existing home instead of widening access.
function landingForUser(user) {
  if (isPrashant(user)) return '/daily-sop.html';
  if (userCanAccessPath(user, '/rack-locations.html')) return '/rack-locations.html';
  const fallback = landingFor(user && user.role);
  if (userCanAccessPath(user, fallback)) return fallback;
  const allowed = allowedPagesForUser(user);
  return Array.isArray(allowed) && allowed.find(p => userCanAccessPath(user,p)) || '/login.html';
}

// ── User store (atomic JSON on the volume) ───────────────────────
function atomicWrite(filePath, data) {
  const tmp = filePath + '.tmp-' + process.pid + '-' + Date.now();
  fs.writeFileSync(tmp, data, {mode:0o600});
  fs.renameSync(tmp, filePath);
}
function loadUsers() {
  try { const s = JSON.parse(fs.readFileSync(USERS_PATH, 'utf8')); if (!Array.isArray(s.users)) s.users = []; return s; }
  catch (error) { if(error.code !== 'ENOENT') throw error; return { users: [] }; }
}
function saveUsers(store) { atomicWrite(USERS_PATH, JSON.stringify(store, null, 2)); }

// ── Password hashing (scrypt, built-in — no deps) ────────────────
function hashPassword(pw) {
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = crypto.scryptSync(String(pw), salt, 64).toString('hex');
  return salt + ':' + hash;
}
function verifyPassword(pw, stored) {
  if (!stored || stored.indexOf(':') < 0) return false;
  const [salt, hash] = stored.split(':');
  let test;
  try { test = crypto.scryptSync(String(pw), salt, 64).toString('hex'); } catch { return false; }
  const a = Buffer.from(test, 'hex'), b = Buffer.from(hash, 'hex');
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

// ── Sessions (stateless signed cookie) ───────────────────────────
function parseCookies(req) {
  const out = {}; const h = req.headers.cookie; if (!h) return out;
  h.split(';').forEach(part => {
    const i = part.indexOf('=');
    if (i > 0) { try { out[part.slice(0, i).trim()] = decodeURIComponent(part.slice(i + 1).trim()); } catch { /* Ignore malformed cookie values. */ } }
  });
  return out;
}
function signSession(payload) {
  const body = Buffer.from(JSON.stringify(payload)).toString('base64url');
  const sig = crypto.createHmac('sha256', SECRET).update(body).digest('base64url');
  return body + '.' + sig;
}
function readSession(token) {
  if (!token) return null;
  const dot = token.lastIndexOf('.');
  if (dot < 0) return null;
  const body = token.slice(0, dot), sig = token.slice(dot + 1);
  const expect = crypto.createHmac('sha256', SECRET).update(body).digest('base64url');
  const a = Buffer.from(sig), b = Buffer.from(expect);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  let p;
  try { p = JSON.parse(Buffer.from(body, 'base64url').toString('utf8')); } catch { return null; }
  if (!p || !p.exp || Date.now() > p.exp) return null;
  return p;
}
// verifySession also confirms the user still exists / current role, so a
// deleted or role-changed user can't ride an old cookie.
function verifySession(req) {
  const p = readSession(parseCookies(req)[COOKIE]);
  if (!p) return null;
  const store = loadUsers();
  const u = store.users.find(x => x.username === p.u);
  if (!u || !security.validSession(store, p, req)) return null;
  const roles = repairMissingRoles(store, u);
  const row=store.loginSecurity?.sessions?.[crypto.createHash('sha256').update(p.sid||'').digest('hex')];
  const authTrace={source:p.sid?'recorded_session':'legacy_session',reference:crypto.createHash('sha256').update(p.sid||parseCookies(req)[COOKIE]).digest('hex').slice(0,16),issuedAt:row?.createdAt||(p.exp-SESSION_TTL_MS),issuedAtEstimated:!row?.createdAt,expiresAt:p.exp};
  return { username: u.username, role: primaryRole(roles), roles, permissions: normalizeUserPermissions(u), authTrace };
}

// Privacy-safe live diagnostic for authentication incidents. It never returns
// the cookie, username, token payload, password data, or signing material.
function sessionDiagnostics(req) {
  const token = parseCookies(req)[COOKIE];
  const payload = readSession(token);
  const user = payload ? loadUsers().users.find(x => x.username === payload.u) : null;
  const roles = user ? normalizeRoles(user) : [];
  return {
    cookieReceived: !!token,
    signatureValid: !!payload,
    userFound: !!user,
    roleValid: roles.length > 0
  };
}

// ── Boot seed: first Admin from existing DASH_USER / DASH_PASS ────
function seedAdminIfEmpty() {
  const store = loadUsers();
  if (store.users.length) return;
  const u = process.env.DASH_USER, p = process.env.DASH_PASS;
  if (!u || !p) { console.warn('[auth] no users and DASH_USER/DASH_PASS unset — set them to seed the first admin'); return; }
  store.users.push({ username: u, roles: ['admin'], password: hashPassword(p), createdAt: Date.now(), seeded: true });
  saveUsers(store);
  console.log('[auth] seeded initial admin user "' + u + '" from DASH_USER');
}

// ── Public auth routes (login/logout are exempted in auth.js) ────
router.post('/api/auth/login', (req, res) => {
  const { username, password } = req.body || {};
  const store = loadUsers(), name = String(username || '').slice(0,80);
  if (security.limited(store, req, name)) {
    security.event(req,'LOGIN_RATE_LIMITED',name);
    return res.status(429).json({success:false,error:'Too many attempts. Wait 15 minutes.'});
  }
  const u = store.users.find(x => x.username === name);
  if (!u || !password || String(password).length > 1024 || !verifyPassword(password, u.password)) {
    security.event(req,'LOGIN_FAILED',name);
    return res.status(401).json({success:false,error:'Invalid username or password'});
  }
  repairMissingRoles(store,u);
  return security.login(req,res,u,store);
});
router.post('/api/auth/logout', (req,res) => {
  const payload=readSession(parseCookies(req)[COOKIE]),store=loadUsers();
  if(payload?.sid) {delete security.state(store).sessions[crypto.createHash('sha256').update(payload.sid).digest('hex')];saveUsers(store);}
  if(payload) security.event(req,'LOGOUT',payload.u);
  res.clearCookie(COOKIE, {httpOnly:true,secure:true,sameSite:'strict',path: '/'});
  res.json({success:true});
});

router.post('/api/auth/reset-password', (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (security.state(loadUsers()).mfa) return res.status(410).json({success:false,error:'Use your authenticator or a saved recovery code on the sign-in page.'});
  const token = String((req.body || {}).token || '');
  const password = String((req.body || {}).password || '');
  const digest = crypto.createHash('sha256').update(token).digest('hex');
  const tokenOk = digest.length === OWNER_RESET_TOKEN_HASH.length &&
    crypto.timingSafeEqual(Buffer.from(digest), Buffer.from(OWNER_RESET_TOKEN_HASH));
  if (!tokenOk || Date.now() > OWNER_RESET_EXPIRES_AT) {
    return res.status(400).json({ success:false, error:'This reset link is invalid or has expired.' });
  }
  if (password.length < 12) {
    return res.status(400).json({ success:false, error:'Use at least 8 characters.' });
  }
  const store = loadUsers();
  if (store.passwordResetRedemptions && store.passwordResetRedemptions[OWNER_RESET_TOKEN_ID]) {
    return res.status(400).json({ success:false, error:'This reset link has already been used.' });
  }
  const user = store.users.find(x => x.username === OWNER_USER);
  if (!user) return res.status(400).json({ success:false, error:'Owner account not found.' });
  user.password = hashPassword(password);
  store.passwordResetRedemptions = store.passwordResetRedemptions || {};
  store.passwordResetRedemptions[OWNER_RESET_TOKEN_ID] = { usedAt:Date.now(), username:user.username };
  saveUsers(store);
  const roles = repairMissingRoles(store, user);
  const primary = primaryRole(roles);
  const session = signSession({ u:user.username, r:primary, exp:Date.now() + SESSION_TTL_MS });
  res.cookie(COOKIE, session, { httpOnly:true, secure:true, sameSite:'lax', path:'/', maxAge:SESSION_TTL_MS });
  res.json({ success:true, home:landingForUser({ ...user, role:primary, roles }) });
});

router.get('/api/auth/me', (req, res) => {
  const user = req.user || verifySession(req);
  if (!user) return res.status(401).json({ success: false, error: 'Not logged in' });
  const roles = rolesOf(user);
  res.json({
    success: true,
    username: user.username,
    role: user.role,
    roles,
    permissions: normalizeUserPermissions(user),
    isAdmin: roles.includes('admin'),
    home: landingForUser(user),
    allowedPages: allowedPagesForUser(user)
  });
});

router.get('/api/auth/diagnostic', (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.json({ success: true, session: sessionDiagnostics(req) });
});

// ── Admin user management (gate already restricts /api/admin to admin) ──
function requireAdmin(req, res, next) {
  const roles = rolesOf(req.user);
  if (req.user?.username !== OWNER_USER || !roles.includes('owner')) return res.status(403).json({ success: false, error: 'Admin or owner only' });
  next();
}
function requireOwner(req, res, next) {
  if (req.user?.username !== OWNER_USER || !rolesOf(req.user).includes('owner')) return res.status(403).json({ success: false, error: 'Owner only' });
  next();
}

// Accept either a `roles` array or a single `role`; return a clean valid list.
function rolesFromBody(body) {
  let roles = Array.isArray(body.roles) ? body.roles : (body.role ? [body.role] : []);
  roles = roles.filter(r => ROLE_IDS.includes(r));
  return Array.from(new Set(roles));
}

// Safe internal lookup for modules that need to target an existing user
// without exposing password hashes or the underlying user store.
function userSummary(username) {
  const wanted = String(username || '').trim().toLowerCase();
  const user = loadUsers().users.find(u => String(u.username || '').toLowerCase() === wanted);
  if (!user) return null;
  const roles = normalizeRoles(user);
  return { username: user.username, role: primaryRole(roles), roles, permissions: normalizeUserPermissions(user) };
}

// Content assignments need names only, never credentials or financial permissions.
function listContentPeople() {
  return loadUsers().users.filter(u => String(u.username).trim().toLowerCase() !== 'lokesh' && normalizeRoles(u).some(r => ['owner','admin','content_team'].includes(r)))
    .map(u => ({ username: u.username }));
}

router.get('/api/admin/users', requireAdmin, (req, res) => {
  const users = loadUsers().users.map(u => {
    const roles = normalizeRoles(u);
    return { username: u.username, role: primaryRole(roles), roles, permissions: normalizeUserPermissions(u), createdAt: u.createdAt || null };
  });
  res.json({ success: true, users, roles: ROLES, rolePages: getRolePages(), pageCatalog: pageCatalog(), userPermissionCatalog: USER_PERMISSION_CATALOG, canEditUserPermissions: rolesOf(req.user).includes('owner') });
});

router.post('/api/admin/users', requireAdmin, (req, res) => {
  const b = req.body || {};
  const uname = String(b.username || '').trim();
  let roles = rolesFromBody(b).filter(role => role !== 'special_access');
  if (roles.some(r=>['owner','admin'].includes(r))) return res.status(400).json({success:false,error:'Only the configured Owner has full access. Choose task roles.'});
  const requestedPermissions = b.permissions && typeof b.permissions === 'object' ? b.permissions : {};
  const permissions = Object.fromEntries(USER_PERMISSION_IDS.map(id => [id, requestedPermissions[id] === true]));
  const hasSpecialAccess = permissions.metaAds === true;
  if (!uname) return res.json({ success: false, error: 'Username required' });
  if (!b.password || String(b.password).length < 12) return res.json({ success: false, error: 'Password must be at least 12 characters' });
  if (hasSpecialAccess && !rolesOf(req.user).includes('owner')) return res.status(403).json({ success: false, error: 'Only the Owner can grant special access.' });
  if (!roles.length && hasSpecialAccess) roles = ['special_access'];
  if (!roles.length) return res.json({ success: false, error: 'Pick at least one role or special access option' });
  const store = loadUsers();
  if (store.users.some(u => u.username === uname)) return res.json({ success: false, error: 'That username already exists' });
  store.users.push({ username: uname, roles, permissions, password: hashPassword(b.password), createdAt: Date.now() });
  saveUsers(store);
  res.json({ success: true, username: uname, roles, permissions });
});

function resetPassword(req, res) {
  const { username, password } = (req.body || {});
  if (!password || String(password).length < 12) return res.json({ success: false, error: 'Password must be at least 12 characters' });
  const store = loadUsers();
  const u = store.users.find(x => x.username === String(username));
  if (!u) return res.json({ success: false, error: 'User not found' });
  if (u.username === OWNER_USER && security.state(store).mfa) return res.status(400).json({success:false,error:'Owner password recovery must use a verified recovery flow.'});
  u.password = hashPassword(password);
  u.sessionVersion = (u.sessionVersion || 0) + 1;
  saveUsers(store);
  res.json({ success: true });
}
// Dedicated route avoids ambiguity with the /api/admin/users collection and
// remains easy to diagnose in browser network logs. Keep the legacy alias for
// older cached admin pages.
router.post('/api/admin/reset-password', requireAdmin, resetPassword);
router.post('/api/admin/users/reset', requireAdmin, resetPassword);

// Set a user's FULL role set (multi-role). Accepts `roles` array (or single
// `role`). Blocks removing admin from the only admin (avoid lockout).
router.post('/api/admin/users/roles', requireAdmin, (req, res) => {
  const b = req.body || {};
  const roles = rolesFromBody(b);
  if (roles.includes('admin') || (roles.includes('owner') && b.username !== OWNER_USER)) return res.status(400).json({success:false,error:'Only the configured Owner can have full access. Assign task roles instead.'});
  if (b.username === OWNER_USER && !roles.includes('owner')) return res.status(400).json({success:false,error:'The Owner role cannot be removed.'});
  if (!roles.length) return res.json({ success: false, error: 'Pick at least one role' });
  const store = loadUsers();
  const u = store.users.find(x => x.username === String(b.username));
  if (!u) return res.json({ success: false, error: 'User not found' });
  u.roles = roles; delete u.role;   // migrate to the array model
  saveUsers(store);
  res.json({ success: true, username: u.username, roles });
});

// Sensitive, per-person access can only be delegated or revoked by the Owner.
// The complete switch state is submitted each time, making unticking a box an
// immediate revocation on the user's very next authenticated request.
router.post('/api/admin/users/permissions', requireOwner, (req, res) => {
  const body = req.body || {}, username = String(body.username || '').trim();
  const store = loadUsers(), user = store.users.find(x => x.username === username);
  if (!user) return res.status(404).json({ success: false, error: 'User not found' });
  if (normalizeRoles(user).includes('owner')) return res.status(400).json({ success: false, error: 'The Owner always has all special access.' });
  const requested = body.permissions && typeof body.permissions === 'object' ? body.permissions : {};
  user.permissions = Object.fromEntries(USER_PERMISSION_IDS.map(id => [id, requested[id] === true]));
  saveUsers(store);
  res.json({ success: true, username: user.username, permissions: normalizeUserPermissions(user) });
});

// Rename a login without changing its password or roles. Existing sessions for
// that user stop matching and they sign in again with the new username.
router.post('/api/admin/users/rename', requireAdmin, (req, res) => {
  const oldUsername = String((req.body || {}).username || '').trim();
  const newUsername = String((req.body || {}).newUsername || '').trim().toLowerCase();
  if (!oldUsername || !newUsername) return res.json({ success:false, error:'Enter both usernames' });
  if (!/^[a-z0-9._-]{3,40}$/.test(newUsername)) return res.json({ success:false, error:'Use 3–40 letters, numbers, dots, dashes or underscores' });
  const store = loadUsers();
  const user = store.users.find(x => x.username === oldUsername);
  if (!user) return res.json({ success:false, error:'User not found' });
  if (user.username === OWNER_USER) return res.json({ success:false, error:'The Owner username cannot be renamed here' });
  if (store.users.some(x => x !== user && String(x.username).toLowerCase() === newUsername)) return res.json({ success:false, error:'That username already exists' });
  user.username = newUsername;
  saveUsers(store);
  res.json({ success:true, oldUsername, username:newUsername, roles:normalizeRoles(user) });
});

// Back-compat: single-role change → treated as the full set [role].
router.post('/api/admin/users/role', requireAdmin, (req, res) => {
  const { username, role } = (req.body || {});
  if (role === 'admin' || (role === 'owner' && username !== OWNER_USER) || (username === OWNER_USER && role !== 'owner')) return res.status(400).json({success:false,error:'The sole Owner must retain full access; assign task roles to staff.'});
  if (!ROLE_IDS.includes(role)) return res.json({ success: false, error: 'Pick a valid role' });
  const store = loadUsers();
  const u = store.users.find(x => x.username === String(username));
  if (!u) return res.json({ success: false, error: 'User not found' });
  u.roles = [role]; delete u.role;
  saveUsers(store);
  res.json({ success: true, username: u.username, roles: u.roles });
});

// Edit a ROLE's page permissions. Body: { role, pages:[paths] }. Admin is
// locked to full access. Pages must be from the known page catalogue.
router.post('/api/admin/permissions', requireAdmin, (req, res) => {
  const b = req.body || {};
  const role = String(b.role || '');
  if (!ROLE_IDS.includes(role)) return res.json({ success: false, error: 'Unknown role' });
  if (role === 'admin') return res.json({ success: false, error: 'Admin always has full access — it cannot be limited.' });
  if (role === 'stocksearch') return res.json({ success: false, error: 'Stylists is fixed to read-only Stock Search and Inventory Dashboard.' });
  const known = pageCatalog().map(p => p.path);
  const pages = Array.from(new Set((Array.isArray(b.pages) ? b.pages : []).map(String).filter(p => known.includes(p))));
  const store = loadUsers();
  store.rolePages = store.rolePages || {};
  store.rolePages[role] = pages;
  saveUsers(store);
  res.json({ success: true, role, pages, rolePages: getRolePages() });
});

router.post('/api/admin/users/delete', requireAdmin, (req, res) => {
  const { username } = (req.body || {});
  const store = loadUsers();
  const u = store.users.find(x => x.username === String(username));
  if (!u) return res.json({ success: false, error: 'User not found' });
  if (u.username === OWNER_USER)
    return res.json({ success: false, error: 'The Owner account cannot be deleted' });
  if (req.user && req.user.username === u.username)
    return res.json({ success: false, error: 'You cannot delete your own account while logged in' });
  store.users = store.users.filter(x => x.username !== u.username);
  saveUsers(store);
  res.json({ success: true, removed: u.username });
});

const security = require('./login-security')({
  router, loadUsers, saveUsers, verifyPassword, hashPassword, signSession, parseCookies,
  owner:OWNER_USER, secret:SECRET, usersPath:USERS_PATH, sessionUser:verifySession,
  userView:u=>{const roles=normalizeRoles(u),role=primaryRole(roles);return {username:u.username,role,roles,home:landingForUser({...u,role,roles})};}
});

module.exports = {
  security,
  router, seedAdminIfEmpty, verifySession, landingFor, landingForUser, ROLES,
  roleCanAccessPath, userCanAccessPath,
  allowedPagesForUser, rolesOf, registerModules, userSummary, listContentPeople,
  PRASHANT_PAGES, isPrashant, USER_PERMISSION_CATALOG, hasUserPermission
};
