const imageReviewAccess = require('./modules/image-review-access');
// ═══════════════════════════════════════════════════════════════
// auth.js — authentication gate for SANKI Business OS
// Fixes audit findings #1–#4:
//   #1 unauthenticated /api/* (catalog, orders, customers leaked)
//   #2 public POST /api/inventory/adjust (writes live Shopify stock)
//   #3 /api/debug/* data-leaking endpoints
//   #4 over-sharing /api/health
//
// USAGE in server.js: add `const { gate } = require('./auth');`
// then `app.use(gate);` IMMEDIATELY BEFORE `app.use(express.static(...))`.
//
// Railway → Variables:
//   DASH_USER  = username you choose
//   DASH_PASS  = strong password you choose
//   API_KEY    = long random string (openssl rand -hex 24) for scripts/automation
//
// Behaviour:
//   • Pages + /api/* in the browser → HTTP Basic Auth (the browser auto-sends
//     the saved credentials to same-origin fetch calls, so the dashboard's
//     fetch('/api/products') keeps working with no client changes).
//   • Scripts/automation → send header  x-api-key: <API_KEY>.
//   • EXEMPT (no auth): /api/webhooks/* (Shopify/Velocity call these and
//     authenticate via their own signatures) and /api/health + /healthz
//     (used by the keep-alive self-ping and uptime monitors).
//   • /api/debug/* is always 404 in production.
//   • If DASH_USER/DASH_PASS are unset the gate FAILS CLOSED (denies all)
//     so the app can never ship wide-open again.
// ═══════════════════════════════════════════════════════════════
const crypto = require('crypto');
const path   = require('path');
// Phase 0: per-person logins + roles live in modules/auth-users. The gate
// stays the single chokepoint but now also accepts a valid session cookie
// and enforces which pages each role may open. Basic-auth + x-api-key are
// kept as admin fallbacks so scripts/automation and the bootstrap admin
// never get locked out.
const { verifySession, userCanAccessPath, rolesOf, landingForUser, isPrashant, hasUserPermission, security } = require('./modules/auth-users');

// Static asset extensions any logged-in user may fetch regardless of role
// (JS/CSS/images the shared pages need). Page/navigation requests are gated.
const ASSET_EXT = new Set(['.js', '.css', '.png', '.jpg', '.jpeg', '.gif', '.svg', '.ico', '.woff', '.woff2', '.ttf', '.map', '.webp', '.webmanifest']);
function isAssetPath(p) {
  const m = p.match(/\.[a-z0-9]+$/i);
  return m ? ASSET_EXT.has(m[0].toLowerCase()) : false;
}

// Normalize the request path before making any auth decision. Express does NOT
// collapse `..` or decode `%2f` in req.path, so a request like
// `/api/webhooks/..%2fproducts` would otherwise keep the `/api/webhooks/` prefix
// (→ wrongly exempted) while routing/static resolves elsewhere. We percent-decode
// and POSIX-normalize so exemption/blocking decisions match what actually gets served.
function normalizedPath(req) {
  let p = req.path || '/';
  try { p = decodeURIComponent(p); } catch { /* malformed % — fall through; won't match exemptions */ }
  p = p.replace(/\\/g, '/');                 // treat backslashes as separators
  p = path.posix.normalize(p);               // collapse ../ and ./
  if (!p.startsWith('/')) p = '/' + p;       // normalize() can drop leading slash on '..'
  return p;
}

function safeEqual(a, b) {
  const ba = Buffer.from(String(a));
  const bb = Buffer.from(String(b));
  if (ba.length !== bb.length) return false;
  return crypto.timingSafeEqual(ba, bb);
}

function checkBasic(req) {
  const USER = process.env.DASH_USER;
  const PASS = process.env.DASH_PASS;
  if (!USER || !PASS) return false; // fail closed
  const header = req.headers.authorization || '';
  if (!header.startsWith('Basic ')) return false;
  let decoded;
  try { decoded = Buffer.from(header.slice(6), 'base64').toString('utf8'); }
  catch { return false; }
  const idx = decoded.indexOf(':');
  if (idx < 0) return false;
  return safeEqual(decoded.slice(0, idx), USER) && safeEqual(decoded.slice(idx + 1), PASS);
}

function checkApiKey(req) {
  const KEY = process.env.API_KEY;
  if (!KEY) return false;
  const provided = req.headers['x-api-key'] || '';
  return provided.length > 0 && safeEqual(provided, KEY);
}

// API authorization is deliberately centralized here so adding a page cannot
// accidentally expose its backend to every logged-in employee. Rules are
// checked in order; more-specific paths must come before broader prefixes.
const API_ROLE_RULES = [
  { path: '/api/orders-ledger/gokwik-sync', roles: ['admin', 'sales', 'owner'] },
  { path: '/api/orders-ledger/gokwik-status', roles: ['admin', 'sales', 'owner'] },
  { path: '/api/orders-ledger/gokwik-report', roles: ['admin', 'sales', 'owner'] },
  { path: '/api/orders-ledger/velocity-finance/sync', roles: ['admin', 'sales', 'owner'] },
  { path: '/api/orders-ledger/integrated', roles: ['admin', 'sales', 'revenue', 'warehouse', 'accounting', 'owner'] },
  { prefix: '/api/inventory-care', roles: ['admin', 'inventory', 'warehouse'] },
  { prefix: '/api/stock-movements', roles: ['admin', 'inventory', 'warehouse'] },
  { path: '/api/auth/me',                 roles: '*' },
  { path: '/api/modules',                 roles: '*' },
  { prefix: '/api/admin',                 roles: ['admin', 'owner'] },
  { prefix: '/api/owner/',                roles: ['owner'] },
  { prefix: '/api/model-calendar', roles: ['admin', 'accounting', 'owner', 'model_calendar'] },
  { prefix: '/api/content-production', roles: ['owner', 'admin', 'content_team'] },
  { prefix: '/api/seo-control',     roles: ['owner'] },
  { prefix: '/api/marketing/meta',  roles: ['owner'] },
  { prefix: '/api/catalogue-images', roles: ['owner'] },
  { prefix: '/api/image-review', roles: ['owner'] },
  { prefix: '/api/salary/',               roles: ['admin', 'accounting', 'owner'] },
  { prefix: '/api/incentives',             roles: ['admin', 'accounting', 'owner'] },
  { prefix: '/api/setup/',                roles: ['admin'] },
  { prefix: '/api/expenses',              roles: ['admin', 'accounting', 'samast_accounting', 'claimant', 'personal_claimant', 'owner'] },
  { prefix: '/api/telegram/',             roles: ['admin', 'accounting', 'claimant', 'owner'] },
  { prefix: '/api/pl/report',             roles: ['admin', 'accounting', 'owner'] },
  { prefix: '/api/pl/',                   roles: ['admin', 'accounting', 'revenue', 'owner'] },
  { prefix: '/api/procurement/combined-invoices', roles: ['admin', 'owner', 'procurement', 'inventory', 'accounting'] },
  { path: '/api/procurement/history',     roles: ['admin', 'owner', 'procurement', 'inventory', 'accounting'] },
  { prefix: '/api/procurement/',          roles: ['admin', 'procurement', 'inventory'] },
  { prefix: '/api/fresh/',                roles: ['admin', 'procurement'] },
  { prefix: '/api/casuals/',              roles: ['admin', 'procurement'] },
  { prefix: '/api/sizetracker/',          roles: ['admin', 'procurement'] },
  { prefix: '/api/sales',                 roles: ['admin', 'sales'] },
  { prefix: '/api/racks',                 roles: ['owner'] },
  { prefix: '/api/stock-search',          roles: ['admin', 'inventory', 'warehouse', 'stocksearch'] },
  { prefix: '/api/showroom/',             roles: ['admin', 'inventory', 'warehouse'] },
  { prefix: '/api/inventory-costs/',      roles: ['owner'] },
  { path: '/api/inventory-categorization/barcode', roles: ['admin', 'inventory', 'warehouse', 'sales'] },
  { prefix: '/api/inventory-categorization/catalog', roles: ['admin', 'inventory', 'warehouse', 'sales'] },
  { prefix: '/api/inventory-categorization/image-search', roles: ['admin', 'inventory', 'warehouse', 'sales'] },
  { prefix: '/api/inventory-categorization/', roles: ['admin'] },
  { prefix: '/api/velocity/',             roles: ['admin', 'sales'] },
  { prefix: '/api/orders-ledger',         roles: ['admin', 'sales', 'revenue', 'warehouse'] },
  { prefix: '/api/orders',                roles: ['admin', 'sales', 'revenue', 'warehouse'] },
  { path: '/api/shopify/customers',       roles: ['admin', 'sales'] },
  { path: '/api/inventory/adjust',        roles: ['admin', 'inventory', 'warehouse'] },
  { prefix: '/api/whatsapp/',             roles: ['admin', 'sales'] },
  { path: '/api/data/save',               roles: ['admin', 'inventory'] },
  { path: '/api/data/load',               roles: ['admin', 'inventory', 'warehouse'] },
  { path: '/api/products',                roles: ['admin', 'inventory', 'sales', 'procurement', 'warehouse'] },
  { path: '/api/inventory',               roles: ['admin', 'inventory', 'sales', 'warehouse'] },
  { path: '/api/collections',             roles: ['admin', 'inventory', 'sales', 'procurement'] },
  { path: '/api/identify-product',        roles: ['admin', 'inventory', 'procurement'] },
  { path: '/api/health/full',             roles: ['admin'] }
];

function apiRuleFor(p) {
  return API_ROLE_RULES.find(rule =>
    (rule.path && p === rule.path) ||
    (rule.prefix && p.startsWith(rule.prefix))
  ) || null;
}

function apiAllowedForUser(user, p, method='GET') {
  const creatorRoles=rolesOf(user);
  const creatorCoordinator=(creatorRoles.includes('model_calendar')&&!creatorRoles.includes('admin')||isPrashant(user))&&!creatorRoles.some(r=>['owner','content_team'].includes(r));
  if(creatorCoordinator&&(p==='/api/content-production'||p.startsWith('/api/content-production/'))){
    const readOnly=method==='GET'&&(['/api/content-production','/api/content-production/revision','/api/content-production/catalogue','/api/content-production/view-users','/api/content-production/scripts','/api/content-production/posting-calendar','/api/content-production/posting-calendar/requirements'].includes(p)||/^\/api\/content-production\/scripts\/[^/]+$/.test(p));
    const bookings=/^\/api\/content-production\/creator-bookings(?:\/|$)/.test(p)&&['GET','POST','PATCH'].includes(method);
    if(readOnly||bookings)return true;
    // Preserve Prashant's pre-existing deletion-review and delegated access.
    if(!isPrashant(user))return false;
  }
  if (['/api/owner/inventory-adjustments/import', '/api/owner/fresh-buy-plan'].includes(p)) return rolesOf(user).includes('owner');
  if (/^\/api\/inventory-costs(?:\/|$)/i.test(p)) return rolesOf(user).includes('owner');
  if (p === '/api/daily-sop' || p.startsWith('/api/daily-sop/')) return isPrashant(user) || rolesOf(user).includes('owner');
  // Meta Ads is independently delegated per person. Grant the complete
  // section only while the Owner-controlled switch is on.
  if (p === '/api/marketing/meta' || p.startsWith('/api/marketing/meta/')) {
    return rolesOf(user).includes('owner') || hasUserPermission(user, 'metaAds');
  }
  if (isPrashant(user)) {
    if(p==='/api/purchase-image-review'||p.startsWith('/api/purchase-image-review/'))return imageReviewAccess.canAccessPurchase(user,p,method);
    if((p==='/api/content-production'||p.startsWith('/api/content-production/'))&&rolesOf(user).some(r=>['owner','content_team'].includes(r)))return true;
    if(p==='/api/content-production'||p.startsWith('/api/content-production/'))return method==='GET'&&['/api/content-production','/api/content-production/revision','/api/content-production/catalogue','/api/content-production/delete-requests'].includes(p)||method==='POST'&&/^\/api\/content-production\/delete-requests\/[^/]+\/decision$/.test(p);
    const allowed = [
      '/api/auth/me', '/api/modules',
      '/api/inventory-care', '/api/stock-movements', '/api/inventory-categorization',
      '/api/products', '/api/inventory', '/api/collections', '/api/identify-product', '/api/data/',
      '/api/showroom/locations', '/api/showroom/reconcile/exact',
      '/api/procurement', '/api/fresh/', '/api/casuals/', '/api/sizetracker/',
      '/api/pl/', '/api/expenses', '/api/salary/', '/api/incentives', '/api/model-calendar', '/api/orders-ledger/integrated',
      '/api/telegram/', '/api/velocity/remittance/upload'
    ];
    return allowed.some(prefix => p === prefix || p.startsWith(prefix));
  }
  const userRoles = rolesOf(user);
  if(p==='/api/purchase-image-review'||p.startsWith('/api/purchase-image-review/'))return imageReviewAccess.canAccessPurchase(user,p,method);
  if(p==='/api/image-review'||p.startsWith('/api/image-review/'))return imageReviewAccess.canAccess(user,p,method);
  // Rack assignment, catalogue refresh, RIS sync and trouser moves are Owner-only.
  // Search itself stays available to the dedicated view-only Stylists role.
  const ownerOnlyStockAction = p.startsWith('/api/racks') || p === '/api/stock-search/refresh' ||
    p.startsWith('/api/owner/inventory-trousers/');
  if (ownerOnlyStockAction) return userRoles.includes('owner');
  if (userRoles.includes('admin') || userRoles.includes('owner')) return true;
  if (p === '/api/inventory-categorization/barcode' && method !== 'GET') return false;
  if (userRoles.includes('stocksearch')) {
    // Catalogue browsing and temporary photo searches do not change stock.
    const read = method === 'GET' && (
      ['/api/auth/me', '/api/modules', '/api/stock-search', '/api/inventory-categorization/catalog', '/api/inventory-categorization/barcode'].includes(p) ||
      /^\/api\/inventory-categorization\/(catalog|image-search)\/[^/]+$/.test(p)
    );
    if (read || method === 'POST' && p === '/api/inventory-categorization/image-search') return true;
    if (userRoles.length === 1) return false;
  }
  // Accounting may review purchase figures and record vendor invoice data,
  // but cannot change PO quantities, inventory, or purchase settings.
  if (userRoles.includes('accounting')) {
    if (method === 'GET' && ['/api/procurement/settings', '/api/procurement/lookups', '/api/procurement/vendors', '/api/procurement/pos', '/api/procurement/history'].includes(p)) return true;
    if (method === 'GET' && (p.startsWith('/api/procurement/pos/') || p.startsWith('/api/procurement/invoice/'))) return true;
    if (method === 'POST' && /^\/api\/procurement\/pos\/[^/]+\/invoice$/.test(p)) return true;
  }
  const rule = apiRuleFor(p);
  if (!rule) return false; // new APIs must opt in instead of silently opening
  if (rule.roles === '*') return true;
  return rule.roles.some(role => userRoles.includes(role));
}

function isPrashantUser(user){return isPrashant(user);}

function gate(req, res, next) {
  // Decide on the NORMALIZED path so encoded/`..` traversal can't bypass the gate.
  const p = normalizedPath(req);

  // Always block debug endpoints in production (finding #3)
  if (p.startsWith('/api/debug')) {
    return res.status(404).json({ success: false, error: 'Not found' });
  }

  // PUBLIC (no auth): external webhooks (signature-authed), health/keep-alive,
  // and the login page + login/logout endpoints (so people can get in).
  if (p.startsWith('/api/webhooks/') ||
      p.startsWith('/api/telegram/webhook/') ||
      p.startsWith('/api/telegram/personal-webhook/') ||
      p === '/api/health' ||
      p === '/healthz' ||
      p === '/login.html' ||
      p === '/reset-password.html' ||
      p === '/app-theme.css' ||
      p === '/sw.js' ||
      p === '/manifest.webmanifest' ||
      p === '/icon-192.png' ||
      p === '/icon-512.png' ||
      p === '/icon-512-maskable.png' ||
      p === '/apple-touch-icon.png' ||
      p === '/api/auth/diagnostic' ||
      p === '/api/auth/approval-status' ||
      p === '/api/auth/login' ||
      p === '/api/auth/reset-password' ||
      p === '/api/auth/logout') {
    return next();
  }

  // Identify the caller: a valid session cookie, else an admin fallback
  // (x-api-key for automation, Basic-auth for the bootstrap/admin login).
  let user = verifySession(req);
  if (!user && !security.enabled()) {
    if (checkApiKey(req)) user = { username: 'automation', role: 'admin', roles: ['admin'], authTrace:{source:'service_key'} };
    else if (checkBasic(req)) user = { username: process.env.DASH_USER || 'admin', role: 'admin', roles: ['admin'], authTrace:{source:'shared_basic'} };
  }

  if (!user) {
    // API callers get a clean 401; browsers are sent to the login page
    // (instead of the old native Basic-auth popup).
    if (p.startsWith('/api/')) return res.status(401).json({ success: false, error: 'Unauthorized' });
    return res.redirect(302, '/login.html');
  }
  req.user = user;
  if (security.recoveryOnly(req) && !['/security.html','/api/auth/me'].includes(p) && !p.startsWith('/api/security/') && !isAssetPath(p)) {
    if(p.startsWith('/api/')) return res.status(403).json({success:false,error:'Replace your lost authenticator first.',recoveryOnly:true});
    return res.redirect(302,'/security.html');
  }
  if(p==='/security.html'||p.startsWith('/api/security/')||p==='/admin-users.html'||p.startsWith('/api/admin/')) {
    return user.username===(process.env.OWNER_USER||'gaganlambasanki') && rolesOf(user).includes('owner') ? next() : res.status(403).json({success:false,error:'Owner only.'});
  }
  if(security.enabled() && !rolesOf(user).includes('owner') && /(?:^|\/)(?:export|download)(?:[/.\-]|$)/i.test(p)) return res.status(403).json({success:false,error:'Owner approval is required for exports.'});
  // Owner-authorized delegation for Prashant's individual business expenses.
  // The expense handler still enforces entity, evidence and reconciliation locks.
  const delegatedExpenseReview = isPrashant(user) && user.permissions?.businessAccounting === true && req.method === 'POST' && /^\/api\/expenses\/EX-\d+\/(?:approve|reject)$/.test(p);
  // Despite its legacy name, this endpoint only queues an Owner request for
  // non-Owners. Its router enforces account visibility and prevents posting.
  const delegatedStatementSubmission = isPrashant(user) && user.permissions?.businessAccounting === true && req.method === 'POST' && p === '/api/expenses/bank-statements/finalize';
  if(security.enabled() && !rolesOf(user).includes('owner') && !delegatedExpenseReview && !delegatedStatementSubmission && /^\/api\/(expenses|salary|incentives|pl)\//.test(p) && /\/(approve|reject|decision|finalize)(?:[/-]|$)/.test(p) && !['GET','HEAD'].includes(req.method)) return res.status(403).json({success:false,error:'Final accounting approval is reserved for the Owner.'});

  if(p==='/reconciliation-entry.html'||p==='/accounting-review.html')return userCanAccessPath(user,'/expenses.html')?next():res.redirect(302,landingForUser(user));
  if (p === '/daily-sop.html' && !isPrashant(user) && !rolesOf(user).includes('owner')) return res.redirect(302, landingForUser(user));
  if (/^\/inventory\.html\/?$/i.test(p) && !userCanAccessPath(user, '/inventory.html')) {
    return res.redirect(302, landingForUser(user));
  }

  // The Money Picture and its capital/OD APIs are private to the Owner role,
  // even when another account has ordinary Admin access.
  if ((p === '/owner.html' || p === '/rentals.html' || p === '/catalogue-images.html' || p.startsWith('/api/owner/') || p.startsWith('/api/catalogue-images')) && !rolesOf(user).includes('owner') && !(isPrashant(user) && p === '/rentals.html')) {
    if (p.startsWith('/api/')) return res.status(403).json({ success: false, error: 'Owner only.' });
    return res.redirect(302, landingForUser(user));
  }

  if(p==='/purchase-image-review.html')return imageReviewAccess.canReviewPurchase(user)?next():res.redirect(302,landingForUser(user));
  if(p==='/image-review.html'&&!imageReviewAccess.canReview(user))return res.redirect(302,landingForUser(user));

  // Never redirect a role-less account to the dashboard when the dashboard is
  // also its fallback destination; that creates an infinite self-redirect.
  if (!rolesOf(user).length) {
    if (p.startsWith('/api/')) return res.status(403).json({ success: false, error: 'No valid role assigned' });
    return res.redirect(302, '/login.html');
  }

  if (p === '/meta-ads.html') {
    if (rolesOf(user).includes('owner') || hasUserPermission(user, 'metaAds')) return next();
    return res.redirect(302, landingForUser(user));
  }

  // API permissions are enforced independently of page visibility. Unknown
  // endpoints fail closed for non-admin users until a rule is added above.
  if (p.startsWith('/api/')) {
    if (!apiAllowedForUser(user, p, req.method)) {
      return res.status(403).json({ success: false, error: 'Forbidden for this role' });
    }
    return next();
  }

  // Prashant has a fixed operational workspace even if his stored role is
  // Admin. This prevents an old broad role assignment from reopening hidden
  // departments. Assets remain shared, but direct page navigation is gated.
  if (isPrashant(user)) {
    if (isAssetPath(p)) return next();
    if (p === '/') return res.redirect(302, landingForUser(user));
    if (userCanAccessPath(user, p)) return next();
    return res.redirect(302, landingForUser(user));
  }

  // Check business hubs before the legacy Admin page bypass.
  const businessHub = /^\/(dashboard|index|manage)\.html\/?$/i.test(p);
  if ((businessHub || p === '/') && !rolesOf(user).includes('owner')) return res.redirect(302,landingForUser(user));

  // ── Page/navigation gating by role (admin sees everything) ──
  if (rolesOf(user).includes('admin') || rolesOf(user).includes('owner')) return next();
  if (isAssetPath(p)) return next();                 // shared JS/CSS/images
  if (p === '/') return res.redirect(302, landingForUser(user));
  if (userCanAccessPath(user, p)) return next();     // union across all roles
  // Any other page/route this role isn't allowed → send to their home.
  return res.redirect(302, landingForUser(user));
}

module.exports = { gate, apiRuleFor, apiAllowedForUser };
