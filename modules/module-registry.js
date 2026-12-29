// ═══════════════════════════════════════════════════════════════
// modules/module-registry.js — the ONE source of truth for what the
// user sees. Both the launcher dashboard and the sidebar read this via
// GET /api/modules, so the two can never drift apart again.
//
// Nothing here deletes or disables backend routes — every page/API is
// still mounted and protected by the role gate (auth.js). This registry
// only controls VISIBILITY in the UI:
//     status: 'live'   → shown as an active tile / menu item
//             'coming' → shown greyed as "coming soon"
//             'hidden' → not shown at all (default for un-launched work)
//
// To surface a module: flip its status to 'live' and redeploy. That's the
// "reveal one by one" workflow — the backend was ready all along.
//
// roles = who may SEE it (admin always sees everything that isn't hidden).
// The server gate still enforces access independently, so this is purely
// about a clean, curated front door.
// ═══════════════════════════════════════════════════════════════
const express = require('express');
const router = express.Router();

let verifySession, allowedPagesForUser, rolesOf, registerModules, userCanAccessPath, hasUserPermission;
try {
  const au = require('./auth-users');
  verifySession = au.verifySession;
  allowedPagesForUser = au.allowedPagesForUser;
  rolesOf = au.rolesOf;
  registerModules = au.registerModules;
  userCanAccessPath = au.userCanAccessPath;
  hasUserPermission = au.hasUserPermission;
} catch {
  verifySession = () => null;
  allowedPagesForUser = () => [];
  rolesOf = (u) => (u && u.roles) || (u && u.role ? [u.role] : []);
  registerModules = () => {};
  userCanAccessPath = () => false;
  hasUserPermission = () => false;
}

// Section order controls how groups stack in the sidebar / dashboard.
const SECTION_ORDER = ['Main', 'Sales', 'SEO', 'Inventory', 'Store Ops', 'Purchases', 'Accounts', 'Marketing', 'Admin'];

// ── The registry ────────────────────────────────────────────────
// Everything starts 'hidden' (blank launcher). We turn modules 'live'
// deliberately, one at a time, as we build/bless them together.
const MODULES = [
  { key: 'daily-sop', title: 'Daily SOP', desc: 'Prashant’s daily tasks and Sir’s verification', icon: '☑', href: '/daily-sop.html', section: 'Admin', status: 'live', roles: ['owner'], ownerOnly: true },
  { key: 'manage', title: 'Manage', desc: 'One place for the existing management tools you are permitted to use', icon: '⚙️', href: '/manage.html', section: 'Main', status: 'live', roles: [], navigationOnly: true },
  { key: 'sales-orders-logistics', title: 'Sales Orders and Logistics', desc: 'Orders, customer payments, shipments and settlement evidence in one screen', icon: '📦', href: '/sales-orders.html', section: 'Sales', status: 'live', roles: ['admin', 'sales', 'owner'] },
  { key: 'restock',      title: 'Restock Planner',       desc: 'Reorder fast-movers before they run out',            icon: '🔄', href: '/index.html#restock',            section: 'Main',      status: 'hidden', roles: ['admin', 'inventory'] },
  { key: 'velocity',     title: 'Velocity Intelligence', desc: 'How fast every product is selling',                  icon: '⚡', href: '/velocity.html',                  section: 'Main',      status: 'hidden', roles: ['admin', 'sales', 'inventory'] },
  { key: 'analytics',    title: 'Analytics',             desc: 'Sales & performance dashboards',                     icon: '📊', href: '/analytics.html',                 section: 'Main',      status: 'hidden', roles: ['admin', 'sales'] },
  { key: 'inv-stats',    title: 'Inventory Statistics',  desc: 'Stock levels & valuation',                           icon: '📈', href: '/inventory-stats.html',           section: 'Main',      status: 'hidden', roles: ['admin', 'inventory'] },
  { key: 'stock-search', title: 'Stock Search',          desc: 'Find any SKU and where it is',                       icon: '🔍', href: '/rack-locations.html',            section: 'Main',      status: 'live', roles: ['admin', 'stocksearch', 'warehouse'] },

  { key: 'inventory-dashboard', title: 'Control Centre', desc: 'Owner view of stock, sold-out items, locations and values', icon: '▦', href: '/inventory.html', section: 'Inventory', status: 'live', roles: ['owner'], ownerOnly: true },
  { key: 'inventory-care', title: 'Dry cleaning & miscellaneous', desc: 'Cleaning batches, partial returns and pieces not for sale', icon: '🧺', href: '/inventory-care.html', section: 'Inventory', status: 'live', roles: ['admin', 'inventory', 'warehouse'] },
  { key: 'image-review', title: 'Image Review', desc: 'Review website galleries and upload original garment references by product colour', icon: '▧', href: '/image-review.html', section: 'Inventory', status: 'live', roles: ['owner','image_reviewer'], ownerOnly: true },

  { key: 'orders',       title: 'Orders',                desc: 'Every Shopify sale (POS + Website) + dispatch tracking', icon: '🧾', href: '/orders.html',                section: 'Sales',     status: 'live',   roles: ['admin', 'sales', 'revenue', 'warehouse'] },
  // Retired: manual POS entry duplicated Shopify POS. Superseded by Orders (read-only Shopify mirror). Kept hidden.
  { key: 'sales',        title: 'Record a Sale',         desc: 'Log walk-in / IG / WhatsApp / phone sales',          icon: '📝', href: '/sales.html',                     section: 'Sales',     status: 'hidden', roles: ['admin', 'sales'] },

  { key: 'procurement', title: 'Purchases',              desc: 'Generate SKUs, landed cost, create products / add stock', icon: '📦', href: '/procurement.html',           section: 'Purchases', status: 'live',   roles: ['admin', 'procurement', 'inventory'] },
  { key: 'fresh-proc',  title: 'Fresh Procurement',      desc: 'Build new sourcing batches, review colourways and create vendor POs', icon: '🧠', href: '/fresh-procurement.html', section: 'Purchases', status: 'live',   roles: ['admin', 'procurement'] },
  { key: 'size-tracker', title: 'Size Tracker',           desc: 'Match vendor (China) size charts to SANKI target sizes before every PO', icon: '📏', href: '/size-tracker.html',      section: 'Purchases', status: 'live',   roles: ['admin', 'procurement'] },

  { key: 'owner',        title: 'Money Picture',         desc: 'Your private owner view — OD, investment, balances and business result', icon: '👑', href: '/owner.html', section: 'Accounts', status: 'hidden', roles: ['owner'], ownerOnly: true },
  { key: 'compact-reports', title: 'Reports', desc: 'Compact entity income, spending, transfers and money', icon: '▤', href: '/compact-reports.html', section: 'Accounts', status: 'live', roles: ['admin','owner'] },
  { key: 'pl', title: 'Results', desc: 'Net sales, SKU costs and paid business expenses', icon: '💰', href: '/pnl.html', section: 'Accounts', status: 'live', roles: ['admin', 'accounting', 'owner'] },
  { key: 'balance-sheet',title: 'Balance Sheet',          desc: 'Assets, liabilities and recorded net position as of a selected date', icon: '⚖️', href: '/balance-sheet.html', section: 'Accounts', status: 'hidden', roles: ['admin','owner'] },
  { key: 'rentals', title: 'Rental income', desc: 'Tenant rents, receipts and security deposits', icon: '🏠', href: '/rentals.html', section: 'Accounts', status: 'live', roles: ['owner'], ownerOnly: true },
  { key: 'expenses',     title: 'Ledgers',               desc: 'Expenses, payments, account movements and reconciliations', icon: '🧾', href: '/expenses.html',    section: 'Accounts',  status: 'live',   roles: ['admin', 'accounting', 'samast_accounting', 'personal_claimant', 'claimant', 'owner'] },
  { key: 'model-calendar', title: 'Model Calendar', desc: 'Schedule models, track packages and linked expense payments', icon: '📅', href: '/model-calendar.html', section: 'Marketing', status: 'hidden', roles: ['admin', 'accounting', 'owner', 'model_calendar'] },
  { key: 'content-production', title: 'Content & Posting', desc: 'What to shoot, edit and post — products, files and ad results together', icon: '▤', href: '/content-production.html', section: 'Marketing', status: 'live', roles: ['owner', 'admin', 'content_team','model_calendar'] },
  { key: 'seo-control', title: 'SEO', desc: 'SEO, AEO and GEO tasks, cadence, evidence and progress', icon: '◎', href: '/seo-control.html', section: 'SEO', status: 'live', roles: ['owner'], ownerOnly: true },
  { key: 'meta-ads', title: 'Meta Ads', desc: 'Campaign settings, creative tests, results and change history', icon: '◈', href: '/meta-ads.html', section: 'Marketing', status: 'live', roles: ['owner'], ownerOnly: true, delegatedPermission: 'metaAds' },
  { key: 'catalogue-images', title: 'Catalogue Images', desc: 'Stage, visually verify and publish consistent three-image product galleries', icon: '▧', href: '/catalogue-images.html', section: 'Marketing', status: 'live', roles: ['owner'], ownerOnly: true },
  { key: 'salary',       title: 'Salary',                desc: 'Payroll + attendance — pay from days worked, posted to the Results', icon: '👛', href: '/salary.html', section: 'Accounts', status: 'live', roles: ['admin', 'accounting', 'owner'] },
  { key: 'incentives',   title: 'Sales incentives',      desc: 'POS salesperson incentives from eligible cash, UPI and card receipts', icon: '🎯', href: '/incentives.html', section: 'Accounts', status: 'live', roles: ['admin', 'accounting', 'owner'] },

  { key: 'showroom',     title: 'Showroom Replenishment', desc: 'Refill the showroom front from the back',           icon: '🛍️', href: '/showroom-replenishment.html',   section: 'Store Ops', status: 'hidden', roles: ['admin', 'inventory', 'warehouse'] },
  { key: 'racks',        title: 'Rack Locations',        desc: 'Where every SKU sits on the racks',                  icon: '🗄️', href: '/rack-locations.html',           section: 'Store Ops', status: 'hidden', roles: ['admin', 'warehouse'] },

  { key: 'users',        title: 'Users & Roles',         desc: 'Add staff and set what they can access',             icon: '👥', href: '/admin-users.html',               section: 'Admin',     status: 'live',   roles: ['admin', 'owner'] }
];

// Hand the module list to auth-users so role-permission seeding knows which
// page each module lives at (union'd with DEFAULT_ROLE_PAGES). Safe no-op if
// auth-users wasn't loaded.
registerModules(MODULES);

// Strip any '#anchor' so a module href maps to the underlying page path the
// permission map is keyed on (e.g. '/index.html#restock' → '/index.html').
function modulePath(href) { return String(href || '').split('#')[0]; }

// ── Visibility resolution ───────────────────────────────────────
function visibleFor(user) {
  const isPrashant = String(user && user.username || '').trim().toLowerCase() === 'prashant';
  const isAdmin = rolesOf(user).includes('admin');
  const isOwner = rolesOf(user).includes('owner');
  // Non-admins: visibility follows the (editable) role→pages permission map,
  // union'd across all of the user's roles. A module shows when its page path
  // is in that allow-list. Admin sees everything not hidden.
  const allowed = isPrashant ? allowedPagesForUser(user) : (isAdmin || isOwner) ? '*' : allowedPagesForUser(user);
  const canSee = (m) => m.key === 'daily-sop' ? isPrashant || isOwner : m.delegatedPermission && hasUserPermission(user, m.delegatedPermission) ? true : m.navigationOnly ? userCanAccessPath(user, modulePath(m.href)) : isPrashant
    ? Array.isArray(allowed) && allowed.includes(modulePath(m.href))
    : m.ownerOnly ? isOwner || (m.key==='image-review' && rolesOf(user).includes('image_reviewer')) : (allowed === '*' || (Array.isArray(allowed) && allowed.includes(modulePath(m.href))));
  return MODULES
    .filter(m => m.status !== 'hidden')
    .filter(canSee)
    .map(m => ({ key: m.key, title: m.title, desc: m.desc, icon: m.icon, href: m.href, section: m.section, status: m.status }))
    .sort((a, b) => {
      const sa = SECTION_ORDER.indexOf(a.section), sb = SECTION_ORDER.indexOf(b.section);
      return (sa < 0 ? 99 : sa) - (sb < 0 ? 99 : sb);
    });
}

router.get('/api/modules', (req, res) => {
  const user = req.user || verifySession(req);
  if (!user) return res.status(401).json({ success: false, error: 'Not logged in' });
  res.json({ success: true, sectionOrder: SECTION_ORDER, navigation: { dashboard: userCanAccessPath(user,'/dashboard.html') }, modules: visibleFor(user) });
});

module.exports = { router, MODULES, visibleFor };
