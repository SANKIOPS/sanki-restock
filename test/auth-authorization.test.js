'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { apiRuleFor, apiAllowedForUser } = require('../auth');
const { visibleFor } = require('../modules/module-registry');
const { userCanAccessPath, allowedPagesForUser, landingForUser } = require('../modules/auth-users');

function user(...roles) {
  return { username: 'test-user', role: roles[0], roles };
}

test('barcode lookup is readable by inventory viewers, including Stylists', () => {
  for (const role of ['stocksearch', 'sales', 'warehouse', 'inventory']) {
    assert.equal(apiAllowedForUser(user(role), '/api/inventory-categorization/barcode', 'GET'), true, role);
    assert.equal(apiAllowedForUser(user(role), '/api/inventory-categorization/barcode', 'POST'), false, role);
  }
  assert.equal(apiAllowedForUser(user('accounting'), '/api/inventory-categorization/barcode'), false);
});

test('admin retains access to every API, including unknown future routes', () => {
  assert.equal(apiAllowedForUser(user('admin'), '/api/future-feature'), true);
});

test('ordinary roles fail closed for unknown APIs', () => {
  assert.equal(apiRuleFor('/api/future-feature'), null);
  assert.equal(apiAllowedForUser(user('sales'), '/api/future-feature'), false);
});

test('sales cannot mutate inventory, procurement, or accounting', () => {
  const sales = user('sales');
  assert.equal(apiAllowedForUser(sales, '/api/inventory/adjust'), false);
  assert.equal(apiAllowedForUser(sales, '/api/procurement/commit'), false);
  assert.equal(apiAllowedForUser(sales, '/api/expenses/123/pay'), false);
  assert.equal(apiAllowedForUser(sales, '/api/pl/summary'), false);
});

test('sales can use order, velocity, manual-sale, and messaging APIs', () => {
  const sales = user('sales');
  assert.equal(apiAllowedForUser(sales, '/api/orders-ledger'), true);
  assert.equal(apiAllowedForUser(sales, '/api/velocity/shipments'), true);
  assert.equal(apiAllowedForUser(sales, '/api/sales/record'), true);
  assert.equal(apiAllowedForUser(sales, '/api/whatsapp/send'), true);
});

test('procurement is confined to purchasing and size workflows', () => {
  const procurement = user('procurement');
  assert.equal(apiAllowedForUser(procurement, '/api/procurement/commit'), true);
  assert.equal(apiAllowedForUser(procurement, '/api/fresh/analyze'), true);
  assert.equal(apiAllowedForUser(procurement, '/api/casuals/plan'), true);
  assert.equal(apiAllowedForUser(procurement, '/api/sizetracker/compare'), true);
  assert.equal(apiAllowedForUser(procurement, '/api/orders-ledger'), false);
});

test('accounting can use P&L and expense APIs but cannot adjust stock', () => {
  const accounting = user('accounting');
  assert.equal(apiAllowedForUser(accounting, '/api/pl/summary'), true);
  assert.equal(apiAllowedForUser(accounting, '/api/expenses/list'), true);
  assert.equal(apiAllowedForUser(accounting, '/api/inventory/adjust'), false);
});

test('the read-only integrated Sales Ledger is available to accounting and Prashant without granting sales writes',()=>{
  assert.equal(apiAllowedForUser(user('accounting'),'/api/orders-ledger/integrated','GET'),true);
  assert.equal(apiAllowedForUser(user('accounting'),'/api/orders-ledger/sync','POST'),false);
  const prashant={username:'prashant',roles:['claimant']};
  assert.equal(apiAllowedForUser(prashant,'/api/orders-ledger/integrated','GET'),true);
  assert.equal(apiAllowedForUser(prashant,'/api/orders-ledger/gokwik-sync','POST'),false);
});

test('detailed P&L and exports protect payroll from unrelated reporting roles', () => {
  for (const endpoint of ['/api/pl/report', '/api/pl/report/export']) {
    for (const role of ['admin', 'owner', 'accounting']) assert.equal(apiAllowedForUser(user(role), endpoint, 'GET'), true, role);
    for (const role of ['revenue', 'sales', 'claimant', 'personal_claimant', 'samast_accounting', 'warehouse']) assert.equal(apiAllowedForUser(user(role), endpoint, 'GET'), false, role);
  }
  assert.equal(userCanAccessPath(user('accounting'), '/pnl.html'), true);
  assert.equal(userCanAccessPath(user('revenue'), '/pnl.html'), false);
});

test('accounting can reconcile combined vendor invoices without editing purchase costs', () => {
  const accounting = user('accounting');
  assert.equal(apiAllowedForUser(accounting, '/api/procurement/history'), true);
  assert.equal(apiAllowedForUser(accounting, '/api/procurement/combined-invoices', 'POST'), true);
  assert.equal(apiAllowedForUser(accounting, '/api/procurement/combined-invoices/CVI-1', 'PATCH'), true);
  assert.equal(apiAllowedForUser(accounting, '/api/procurement/pos/PO-1/vendor-bill', 'PATCH'), false);
  assert.equal(apiAllowedForUser(accounting, '/api/procurement/pos/PO-1/summary-calculation', 'PATCH'), false);
});

test('Samast Accounting role can use expenses but not SANKI P&L or stock', () => {
  const samast = user('samast_accounting');
  assert.equal(apiAllowedForUser(samast, '/api/expenses/list'), true);
  assert.equal(apiAllowedForUser(samast, '/api/pl/summary'), false);
  assert.equal(apiAllowedForUser(samast, '/api/inventory/adjust'), false);
});

test('claimants can log expenses but cannot access accounting or unrelated APIs', () => {
  const claimant = user('claimant');
  assert.equal(apiAllowedForUser(claimant, '/api/expenses'), true);
  assert.equal(apiAllowedForUser(claimant, '/api/expenses/upload'), true);
  assert.equal(apiAllowedForUser(claimant, '/api/pl/summary'), false);
  assert.equal(apiAllowedForUser(claimant, '/api/orders-ledger'), false);
});

test('personal claimants can create and view their own expense records', () => {
  const claimant = user('personal_claimant');
  assert.equal(apiAllowedForUser(claimant, '/api/expenses'), true);
  assert.equal(apiAllowedForUser(claimant, '/api/expenses/list'), true);
  assert.equal(apiAllowedForUser(claimant, '/api/expenses/upload'), true);
  assert.equal(apiAllowedForUser(claimant, '/api/pl/summary'), false);
});

test('warehouse retains operational access while Stylists stock search is read-only', () => {
  assert.equal(apiAllowedForUser(user('warehouse'), '/api/showroom/queue/move'), true);
  assert.equal(apiAllowedForUser(user('warehouse'), '/api/orders-ledger'), true);
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/stock-search'), true);
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/stock-search/refresh'), false);
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/racks'), false);
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/racks/set', 'POST'), false);
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/products'), false);
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/inventory'), false);
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/showroom/settings'), false);
  assert.equal(apiAllowedForUser(user('owner'), '/api/racks/set', 'POST'), true);
  assert.equal(apiAllowedForUser(user('owner'), '/api/stock-search/refresh'), true);
  assert.equal(apiAllowedForUser(user('admin'), '/api/racks/set', 'POST'), false);
});

test('shared authenticated endpoints remain available to all roles', () => {
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/auth/me'), true);
  assert.equal(apiAllowedForUser(user('accounting'), '/api/modules'), true);
  for (const role of ['inventory', 'warehouse', 'stocksearch']) assert.equal(apiAllowedForUser(user(role), '/api/stock-search', 'GET'), true, role);
  for (const role of ['content_team', 'claimant', 'accounting', 'model_calendar', 'sales']) assert.equal(apiAllowedForUser(user(role), '/api/stock-search', 'GET'), false, role);
  assert.equal(apiAllowedForUser(user('claimant'), '/api/stock-search/refresh', 'GET'), false);
});

test('Stylists browse only Stock Search without Control Centre or cleaning access', () => {
  assert.deepEqual(
    visibleFor(user('stocksearch')).map(module => module.key),
    ['stock-search']
  );
  assert.deepEqual(allowedPagesForUser(user('stocksearch')), ['/rack-locations.html']);
  assert.equal(userCanAccessPath(user('stocksearch'), '/inventory.html'), false);
  assert.equal(userCanAccessPath(user('stocksearch'), '/inventory-care.html'), false);
});

test('Inventory Control Centre is Owner-only even for broad or operational roles', () => {
  assert.equal(userCanAccessPath(user('owner'), '/inventory.html'), true);
  for (const role of ['admin', 'inventory', 'warehouse', 'sales', 'stocksearch']) {
    assert.equal(userCanAccessPath(user(role), '/inventory.html'), false, role);
    assert.equal(visibleFor(user(role)).some(module => module.key === 'inventory-dashboard'), false, role);
    assert.equal(apiAllowedForUser(user(role), '/api/inventory-costs/attention'), false, role);
    assert.equal(apiAllowedForUser(user(role), '/api/inventory-costs/set', 'POST'), false, role);
  }
  assert.equal(visibleFor(user('owner')).some(module => module.key === 'inventory-dashboard'), true);
  assert.equal(apiAllowedForUser(user('owner'), '/api/inventory-costs/attention'), true);
  assert.equal(apiAllowedForUser(user('stocksearch'), '/api/inventory-categorization/catalog'), true);
});

test('the real page gate excludes an authenticated Admin from Inventory Control Centre', () => {
  const { execFileSync } = require('node:child_process');
  const appAuth = require.resolve('../auth');
  const users = require.resolve('../modules/auth-users');
  execFileSync(process.execPath, ['-e', `
    const assert = require('node:assert/strict');
    const authUsers = require(${JSON.stringify(users)});
    let user = {username:'legacy-admin', role:'admin', roles:['admin']};
    authUsers.verifySession = () => user;
    const { gate } = require(${JSON.stringify(appAuth)});
    function access(path) {
      let result = null;
      gate({ path, method:'GET', headers:{} }, {
        redirect(code, target) { result = { code, target }; }
      }, () => { result = 'allowed'; });
      return result;
    }
    assert.equal(access('/inventory.html').code,302);
    assert.equal(access('/rack-locations.html'),'allowed');
    user = { username:'gaganlambasanki', role:'owner', roles:['owner'] };
    assert.equal(access('/inventory.html'),'allowed');
  `]);
});

test('Stylist catalogue access supports galleries and temporary photo search but excludes stock writes', () => {
  for (const roles of [['stocksearch'], ['stocksearch', 'claimant']]) {
    const stylist = user(...roles);
    for (const route of ['/api/inventory-categorization/catalog', '/api/inventory-categorization/catalog/olive-tee', '/api/inventory-categorization/image-search/diagnostics', '/api/inventory-categorization/image-search/job-1']) {
      assert.equal(apiAllowedForUser(stylist, route, 'GET'), true, route);
      assert.equal(apiAllowedForUser(stylist, route, 'POST'), false, route);
    }
    assert.equal(apiAllowedForUser(stylist, '/api/inventory-categorization/image-search', 'POST'), true);
    for (const route of ['/api/inventory-care', '/api/inventory-care/batches', '/api/stock-movements', '/api/inventory-costs/set', '/api/inventory-categorization/apply', '/api/inventory-categorization/preview', '/api/inventory/adjust']) {
      assert.equal(apiAllowedForUser(stylist, route, 'POST'), false, route);
      assert.equal(apiAllowedForUser(stylist, route, 'GET'), false, route);
    }
  }
});

test('Stock Search UI exposes edit and sync controls only after Owner confirmation', () => {
  const source = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'public', 'rack-locations.html'), 'utf8');
  assert.match(source, /id="refreshBtn"[^>]*hidden/);
  assert.match(source, /id="risBtn"[^>]*hidden/);
  assert.match(source, /fetch\('\/api\/auth\/me'\)/);
  assert.match(source, /isOwner = roles\.indexOf\('owner'\) !== -1/);
  assert.match(source, /if \(isOwner\) \{[\s\S]*?input\.className = 'rack-in'/);
  assert.match(source, /rackText\.textContent = r\.rack \|\| '—'/);
});

test('Stylists page permission cannot be broadened from the admin editor', () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const usersSource = fs.readFileSync(path.join(__dirname, '..', 'modules', 'auth-users.js'), 'utf8');
  const adminSource = fs.readFileSync(path.join(__dirname, '..', 'public', 'admin-users.html'), 'utf8');
  assert.match(usersSource, /role === 'stocksearch'[\s\S]*?fixed to read-only Stock Search/);
  assert.match(adminSource, /r\.id === 'stocksearch'[\s\S]*?Locked — Stock Search only, view-only/);
});

test('safe PWA update assets remain public so expired sessions can recover', () => {
  const source = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'auth.js'), 'utf8');
  for (const asset of ['/sw.js', '/manifest.webmanifest', '/icon-192.png', '/apple-touch-icon.png']) {
    assert.match(source, new RegExp(`p === ['"]${asset.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}['"]`));
  }
});

test('both Telegram webhook routes bypass login and authenticate with their secrets', () => {
  const source = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'auth.js'), 'utf8');
  assert.match(source, /p\.startsWith\('\/api\/telegram\/webhook\/'\)/);
  assert.match(source, /p\.startsWith\('\/api\/telegram\/personal-webhook\/'\)/);
});

test('Railway sessions use a stable fallback key and app-wide cookie path', () => {
  const source = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'modules', 'auth-users.js'), 'utf8');
  assert.match(source, /process\.env\.DASH_USER && process\.env\.DASH_PASS/);
  assert.match(source, /createHash\('sha256'\)/);
  assert.match(source, /path: '\/'/);
  assert.match(source, /clearCookie\(COOKIE, \{[^}]*path: '\/'/s);
});

test('public session diagnostic exposes only non-sensitive boolean state', () => {
  const authSource = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'auth.js'), 'utf8');
  const usersSource = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'modules', 'auth-users.js'), 'utf8');
  assert.match(authSource, /p === '\/api\/auth\/diagnostic'/);
  assert.match(usersSource, /cookieReceived: !!token/);
  assert.match(usersSource, /signatureValid: !!payload/);
  const endpoint = usersSource.match(/router\.get\('\/api\/auth\/diagnostic'[\s\S]*?\n\}\);/)[0];
  assert.doesNotMatch(endpoint, /username|password|token|payload/);
});

test('legacy users with missing roles are repaired without privilege escalation', () => {
  const usersSource = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'modules', 'auth-users.js'), 'utf8');
  const authSource = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'auth.js'), 'utf8');
  assert.match(usersSource, /u\.username === process\.env\.DASH_USER \? 'admin' : 'claimant'/);
  assert.match(usersSource, /const roles = repairMissingRoles\(store, u\)/);
  assert.match(authSource, /if \(!rolesOf\(user\)\.length\)/);
});

test('confirmed owner account always retains distinct owner access', () => {
  const usersSource = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'modules', 'auth-users.js'), 'utf8');
  assert.match(usersSource, /OWNER_USER = process\.env\.OWNER_USER \|\| 'gaganlambasanki'/);
  assert.match(usersSource, /u\.username === OWNER_USER && !roles\.includes\('owner'\)/);
  assert.match(usersSource, /\['owner'\]\.concat\(roles/);
  assert.equal(apiAllowedForUser({ roles: ['owner'] }, '/api/owner/summary'), true);
  assert.equal(apiAllowedForUser({ roles: ['accounting'] }, '/api/owner/summary'), false);
});

test('Owner has extensible per-user switches for sensitive sections', () => {
  const fs = require('node:fs'), path = require('node:path');
  const usersSource = fs.readFileSync(path.join(__dirname, '..', 'modules', 'auth-users.js'), 'utf8');
  const adminSource = fs.readFileSync(path.join(__dirname, '..', 'public', 'admin-users.html'), 'utf8');
  const expenseSource = fs.readFileSync(path.join(__dirname, '..', 'modules', 'expenses.js'), 'utf8');
  assert.match(usersSource, /id: 'personalAccounting'/);
  assert.match(usersSource, /id: 'metaAds'/);
  assert.match(usersSource, /id: 'special_access'/);
  assert.match(usersSource, /!roles\.length && hasSpecialAccess/);
  assert.match(adminSource, /Pick at least one role or special access option/);
  assert.match(adminSource, /permissions: permissions/);
  assert.match(usersSource, /router\.post\('\/api\/admin\/users\/permissions', requireOwner/);
  assert.match(usersSource, /verifySession[\s\S]*permissions: normalizeUserPermissions\(u\)/);
  assert.match(adminSource, /permission\.label/);
  assert.match(adminSource, /Save access/);
  assert.match(adminSource, /Saving…/);
  assert.match(adminSource, /Saved ✓/);
  assert.match(adminSource, /d\.permissions && d\.permissions\[permission\.id\]/);
  assert.match(expenseSource, /function canManagePersonalAccounting/);
  assert.match(expenseSource, /if \(canManagePersonalAccounting\(req\)\) out\.push\('PERSONAL'\)/);
});

test('Prashant can administer salary without gaining access to unrelated modules',()=>{
  const p={username:'prashant',role:'claimant',roles:['claimant']};
  assert.equal(apiAllowedForUser(p,'/api/salary/month/2026-09','GET'),true);
  assert.equal(apiAllowedForUser(p,'/api/salary/payments/batch','POST'),true);
  assert.equal(apiAllowedForUser(p,'/api/salary/payments/SALB-001-001/proofs','POST'),true);
  assert.equal(apiAllowedForUser(p,'/api/salary/historical-offset/2026-08/EMP-1/reopen','POST'),true);
  assert.equal(apiAllowedForUser(p,'/api/salary/historical-offset/2026-09/EMP-1/reopen','POST'),true);
  assert.equal(apiAllowedForUser(p,'/api/expenses/upload','POST'),true);
  assert.equal(apiAllowedForUser(p,'/api/salary/final-amount/2026-09/EMP-1','PATCH'),true);
  assert.equal(apiAllowedForUser(p,'/api/salary/row/2026-09','POST'),true);
  assert.equal(apiAllowedForUser(p,'/api/salary/payments/SALB-001-001','PATCH'),true);
  assert.equal(apiAllowedForUser(p,'/api/salary/import/2026-09/preview','POST'),true);
  assert.equal(apiAllowedForUser(p,'/api/incentives?from=2026-10-01','GET'),true);
  assert.equal(apiAllowedForUser(p,'/api/incentives/approve-day','POST'),true);
  assert.equal(apiAllowedForUser(p,'/api/admin/users','GET'),false);
  assert.equal(apiAllowedForUser(p,'/api/owner/summary','GET'),false);
});

test('Prashant sees only the requested operational workspace even with an Admin role',()=>{
  const p={username:'Prashant',role:'admin',roles:['admin']};
  assert.deepEqual(visibleFor(p).map(module=>module.key),[
    'manage',
    'inventory-care',
    'procurement','fresh-proc','size-tracker',
    'compact-reports','pl','rentals','expenses','salary','incentives',
    'content-production','daily-sop'
  ]);
  for(const page of ['/inventory-care.html','/procurement.html','/fresh-procurement.html','/size-tracker.html','/pnl.html','/rentals.html','/expenses.html','/salary.html','/incentives.html','/model-calendar.html']){
    assert.equal(userCanAccessPath(p,page),true,page);
  }
  for(const page of ['/inventory.html','/dashboard.html','/rack-locations.html','/orders.html','/seo-control.html','/meta-ads.html','/catalogue-images.html','/admin-users.html']){
    assert.equal(userCanAccessPath(p,page),false,page);
  }
  assert.equal(apiAllowedForUser(p,'/api/expenses/list','GET'),true);
  assert.equal(apiAllowedForUser(p,'/api/inventory-care','GET'),true);
  assert.equal(apiAllowedForUser(p,'/api/procurement/history','GET'),true);
  assert.equal(apiAllowedForUser(p,'/api/model-calendar','GET'),true);
  assert.equal(apiAllowedForUser(p,'/api/orders','GET'),false);
  assert.equal(apiAllowedForUser(p,'/api/seo-control','GET'),false);
  assert.equal(apiAllowedForUser(p,'/api/marketing/meta','GET'),false);
  assert.equal(apiAllowedForUser(p,'/api/admin/users','GET'),false);
});

test('Content-team-only users retain only Content & Posting',()=>{const u=user('content_team');assert.equal(userCanAccessPath(u,'/content-production.html'),true);for(const p of ['/rack-locations.html','/dashboard.html','/manage.html','/expenses.html','/inventory.html'])assert.equal(userCanAccessPath(u,p),false,p);assert.deepEqual(allowedPagesForUser(u),['/content-production.html']);assert.deepEqual(visibleFor(u).map(m=>m.key),['content-production']);assert.equal(userCanAccessPath(user('owner'),'/dashboard.html'),true);});

test('Stock Search is preferred only for users who already have access',()=>{
  for(const role of ['admin','owner','inventory','warehouse','stocksearch']) assert.equal(landingForUser(user(role)),'/rack-locations.html',role);
  assert.equal(landingForUser(user('sales')),'/sales-orders.html');
  assert.equal(landingForUser(user('accounting')),'/accounting.html');
  assert.equal(landingForUser(user('claimant')),'/expenses.html');
  assert.equal(landingForUser(user('model_calendar')),'/content-production.html');
  assert.equal(landingForUser(user('content_team')),'/content-production.html');
});

test('Prashant content access is limited to deletion review',()=>{const p={username:'prashant',roles:['admin'],role:'admin'};assert.equal(userCanAccessPath(p,'/content-production.html'),true);assert.equal(apiAllowedForUser(p,'/api/content-production/delete-requests','GET'),true);assert.equal(apiAllowedForUser(p,'/api/content-production/delete-requests/abc/decision','POST'),true);for(const [path,method] of [['/api/content-production/items','POST'],['/api/content-production/items/abc','PATCH'],['/api/content-production/settings','POST'],['/api/content-production/import','POST'],['/api/content-production/shoots','GET']])assert.equal(apiAllowedForUser(p,path,method),false,path);});

 test('Prashant assigned Content team can use content APIs while unrelated restrictions remain',()=>{const p={username:'prashant',roles:['admin','content_team']};for(const [path,method] of [['/api/content-production/sheet-sync','GET'],['/api/content-production/people','GET'],['/api/content-production/items/abc','PATCH'],['/api/content-production/poa','POST']])assert.equal(apiAllowedForUser(p,path,method),true,path);assert.equal(apiAllowedForUser(p,'/api/admin/users','GET'),false);assert.equal(apiAllowedForUser(p,'/api/marketing/meta','GET'),false);assert.equal(apiAllowedForUser({...p,roles:['admin']},'/api/content-production/people','GET'),false);});

 test('employees including multi-role content users cannot open business hubs',()=>{
  for(const roles of [['content_team','model_calendar'],['sales'],['accounting'],['inventory'],['procurement'],['warehouse'],['model_calendar'],['admin'],['special_access']]){
    const employee=user(...roles);
    for(const page of ['/dashboard.html','/index.html','/manage.html']) assert.equal(userCanAccessPath(employee,page),false,roles+': '+page);
    assert.equal(visibleFor(employee).some(m=>m.key==='manage'),false);
    assert.notEqual(landingForUser(employee),'/dashboard.html');
  }
  const shubham={username:'shubham',role:'content_team',roles:['content_team','model_calendar']};
  assert.equal(userCanAccessPath(shubham,'/content-production.html'),true);
  assert.equal(userCanAccessPath(shubham,'/model-calendar.html'),true);
  assert.equal(userCanAccessPath(shubham,'/expenses.html'),false);
  assert.equal(landingForUser(shubham),'/content-production.html');
  for(const page of ['/dashboard.html','/index.html','/manage.html']) assert.equal(userCanAccessPath(user('owner'),page),true);
});

test('real page gate blocks employee hub URLs before the Admin bypass',()=>{
 const {execFileSync}=require('node:child_process');
 execFileSync(process.execPath,['-e',`
 const assert=require('node:assert/strict'),au=require(${JSON.stringify(require.resolve('../modules/auth-users'))});
 let u;au.verifySession=()=>u;
 require(${JSON.stringify(require.resolve('../modules/module-registry'))});
 const {gate}=require(${JSON.stringify(require.resolve('../auth'))});
 const access=path=>{let result;gate({path,method:'GET',headers:{}},{redirect(code,target){result={code,target}}},()=>result='allowed');return result};
 for(const roles of [['content_team','model_calendar'],['admin'],['sales'],['accounting']]){
  u={username:'employee',role:roles[0],roles};
  for(const p of ['/','/dashboard.html','/dashboard.html/','/manage.html','/index.html']){const r=access(p);assert.equal(r.code,302);assert.equal(r.target,au.landingForUser(u));}
 }
 u={username:'shubham',role:'content_team',roles:['content_team','model_calendar']};
 for(const p of ['/content-production.html','/model-calendar.html'])assert.equal(access(p),'allowed');
 u={username:'prashant',role:'admin',roles:['admin']};
 for(const p of au.PRASHANT_PAGES)assert.equal(au.userCanAccessPath(u,p),true,p);
 assert.equal(access('/manage.html'),'allowed');assert.equal(access('/dashboard.html').code,302);
 u={username:'gaganlambasanki',role:'owner',roles:['owner']};
 for(const p of ['/dashboard.html','/manage.html','/index.html'])assert.equal(access(p),'allowed');
 `]);
});

test('sidebar shows only server-authorized hubs alongside assigned modules',()=>{
 const fs=require('node:fs'),vm=require('node:vm');
 const source=fs.readFileSync(require.resolve('../public/sidebar.js'),'utf8');
 const start=source.indexOf('  var HOME_ITEM ='),end=source.indexOf('  var current =',start);
 const scope={};vm.runInNewContext(source.slice(start,end),scope);
 const shubham=user('content_team','model_calendar');
 const modules=visibleFor(shubham);
 const links=scope.navFromModules({modules,sectionOrder:['Main','Marketing'],navigation:{dashboard:false}},shubham).flatMap(s=>s.items.map(i=>i.href));
 assert.deepEqual(Array.from(links).sort(),['/content-production.html'].sort());
 const ownerLinks=scope.navFromModules({modules:visibleFor(user('owner')),navigation:{dashboard:true}},user('owner')).flatMap(s=>s.items.map(i=>i.href));
 assert.ok(ownerLinks.includes('/dashboard.html'));assert.ok(ownerLinks.includes('/manage.html'));
});

test('creator coordinators can plan and read scripts without content-editing or payment authority',()=>{
 for(const u of [{username:'coordinator',role:'model_calendar',roles:['model_calendar']},{username:'prashant',role:'admin',roles:['admin']}]){
  for(const p of ['/api/content-production','/api/content-production/view-users','/api/content-production/creator-bookings','/api/content-production/scripts','/api/content-production/scripts/script-id','/api/content-production/posting-calendar'])assert.equal(apiAllowedForUser(u,p,'GET'),true,p);
  assert.equal(apiAllowedForUser(u,'/api/content-production/creator-bookings/shoots','POST'),true);
  for(const p of ['/api/content-production/items','/api/content-production/scripts/script-id/review','/api/content-production/scripts/script-id/shoot-status'])assert.equal(apiAllowedForUser(u,p,'POST'),false,p);
 }
 const coordinator={username:'coordinator',role:'model_calendar',roles:['model_calendar']};
 assert.equal(userCanAccessPath(coordinator,'/content-production.html'),true);
 for(const p of ['/api/expenses','/api/expenses/EX-1/pay','/api/expenses/EX-1/approve'])assert.equal(apiAllowedForUser(coordinator,p,'POST'),false);
});
