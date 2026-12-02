const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const publicDir = path.join(__dirname, '..', 'public');
const read = file => fs.readFileSync(path.join(publicDir, file), 'utf8');

test('shared application shell loads the permanent ivory and emerald theme', () => {
  const sidebar = read('sidebar.js');
  assert.match(sidebar, /app-theme\.css\?v=20261201-ivory-emerald/);
  assert.match(sidebar, /data-sanki-app-theme/);
});

test('public sign-in and password recovery pages may load the shared theme before authentication', () => {
  const auth = fs.readFileSync(path.join(__dirname, '..', 'auth.js'), 'utf8');
  assert.match(auth, /p === '\/app-theme\.css'/);
});

test('theme covers the canvas, top reconciliation areas, controls, tables and sidebar', () => {
  const theme = read('app-theme.css');
  assert.match(theme, /--sanki-ivory:\s*#fbf8ef/i);
  assert.match(theme, /--sanki-emerald:\s*#006b4f/i);
  assert.match(theme, /\.ledger-recon-alert/);
  assert.match(theme, /\.tabs button\.on/);
  assert.match(theme, /table thead th/);
  assert.match(theme, /#sanki-shared-sidebar \.ss-item\.active/);
});

test('every current HTML page receives the palette from the shell, the theme, or its legacy ivory utility style', () => {
  const missing = fs.readdirSync(publicDir)
    .filter(file => file.endsWith('.html'))
    .filter(file => {
      const html = read(file);
      const throughSharedShell = /src="\/sidebar\.js(?:\?|\")/.test(html);
      const directTheme = /app-theme\.css/.test(html);
      const legacyIvoryUtility = /background:#faf8ee/i.test(html) && /#006b4d/i.test(html);
      return !throughSharedShell && !directTheme && !legacyIvoryUtility;
    });
  assert.deepEqual(missing, []);
});
