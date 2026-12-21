'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const ui = require('../public/manage-account-ledgers');

function node(id) {
  let markup = '';
  return { id, value: '', textContent: '', className: '', hidden: false, disabled: false, focused: false, events: {},
    addEventListener(name, callback) { this.events[name] = callback; },
    focus() { this.focused = true; },
    get innerHTML() { return markup; },
    set innerHTML(value) { markup = String(value); const selected = markup.match(/<option value="([^"]*)" selected/), first = markup.match(/<option value="([^"]*)"/); if (selected || first) this.value = (selected || first)[1]; }
  };
}
function harness() {
  const ids = ['accountLedgerMessage', 'showAccountLedgerAdd', 'refreshAccountLedgers', 'saveAccountLedger', 'cancelAccountLedger', 'accountLedgerTable', 'accountLedgerForm', 'accountLedgerFormTitle', 'accountLedgerNature', 'accountLedgerType', 'accountLedgerName', 'accountLedgerNote', 'accountLedgerTeamAccess', 'accountLedgerProtectionNote'];
  const nodes = Object.fromEntries(ids.map(id => [id, node(id)])), calls = [];
  const ledgers = [{ id: 'legacy-SANKI', name: '<Built in>', nature: 'SANKI', type: 'bank', typeLabel: 'Bank account', active: true, teamAccess: true, managed: false, originKind: 'system_setup', createdAt: '2026-08-22T13:39:03+05:30', createdBy: 'SANKI', usageCount: 0 }, { id: 'ACL-0001', name: 'Linked Bank', nature: 'SAMAST', type: 'bank', typeLabel: 'Bank account', active: true, teamAccess: true, managed: true, originKind: 'user_created', createdAt: '2026-12-21T22:52:23+05:30', createdBy: '<owner-test>', usageCount: 2, canArchive: true, note: 'Original note' }];
  const types = [{ value: 'bank', label: 'Bank account' }, { value: 'cash', label: 'Cash account' }, { value: 'other', label: 'Other account ledger' }];
  const request = async (url, options = {}) => { const body = options.body && JSON.parse(options.body); calls.push({ url, options, body }); if (!options.method) return { success: true, ledgers, types }; return { success: true, ledgers, ledger: body }; };
  const controller = ui.create({ getElementById(id) { return nodes[id]; } }, { confirm: () => true }, { approvalNatures: ['SANKI', 'SAMAST', 'PERSONAL'] }, request, () => {});
  return { controller, nodes, calls, ledgers };
}

test('ledger manager renders protected history and creates a typed ledger with escaped output', async () => {
  const h = harness(); await h.controller.init();
  assert.match(h.nodes.accountLedgerTable.innerHTML, /&lt;Built in&gt;/);
  assert.match(h.nodes.accountLedgerTable.innerHTML, /Built-in · protected/);
  assert.match(h.nodes.accountLedgerTable.innerHTML, /2 linked records/);
  assert.match(h.nodes.accountLedgerTable.innerHTML, /System ledger added 22 Aug 2026/);
  assert.match(h.nodes.accountLedgerTable.innerHTML, /Setup record: SANKI/);
  assert.match(h.nodes.accountLedgerTable.innerHTML, /Created 21 Dec 2026/);
  assert.match(h.nodes.accountLedgerTable.innerHTML, /By &lt;owner-test&gt;/);
  h.controller.form(null); h.nodes.accountLedgerName.value = 'Front Desk Cash'; h.nodes.accountLedgerNature.value = 'SAMAST'; h.nodes.accountLedgerType.value = 'cash'; h.nodes.accountLedgerTeamAccess.value = 'team'; h.nodes.accountLedgerNote.value = 'Daily counter';
  assert.equal(await h.controller.save(), true);
  const call = h.calls.at(-1); assert.equal(call.url, '/api/expenses/account-ledgers');
  assert.deepEqual(call.body, { name: 'Front Desk Cash', nature: 'SAMAST', type: 'cash', teamAccess: true, note: 'Daily counter' });
  assert.equal(h.nodes.accountLedgerForm.hidden, true);
});

test('linked ledger disables identity fields but still allows safe metadata and archive operations', async () => {
  const h = harness(); await h.controller.init(); h.controller.form(h.ledgers[1]);
  assert.equal(h.nodes.accountLedgerName.disabled, true); assert.equal(h.nodes.accountLedgerNature.disabled, true); assert.equal(h.nodes.accountLedgerType.disabled, true);
  assert.match(h.nodes.accountLedgerProtectionNote.textContent, /linked accounting history/);
  h.nodes.accountLedgerNote.value = 'Owner reviewed note'; h.nodes.accountLedgerTeamAccess.value = 'owner';
  assert.equal(await h.controller.save(), true);
  assert.equal(h.calls.at(-1).url, '/api/expenses/account-ledgers/ACL-0001/update');
  assert.equal(h.calls.at(-1).body.teamAccess, false); assert.equal(h.calls.at(-1).body.note, 'Owner reviewed note');
  assert.equal(await h.controller.toggle('ACL-0001'), true);
  assert.equal(h.calls.at(-1).url, '/api/expenses/account-ledgers/ACL-0001/archive'); assert.deepEqual(h.calls.at(-1).body, { active: false });
});
