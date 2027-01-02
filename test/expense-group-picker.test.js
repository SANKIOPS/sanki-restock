'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const html = fs.readFileSync(require.resolve('../public/expenses.html'), 'utf8');
const source = html.slice(html.indexOf('    function bindExpenseGroup('), html.indexOf('    function findLedger('));

function harness(tagName, value) {
  const group = { value: '' };
  const category = { tagName, value, setAttribute() {}, after: list => { nodes[list.id] = list; } };
  const nodes = { group, category };
  const choices = [
    { name: 'Wiring', group: 'Maintenance' },
    { name: 'Tools', group: 'Equipment' },
    { name: 'Supplies', group: 'Equipment' }
  ];
  const context = {
    el: id => nodes[id],
    document: { createElement: () => ({}) },
    esc: String,
    opts: names => names.map(name => '<option>' + name + '</option>').join(''),
    categoryChoices: () => choices
  };
  vm.createContext(context);
  vm.runInContext(source, context);
  return { group, category, nodes, bind: (locked, fixed) => context.bindExpenseGroup('group', 'category', 'SANKI', locked, fixed) };
}

test('the approval group follows the saved category and filters a new group without preserving an incompatible category', () => {
  const { group, category, nodes, bind } = harness('INPUT', 'Wiring');
  bind(false);
  assert.equal(group.value, 'Maintenance');
  assert.match(nodes.categoryGroupChoices.innerHTML, /Wiring/);
  assert.doesNotMatch(nodes.categoryGroupChoices.innerHTML, /Tools/);
  group.value = 'Equipment';
  group.onchange();
  assert.equal(category.value, '');
  assert.match(nodes.categoryGroupChoices.innerHTML, /Tools/);
  assert.doesNotMatch(nodes.categoryGroupChoices.innerHTML, /Wiring/);
  category.value = 'Supplies';
  category.oninput();
  assert.equal(group.value, 'Equipment');
  bind(true);
  assert.equal(group.disabled, true);
});

test('a forced reconciliation category survives the group filter even when absent from the regular catalogue', () => {
  const { group, category, bind } = harness('SELECT', 'Security Refund');
  bind(true, 'Security Refund');
  assert.equal(category.value, 'Security Refund');
  assert.equal(group.disabled, true);
});
