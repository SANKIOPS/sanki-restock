'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { displayText, entityCode, observeLabels } = require('../public/entity-display-names');

test('VARDHAN labels preserve saved entity codes, legacy links and record references', () => {
  assert.equal(displayText('Samast payroll · SAMAST rent · SANKI'), 'VARDHAN payroll · VARDHAN rent · SANKI');
  assert.equal(entityCode(' Vardhan '), 'SAMAST');
  assert.equal(entityCode('SAMAST'), 'SAMAST');
  assert.equal(entityCode('PERSONAL'), 'PERSONAL');
  const link = 'https://sanki-ops.up.railway.app/salary.html?entity=SAMAST';
  assert.equal(displayText('<a href="' + link + '">Samast</a> · ' + link + ' · SAMAST/SAL-001'),
    '<a href="' + link + '">VARDHAN</a> · ' + link + ' · SAMAST/SAL-001');
});

test('rendered option labels change while selected values, input data and source text stay stable', () => {
  const filter = { SHOW_ELEMENT: 1, SHOW_TEXT: 4, FILTER_REJECT: 2, FILTER_ACCEPT: 1 };
  function element(tagName, values = {}, excluded = false) {
    return {
      nodeType: 1, tagName, isConnected: true,
      closest: () => excluded, matches: () => excluded,
      getAttribute: key => values[key] ?? null,
      hasAttribute: key => Object.hasOwn(values, key),
      setAttribute: (key, value) => { values[key] = value; }
    };
  }
  const parent = element('OPTION');
  const label = { nodeType: 3, nodeValue: 'SAMAST', parentElement: parent, isConnected: true };
  Object.defineProperty(parent, 'value', { get: () => parent.getAttribute('value') ?? label.nodeValue });
  const input = element('INPUT', { 'aria-label': 'Samast notes' });
  input.value = 'SAMAST source recorded by user';
  const raw = { nodeType: 3, nodeValue: 'Original SAMAST evidence', parentElement: element('PRE', {}, true) };
  const nodes = [parent, label, input];
  let notify;
  const document = {
    documentElement: element('HTML'),
    defaultView: { NodeFilter: filter, MutationObserver: class {
      constructor(callback) { notify = callback; }
      observe() {}
    } },
    createTreeWalker() {
      let current = 0;
      return { currentNode: null, nextNode() { this.currentNode = nodes[current++]; return this.currentNode; } };
    }
  };
  observeLabels(document);
  assert.equal(label.nodeValue, 'VARDHAN');
  assert.equal(parent.value, 'SAMAST');
  assert.equal(input.value, 'SAMAST source recorded by user');
  assert.equal(input.getAttribute('aria-label'), 'VARDHAN notes');
  const added = { nodeType: 3, nodeValue: 'Cash transfer to SAMAST', parentElement: element('SPAN'), isConnected: true };
  notify([{ type: 'childList', addedNodes: [added] }, { type: 'characterData', target: raw }]);
  assert.equal(added.nodeValue, 'Cash transfer to VARDHAN');
  assert.equal(raw.nodeValue, 'Original SAMAST evidence');
});
