'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');

class Element {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.listeners = {};
    this.value = '';
    this.isConnected = true;
  }
  set textContent(value) { this.children = [String(value)]; }
  get textContent() { return this.children.map(child => child.textContent ?? child).join(' '); }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  addEventListener(event, listener) { this.listeners[event] = listener; }
  setAttribute(name, value) { this[name] = value; }
  all(tag) {
    return [...(this.tag === tag ? [this] : []), ...this.children.flatMap(child => child.all?.(tag) ?? [])];
  }
}

async function harness(canSave = true) {
  const root = { VardhanProfitCalculator: require('../public/vardhan-profit-calculator') };
  const document = { createElement: tag => new Element(tag) };
  const from = '2026-11-01', to = '2026-11-30';
  let years = [{ year: 2026, amount: null, revision: 0 }];
  const report = { from, to, samastProfit: { realizedProfit: { totals: { profit: 100000 }, estimateContext: { from, to, years } } } };
  const posts = [];
  const read = async (_url, options) => {
    if (options?.method === 'POST') {
      const body = JSON.parse(options.body);
      posts.push(body);
      years = body.annualTaxes.map(record => ({ ...record, revision: record.revision + 1 }));
    }
    return { from, to, canSave, years };
  };
  vm.runInNewContext(fs.readFileSync('public/vardhan-profit-estimate.js', 'utf8'), { window: root, document, URLSearchParams });
  const host = new Element('div');
  await root.VardhanProfitEstimate.render(host, report, read);
  return { host, root, report, read, posts };
}

test('a rupee amount previews one month of annual tax and reloads on save', async () => {
  const h = await harness();
  const [form] = h.host.all('form');
  const [input] = form.all('input');
  assert.equal(form.all('select').length, 0);
  assert.match(h.host.textContent, /Annual income tax .*FY 2026–27/);
  assert.match(h.host.textContent, /Net profit after income tax Pending/);
  input.value = '120000';
  input.listeners.input();
  assert.match(h.host.textContent, /Income tax for selected period ₹10,000\.00/);
  assert.match(h.host.textContent, /Net profit after income tax ₹90,000\.00/);
  assert.equal(h.posts.length, 0);
  await form.listeners.submit({ preventDefault() {} });
  assert.deepEqual(h.posts, [{
    from: '2026-11-01', to: '2026-11-30', annualTaxes: [{ year: 2026, amount: 120000, revision: 0 }]
  }]);
  const next = new Element('div');
  await h.root.VardhanProfitEstimate.render(next, h.report, h.read);
  assert.equal(next.all('input')[0].value, '120000');
  assert.match(next.textContent, /Net profit after income tax ₹90,000\.00/);
});

test('accountant can preview without saving the annual tax amount', async () => {
  const h = await harness(false);
  const [form] = h.host.all('form');
  const [input] = form.all('input');
  input.value = '120000';
  input.listeners.input();
  assert.match(h.host.textContent, /₹90,000\.00/);
  assert.equal(form.all('button')[0].disabled, true);
  await form.listeners.submit({ preventDefault() {} });
  assert.equal(h.posts.length, 0);
});
