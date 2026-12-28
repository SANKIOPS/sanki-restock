(function () {
  'use strict';

  const panel = document.getElementById('freshBuyPlan');
  const form = document.getElementById('freshBuyForm');
  const result = document.getElementById('freshBuyResult');
  const status = document.getElementById('freshBuyStatus');
  const button = form.querySelector('button');
  let request = 0;

  window.sankiInventoryAccess.then(access => { panel.hidden = !access.owner; });

  function cell(row, tag, text) {
    const element = document.createElement(tag);
    element.textContent = text;
    row.append(element);
    return element;
  }

  function showPlan(plan) {
    const count = plan.designs.length;
    const summary = count + ' new design' + (count === 1 ? '' : 's') + ' · ' +
      plan.pieces + ' pieces to buy · ' + plan.spacesLeft + ' spaces left';
    status.textContent = (count ? summary + '.' : plan.reason) +
      ' SANKI Casuals sales, ' + plan.since + ' to ' + plan.until + '.';
    if (!count) return;

    const table = document.createElement('table');
    table.setAttribute('aria-label', 'Fresh buying list');
    const head = table.createTHead().insertRow();
    for (const label of ['New design', 'Colour', 'Pieces by size', 'Pieces']) cell(head, 'th', label).scope = 'col';
    for (const [number, design] of plan.designs.entries()) {
      const body = table.createTBody();
      for (const [index, option] of design.colours.entries()) {
        const row = body.insertRow();
        if (index === 0) {
          const label = [design.audience, design.category, design.fit].filter(Boolean).join(' · ');
          const name = cell(row, 'th', (number + 1) + '. ' + label + ' (' + design.pieces + ' pcs)');
          name.scope = 'rowgroup';
          name.rowSpan = design.colours.length;
        }
        cell(row, 'td', option.colour);
        cell(row, 'td', option.sizes.map(size => size.label + ' × ' + size.pieces).join(' · '));
        cell(row, 'td', option.pieces);
      }
    }
    result.className = 'fresh-buy-result';
    result.replaceChildren(table);
    result.hidden = false;
  }

  form.addEventListener('input', () => {
    request++;
    button.disabled = false;
    status.textContent = '';
    result.hidden = true;
  });

  form.addEventListener('submit', async event => {
    event.preventDefault();
    const revision = ++request;
    const query = new URLSearchParams({
      spaces: document.getElementById('freshBuySpaces').value,
      days: document.getElementById('freshBuyDays').value
    });
    result.hidden = true;
    button.disabled = true;
    status.textContent = 'Making your buying list…';
    try {
      const response = await fetch('/api/owner/fresh-buy-plan?' + query);
      const data = await response.json();
      if (!response.ok || !data.success) throw new Error(data.error || 'Could not make a buying list.');
      if (revision === request) showPlan(data.plan);
    } catch (error) {
      if (revision === request) status.textContent = error.message;
    } finally {
      if (revision === request) button.disabled = false;
    }
  });
})();
