(function (root) {
  'use strict';

  function element(tag, content) {
    const node = document.createElement(tag);
    if (content != null) node.textContent = content;
    return node;
  }

  const money = value => value == null ? 'Pending' : value.toLocaleString('en-IN', { style: 'currency', currency: 'INR' });

  async function render(host, report, read) {
    const profit = report.samastProfit.realizedProfit;
    const calculator = root.VardhanProfitCalculator;
    const { from, to } = report;
    const endpoint = '/api/expenses/rentals/profit-estimate';
    let context = profit.estimateContext;
    let canSave = false;

    const section = element('section');
    section.className = 'profit-estimate';
    const form = element('form');
    form.className = 'profit-estimate-form';
    const preview = element('div');
    const message = element('p', 'Loading annual income tax…');
    message.setAttribute('role', 'status');
    section.append(
      element('p', 'Enter the total income tax for each April–March financial year. The report uses one-twelfth per full month and prorates partial months by days.'),
      form, preview, message
    );
    host.append(section);

    const fields = new Map();
    for (const { year, amount } of context.years) {
      const label = element('label', 'Annual income tax (₹) · ' + calculator.yearLabel(year));
      const input = element('input');
      input.type = 'number';
      input.min = '0';
      input.max = String(calculator.maxAnnualTax);
      input.step = '0.01';
      input.placeholder = 'Enter annual amount, including 0';
      input.value = amount == null ? '' : String(amount);
      input.disabled = true;
      label.append(input);
      form.append(label);
      fields.set(year, input);
    }
    const save = element('button', 'Save annual tax');
    save.type = 'submit';
    save.disabled = true;
    form.append(save);

    function enteredYears() {
      return context.years.map(record => {
        const value = fields.get(record.year).value;
        return { ...record, amount: value === '' ? null : calculator.validateAmount(value) };
      });
    }

    function draw() {
      preview.replaceChildren();
      save.disabled = true;
      try {
        const years = enteredYears();
        const result = calculator.calculate(profit.totals.profit, { from, to, years });
        const table = element('table');
        table.className = 'vr-table profit-distribution';
        for (const [label, value] of [['Income tax for selected period', result.incomeTax], ['Net profit after income tax', result.netProfit]]) {
          const row = element('tr');
          row.append(element('th', label), element('td', money(value)));
          table.append(row);
        }
        preview.append(table);
        if (result.missingYears.length) {
          preview.append(element('p', 'Enter annual income tax for ' + result.missingYears.map(calculator.yearLabel).join(', ') + '.'));
        }
        save.disabled = !canSave || !years.some((year, index) => year.amount != null && year.amount !== context.years[index].amount);
      } catch (error) {
        preview.append(element('p', error.message));
      }
    }

    function update(data) {
      context = data;
      canSave = data.canSave;
      profit.estimateContext = data;
      profit.distribution = calculator.calculate(profit.totals.profit, data);
      for (const { year, amount } of data.years) {
        const input = fields.get(year);
        input.value = amount == null ? '' : String(amount);
        input.disabled = false;
      }
      save.hidden = !canSave;
      draw();
    }

    for (const input of fields.values()) input.addEventListener('input', () => {
      message.textContent = 'Preview only. Annual amounts are saved by the Owner.';
      draw();
    });

    form.addEventListener('submit', async event => {
      event.preventDefault();
      if (!canSave || save.disabled) return;
      save.disabled = true;
      for (const input of fields.values()) input.disabled = true;
      try {
        const annualTaxes = enteredYears().filter((year, index) => year.amount != null && year.amount !== context.years[index].amount);
        update(await read(endpoint, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ from, to, annualTaxes })
        }));
        message.textContent = 'Annual income tax saved. Applies to all report periods in that financial year.';
      } catch (error) {
        message.textContent = error.message;
      } finally {
        for (const input of fields.values()) input.disabled = false;
        draw();
      }
    });

    try {
      const data = await read(endpoint + '?' + new URLSearchParams({ from, to }));
      if (!section.isConnected) return;
      update(data);
      message.textContent = canSave ? 'Saving updates the report calculation only.' : 'Only the Owner can save annual income tax.';
    } catch (error) {
      message.textContent = 'Annual income tax could not be loaded. ' + error.message;
    }
  }

  root.VardhanProfitEstimate = { render };
})(window);
