(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.VardhanProfitCalculator = factory();
})(typeof window === 'undefined' ? this : window, function () {
  'use strict';

  const maxAnnualTax = 1e12;
  const money = value => Math.round(value * 100) / 100;
  const financialYear = date => Number(date.slice(0, 4)) - (date.slice(5, 7) < '04' ? 1 : 0);
  const yearLabel = year => 'FY ' + year + '–' + String(year + 1).slice(-2);

  function yearsFor(from, to) {
    const years = [];
    const last = financialYear(to);
    for (let year = financialYear(from); year <= last; year++) years.push(year);
    return years;
  }

  function validateAmount(input) {
    const validType = typeof input === 'number' || (typeof input === 'string' && input.trim() !== '');
    const amount = Number(input);
    if (!validType || !Number.isFinite(amount) || amount < 0 || amount > maxAnnualTax ||
        Math.abs(amount * 100 - Math.round(amount * 100)) > 0.0001) {
      throw Error('Enter a valid annual income tax amount in rupees, with up to two decimals.');
    }
    return money(amount);
  }

  function monthsElapsed(date, year, inclusive) {
    const calendarYear = Number(date.slice(0, 4));
    const month = Number(date.slice(5, 7));
    const day = Number(date.slice(8, 10));
    const daysInMonth = new Date(Date.UTC(calendarYear, month, 0)).getUTCDate();
    return (calendarYear - year) * 12 + month - 4 + (day - (inclusive ? 0 : 1)) / daysInMonth;
  }

  function calculate(profit, { from, to, years }) {
    const missingYears = years.filter(record => record.amount == null).map(record => record.year);
    let taxPaise = 0;
    for (const { year, amount } of years) {
      if (amount == null) continue;
      const start = year + '-04-01';
      const end = (year + 1) + '-03-31';
      const first = from > start ? from : start;
      const last = to < end ? to : end;
      const annualPaise = Math.round(validateAmount(amount) * 100);
      // Subtract rounded cumulative allocations so adjacent reports add up to the annual amount.
      taxPaise += Math.round(annualPaise * (monthsElapsed(last, year, true) / 12)) -
        Math.round(annualPaise * (monthsElapsed(first, year, false) / 12));
    }
    const incomeTax = missingYears.length ? null : taxPaise / 100;
    const netProfit = profit == null || incomeTax == null ? null : money(profit - incomeTax);
    return { incomeTax, netProfit, missingYears };
  }

  return { yearsFor, yearLabel, maxAnnualTax, validateAmount, calculate };
});
