'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),compact=require('../modules/compact-accounting-report'),calc=require('../public/vardhan-profit-calculator');
function sources(){return {expenses:{expenses:{},receipts:[],transfers:[],rentals:{tenancies:[{id:'T',tenant:'Tenant',floor:'2nd',baseRent:100000,cgst:9,sgst:9,tds:10,startMonth:'2026-09',trackingFrom:'2026-09'}],invoices:[],allocations:[],credits:[],deposits:[]}},samastSalary:{employees:{E:{name:'Guard',salary:30000,joiningDate:'2026-09-01'}},salaryPayments:[],months:{'2026-09':{rows:{E:{paidDays:30}}}}},orders:{orders:{}},purchases:{pos:{}},salary:{},incentives:{payments:[]},manualSales:{sales:[]},shopifyCosts:{items:[]},feeds:[]};}
const options={entity:'SAMAST',from:'2026-09-01',to:'2026-09-30',today:'2026-12-30'};
const expense=(id,date,amount,category='Repairs')=>({id,nature:'SAMAST',amount,ledger:category,date:'2026-09-01',status:'paid',payments:[{id:'P',date,amount,account:'Bank'}]});
test('profit uses receipt and payment dates, excludes unpaid rent and payroll earnings, and leaves source data unchanged',()=>{const s=sources(),b=s.expenses;b.receipts=[{id:'R',nature:'SAMAST',receiptType:'rental_income',tenancyId:'T',rentMonth:'2026-09',date:'2026-10-05',amount:54000}];b.expenses.E=expense('E','2026-10-06',2000);b.expenses.S=expense('S','2026-10-07',4000,'Salary');b.expenses.U={...expense('U','2026-09-08',9000),status:'approved',payments:[]};const before=structuredClone(s),sep=compact.build(s,options),oct=compact.build(s,{...options,from:'2026-10-01',to:'2026-10-31'});assert.deepEqual(sep.samastProfit.realizedProfit.totals,{baseRent:0,expense:0,salary:0,profit:0,bankReceived:0,securityApplied:0});assert.equal(oct.totals.result,44000);assert.deepEqual(oct.samastProfit.realizedProfit.totals,{baseRent:50000,expense:2000,salary:4000,profit:44000,bankReceived:54000,securityApplied:0});assert.deepEqual(s,before);});
test('approved December security set-off counts once in November profit and keeps its December date in the source',()=>{const s=sources(),r=s.expenses.rentals;r.invoices=[{id:'I',tenancyId:'T',month:'2026-11',baseRent:100000,bankDue:108000}];r.allocations=[{id:'A',kind:'security',invoiceId:'I',tenancyId:'T',date:'2026-12-29',amount:108000,approvalId:'Q',reason:'November rent from security'}];r.securitySetoffRequests=[{id:'Q',status:'approved',decidedAt:'2026-12-29T12:00:00Z'}];const before=structuredClone(s),nov=compact.build(s,{...options,from:'2026-11-01',to:'2026-11-30'}),dec=compact.build(s,{...options,from:'2026-12-01',to:'2026-12-30'}),both=compact.build(s,{...options,from:'2026-11-01',to:'2026-12-30'});assert.equal(nov.totals.result,100000);assert.equal(dec.totals.result,0);assert.equal(both.totals.result,100000);const row=nov.samastProfit.realizedProfit.entries[0];assert.equal(row.recordedDate,'2026-12-29');assert.equal(row.date,'2026-11-01');assert.equal(row.received,0);assert.deepEqual(s,before);r.securitySetoffRequests[0].status='pending';assert.equal(compact.build(s,{...options,from:'2026-11-01',to:'2026-11-30'}).totals.result,0);});
test('GST principal, paid income tax, security deposits and unallocated excess are not operating profit or costs',()=>{const s=sources(),b=s.expenses;b.receipts=[{id:'R',nature:'SAMAST',receiptType:'rental_income',tenancyId:'T',date:'2026-09-05',amount:118000},{id:'SEC',nature:'SAMAST',receiptType:'rental_security',date:'2026-09-05',amount:10000}];b.expenses.G=expense('G','2026-09-10',18000,'GST Payment');b.expenses.IT=expense('IT','2026-09-12',5000,'Income Tax');const r=compact.build(s,options);assert.equal(r.samastProfit.realizedProfit.totals.baseRent,100000);assert.equal(r.samastProfit.realizedProfit.totals.expense,0);assert.equal(r.totals.result,100000);});
test('linked payroll payment is counted once from the actual paid ledger amount, not payroll earnings',()=>{const s=sources();s.expenses.expenses.S=expense('S','2026-09-10',5000,'Staff costs');s.samastSalary.salaryPayments=[{id:'SAL',date:'2026-09-10',amount:5000,linkedLedgerEntryId:'S/P'}];const r=compact.build(s,options).samastProfit.realizedProfit;assert.equal(r.totals.salary,5000);assert.equal(r.entries.filter(e=>e.profitKind==='salary').length,1);});
test('partial bank receipt with registered full components recognizes only the base portion received',()=>{const s=sources();s.expenses.receipts=[{id:'R',nature:'SAMAST',receiptType:'rental_income',tenancyId:'T',date:'2026-09-05',amount:54000,rentComponents:{baseRent:100000,gst:18000,tds:10000,approvalId:'Owner'}}];assert.equal(compact.build(s,options).totals.result,50000);});
test('annual tax is spread across full and partial months, with exact totals across a year', () => {
  const calculate = (from, to, amount, profit = 100000) => calc.calculate(profit, { from, to, years: [{ year: 2026, amount }] });
  assert.equal(calculate('2026-10-01', '2026-10-31', 120000).incomeTax, 10000);
  assert.equal(calculate('2026-10-01', '2026-10-30', 120000).incomeTax, 9677.42);
  assert.equal(calculate('2026-10-01', '2026-11-30', 120000).netProfit, 80000);
  assert.equal(calculate('2026-04-01', '2027-03-31', 100.01).incomeTax, 100.01);
  const earlier = calculate('2026-04-01', '2026-10-25', 100.01).incomeTax;
  const later = calculate('2026-10-26', '2027-03-31', 100.01).incomeTax;
  assert.equal(Math.round((earlier + later) * 100), 10001);
  assert.equal(calculate('2026-11-01', '2026-11-30', 120000, -100).netProfit, -10100);
});

test('reports crossing a financial year use both annual amounts and require explicit zero', () => {
  const context = { from: '2027-03-01', to: '2027-04-30', years: [{ year: 2026, amount: 120000 }, { year: 2027, amount: 240000 }] };
  assert.deepEqual(calc.yearsFor(context.from, context.to), [2026, 2027]);
  assert.deepEqual(calc.calculate(100000, context), { incomeTax: 30000, netProfit: 70000, missingYears: [] });
  context.years[1].amount = null;
  assert.deepEqual(calc.calculate(100000, context), { incomeTax: null, netProfit: null, missingYears: [2027] });
  context.years[1].amount = 0;
  assert.equal(calc.calculate(100000, context).incomeTax, 10000);
  assert.equal(calc.calculate(null, context).netProfit, null);
});

test('annual tax is shared by date ranges and recorded tax payments are not deducted twice', () => {
  const s = sources();
  s.expenses.receipts = [{ id: 'R', nature: 'SAMAST', receiptType: 'rental_income', tenancyId: 'T', date: '2026-09-05', amount: 108000 }];
  s.expenses.expenses.IT = expense('IT', '2026-09-12', 5000, 'Income Tax');
  s.expenses.vardhanAnnualIncomeTax = { 2026: { amount: 240000, revision: 1 } };
  const sep = compact.build(s, options).samastProfit.realizedProfit;
  const sepOct = compact.build(s, { ...options, to: '2026-10-31' }).samastProfit.realizedProfit;
  assert.equal(sep.totals.profit, 100000);
  assert.equal(sep.distribution.netProfit, 80000);
  assert.equal(sepOct.distribution.netProfit, 60000);
});
