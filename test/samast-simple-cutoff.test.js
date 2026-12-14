'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),{build}=require('../modules/compact-accounting-report');
function source(){return {expenses:{expenses:{},receipts:[],transfers:[],rentals:{tenancies:[{id:'T',tenant:'Tenant',floor:'First',baseRent:100000,cgst:9,sgst:9,tds:10,startMonth:'2026-11',trackingFrom:'2026-11'}],invoices:[],allocations:[],deposits:[],credits:[]}},orders:{orders:{}},purchases:{pos:{}},samastSalary:{},salary:{},incentives:{payments:[]},manualSales:{sales:[]},shopifyCosts:{items:[]},feeds:[]};}
const options={entity:'SAMAST',from:'2026-12-01',to:'2026-12-14',today:'2026-12-31'};
function paid(id,category,amount,date,nature='SAMAST'){return {id,nature,ledger:category,status:'paid',date,amount,payments:[{id:'P',date,amount,account:'Bank 7883'}]};}
test('14 December profit uses full rent actually received, paid expenses through 14th, and no future payments or personal expenses',()=>{
 const src=source(),s=src.expenses;s.receipts=[{id:'DEC',nature:'SAMAST',receiptType:'rental_income',tenancyId:'T',date:'2026-12-10',amount:108000},{id:'FUTURE',nature:'SAMAST',receiptType:'rental_income',tenancyId:'T',date:'2026-12-20',amount:108000}];s.expenses.E=paid('E','Repairs',60000,'2026-12-14');s.expenses.F=paid('F','Repairs',10000,'2026-12-15');s.expenses.P=paid('P','Food',10000,'2026-12-14','PERSONAL');
 const before=structuredClone(src),r=build(src,options).samastProfit;assert.equal(r.totals.received,108000);assert.equal(r.totals.baseRent,100000);assert.equal(r.totals.expense,60000);assert.equal(r.totals.profit,40000);assert.equal(r.asOf.gstStillToPay,18000);assert.deepEqual(src,before);
});
test('GST spent on expenses stays owed; a later tax payment reduces the liability without reducing profit again',()=>{
 const src=source(),s=src.expenses;s.receipts=[{id:'NOV',nature:'SAMAST',receiptType:'rental_income',tenancyId:'T',date:'2026-11-10',amount:108000}];s.expenses.E=paid('E','Repairs',60000,'2026-11-14');
 let r=build(src,options).samastProfit;assert.equal(r.asOf.gstCollected,18000);assert.equal(r.asOf.gstStillToPay,18000);assert.equal(r.totals.received,0);
 s.expenses.G=paid('G','GST payment',18000,'2026-12-10');r=build(src,options).samastProfit;assert.equal(r.asOf.gstStillToPay,0);assert.equal(r.totals.expense,0);assert.equal(r.totals.profit,0);assert.equal(r.totals.gstPaid,18000);
 s.rentals.taxLedger=[{id:'FUTURE-TAX',tax:'gst',kind:'payment',amount:50000,date:'2026-12-20',month:'2026-11'}];assert.equal(build(src,options).samastProfit.asOf.gstPaid,18000);
});
test('daily payroll is cut off at 14th and salary payments are not charged a second time',()=>{
 const src=source();src.samastSalary={employees:{E:{id:'E',name:'Guard',active:true,salary:30000,monthlyPaidLeaveAllowance:0,joiningDate:'2026-12-01'}},months:{'2026-12':{rows:{},attendance:{E:Object.fromEntries(Array.from({length:31},(_,i)=>[i+1,'P']))}}},divisor:30,salaryPayments:[{id:'SAL',empId:'E',amount:50000,date:'2026-12-20',linkedLedgerEntryId:'S/P'}],advances:{}};src.expenses.expenses.S=paid('S','Salary',50000,'2026-12-10');
 const before=structuredClone(src),r=build(src,options).samastProfit;assert.equal(r.totals.expense,0);assert.equal(r.totals.salary,13000);assert.equal(r.entries.filter(e=>e.profitKind==='salary').length,1);assert.equal(r.entries.find(e=>e.profitKind==='salary').salaryEstimated,false);assert.deepEqual(src,before);
});
test('combined receipt leftover is not silently included as rent',()=>{
 const src=source(),s=src.expenses;s.receipts=[{id:'R',nature:'SAMAST',receiptType:'rental_income',date:'2026-12-10',amount:158000}];s.rentals.invoices=[{id:'I',tenancyId:'T',month:'2026-12',baseRent:100000,bankDue:108000}];s.rentals.allocations=[{id:'A',kind:'receipt',receiptId:'R',tenancyId:'T',invoiceId:'I',date:'2026-12-10',amount:108000}];
 const r=build(src,options).samastProfit;assert.equal(r.totals.unassignedRent,50000);assert.equal(r.totals.profit,null);assert.equal(r.entries.filter(e=>e.profitKind==='rent').reduce((n,e)=>n+e.baseRent,0),100000);
});
