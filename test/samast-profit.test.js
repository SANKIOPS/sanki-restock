'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {build}=require('../modules/compact-accounting-report');
const options={entity:'SAMAST',from:'2026-09-01',to:'2026-10-15',today:'2026-11-15'};
const tenant=(overrides={})=>({id:'TEN-A',tenant:'Synthetic tenant',floor:'First',baseRent:100000,netRent:108000,startMonth:'2026-09',trackingFrom:'2026-09',cgst:9,sgst:9,tds:10,history:[],...overrides});
function sources(){return {expenses:{expenses:{},receipts:[],transfers:[],rentals:{tenancies:[tenant()],invoices:[],tdsEvidence:[],deposits:[],allocations:[]}},orders:{orders:{}},purchases:{pos:{}},samastSalary:{employees:{},salaryPayments:[]},salary:{},incentives:{payments:[]},manualSales:{sales:[]},shopifyCosts:{items:[]},feeds:[]};}
function livePayroll(src,rows={'2026-09':{paidDays:5}}){src.samastSalary={employees:{E1:{id:'E1',name:'Guard',salary:30000,active:true,joiningDate:'2026-09-01'}},months:Object.fromEntries(Object.entries(rows).map(([month,row])=>[month,{rows:{E1:row},attendance:{}}])),divisor:30,salaryPayments:[],advances:{}};return src.samastSalary;}
const cost=(id,nature,amount,ledger,date='2026-09-10')=>({id,nature,amount,ledger,date,status:'paid',payments:[{id:'P1',date,amount,account:'IndusInd Bank 7883'}]});
test('Samast monthly profit splits confirmed rent rates, excludes personal spending and non-rent receipts without source changes',()=>{
 const src=sources(),s=src.expenses;s.receipts=[{id:'R1',nature:'SAMAST',receiptType:'rental_income',tenancyId:'TEN-A',date:'2026-09-05',amount:108000},{id:'R2',nature:'SAMAST',receiptType:'rental_income',tenancyId:'TEN-A',date:'2026-10-05',amount:54000},...['rental_security_deposit','loan_received','other_income'].map((receiptType,i)=>({id:'X'+i,nature:'SAMAST',receiptType,date:'2026-09-05',amount:10000}))];
 s.expenses.E=cost('E','SAMAST',20000,'Repairs');s.expenses.P=cost('P','PERSONAL',9000,'Food');s.expenses.S=cost('S','SAMAST',5000,'Salary');s.expenses.G=cost('G','SAMAST',18000,'GST payment');s.expenses.U={...cost('U','SAMAST',500,'Repairs'),status:'pending',payments:[]};livePayroll(src);
 const before=JSON.stringify(src),r=build(src,options).samastProfit;
 assert.deepEqual(r.months.map(m=>[m.month,m.baseRent,m.expense,m.salary,m.profit,m.gst,m.tds,m.received]),[['2026-09',100000,20000,5000,75000,18000,10000,108000],['2026-10',50000,0,15000,35000,9000,5000,54000]]);
 assert.deepEqual(r.months.map(m=>[m.baseDue,m.gstExpected,m.tdsExpected,m.desiredNet]),[[100000,18000,10000,108000],[100000,18000,10000,108000]]);
 assert.equal(r.months[1].partial,true);assert.equal(r.totals.profit,110000);assert.equal(JSON.stringify(src),before);
});
test('live attendance Payroll earnings replace salary payments and update with an adjustment',()=>{
 const src=sources();src.expenses.expenses.S=cost('S','SAMAST',5000,'Staff costs');livePayroll(src,{'2026-09':{paidDays:5},'2026-10':{paidDays:6,salaryAdjustment:500}});src.samastSalary.salaryPayments=[{id:'SAL1',date:'2026-09-10',amount:99999,linkedLedgerEntryId:'S/P1'}];
 let r=build(src,options).samastProfit;assert.equal(r.totals.salary,8145.16);assert.equal(r.totals.expense,0);assert.equal(r.entries.filter(e=>e.profitKind==='salary').length,2);assert.ok(r.entries.every(e=>e.profitKind!=='salary'||typeof e.calculationSource==='string'&&/Payroll|payroll/.test(e.calculationSource)));
 src.samastSalary.months['2026-10'].rows.E1.salaryAdjustment=1500;r=build(src,options).samastProfit;assert.equal(r.totals.salary,8629.03);
});
test('draft rental receipts excluded and rounded component split preserves bank amount exactly; empty months retained',()=>{
 const src=sources();src.expenses.bankReconciliationDrafts={D:{}};src.expenses.receipts=[{id:'P',nature:'SAMAST',receiptType:'rental_income',tenancyId:'TEN-A',amount:108000,date:'2026-09-01',bankReconciliationEvidence:{draftId:'D'}},{id:'R',nature:'SAMAST',receiptType:'rental_income',tenancyId:'TEN-A',amount:100,date:'2026-10-02'}];
 const r=build(src,options).samastProfit,received=r.entries.filter(x=>x.profitKind==='rent');assert.equal(received.length,1);assert.equal(r.months[0].baseRent,0);const e=received[0];assert.equal(Math.round((e.baseRent+e.gst-e.tds)*100),10000);assert.equal(e.received,100);
 assert.equal(build(sources(),{...options,entity:'PERSONAL'}).samastProfit,undefined);
});
test('actual GST and income tax payments are separate from profit and rent tax components; unpaid and personal tax excluded',()=>{
 const src=sources(),s=src.expenses;
 s.receipts=[{id:'RENT',nature:'SAMAST',receiptType:'rental_income',tenancyId:'TEN-A',amount:108000,date:'2026-09-05'}];
 s.expenses.GST=cost('GST','SAMAST',74428,'GST Fee');s.expenses.GST.particulars='GST/26100700531448 /GST';
 s.expenses.GST2=cost('GST2','SAMAST',1000,'GST payment');s.expenses.IT=cost('IT','SAMAST',2500,'Self assessed income tax');
 s.expenses.IT2=cost('IT2','SAMAST',500,'Self Assessed I.T.');s.expenses.FEE=cost('FEE','SAMAST',2000,'GST filing service');
 s.expenses.P=cost('P','PERSONAL',6000,'Income Tax');s.expenses.U={...cost('U','SAMAST',9000,'Income Tax'),status:'pending',payments:[]};
 const before=JSON.stringify(src),r=build(src,options).samastProfit;
 assert.equal(r.totals.received,108000);assert.equal(r.totals.baseRent,100000);assert.equal(r.totals.gst,18000);assert.equal(r.totals.tds,10000);
 assert.equal(r.totals.gstPaid,75428);assert.equal(r.totals.incomeTaxPaid,3000);assert.equal(r.totals.expense,2000);assert.equal(r.totals.profit,98000);
 assert.equal(r.totals.gstLiability,0);assert.equal(r.totals.gstCredit,39428);assert.equal(r.totals.gstEvidencePending,75428);assert.equal(r.reconciliation.gst.status,'pending');assert.equal(r.incomeTax.status,'awaiting_rules');
 assert.equal(r.entries.filter(e=>e.profitKind==='tax').length,4);assert.equal(JSON.stringify(src),before);
});
test('income tax compliance fees remain operating costs, not income tax paid',()=>{
 const {taxKind}=require('../modules/samast-profit');
 for(const ledger of ['Income tax filing fees','Income tax professional service','GST Fee'])assert.equal(taxKind({ledger}), '');
 assert.equal(taxKind({ledger:'GST Fee',reconciliationSource:{bankDescription:'GST/123/GST'}}),'gstPaid');
});
test('monthly rent tracking calculates charge taxes from base rent and ignores inconsistent saved net fields',()=>{
 const src=sources(),s=src.expenses;
 s.rentals={tenancies:[tenant()],invoices:[{id:'INV-A',tenancyId:'TEN-A',month:'2026-09',dueDate:'2026-09-05',baseRent:110000,cgst:1,sgst:2,tds:3,bankDue:999999,tdsStatus:'verified',tdsReference:'26AS synthetic reference'}],tdsEvidence:[],allocations:[],deposits:[]};
 s.receipts=[{id:'RENT-A',nature:'SAMAST',receiptType:'rental_income',tenancyId:'TEN-A',date:'2026-09-07',amount:108000,account:'Synthetic bank'}];
 const r=build(src,{...options,to:'2026-09-30'}).samastProfit,m=r.months[0];
 assert.equal(m.baseDue,110000);assert.equal(m.desiredNet,118800);assert.equal(m.received,108000);assert.equal(m.rentDifference,10800);
 assert.equal(m.gstExpected,19800);assert.equal(m.gst,18000);assert.equal(m.gstPending,1800);
 assert.equal(m.tdsExpected,11000);assert.equal(m.tdsVerified,11000);assert.equal(m.tdsPending,0);
 assert.equal(m.baseRent,100000);assert.equal(m.profit,100000);
 assert.equal(r.entries.find(x=>x.id==='INV-A').tdsReference,'26AS synthetic reference');
});
test('tenant setup automatically supplies desired rent and prorates the first active month',()=>{
 const src=sources(),s=src.expenses;
 s.rentals={tenancies:[tenant({tenant:'Partial tenant',baseRent:30000,netRent:32400,startDate:'2026-09-11'})],invoices:[],tdsEvidence:[],allocations:[],deposits:[]};
 s.receipts=[{id:'RENT-A',nature:'SAMAST',receiptType:'rental_income',tenancyId:'TEN-A',date:'2026-09-17',amount:21600}];
 const r=build(src,{...options,to:'2026-09-30'}).samastProfit,m=r.months[0];
 assert.equal(m.baseDue,20000);assert.equal(m.desiredNet,21600);assert.equal(m.received,21600);assert.equal(m.rentDifference,0);
 assert.equal(m.gstExpected,3600);assert.equal(m.tdsExpected,2000);assert.equal(m.tdsStatus,'Pending');
 assert.equal(m.baseRent,20000);assert.equal(m.gst,3600);assert.equal(m.tds,2000);assert.equal(m.profit,20000);
 assert.match(r.entries.find(x=>x.profitKind==='rent_due').description,/automatic 20\/30 day proration/);
});
test('a confirmed rent receipt uses the uniform 18 percent GST and 10 percent TDS rule even before selecting its tenant',()=>{
 const src=sources();src.expenses.receipts=[{id:'UNASSIGNED',nature:'SAMAST',receiptType:'rental_income',date:'2026-09-07',amount:108000}];
 const r=build(src,{...options,to:'2026-09-30'}).samastProfit,m=r.months[0];
 assert.equal(m.desiredNet,108000);assert.equal(m.received,108000);assert.equal(m.rentDifference,108000);assert.equal(m.unassignedRent,0);
 assert.equal(m.baseRent,100000);assert.equal(m.gst,18000);assert.equal(m.tds,10000);assert.equal(m.profit,100000);assert.equal(m.taxSplitComplete,true);
});
test('TDS status becomes submitted only from saved tenant-month evidence',()=>{
 const src=sources();src.expenses.rentals.tdsEvidence=[{id:'TDS-1',tenancyId:'TEN-A',month:'2026-09',status:'verified',reference:'26AS-REF'}];
 const r=build(src,{...options,to:'2026-09-30'}).samastProfit,m=r.months[0],due=r.entries.find(x=>x.profitKind==='rent_due');
 assert.equal(m.tdsExpected,10000);assert.equal(m.tdsVerified,10000);assert.equal(m.tdsPending,0);assert.equal(m.tdsStatus,'Submitted');assert.equal(due.tdsReference,'26AS-REF');
});
test('reviewed floor months override automatic proration, stop unleased tax, and feed proof-backed GST and TDS ledgers',()=>{
 const src=sources(),s=src.expenses;s.rentals.tenancies=[tenant({id:'sheet-second',tenant:'Only Supplements',floor:'2nd Floor',baseRent:81000,netRent:87480,startDate:'2026-09-11'})];
 s.rentals.leaseMonths=[{id:'LM1',tenancyId:'sheet-second',month:'2026-09',status:'leased',baseRent:81000,reason:'Owner confirmed full month',reference:'REC-00614'},{id:'LM2',tenancyId:'sheet-second',month:'2026-10',status:'unleased',baseRent:0,reason:'Floor was vacant'}];
 s.receipts=[{id:'REC-00614',nature:'SAMAST',receiptType:'rental_income',tenancyId:'sheet-second',date:'2026-09-12',amount:87480}];
 s.rentals.taxLedger=[
  {id:'GST-PAY',tax:'gst',kind:'payment',date:'2026-09-20',month:'2026-09',amount:5000,reference:'CHALLAN-1',reason:'Paid to government',proof:'/api/expenses/photo/gst.jpg'},
  {id:'GST-AMEND',tax:'gst',kind:'amendment',effect:'decrease',date:'2026-09-21',month:'2026-09',amount:1000,reference:'AMEND-1',reason:'Liability amendment',proof:'/api/expenses/photo/amend.jpg'},
  {id:'TDS-REC',tax:'tds',kind:'receipt',date:'2026-09-22',month:'2026-09',amount:8100,reference:'26AS-1',reason:'Certificate received',proof:'/api/expenses/photo/tds.jpg'},
  {id:'TDS-USE',tax:'tds',kind:'utilization',date:'2026-09-23',month:'2026-09',amount:1000,reference:'ITR-1',reason:'TDS utilized',proof:'/api/expenses/photo/use.jpg'}
 ];
 const r=build(src,{...options,to:'2026-10-31'}).samastProfit,sep=r.months[0],oct=r.months[1];
 assert.equal(sep.baseDue,81000);assert.equal(sep.received,87480);assert.equal(sep.baseRent,81000);assert.equal(sep.gstExpected,14580);assert.equal(sep.netIncomeFivePercent,4050);
 assert.equal(oct.baseDue,0);assert.equal(oct.gstExpected,0);assert.equal(oct.tdsExpected,0);assert.equal(r.floorMonths.find(row=>row.month==='2026-10').status,'unleased');
 assert.equal(r.totals.gstAccrued,13580);assert.equal(r.totals.gstPaid,5000);assert.equal(r.totals.gstLiability,8580);
 assert.equal(r.totals.tdsRecorded,8100);assert.equal(r.totals.tdsUtilized,1000);assert.equal(r.totals.tdsAvailable,7100);assert.equal(r.totals.tdsPending,0);
});
test('Samast has the five confirmed tabs and a four-row summary without money-position clutter',()=>{
 const fs=require('node:fs'),path=require('node:path'),js=fs.readFileSync(path.join(__dirname,'../public/compact-reports.js'),'utf8'),html=fs.readFileSync(path.join(__dirname,'../public/compact-reports.html'),'utf8');
 assert.match(js,/table\(\$\('samastSummary'\)/);for(const name of ['register','summary','gst','tds','differences'])assert.match(html,new RegExp('data-samast-panel="'+name+'"'));assert.doesNotMatch(html,/id="samastMoney"/);assert.match(js,/\['Expenses paid'/);
});

test('proof-backed August rent register reproduces every supplied amount without changing current tenancies',()=>{
 const src=sources(),s=src.expenses,rows=require('../modules/samast-historical-rent-register').seedRows();s.rentals.historicalRentRegister=rows;s.rentals.tenancies=[tenant({id:'sheet-first',tenant:'Luj O Fab',floor:'2nd Floor',startMonth:'2026-08',trackingFrom:'2026-08'}),tenant({id:'sheet-third',tenant:'Amty Global',floor:'4th Floor',startMonth:'2026-08',trackingFrom:'2026-08'})];
 const beforeTenancies=JSON.stringify(s.rentals.tenancies),report=build(src,{entity:'SAMAST',from:'2026-08-01',to:'2026-08-31',today:'2026-12-12'}),r=report.samastProfit,m=r.months[0];
 assert.deepEqual([m.baseDue,m.gstExpected,m.tdsExpected,m.desiredNet,m.received],[431802,77724.36,43180.2,466346.16,461527.2]);
 assert.deepEqual([m.baseRent,m.gst,m.tds,m.profit],[414740,74653.2,41474,414740]);
 assert.equal(m.rentDifference,18426.96);assert.equal(r.floorMonths.length,5);assert.equal(r.entries.filter(row=>row.profitKind==='rent_due').length,5);assert.equal(r.entries.filter(row=>row.profitKind==='rent').length,5);
 assert.deepEqual(r.floorMonths.map(row=>[row.tenant,row.floor,row.gstin,row.historicalRegister]),[
  ['Fraganote','3rd','07AAGCF1460N1ZG',true],['Fraganote','Upper Ground','07AAGCF1460N1ZG',true],['Luj O Fab','1st','07AALFL8526H1ZZ',true],['Luj O Fab','Basement','07AALFL8526H1ZZ',true],['AMTY','4th','07BCGPN2816N1ZA',true]
 ]);
 assert.equal(JSON.stringify(s.rentals.tenancies),beforeTenancies);
 assert.equal(report.totals.income,461527.2);assert.equal(report.transactions.filter(row=>row.kind==='income').length,5);
});

test('historical Only Supplements October row replaces generated charge and receipt totals once',()=>{
 const src=sources(),s=src.expenses;s.rentals={tenancies:[tenant({id:'sheet-second',tenant:'Only Supplements',floor:'2nd Floor',baseRent:81000,netRent:87480,startMonth:'2026-09',trackingFrom:'2026-09'})],invoices:[],tdsEvidence:[],allocations:[],deposits:[],leaseMonths:[{id:'LM-OCT',tenancyId:'sheet-second',month:'2026-10',status:'leased',baseRent:81000}],historicalRentRegister:require('../modules/samast-historical-rent-register').seedRows()};
 s.receipts=[{id:'OTHER-OCT-RENT-1',nature:'SAMAST',receiptType:'rental_income',tenancyId:'sheet-second',date:'2026-10-12',amount:162000},{id:'OTHER-OCT-RENT-2',nature:'SAMAST',receiptType:'rental_income',tenancyId:'sheet-second',date:'2026-10-16',amount:6480}];
 const report=build(src,{entity:'SAMAST',from:'2026-10-01',to:'2026-10-31',today:'2026-12-12'}),r=report.samastProfit,m=r.months[0];
 assert.deepEqual([m.baseDue,m.gstExpected,m.tdsExpected,m.desiredNet,m.received,m.rentDifference],[81000,14580,8100,87480,81000,6480]);
 assert.equal(r.entries.filter(row=>row.profitKind==='rent_due'&&row.tenant==='Only Supplements').length,1);assert.equal(r.entries.filter(row=>row.profitKind==='rent'&&row.tenant==='Only Supplements').length,1);assert.equal(r.entries.some(row=>row.id==='OTHER-OCT-RENT-1'||row.id==='OTHER-OCT-RENT-2'),false);
 assert.equal(r.floorMonths.filter(row=>row.tenant==='Only Supplements').length,1);assert.equal(r.floorMonths[0].historicalRegister,true);
 assert.equal(report.totals.income,81000);assert.deepEqual(report.transactions.filter(row=>row.kind==='income').map(row=>row.id),['HIST-RENT-2026-10-ONLY-SUPPLEMENTS-2/RECEIPT']);
});

test('Only Supplements October includes the confirmed separate bank balance once on its actual date',()=>{
 const src=sources(),s=src.expenses;
 s.rentals={tenancies:[tenant({id:'sheet-second',tenant:'Only Supplements',floor:'2nd Floor',baseRent:81000,startDate:'2026-11-11'})],historicalRentRegister:require('../modules/samast-historical-rent-register').seedRows(),credits:[{id:'C',receiptId:'REC-00219',tenancyId:'sheet-second',amount:6480,date:'2026-10-16'}]};
 s.receipts=[{id:'REC-00219',nature:'SAMAST',receiptType:'rental_income',tenancyId:'sheet-second',date:'2026-10-16',amount:6480,account:'IndusInd Bank 7883',bankReference:'131377113792'}];
 const before=JSON.stringify(src),opts={entity:'SAMAST',from:'2026-10-01',to:'2026-10-31',today:'2026-12-15'};
 const report=build(src,opts),r=report.samastProfit,m=r.months[0];
 assert.equal(m.received,87480);assert.equal(m.rentDifference,0);assert.equal(m.gst,14580);assert.equal(m.gstPending,0);assert.equal(m.baseRent,81000);
 const received=r.entries.filter(e=>e.profitKind==='rent').sort((a,b)=>a.date.localeCompare(b.date));assert.deepEqual(received.map(e=>[e.date,e.received]),[['2026-10-12',81000],['2026-10-16',6480]]);assert.equal(received[1].sourceReceiptId,'REC-00219');assert.equal(received[1].bankReference,'131377113792');assert.equal(report.totals.income,87480);assert.equal(JSON.stringify(src),before);
 const early=build(src,{...opts,to:'2026-10-15'}).samastProfit.months[0];assert.equal(early.received,81000);assert.equal(early.rentDifference,6480);
 const later=build(src,{...opts,from:'2026-10-16'}).samastProfit.months[0];assert.equal(later.received,6480);assert.equal(later.rentDifference,0);
 for(const patch of [{accountingExcluded:true},{date:'2026-11-16'},{amount:6500},{tenancyId:'other'}]){
  const changed=structuredClone(src);Object.assign(changed.expenses.receipts[0],patch);assert.equal(build(changed,opts).samastProfit.months[0].rentDifference,6480);
 }
 s.rentals.deposits=[{receiptId:'REC-00219',amount:6480,date:'2026-10-16'}];assert.equal(build(src,opts).samastProfit.months[0].rentDifference,6480);
});
