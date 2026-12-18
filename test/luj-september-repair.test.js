'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {applyLujSeptemberRepair}=require('../modules/rental-register');
const reports=require('../modules/samast-tenant-report');
function fixture(){return {receipts:[{id:'REC-00196',date:'2026-09-12',amount:75060,nature:'SAMAST',receiptType:'rental_income',source:'LUJO FAB',tenancyId:'',account:'IndusInd Bank 7883'},{id:'REC-00207',date:'2026-09-18',amount:3753,nature:'SAMAST',receiptType:'rental_income',tenancyId:'sheet-first',account:'IndusInd Bank 7883'}],rentals:{tenancies:[{id:'sheet-first',tenant:'Luj O Fab',floor:'2nd Floor',baseRent:93712,cgst:9,sgst:9,tds:10,startMonth:'2026-09',trackingFrom:'2026-09'},{id:'sheet-basement',tenant:'Luj O Fab',floor:'Basement',baseRent:72975,cgst:9,sgst:9,tds:10,startMonth:'2026-09',trackingFrom:'2026-09'}],credits:[{id:'OLD',receiptId:'REC-00207',tenancyId:'sheet-first',amount:3753,date:'2026-09-18'}],historicalRentRegister:require('../modules/samast-historical-rent-register').seedRows().filter(x=>x.tenant==='Luj O Fab'&&x.month==='2026-08')},bankStatements:{balance:123456},expenses:{}};}
test('September repair links both real receipts once, preserves bank records, and closes the basement charge',()=>{
 const s=fixture(),bank=JSON.stringify([s.receipts,s.bankStatements]),now='2026-12-18T16:00:00Z';
 assert.equal(applyLujSeptemberRepair(s,now),true);assert.equal(applyLujSeptemberRepair(s,now),false);assert.equal(JSON.stringify([s.receipts,s.bankStatements]),bank);
 assert.deepEqual(require('../modules/rental-register').snapshot(s,'2026-09-30').integrity,[]);assert.equal(s.rentals.credits[0].reversedAt,now);assert.equal(s.rentals.allocations.length,2);
 const report=reports.build(s,{from:'2026-09-01',to:'2026-09-30',today:'2026-12-18'}),p=report.parties.find(p=>p.tenant==='Luj O Fab'),m=p.months.find(m=>m.month==='2026-09');
 assert.deepEqual([m.expectedBase,m.expectedGst,m.expectedTds,m.expectedNet,m.bankReceived,m.ledgerDue],[166687,30003.66,16668.7,180021.96,78813,101208.96]);
 assert.deepEqual(m.charges.map(c=>[c.floor,c.baseRent,c.netRent]),[['1st Floor',93712,101208.96],['Basement',72975,78813]]);
 assert.equal(p.openingBalance,4818.96);assert.equal(p.outstandingBalance,106027.92);
 assert.deepEqual(p.ledger.filter(e=>e.date.startsWith('2026-09')&&e.credit).map(e=>[e.date,e.reference,e.floor,e.credit]),[['2026-09-12','REC-00196','Basement',75060],['2026-09-18','REC-00207','Basement',3753]]);
 assert.ok(m.entries.every(e=>e.agreedBaseRent===72975&&e.agreedNetRent===78813));
 const early=reports.build(s,{from:'2026-09-01',to:'2026-09-15',today:'2026-12-18'}).parties.find(p=>p.tenant==='Luj O Fab');assert.equal(early.outstandingBalance,109780.92);
});
test('conflicting or missing receipt evidence leaves the entire register unchanged',()=>{
 for(const alter of [s=>s.receipts.pop(),s=>s.receipts[0].amount=75061,s=>s.receipts[0].accountingExcluded=true,s=>s.rentals.deposits=[{receiptId:'REC-00207',amount:3753,date:'2026-09-18'}]]){const s=fixture();alter(s);const before=structuredClone(s);assert.equal(applyLujSeptemberRepair(s,'2026-12-18'),false);assert.deepEqual(s,before);}
});
test('an already assigned first instalment is preserved when repairing the second',()=>{
 const s=fixture();applyLujSeptemberRepair(s,'2026-12-18');delete s.oneTimeMigrations;s.rentals.allocations=s.rentals.allocations.filter(a=>a.receiptId==='REC-00196');delete s.rentals.credits[0].reversedAt;const first=structuredClone(s.rentals.allocations[0]);assert.equal(applyLujSeptemberRepair(s,'2026-12-18'),true);assert.deepEqual(s.rentals.allocations[0],first);assert.equal(s.rentals.allocations.length,2);
});
