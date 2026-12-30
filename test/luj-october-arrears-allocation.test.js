'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),migration=require('../modules/luj-october-arrears-allocation'),reports=require('../modules/samast-tenant-report');
function fixture(){
 const receipts=[['REC-00587',16000,'2026-10-09','KKBKH26282852782','sheet-first'],['REC-00216',79272,'2026-10-12','628515000691','sheet-basement'],['REC-00589',94390,'2026-10-02','OCT','sheet-first'],['REC-00573',96390,'2026-10-02','SEP','sheet-first'],['BASESEP',78813,'2026-09-12','BASE','sheet-basement']].map(([id,amount,date,reference,tenancyId])=>({id,amount,date,tenancyId,account:'IndusInd Bank 7883',nature:'SAMAST',receiptType:'rental_income',bankReconciliationEvidence:{reference}}));
 const tenancies=[['sheet-first',93712,'2nd Floor'],['sheet-basement',72975,'Basement']].map(([id,baseRent,floor])=>({id,baseRent,floor,tenant:'Luj O Fab',cgst:9,sgst:9,tds:10,startMonth:'2026-09',trackingFrom:'2026-09'}));
 const invoices=[['SEP','sheet-first','2026-09',93712],['OCT','sheet-first','2026-10',93712],['BASESEP','sheet-basement','2026-09',72975],['BASEOCT','sheet-basement','2026-10',72975]].map(([id,tenancyId,month,baseRent])=>({id,tenancyId,month,baseRent,bankDue:Math.round(baseRent*108)/100}));
 const allocations=[['REC-00573','SEP','sheet-first',96390],['REC-00589','OCT','sheet-first',94390],['REC-00216','BASEOCT','sheet-basement',78813],['BASESEP','BASESEP','sheet-basement',78813]].map(([receiptId,invoiceId,tenancyId,amount],i)=>({id:'A'+i,kind:'receipt',receiptId,invoiceId,tenancyId,amount,date:receipts.find(x=>x.id===receiptId).date}));
 return {expenses:{},receipts,bankStatements:{original:{balance:123456}},rentals:{revision:0,tenancies,invoices,allocations,deposits:[],activity:[],historicalRentRegister:require('../modules/samast-historical-rent-register').seedRows().filter(x=>/LUJ-O-FAB/.test(x.id)),credits:[{id:'C1',receiptId:'REC-00587',tenancyId:'sheet-first',amount:16000,date:'2026-10-09'},{id:'C2',receiptId:'REC-00216',tenancyId:'sheet-basement',amount:459,date:'2026-10-12',excessRentMonth:'2026-10'}]}};
}
const build=(s,from,to)=>reports.build(s,{from,to,today:'2026-12-30'}).parties.find(p=>p.id==='lujofab');
test('Owner October allocation settles Aug/Sep exactly once, preserves cash and leaves 2.12 advance',()=>{
 const s=fixture(),before=structuredClone(s),original=build(s,'2026-08-01','2026-10-31');
 assert.equal(original.months.find(m=>m.month==='2026-08').rentDifference,4818.96);
 assert.equal(migration.apply(s,'2026-12-30T12:00:00Z'),true);
 const p=build(s,'2026-08-01','2026-10-31');
 for(const month of ['2026-08','2026-09']){const m=p.months.find(m=>m.month===month);assert.equal(m.rentDifference,0,month);assert.equal(m.gstDifference,0,month);}
 const manager=require('../modules/samast-receipt-management');assert.equal(manager.describeReceipt(s,s.receipts[0]).advance,0);assert.equal(manager.describeReceipt(s,s.receipts[1]).advance,2.12);
 assert.equal(p.ledger.filter(e=>e.type==='Receipt').reduce((n,e)=>n+e.credit,0),before.receipts.reduce((n,e)=>n+e.amount,0));
 assert.deepEqual(s.receipts,before.receipts);assert.deepEqual(s.bankStatements,before.bankStatements);assert.deepEqual(s.rentals.historicalRentRegister,before.rentals.historicalRentRegister);
 const after=structuredClone(s);assert.equal(migration.apply(s,'later'),false);assert.deepEqual(s,after);
 const aug=build(s,'2026-08-01','2026-08-31');assert.equal(aug.months[0].rentDifference,4818.96,'October cash cannot settle an August cutoff');
 const oct=build(s,'2026-10-01','2026-10-31');assert.equal(oct.bankReceived,Math.round((before.receipts.filter(e=>e.date.startsWith('2026-10')).reduce((n,e)=>n+e.amount,0)-2.12)*100)/100,'October view retains actual cash applied to old months; unused credit stays in running ledger');
});
test('stale or already consumed source credits are left untouched',()=>{for(const mutate of [s=>s.receipts[0].amount=15999,s=>s.rentals.allocations.push({id:'USED',kind:'credit',creditId:'C1',amount:1,date:'2026-10-09'}),s=>s.rentals.historicalRentRegister[0].actualReceived=96000]){const s=fixture();mutate(s);const before=structuredClone(s);assert.equal(migration.apply(s,'now'),false);assert.deepEqual(s,before);}});
