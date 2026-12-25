'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const {register}=require('../modules/rental-register'),{build}=require('../modules/samast-profit');
function harness(){let store={expenses:{G:{id:'G',nature:'SAMAST',status:'paid',ledger:'GST payment',amount:18000,date:'2026-10-05',payments:[{id:'P',amount:18000,date:'2026-10-05',account:'Bank'}]}},receipts:[{id:'R',nature:'SAMAST',receiptType:'rental_income',date:'2026-10-05',amount:158000,account:'Bank'}],rentals:{revision:0,tenancies:[{id:'T',tenant:'Tenant',floor:'First',baseRent:100000,cgst:9,sgst:9,tds:10,startMonth:'2026-09',trackingFrom:'2026-09'}],invoices:[],allocations:[],deposits:[],credits:[]},bankReconciliations:[{id:'BANK',balance:1000}]},post;
 register({get(){},post(p,f){post=f;}},{loadStore:()=>structuredClone(store),saveStore:s=>store=s,isOwner:req=>req.user.role==='owner',audit(){},clock:()=>new Date('2026-12-10T00:00:00Z')});
 return {get:()=>store,call(body,role='owner',username='Owner'){let status=200,result;post({body,user:{username,role}},{status(n){status=n;return this;},json(v){result=v;}});return{status,result};}};
}
const request={action:'manage_receipt',receiptId:'R',revision:0,reason:'September rent and deposit',parts:[{kind:'rent',tenancyId:'T',month:'2026-09',amount:108000},{kind:'security',tenancyId:'T',amount:50000}]};
test('combined rent/security links existing cash once, settles September and earns cash profit in October',()=>{
 const h=harness(),before=structuredClone(h.get());assert.equal(h.call(structuredClone(request)).status,200);
 const s=h.get();assert.deepEqual(s.receipts,before.receipts);assert.deepEqual(s.expenses,before.expenses);assert.deepEqual(s.bankReconciliations,before.bankReconciliations);
 const r=build(s,{from:'2026-09-01',to:'2026-10-31',receipts:s.receipts,costs:[]});assert.equal(r.months[0].rentDifference,0);assert.equal(r.months[0].received,0);assert.equal(r.months[1].received,108000);assert.equal(r.months[1].baseRent,100000);assert.equal(r.months[1].profit,100000);assert.equal(s.rentals.deposits[0].amount,50000);
 assert.equal(h.call({...structuredClone(request),revision:1}).result.unchanged,true);assert.equal(s.rentals.allocations.length,1);
});
test('over-allocation, stale writes, invalid months and non-owner writes leave records unchanged',()=>{
 for(const update of [{parts:[{kind:'rent',tenancyId:'T',month:'2026-09',amount:200000}]},{revision:3},{parts:[{kind:'rent',tenancyId:'T',month:'wrong',amount:1}]}]){const h=harness(),before=structuredClone(h.get());assert.ok(h.call({...structuredClone(request),...update}).status>=400);assert.deepEqual(h.get(),before);}
 const h=harness();assert.equal(h.call(request,'staff').status,403);
});
test('partial receipts for an older month settle it across reports without duplicating profit or bank amounts',()=>{
 const h=harness();h.get().receipts[0].amount=54000;assert.equal(h.call({...structuredClone(request),parts:[{kind:'rent',tenancyId:'T',month:'2026-09',amount:54000}]}).status,200);
 h.get().receipts.push({id:'R2',nature:'SAMAST',receiptType:'rental_income',amount:54000,date:'2026-11-05'});
 assert.equal(h.call({...structuredClone(request),revision:1,receiptId:'R2',parts:[{kind:'rent',tenancyId:'T',month:'2026-09',amount:54000}]}).status,200);
 const s=h.get(),r=build(s,{from:'2026-09-01',to:'2026-11-30',receipts:s.receipts,costs:[]});assert.equal(r.months[0].rentDifference,0);assert.equal(r.totals.received,108000);assert.equal(r.totals.baseRent,100000);
});
test('GST payment month changes liability application without changing actual payment date or amount',()=>{
 const h=harness(),before=structuredClone(h.get().expenses);const payments=require('../modules/samast-gst-payments').sources(h.get(),'2026-12-10');assert.equal(payments.length,1);
 assert.equal(h.call({action:'tax_payment_month',revision:0,sourceId:payments[0].id,month:'2026-09',reason:'September GST challan'}).status,200);
 const r=build(h.get(),{from:'2026-09-01',to:'2026-10-31',receipts:[],costs:[{id:payments[0].id,date:'2026-10-05',category:'GST payment',expenses:18000}]});assert.equal(r.months[0].gstApplied,18000);assert.equal(r.months[0].gstLiability,0);assert.equal(r.months[1].gstPaid,18000);assert.equal(r.months[1].gstApplied,0);assert.deepEqual(h.get().expenses,before);
 assert.equal(h.call({action:'tax_payment_month',revision:1,sourceId:'fake',month:'2026-09',reason:'Not a payment'}).status,400);
});
test('manual leased floor records agreed terms without creating bank income or payments',()=>{
 const h=harness(),before=structuredClone(h.get().receipts);assert.equal(h.call({action:'add_tenant',revision:0,property:'Building',floor:'Second',tenant:'New tenant',baseRent:50000,startMonth:'2026-08'}).status,200);
 const t=h.get().rentals.tenancies.at(-1);assert.equal(t.trackingFrom,'2026-08');assert.equal(t.baseRent,50000);assert.equal(t.cgst+t.sgst,18);assert.equal(t.tds,10);assert.deepEqual(h.get().receipts,before);assert.equal(h.get().rentals.invoices.length,0);
});
test('legacy unused tenant credit can be assigned to rent while retaining its original bank receipt',()=>{
 const h=harness(),s=h.get();s.receipts[0].amount=108000;s.receipts[0].tenancyId='T';s.rentals.credits.push({id:'OLD-CREDIT',receiptId:'R',tenancyId:'T',date:'2026-10-05',amount:108000});
 const original=structuredClone(s.receipts),before=build(s,{from:'2026-09-01',to:'2026-10-31',receipts:s.receipts,costs:[]});assert.equal(before.months[1].baseRent,100000,'legacy reservation does not silently erase received rent');
 assert.equal(h.call({...structuredClone(request),parts:[{kind:'rent',tenancyId:'T',month:'2026-09',amount:108000}]}).status,200);
 assert.ok(h.get().rentals.credits[0].reversedAt);assert.deepEqual(h.get().receipts,original);const after=build(h.get(),{from:'2026-09-01',to:'2026-10-31',receipts:original,costs:[]});assert.equal(after.months[0].rentDifference,0);assert.equal(after.months[1].baseRent,100000);
});
test('security used for a rent month clears its due but adds no cash or profit',()=>{
 const h=harness();h.call(structuredClone(request));const s=h.get(),i=s.rentals.invoices[0];s.rentals.allocations[0].reversedAt='2026-10-06';s.rentals.allocations.push({id:'SEC-APPLY',tenancyId:'T',invoiceId:i.id,kind:'security',date:'2026-10-06',amount:50000});
 const r=build(s,{from:'2026-09-01',to:'2026-09-30',receipts:[],costs:[]});assert.equal(r.months[0].received,0);assert.equal(r.months[0].rentDifference,108000);
 const later=build(s,{from:'2026-09-01',to:'2026-10-31',receipts:s.receipts,costs:[]});assert.equal(later.months[0].rentDifference,58000);
});
test('security-only receipt offers prefilled editing and can be split without changing reconciled cash',()=>{
 const h=harness(),s=h.get();s.receipts[0].receiptType='rental_security';s.receipts[0].amount=81000;s.rentals.deposits.push({id:'OLD-SEC',receiptId:'R',tenancyId:'T',date:'2026-10-05',amount:81000});
 const before=structuredClone(s),row=require('../modules/samast-receipt-management').catalog(s)[0];assert.equal(row.canAssign,true);assert.deepEqual(row.parts,[{kind:'security',tenancyId:'T',amount:81000}]);
 assert.equal(h.call({...structuredClone(request),parts:[{kind:'rent',tenancyId:'T',month:'2026-09',amount:54000},{kind:'security',tenancyId:'T',amount:27000}]}).status,200);
 const after=h.get();assert.deepEqual(after.receipts,before.receipts);assert.deepEqual(after.expenses,before.expenses);assert.deepEqual(after.bankReconciliations,before.bankReconciliations);assert.ok(after.rentals.deposits[0].reversedAt);assert.equal(require('../modules/rental-register').depositBalance(after.rentals,'T'),27000);
 const report=build(after,{from:'2026-09-01',to:'2026-10-31',receipts:[],costs:[]});assert.equal(report.months[1].received,54000);assert.equal(report.months[1].baseRent,50000);
});
test('security reclassification rejects historical shortfalls atomically',()=>{
 const h=harness(),s=h.get();s.receipts[0].receiptType='rental_security';s.receipts[0].amount=81000;s.rentals.deposits.push({id:'OLD-SEC',receiptId:'R',tenancyId:'T',date:'2026-10-05',amount:81000},{id:'LATER-SEC',tenancyId:'T',date:'2026-11-01',amount:81000});s.rentals.allocations.push({id:'SEC-USED',tenancyId:'T',kind:'security',amount:50000,date:'2026-10-10'});
 const before=structuredClone(s);assert.equal(h.call({...structuredClone(request),parts:[{kind:'rent',tenancyId:'T',month:'2026-09',amount:81000}]}).status,409);assert.deepEqual(h.get(),before,'a later deposit cannot cover an earlier shortfall');
});
test('existing rent can be reassigned to the correct floor and month without duplicating bank money',()=>{
 const h=harness();h.call(structuredClone(request));const s=h.get(),before=structuredClone(s.receipts);s.rentals.tenancies.push({...s.rentals.tenancies[0],id:'T2',floor:'Second'});
 assert.equal(require('../modules/samast-receipt-management').catalog(s)[0].canAssign,true);
 const changed=h.call({...structuredClone(request),revision:1,reason:'Correct floor and month',parts:[{kind:'rent',tenancyId:'T2',month:'2026-10',amount:108000},{kind:'security',tenancyId:'T',amount:50000}]});assert.equal(changed.status,200);
 const after=h.get();assert.deepEqual(after.receipts,before);assert.equal(after.rentals.allocations.filter(a=>!a.reversedAt).length,1);assert.equal(after.rentals.allocations.find(a=>!a.reversedAt).tenancyId,'T2');assert.ok(after.rentals.allocations[0].reversedAt);
});
test('editing a partly used advance prefills only its unused remainder and does not count it twice',()=>{
 const h=harness(),s=h.get();s.receipts[0].amount=108000;s.rentals.credits.push({id:'C',receiptId:'R',tenancyId:'T',amount:108000,date:'2026-10-05'});s.rentals.invoices.push({id:'I',tenancyId:'T',month:'2026-09',baseRent:100000,bankDue:108000});s.rentals.allocations.push({id:'A',tenancyId:'T',invoiceId:'I',kind:'credit',creditId:'C',amount:54000,date:'2026-10-06'});
 const row=require('../modules/samast-receipt-management').catalog(s)[0];assert.equal(row.parts.reduce((n,p)=>n+p.amount,0),108000);assert.equal(row.parts.find(p=>p.kind==='advance').amount,54000);
 assert.equal(h.call({...structuredClone(request),parts:[{kind:'rent',tenancyId:'T',month:'2026-09',amount:108000}]}).status,200);assert.equal(h.get().rentals.allocations.filter(a=>!a.reversedAt).length,1);assert.ok(h.get().rentals.credits[0].reversedAt);
});
test('a floor can be added for an earlier selected month with rent pending and no invented income',()=>{
 const h=harness();assert.equal(h.call({action:'add_tenant',revision:0,property:'Building',floor:'Third',tenant:'Pending agreement',baseRent:'',startMonth:'2026-08'}).status,200);const t=h.get().rentals.tenancies.at(-1);assert.equal(t.startMonth,'2026-08');assert.equal(t.baseRent,0);assert.equal(t.cgst+t.sgst,18);assert.equal(t.tds,10);assert.equal(h.get().receipts.length,1);const before=structuredClone(h.get());assert.equal(h.call({action:'add_tenant',revision:1,property:'Building',floor:'Third',tenant:'Pending agreement',baseRent:'',startMonth:'2026-08'}).status,409);assert.deepEqual(h.get(),before);
});
test('August before tracking does not invent rental dues; reviewed historic terms allow receipt allocation',()=>{
 const h=harness(),s=h.get();s.rentals.tenancies[0].startDate='2026-01-01';s.receipts[0].date='2026-08-25';s.receipts[0].amount=108000;
 let r=build(s,{from:'2026-08-22',to:'2026-08-31',receipts:s.receipts,costs:[]});assert.equal(r.totals.desiredNet,0);assert.equal(r.totals.gstExpected,0);
 s.rentals.leaseMonths=[{tenancyId:'T',month:'2026-08',status:'leased',baseRent:100000}];assert.equal(h.call({...structuredClone(request),parts:[{kind:'rent',tenancyId:'T',month:'2026-08',amount:108000}]}).status,200);
 r=build(h.get(),{from:'2026-08-22',to:'2026-08-31',receipts:s.receipts,costs:[]});assert.equal(r.totals.baseRent,100000);assert.equal(r.totals.rentDifference,0);
});
test('proof-backed historical rent month overrides a conflicting later source start date',()=>{
 const h=harness(),s=h.get();s.rentals.tenancies[0].tenant='Only Supplements';s.rentals.tenancies[0].floor='2nd Floor';s.rentals.tenancies[0].baseRent=81000;s.rentals.tenancies[0].startDate='2026-11-11';s.receipts[0].date='2026-10-16';s.receipts[0].amount=6480;
 const assignment={...structuredClone(request),reason:'October proof-backed rent balance',parts:[{kind:'rent',tenancyId:'T',month:'2026-10',amount:6480}]},before=structuredClone(s);
 assert.equal(h.call(assignment).status,400,'an unsupported pre-start month remains blocked');assert.deepEqual(h.get(),before);
 s.rentals.historicalRentRegister=[{id:'HIST-OCT-ONLY',tenancyId:'T',tenant:'Only Supplements',floor:'2nd',month:'2026-10',baseRent:81000,actualReceived:81000,receivedDate:'2026-10-12'}];
 assert.equal(h.call(assignment).status,200);const saved=h.get();assert.equal(saved.rentals.invoices[0].baseRent,81000);assert.equal(saved.rentals.allocations[0].amount,6480);assert.equal(saved.rentals.allocations[0].receiptId,'R');
});

test('assigning arbitrary combined receipt to a tenant ledger refreshes outstanding without changing bank books',()=>{
 const h=harness(),before=structuredClone(h.get());const payload={action:'manage_receipt',receiptId:'R',revision:0,reason:'Part rent and security allocated from existing receipt',parts:[{kind:'advance',tenancyId:'T',amount:130000},{kind:'security',tenancyId:'T',amount:28000}]};
 assert.equal(h.call(structuredClone(payload)).status,200);const s=h.get();assert.deepEqual(s.receipts,before.receipts);assert.deepEqual(s.expenses,before.expenses);assert.deepEqual(s.bankReconciliations,before.bankReconciliations);
 const report=require('../modules/samast-tenant-report').build(s,{from:'2026-09-01',to:'2026-10-31',today:'2026-12-10'}),p=report.parties.find(p=>p.tenant==='Tenant');assert.equal(p.outstandingBalance,86000);assert.equal(p.ledgerReceipts,130000);assert.equal(p.months.find(m=>m.month==='2026-09').ledgerStatus,'Complete');assert.equal(p.months.find(m=>m.month==='2026-10').ledgerStatus,'Partial');assert.equal(h.call({...structuredClone(payload),revision:1}).result.unchanged,true);
});

test('Prashant can allocate a full payment automatically and see excess in the chosen rent month',()=>{
 const h=harness(),initial=h.get();
 initial.rentals.tenancies[0].baseRent=58000;
 initial.receipts[0].amount=68440;
 const before=structuredClone(initial);
 const payload={action:'manage_receipt',receiptId:'R',revision:0,reason:'September rent paid in October',autoRent:{tenancyId:'T',month:'2026-09'}};
 assert.equal(h.call(payload,'accounting','Prashant').status,200);

 const saved=h.get(),{catalog}=require('../modules/samast-receipt-management'),receipt=catalog(saved)[0];
 assert.deepEqual([receipt.amount,receipt.rent,receipt.advance,receipt.unassigned],[68440,62640,5800,0]);
 assert.equal(saved.rentals.credits[0].createdBy,'Prashant');
 assert.deepEqual(saved.receipts,before.receipts);
 assert.deepEqual(saved.bankReconciliations,before.bankReconciliations);
 const dates={from:'2026-09-01',to:'2026-10-31',today:'2026-12-10'};
 const party=require('../modules/samast-tenant-report').build(saved,dates).parties.find(p=>p.tenant==='Tenant');
 const ledger=require('../public/samast-monthly-ledger').build(party);
 const sep=ledger.rows.find(row=>row.month==='2026-09');
 assert.deepEqual([sep.expected,sep.received,sep.difference],[62640,68440,-5800]);
 assert.deepEqual(sep.dates,['2026-10-05']);
 assert.equal(ledger.rows.find(row=>row.month==='2026-10').received,0);
 assert.deepEqual(ledger.warnings,[]);
 const profit=build(saved,{...dates,receipts:saved.receipts,costs:[]});
 assert.equal(profit.totals.baseRent,58000);
 assert.equal(profit.totals.received,62640);
 assert.equal(h.call({...payload,revision:1},'accounting','Prashant').result.unchanged,true);
 assert.deepEqual(h.get(),saved);

 const manual={action:'manage_receipt',receiptId:'R',revision:1,reason:'Split part of the payment as security',parts:[
  {kind:'rent',tenancyId:'T',month:'2026-09',amount:62640},
  {kind:'security',tenancyId:'T',amount:5800}
 ]};
 assert.equal(h.call(manual,'accounting','Prashant').status,200);
 const revised=catalog(h.get())[0];
 assert.deepEqual([revised.amount,revised.rent,revised.security,revised.advance],[68440,62640,5800,0]);
 assert.equal(revised.canAutoAllocate,false);
 assert.equal(h.call({...payload,revision:2},'accounting','Prashant').status,409);
});

test('automatic allocation respects earlier rent payments and sends a fully excess receipt to advance',()=>{
 const h=harness(),s=h.get();
 s.receipts[0].amount=100000;
 s.receipts.push({...s.receipts[0],id:'R2',amount:15000.25},{...s.receipts[0],id:'R3',amount:7000,date:'2026-11-05'});
 const payload={action:'manage_receipt',receiptId:'R',revision:0,reason:'Rent received in parts',autoRent:{tenancyId:'T',month:'2026-09'}};
 for(const [revision,receiptId] of ['R','R2','R3'].entries())assert.equal(h.call({...payload,revision,receiptId}).status,200);
 const saved=h.get();
 const rows=require('../modules/samast-receipt-management').catalog(saved);
 assert.deepEqual(rows.map(r=>[r.rent,r.advance,r.unassigned]),[[100000,0,0],[8000,7000.25,0],[0,7000,0]]);
 assert.equal(saved.rentals.invoices.length,1);
});

test('automatic mode protects approved splits and tenant advances already applied to rent',()=>{
 const payload={action:'manage_receipt',receiptId:'R',revision:0,reason:'Allocate rent automatically',autoRent:{tenancyId:'T',month:'2026-09'}};
 for(const update of [
  s=>s.receipts[0].rentComponents={baseRent:100000},
  s=>{
   s.rentals.credits.push({id:'C',receiptId:'R',tenancyId:'T',amount:158000,date:'2026-10-05'});
   s.rentals.allocations.push({id:'A',tenancyId:'T',kind:'credit',creditId:'C',amount:100,date:'2026-10-06'});
  }
 ]){const h=harness();update(h.get());const before=structuredClone(h.get());assert.equal(h.call(payload).status,409);assert.deepEqual(h.get(),before);}
});
