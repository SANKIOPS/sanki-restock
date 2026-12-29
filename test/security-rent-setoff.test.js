'use strict';
const test=require('node:test'),assert=require('node:assert/strict');
const setoff=require('../modules/security-rent-setoff'),reports=require('../modules/samast-tenant-report'),monthly=require('../public/samast-monthly-ledger'),register=require('../modules/rental-register');
const env={actor:'prashant',now:'2026-12-29T12:00:00.000Z',today:'2026-12-29'},data={tenancyId:'T',month:'2026-11',date:'2026-12-29',amount:101208.96,reason:'Owner agreed final November rent from security'};
function fixture(){return {expenses:{},receipts:[],bankStatements:{Bank:{balance:99999}},bankReconciliationDrafts:{D:{balance:99999}},rentals:{tenancies:[{id:'T',tenant:'Luj O Fab',floor:'2nd Floor',baseRent:93712,netRent:101208.96,cgst:9,sgst:9,tds:10,startMonth:'2026-11',trackingFrom:'2026-11',securityOpening:170000,securityOpeningDate:'2026-10-01'}],invoices:[],deposits:[],allocations:[],credits:[],activity:[]}};}
function bank(s){return JSON.stringify([s.bankStatements,s.bankReconciliationDrafts,s.expenses,s.receipts]);}
function model(s){return monthly.build(reports.build(s,{from:'2026-11-01',to:env.today,today:env.today}).parties[0]).rows.find(m=>m.month==='2026-11');}
function approve(s,q){return setoff.decide(s,{id:q.id,decision:'approve'},{...env,actor:'Owner',isOwner:true});}
test('pending does not settle; Owner-approved set-off reduces security and exact rent month without changing bank data',()=>{
 const s=fixture(),before=bank(s),q=setoff.request(s,data,env);
 assert.equal(q.status,'pending');assert.equal(model(s).difference,101208.96);assert.equal(register.depositBalance(s.rentals,'T'),170000);assert.equal(s.rentals.invoices.length,0);
 assert.throws(()=>setoff.decide(s,{id:q.id,decision:'approve'},{...env,isOwner:false}),/Only the Owner/);
 approve(s,q);assert.equal(model(s).difference,0);assert.equal(model(s).received,0);assert.equal(model(s).securityAdjusted,101208.96);assert.equal(register.depositBalance(s.rentals,'T'),68791.04);assert.equal(bank(s),before);assert.equal(s.rentals.allocations[0].approvalId,q.id);assert.throws(()=>approve(s,q),/pending/);
});
test('reject, duplicate, insufficient security, bad date and missing reason do not apply settlements',()=>{
 const s=fixture(),q=setoff.request(s,data,env);assert.throws(()=>setoff.request(s,data,env),/already awaits/);setoff.decide(s,{id:q.id,decision:'reject'},{...env,isOwner:true});assert.equal(model(s).difference,101208.96);assert.equal(s.rentals.allocations.length,0);
 for(const patch of [{amount:200000},{amount:-1},{amount:1.001},{date:'2026-11-31'},{date:'2026-10-01'},{date:'2026-12-30'},{reason:''},{tenancyId:'OTHER'}])assert.throws(()=>setoff.request(s,{...data,...patch},env));
 const backdated=fixture();backdated.rentals.tenancies[0].securityOpeningDate='2026-12-01';assert.throws(()=>setoff.request(backdated,{...data,date:'2026-11-30'},env),/date is insufficient/);
});
test('approval rechecks current security/rent and refuses stale requests; supports partial set-offs',()=>{
 const s=fixture(),q=setoff.request(s,{...data,amount:50000},env);s.rentals.deposits.push({id:'deduction',tenancyId:'T',date:'2026-12-29',amount:-1000});assert.throws(()=>approve(s,q),/balance changed/);assert.equal(s.rentals.allocations.length,0);
 const changedRent=fixture(),changedRequest=setoff.request(changedRent,data,env);changedRent.rentals.tenancies[0].baseRent=90000;assert.throws(()=>approve(changedRent,changedRequest),/balance changed/);assert.equal(changedRent.rentals.allocations.length,0);
 const partial=fixture(),p=setoff.request(partial,{...data,amount:50000},env);approve(partial,p);assert.equal(model(partial).difference,51208.96);assert.equal(register.depositBalance(partial.rentals,'T'),120000);
});
test('set-off is scoped to the chosen floor and cannot consume another tenant security',()=>{
 const s=fixture();s.rentals.tenancies.push({...s.rentals.tenancies[0],id:'B',tenant:'Another tenant',securityOpening:500000});s.rentals.tenancies[0].securityOpening=100;
 assert.equal(setoff.context(s,data,env.today).maxAmount,100);assert.throws(()=>setoff.request(s,data,env),/available security/);
});

test('creating a settlement invoice preserves a prorated month charge exactly',()=>{
 const s=fixture();s.rentals.tenancies[0].startDate='2026-11-16';
 const c=setoff.context(s,data,env.today);assert.equal(c.pending,50604.48);
 const q=setoff.request(s,{...data,amount:c.pending},env);approve(s,q);assert.equal(model(s).expected,50604.48);assert.equal(model(s).difference,0);assert.equal(s.rentals.invoices[0].baseRent,46856);
});
