'use strict';
const {randomUUID}=require('node:crypto');
const wf=require('./samast-rental-workflow');
const {list,active,money}=wf;
const fail=(message,status=400)=>{throw Object.assign(Error(message),{status});};
function context(store,{tenancyId,month,date},today){
 const r=store.rentals||{},t=list(r.tenancies).find(t=>active(t)&&t.id===tenancyId);
 if(!t||!wf.month(month)||month<'2026-08'||month>today.slice(0,7))fail('Choose an existing tenant, floor and rent month through today.');
 if(!/^\d{4}-\d{2}-\d{2}$/.test(date||'')||!Number.isFinite(Date.parse(date+'T00:00:00Z'))||new Date(date+'T00:00:00Z').toISOString().slice(0,10)!==date||date>today||date<month+'-01')fail('Choose a valid set-off date on or after the rent month and no later than today.');
 const report=require('./samast-tenant-report').build(store,{from:'2026-08-01',to:today,today,scope:'all'}),party=report.parties.find(p=>p.tenancyIds.includes(t.id));
 const ledger=(party?.ledger||[]).filter(e=>e.tenancyId===t.id);
 const model=require('../public/samast-monthly-ledger').build({ledger}),row=model.rows.find(m=>m.month===month);
 if(model.warnings.length)fail('Resolve the saved receipt allocation warning before setting off security.',409);
 const pending=Math.max(0,money(row?.difference||0)),securityHeld=require('./rental-register').depositBalance(r,t.id);
 const charges=row?.charges||[],charge={baseRent:money(charges.reduce((n,c)=>n+Number(c.baseRent||0),0)),gst:money(charges.reduce((n,c)=>n+Number(c.gst||0),0)),tds:money(charges.reduce((n,c)=>n+Number(c.tds||0),0)),net:money(charges.reduce((n,c)=>n+Number(c.amount||0),0))};
 return {charge,tenancyId:t.id,tenant:t.tenant,floor:t.floor,month,date,pending,securityHeld,maxAmount:Math.max(0,Math.min(pending,securityHeld))};
}
function apply(store,data,{actor,now,today,approvalId,preview=false}){
 const r=store.rentals,current=context(store,data,today),amount=wf.amount(data.amount),reason=String(data.reason||'').trim();
 if(amount<=0||amount>current.maxAmount)fail('Set-off must be positive and cannot exceed the unpaid rent or available security.');
 if(reason.length<10||reason.length>2000)fail('Enter a reason between 10 and 2,000 characters.');
 let invoice=list(r.invoices).find(i=>active(i)&&!i.opening&&i.tenancyId===data.tenancyId&&i.month===data.month);
 if(!invoice){const e=current.charge;invoice={id:'RENT-'+randomUUID(),tenancyId:data.tenancyId,month:data.month,baseRent:e.baseRent,cgst:money(e.gst/2),sgst:money(e.gst/2),tds:e.tds,bankDue:e.net,dueDate:data.month+'-01',reason,createdAt:now};r.invoices.push(invoice);}
 if(amount>require('./rental-register').outstanding(r,invoice))fail('Set-off exceeds this invoice’s unpaid rent. Refresh and review the month.',409);
 const allocation={id:'RA-'+randomUUID(),tenancyId:data.tenancyId,invoiceId:invoice.id,kind:'security',amount,date:data.date,reason,approvalId,createdAt:now,createdBy:actor};r.allocations.push(allocation);
 if(!require('./rental-register').securityTimelineValid(r,data.tenancyId))fail('Security held on the set-off date is insufficient. Choose the correct date.');
 return {current,allocation,preview};
}
function request(store,data,{actor,now,today}){
 const reason=String(data.reason||'').trim(),amount=wf.amount(data.amount),next={tenancyId:String(data.tenancyId||''),month:String(data.month||''),date:String(data.date||''),amount,reason};
 const preview=apply(structuredClone(store),next,{actor,now,today,preview:true});
 const requests=store.rentals.securitySetoffRequests=store.rentals.securitySetoffRequests||[];
 if(requests.some(q=>q.status==='pending'&&q.tenancyId===next.tenancyId&&q.month===next.month))fail('A security set-off for this floor and month already awaits Owner approval.',409);
 const q={id:'SEC-SETOFF-'+randomUUID(),...next,...{tenant:preview.current.tenant,floor:preview.current.floor},before:{pending:preview.current.pending,securityHeld:preview.current.securityHeld},status:'pending',requestedBy:actor,requestedAt:now};requests.push(q);return q;
}
function decide(store,data,{actor,now,today,isOwner}){
 if(!isOwner)fail('Only the Owner can approve or reject a security set-off.',403);
 const q=list(store.rentals.securitySetoffRequests).find(q=>q.id===data.id&&q.status==='pending');
 if(!q||!['approve','reject'].includes(data.decision))fail('Choose a pending security set-off and a valid decision.',409);
 if(data.decision==='approve'){
  const c=context(store,q,today);
  if(c.pending!==q.before.pending||c.securityHeld!==q.before.securityHeld)fail('The rent or security balance changed after submission. Reject this request and submit a fresh one.',409);
  q.allocationId=apply(store,q,{actor,now,today,approvalId:q.id}).allocation.id;
 }
 q.status=data.decision==='approve'?'approved':'rejected';q.decidedBy=actor;q.decidedAt=now;q.decisionReason=String(data.reason||'').trim().slice(0,2000);return q;
}
module.exports={context,request,decide};
