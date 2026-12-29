'use strict';
// Read-only projection. Never creates invoices, receipts or balancing entries.
const wf=require('./samast-rental-workflow'),rental=require('./rental-register'),monthly=require('../public/samast-monthly-ledger');
const validMonth=m=>/^\d{4}-(0[1-9]|1[0-2])$/.test(String(m||''));
function range(from,to){
 if(!validMonth(from)||!validMonth(to)||from>to||from<'2026-08'||Number(to.slice(0,4))-Number(from.slice(0,4))>20)throw Error('Choose a valid start and end month, August 2026 onwards (maximum 20 years).');
 return {from:from+'-01',to:new Date(Date.UTC(+to.slice(0,4),+to.slice(5,7),0)).toISOString().slice(0,10)};
}
function project(store,data,{from,to,today}){
 const resolvePayment=require('./payment-source-links').create(store);
 const period=range(from,to);if(from>today.slice(0,7)||to>today.slice(0,7))throw Error('Choose months up to the current month.');
 const end=period.to<today?period.to:today,reg=store.rentals||{},items=wf.list(reg.tenancies).filter(wf.active).map(t=>({...t}));
 const identity=require('./samast-tenant-report').identity,floorKey=v=>String(v||'').toLowerCase().replace(/floor|st|nd|rd|th|\s/g,'');
 for(const h of wf.list(reg.historicalRentRegister)){
  if(items.some(t=>t.id===h.tenancyId))continue;
  const matches=items.filter(t=>identity(t.tenant)===identity(h.tenant)&&floorKey(t.floor)===floorKey(h.floor));
  if(matches.length===1){matches[0].aliases=[...(matches[0].aliases||[]),h.tenancyId];continue;}
  items.push({id:h.tenancyId,registerDetails:h.registerDetails||{},tenant:h.tenant,floor:identity(h.tenant)==='fraganote'&&h.floor==='1st'?'Upper Ground':h.floor,baseRent:h.baseRent,startMonth:h.month,startDate:h.month+'-01',endDate:range(h.month,h.month).to,status:'ended',historical:true});
 }
 const securityReg={...reg,tenancies:items.map(t=>({...t,securityOpening:t.securityOpeningDate&&t.securityOpeningDate>end?0:t.securityOpening})),deposits:wf.list(reg.deposits).filter(d=>d.date<=end),allocations:wf.list(reg.allocations).filter(d=>d.date<=end)};
 function row(t,history=false){
  const ids=[t.id,...(t.aliases||[])],party=data.parties.find(p=>p.tenancyIds.some(id=>ids.includes(id)))||{ledger:[],months:[]};
  const model=monthly.build({ledger:party.ledger.filter(e=>ids.includes(e.tenancyId))});
  const rows=model.rows.filter(m=>history||m.month>=from&&m.month<=to).map(m=>{
   const terms=rental.termsAt(t,m.month),entries=party.months.flatMap(m=>m.entries).filter(e=>ids.includes(e.tenancyId)&&e.rentMonth===m.month);
   return {...m,floor:t.floor,tenant:t.tenant,baseRent:m.charges.length?wf.money(m.charges.reduce((n,c)=>n+Number(c.baseRent??Number(c.amount)/1.08),0)):terms.baseRent||t.baseRent||0,reason:[...new Set([...entries.map(e=>e.varianceReason),...m.receipts.filter(e=>e.securityAdjusted).map(e=>'Security set-off: '+e.reason),...(m.adjustments||[]).map(a=>'Owner-approved adjustment '+a.amount+': '+a.particulars)].filter(Boolean))].join('; '),paymentEvidence:null,pendingReceipts:(data.pendingReceipts||[]).flatMap(p=>p.allocations.filter(a=>a.tenancyId===t.id&&a.month===m.month).map(a=>({...p,allocatedAmount:a.amount}))),receipts:m.receipts.map(receipt=>({...receipt,reason:entries.find(e=>e.id===receipt.reference)?.varianceReason||receipt.reason||'',paymentEvidence:resolvePayment({id:receipt.reference,account:receipt.account,proof:receipt.proof,proofs:receipt.proofs})}))};
  });
  const terms=rental.termsAt(t,to),meta=t.registerDetails||{},securityHeld=rental.depositBalance(securityReg,t.id);
  return {id:t.id,tenant:t.tenant,floor:t.floor,partyId:party.id,securityEntries:[...(Number((securityReg.tenancies.find(x=>x.id===t.id)||{}).securityOpening||0)?[{date:t.securityOpeningDate,amount:t.securityOpening,reason:'Opening security held'}]:[]),...securityReg.deposits.filter(d=>wf.active(d)&&d.tenancyId===t.id).map(d=>({date:d.date,amount:d.amount,reason:d.reason||'Security deposit / settlement',reference:d.receiptId||d.refundPaymentId||d.id})),...securityReg.allocations.filter(a=>wf.active(a)&&a.tenancyId===t.id&&a.kind==='security').map(a=>({date:a.date,amount:-a.amount,reason:a.reason||'Security adjusted against rent',reference:a.id}))],baseRent:Number(rows.find(m=>m.charges.length)?.baseRent??terms.baseRent??t.baseRent??0),securityHeld,rentStart:t.startDate||t.startMonth||'',endDate:t.endDate||'',expectedDay:Number(meta.expectedDay||t.dueDay||0),agreedBaseRent:((t.versions||[]).filter(v=>v.effectiveMonth<=to).sort((a,b)=>a.effectiveMonth.localeCompare(b.effectiveMonth)).at(-1)||t).baseRent,incrementEveryMonths:Number(terms.escalationEveryMonths||12),incrementDate:terms.escalationDate||'',incrementPercent:Number(terms.escalationPercent||0),incrementAmount:wf.money(Number(terms.baseRent||0)*Number(terms.escalationPercent||0)/100),terms:meta.terms||'',agreements:meta.agreements||[],cheques:meta.cheques||[],months:rows,totals:Object.fromEntries(['expected','received','securityAdjusted','difference'].map(k=>[k,wf.money(rows.reduce((n,m)=>n+m[k],0))]))};
 }
 const selectedMonths=[];for(let m=from;m<=to;){selectedMonths.push(m);const d=new Date(m+'-01T00:00:00Z');d.setUTCMonth(d.getUTCMonth()+1);m=d.toISOString().slice(0,7);}
 const inPeriod=t=>{if(selectedMonths.every(m=>wf.list(reg.leaseMonths).some(c=>wf.active(c)&&c.tenancyId===t.id&&c.month===m&&c.status==='unleased')))return false;const start=t.startDate||t.startMonth&&t.startMonth+'-01'||t.trackingFrom&&t.trackingFrom+'-01'||'2026-08-01';return start<=period.to&&(!t.endDate||t.endDate>=period.from)||wf.list(reg.leaseMonths).some(c=>wf.active(c)&&c.tenancyId===t.id&&c.status==='leased'&&c.month>=from&&c.month<=to)||data.parties.some(p=>p.ledger.some(e=>[t.id,...(t.aliases||[])].includes(e.tenancyId)&&e.debit>0&&e.month>=from&&e.month<=to));};
 const applicable=items.filter(inPeriod).map(t=>row(t)),historical=items.filter(t=>!inPeriod(t)&&(t.endDate&&t.endDate<period.from||data.parties.some(p=>p.ledger.some(e=>[t.id,...(t.aliases||[])].includes(e.tenancyId)&&e.debit>0&&e.month<from)))).map(t=>row(t,true));
 return {success:true,...period,asOf:end,revision:Number(reg.revision||0),rows:applicable,historical,totals:{monthlyBaseRent:wf.money(applicable.reduce((n,t)=>n+t.baseRent,0)),securityHeld:wf.money(applicable.reduce((n,t)=>n+t.securityHeld,0)),incrementAmount:wf.money(applicable.reduce((n,t)=>n+t.incrementAmount,0)),...Object.fromEntries(['expected','received','securityAdjusted','difference'].map(k=>[k,wf.money(applicable.reduce((n,t)=>n+t.totals[k],0))]))}};
}
module.exports={range,project};
