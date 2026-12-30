'use strict';
const {randomUUID}=require('node:crypto');
const wf=require('./samast-rental-workflow'),{list,active,money}=wf;
const canonicalTenant=name=>{const raw=String(name||'Tenant not assigned'),key=raw.toLowerCase().replace(/[^a-z0-9]/g,'');return key.includes('lujofab')||key.includes('kkbkh26255869962kkbk0000958')?'Luj O Fab':raw;};
const identity=name=>canonicalTenant(name).toLowerCase().replace(/private|limited|\bpvt\b|\bltd\b/g,'').replace(/[^a-z0-9]/g,'').replace(/^amty$/, 'amtyglobal');
// Explain already-recorded receipts separately until their bank statement is
// finalized. These are evidence metadata, never another ledger credit or profit.
function pendingRentalReceipts(store,end){
 const result=[],rowTotals=new Map(),r=store.rentals||{},management=require('./samast-receipt-management');
 for(const receipt of list(store.receipts)){
  const evidence=receipt.bankReconciliationEvidence||{},draftId=receipt.bankReconciliationDraft||receipt.reconciliationDraft||evidence.draftId,draft=store.bankReconciliationDrafts?.[draftId],rowId=evidence.rowId||receipt.bankRowId,index=/^bank-\d+$/.test(rowId||'')?Number(rowId.slice(5)):-1,bank=draft?.transactions?.[index],decision=draft?.resolutions?.[rowId];
  if(!active(receipt)||receipt.historicalOpening||!/^\d{4}-\d{2}-\d{2}$/.test(receipt.date||'')||receipt.date>end||!['rental_income','rental_security'].includes(receipt.receiptType)||!['SAMAST','PERSONAL'].includes(receipt.reportingNature||receipt.nature)||draft?.summary?.validated!==true||!bank||Number(bank.debit||0)>0||bank.date!==receipt.date||draft.account!==receipt.account||Number(receipt.amount)<=0||money(receipt.amount)>money(bank.credit||0)||![decision?.appId,decision?.receiptId,...list(decision?.appIds)].includes(receipt.id))continue;
  const portions=management.portions(store,receipt,end),allocations=[];
  for(const part of portions.rows){const original=list(r.tenancies).find(t=>t.id===part.tenancyId),tenancy=list(r.tenancies).find(t=>active(t)&&t.id===(original?.mergedInto||part.tenancyId));if(!tenancy||!wf.month(part.month)||part.amount<=0)continue;allocations.push({tenancyId:tenancy.id,partyId:identity(tenancy.tenant),tenant:canonicalTenant(tenancy.tenant),floor:tenancy.floor||'',month:part.month,amount:money(part.amount)});}
  if(money(portions.used)>money(receipt.amount))continue;
  const rowKey=draftId+'|'+rowId;rowTotals.set(rowKey,money((rowTotals.get(rowKey)||0)+Number(receipt.amount)));
  result.push({_rowKey:rowKey,_bankCredit:money(bank.credit),id:receipt.id,date:receipt.date,amount:money(receipt.amount),account:receipt.account,draftId,rowId,reference:evidence.reference||bank.reference||'',particulars:receipt.particulars||receipt.note||'',allocations,security:portions.security,advance:portions.advance,unassigned:money(receipt.amount-portions.used)});
 }
 return result.filter(receipt=>rowTotals.get(receipt._rowKey)<=receipt._bankCredit).map(({_rowKey,_bankCredit,...receipt})=>receipt);
}
function build(store,{from,to,scope='selected',today}){
 const r=store.rentals||{},start=scope==='all'?'2026-08-01':from,end=scope==='all'?today:to;
 const taxSources=require('./samast-gst-payments').sources(store,end);
 const history=require('./samast-profit').build(store,{from:'2026-08-01',to:end,receipts:list(store.receipts).filter(x=>require('./samast-receipt-management').eligible(store,x)),costs:[],salary:{},includeCarry:false,gstPaymentRows:taxSources});
 const rentCharges=history.entries.filter(row=>row.profitKind==='rent_due');
 // Tax-month status includes later recorded payments; cash/report dates stay unchanged.
 const currentTax=end<today?require('./samast-profit').build(store,{from:'2026-08-01',to:today,receipts:list(store.receipts).filter(x=>require('./samast-receipt-management').eligible(store,x)),costs:[],salary:{},includeCarry:false,gstPaymentRows:require('./samast-gst-payments').sources(store,today)}).gstLedger:history.gstLedger;
 const taxMonths=currentTax.months.filter(row=>row.month>=start.slice(0,7)&&row.month<=end.slice(0,7));
 const gstLedger={...history.gstLedger,months:history.gstLedger.months.filter(row=>row.month>=start.slice(0,7))};
 const gstCurrentLedger={...currentTax,paymentAsOf:today,months:taxMonths,closing:taxMonths.at(-1)?.closing||0};
 const tenancies=list(r.tenancies).filter(active),parties=new Map(),months=new Map();
 function party(tenant,tenancyId,gstin){const t=tenancies.find(t=>t.id===tenancyId),name=canonicalTenant(t?.tenant||tenant||'Tenant not assigned'),key=identity(name),p=parties.get(key)||{id:key,tenant:name,tenancyIds:[],months:[],baseRent:0,gstReceived:0,gstPaid:0,gstLateFee:0,gstInterest:0,tdsAmount:0,netRent:0,bankReceived:0,excessReceipt:0,expectedNet:0};if(tenancyId&&!p.tenancyIds.includes(tenancyId))p.tenancyIds.push(tenancyId);parties.set(key,p);return p;}
 function bucket(p,m){const key=p.id+'|'+m;let row=months.get(key);if(!row){row={partyId:p.id,tenant:p.tenant,month:m,baseRent:0,gstReceived:0,gstPaid:0,gstLateFee:0,gstInterest:0,tdsAmount:0,netRent:0,bankReceived:0,excessReceipt:0,securityApplied:0,expectedNet:0,expectedBase:0,expectedGst:0,expectedTds:0,allReceived:0,entries:[],gstPayments:[],tdsProofs:[],floors:[],charges:[]};months.set(key,row);}return row;}
 const relevantMonth=m=>m>=start.slice(0,7)&&m<=end.slice(0,7);
 for(const due of rentCharges){
  const p=party(due.tenant,due.tenancyId),b=bucket(p,due.date.slice(0,7));b.charges.push({tenancyId:due.tenancyId,floor:due.floor,baseRent:due.baseDue,gst:due.gstExpected,tds:due.tdsExpected,netRent:due.desiredNet});b.expectedNet=money(b.expectedNet+due.desiredNet);b.expectedBase=money(b.expectedBase+due.baseDue);b.expectedGst=money(b.expectedGst+due.gstExpected);b.expectedTds=money(b.expectedTds+due.tdsExpected);if(due.floor&&!b.floors.includes(due.floor))b.floors.push(due.floor);
 }
 for(const entry of history.entries.filter(e=>e.profitKind==='rent'||e.profitKind==='rent_unassigned')){
  const p=party(entry.tenant||entry.payer,entry.tenancyId),m=entry.rentMonth||entry.date.slice(0,7),b=bucket(p,m);b.allReceived=money(b.allReceived+(entry.netSettled??entry.received));
  if(entry.date<start||entry.date>end)continue;
  const row={id:entry.sourceReceiptId||entry.id,date:entry.date,rentMonth:m,tenancyId:entry.tenancyId,tenant:p.tenant,floor:entry.floor||'',particulars:entry.appReceipt?.particulars||entry.description||'',reference:entry.bankReference||entry.reference||entry.id,baseRent:entry.baseRent||0,gstReceived:entry.gst||0,gstPaid:0,tdsAmount:entry.tds||0,netRent:money((entry.baseRent||0)+(entry.gst||0)-(entry.tds||0)),bankReceived:entry.received||0,excessReceipt:entry.excessRentReceipt||0,securityApplied:entry.securityApplied||0,proof:entry.proof||'',proofs:entry.proofs||[],account:entry.account||'',bankDescription:entry.bankDescription||'',approvalId:entry.approvalId||'',unassigned:entry.profitKind==='rent_unassigned',historicalRegister:!!entry.historicalRegister,agreedBaseRent:entry.agreedBaseRent,agreedGst:entry.agreedGst,agreedTds:entry.agreedTds,agreedNetRent:entry.agreedNetRent,agreedBalance:entry.agreedBalance,varianceReason:list(store.receipts).find(r=>r.id===(entry.sourceReceiptId||entry.id))?.rentComponents?.varianceReason||''};
  b.entries.push(row);for(const key of ['baseRent','gstReceived','tdsAmount','netRent','bankReceived','excessReceipt','securityApplied'])b[key]=money(b[key]+row[key]);if(row.floor&&!b.floors.includes(row.floor))b.floors.push(row.floor);
 }
 const unallocatedGst=[],gstExpenses=[];
 for(const payment of taxSources){
  if(payment.date<start)continue;
  if(!payment.allocations.length){if(!payment.monthAssigned)unallocatedGst.push(payment);continue;}
  for(const a of payment.allocations){
   const kind=a.kind||'liability',portion={...payment,kind,amount:Number(a.amount)};
   if(kind==='late_fee'||kind==='interest'){gstExpenses.push(portion);continue;}
   const t=tenancies.find(t=>t.id===a.tenancyId)||list(r.historicalRentRegister).find(t=>t.tenancyId===a.tenancyId);
   if(!t)continue;
   const p=party(t.tenant,t.tenancyId||t.id),b=bucket(p,a.month);
   b.gstPaid=money(b.gstPaid+portion.amount);b.gstPayments.push({...portion,tenancyId:t.tenancyId||t.id});
  }
 }
 const primaryTds=list(r.tdsEvidence).filter(t=>active(t)&&wf.proof(t.proof)&&(!t.status||['verified','approved'].includes(t.status))),primaryMonths=new Set(primaryTds.map(t=>t.tenancyId+'|'+t.month)),seenTds=new Set();
 for(const evidence of [...primaryTds,...list(r.taxLedger).filter(t=>active(t)&&t.tax==='tds'&&t.kind==='receipt'&&!primaryMonths.has(t.tenancyId+'|'+t.month))]){
  const evidenceKey=evidence.tenancyId+'|'+evidence.month+'|'+evidence.proof;if(seenTds.has(evidenceKey))continue;seenTds.add(evidenceKey);
  if(evidence.date&&evidence.date>today)continue;const t=tenancies.find(t=>t.id===evidence.tenancyId)||list(r.historicalRentRegister).find(t=>t.tenancyId===evidence.tenancyId&&t.month===evidence.month);if(!t||!wf.month(evidence.month))continue;const b=bucket(party(t.tenant,t.tenancyId||t.id),evidence.month);if(wf.proof(evidence.proof))b.tdsProofs.push({...evidence,amount:Number(evidence.amount??b.tdsAmount??0)});
 }
 // Approved non-cash adjustments change rent due, never the actual bank receipt.
 const rentAdjustments=list(r.rentAmountAdjustments).filter(a=>active(a)&&a.status==='approved'&&wf.month(a.month)&&a.month<=end.slice(0,7));
 for(const a of rentAdjustments){const t=tenancies.find(t=>t.id===a.tenancyId);if(!t)continue;const b=bucket(party(t.tenant,t.id),a.month);b.originalExpectedNet??=b.expectedNet;b.rentAdjustment=money((b.rentAdjustment||0)+Number(a.amount));b.expectedNet=money(b.expectedNet+Number(a.amount));b.adjustmentReason=[b.adjustmentReason,a.reason].filter(Boolean).join('; ');}
 for(const b of months.values()){
  if(!relevantMonth(b.month)&&!b.entries.length&&!b.gstPayments.length)continue;
  b.tdsVerified=money(b.tdsProofs.reduce((n,t)=>n+Number(t.amount||0),0));b.tdsStatus=b.tdsAmount===0&&b.expectedTds===0?'Not applicable':b.tdsVerified>=Math.max(b.tdsAmount,b.expectedTds)&&b.tdsVerified>0?'Verified':b.tdsVerified>0?'Partly verified':'Missing proof';b.rentStatus=b.entries.some(e=>e.unassigned||!e.tenancyId)?'Needs allocation':b.expectedNet===0&&b.allReceived>0?'Excess / advance':b.allReceived>=b.expectedNet&&b.allReceived>0?'Complete':b.allReceived>0?'Partial':'Unpaid';b.rentDifference=money(b.expectedNet-b.allReceived);b.gstDifference=money(b.expectedGst-b.gstReceived);b.tdsDifference=money(Math.max(b.tdsAmount,b.expectedTds)-b.tdsVerified);b.entries.sort((a,b)=>b.date.localeCompare(a.date));const p=parties.get(b.partyId);p.months.push(b);for(const key of ['baseRent','gstReceived','gstPaid','gstLateFee','gstInterest','tdsAmount','netRent','bankReceived','excessReceipt'])p[key]=money(p[key]+b[key]);if(relevantMonth(b.month))p.expectedNet=money(p.expectedNet+b.expectedNet);
 }
 const selected=[...parties.values()].filter(p=>p.months.length);for(const p of selected){p.months.sort((a,b)=>b.month.localeCompare(a.month));p.cashMonths=[];for(let m=start.slice(0,7);m<=end.slice(0,7);){const due=p.months.find(x=>x.month===m),rows=p.months.flatMap(x=>x.entries).filter(e=>e.date.startsWith(m)),received=money(rows.reduce((n,e)=>n+e.bankReceived,0)),gstReceived=money(rows.reduce((n,e)=>n+e.gstReceived,0));p.cashMonths.push({month:m,expectedNet:due?.expectedNet||0,bankReceived:received,expectedGst:due?.expectedGst||0,gstReceived,rentDifference:money((due?.expectedNet||0)-received),gstDifference:money((due?.expectedGst||0)-gstReceived)});const date=new Date(m+'-01T00:00:00Z');date.setUTCMonth(date.getUTCMonth()+1);m=date.toISOString().slice(0,7);}p.cashDifference=money(p.expectedNet-p.bankReceived);p.gstDifference=money(p.months.filter(m=>relevantMonth(m.month)).reduce((n,m)=>n+m.expectedGst,0)-p.gstReceived);p.tdsDifference=money(p.months.reduce((n,m)=>n+m.tdsDifference,0));}
 const register=tenancies.map(t=>{const terms=require('./rental-register').termsAt(t,end.slice(0,7));return {id:t.id,tenant:canonicalTenant(t.tenant),floor:t.floor,property:t.property||'',baseRent:terms.baseRent,agreedBaseRent:((t.versions||[]).filter(v=>v.effectiveMonth<=end.slice(0,7)).sort((a,b)=>a.effectiveMonth.localeCompare(b.effectiveMonth)).at(-1)||t).baseRent,securityHeld:require('./rental-register').depositBalance(r,t.id),rentStart:t.startDate||t.startMonth,incrementDate:terms.escalationDate||'',incrementPercent:terms.escalationPercent||0,incrementEveryMonths:terms.escalationEveryMonths||0,sourceIncrement:t.source?.increaseMonth||'',sourceIncrementPercent:t.source?.increasePercent||'',endDate:t.endDate||'',partyId:identity(t.tenant)};});
 // A running ledger credits the original receipt once, including unused advances.
 // Invoice/credit applications are allocation metadata, never additional money.
 const catalog=require('./samast-receipt-management').catalog(store).filter(x=>x.date<=end);
 const ledgerEvents=[];
 for(const e of history.entries.filter(e=>e.profitKind==='rent_due'))ledgerEvents.push({partyId:identity(e.tenant),tenancyId:e.tenancyId,date:e.date,month:e.date.slice(0,7),reference:e.reference||e.id,particulars:e.description,floor:e.floor,debit:e.desiredNet,credit:0,type:'Rent charged',baseRent:e.baseDue,gst:e.gstExpected,tds:e.tdsExpected});
 for(const receipt of catalog){
  const parts=receipt.parts.length?receipt.parts:receipt.tenancyId&&receipt.security===0?[{kind:'advance',tenancyId:receipt.tenancyId,amount:receipt.amount}]:[];
  const grouped=new Map();for(const part of parts.filter(p=>p.kind!=='security'))grouped.set(part.tenancyId,money((grouped.get(part.tenancyId)||0)+part.amount));
  for(const [id,credit]of grouped){
   const original=list(r.tenancies).find(t=>t.id===id),t=tenancies.find(t=>t.id===(original?.mergedInto||id));if(!t||credit<=0)continue;
   const p=party(t.tenant,id),tenantParts=parts.filter(part=>part.tenancyId===id);
   const allocations=tenantParts.filter(part=>part.kind==='rent').map(({month,amount})=>({month,amount}));
   const excessRentMonth=tenantParts.find(part=>part.kind==='advance'&&part.month)?.month;
   ledgerEvents.push({partyId:p.id,tenancyId:id,date:receipt.date,reference:receipt.id,particulars:receipt.description||receipt.payer,floor:history.entries.find(e=>e.profitKind==='rent_due'&&e.tenancyId===id&&e.date.startsWith(receipt.date.slice(0,7)))?.floor||t.floor,debit:0,credit,type:'Receipt',allocations,excessRentMonth,account:receipt.account,varianceReason:list(store.receipts).find(r=>r.id===receipt.id)?.rentComponents?.varianceReason||'',proofs:list(store.receipts).find(r=>r.id===receipt.id)?.proofs||[],proof:list(store.receipts).find(r=>r.id===receipt.id)?.proof||'',bankReference:list(store.receipts).find(r=>r.id===receipt.id)?.bankReconciliationEvidence?.reference||''});
  }
 }
 // Historical opening collections and security rent adjustments have no new bank entry.
 for(const e of history.entries.filter(e=>e.profitKind==='rent'&&(e.historicalRegister||e.securityApplied)&&!catalog.some(r=>r.id===(e.sourceReceiptId||e.id)))){const p=party(e.tenant,e.tenancyId);ledgerEvents.push({partyId:p.id,tenancyId:e.tenancyId,date:e.date,reference:e.reference||e.id,particulars:e.description,floor:e.floor,debit:0,credit:e.securityApplied||e.received||0,allocations:[{month:e.rentMonth||e.date.slice(0,7),amount:e.securityApplied||e.received||0}],type:e.securityApplied?'Security adjusted':'Historical receipt'});}
 for(const a of rentAdjustments){const t=tenancies.find(t=>t.id===a.tenancyId);if(!t)continue;ledgerEvents.push({partyId:identity(t.tenant),tenancyId:t.id,date:a.month+'-01',month:a.month,reference:a.id,sourceReceiptId:a.sourceReceiptId,particulars:a.reason,floor:t.floor,debit:Math.max(0,Number(a.amount)),credit:Math.max(0,-Number(a.amount)),adjustmentAmount:Number(a.amount),allocations:Number(a.amount)<0?[{month:a.month,amount:-Number(a.amount)}]:[],type:'Rent adjustment',approvalId:a.approvalId});}
 for(const p of parties.values()){
  const events=ledgerEvents.filter(e=>e.partyId===p.id).sort((a,b)=>a.date.localeCompare(b.date)||(a.debit?0:1)-(b.debit?0:1)||a.reference.localeCompare(b.reference));let balance=0,opening=0;
  p.ledger=events.map(e=>{balance=money(balance+e.debit-e.credit);if(e.date<start)opening=balance;return {...e,balance};});p.openingBalance=opening;p.outstandingBalance=balance;p.ledgerReceipts=money(events.filter(e=>e.date>=start&&e.type!=='Rent adjustment').reduce((n,e)=>n+e.credit,0));
  const allocated=new Map();let available=0;for(const e of events.filter(e=>e.credit)){const parts=e.allocations||[];let used=0;for(const part of parts){allocated.set(part.month,money((allocated.get(part.month)||0)+part.amount));used+=part.amount;}available=money(available+Math.max(0,e.credit-used));}
  const monthCharges=new Map();for(const e of events.filter(e=>e.debit))monthCharges.set(e.month,money((monthCharges.get(e.month)||0)+e.debit));for(const [m,value]of allocated)available=money(available+Math.max(0,value-(monthCharges.get(m)||0)));
  const remainingByMonth=new Map();for(const [m,due]of [...monthCharges].sort(([a],[b])=>a.localeCompare(b))){const remaining=Math.max(0,money(due-(allocated.get(m)||0))),covered=Math.min(remaining,available);available=money(available-covered);remainingByMonth.set(m,money(remaining-covered));}for(const m of p.months){m.ledgerDue=remainingByMonth.get(m.month)||0;m.ledgerStatus=m.expectedNet===0?'No charge':m.ledgerDue<=.01?'Complete':m.ledgerDue<m.expectedNet?'Partial':'Unpaid';}
  p.chargedBase=money(p.months.filter(m=>relevantMonth(m.month)).reduce((n,m)=>n+m.expectedBase,0));p.chargedGst=money(p.months.filter(m=>relevantMonth(m.month)).reduce((n,m)=>n+m.expectedGst,0));p.chargedTds=money(p.months.filter(m=>relevantMonth(m.month)).reduce((n,m)=>n+m.expectedTds,0));
 }
 for(const p of parties.values())if(!selected.includes(p)&&p.ledger?.length&&(p.outstandingBalance||p.ledgerReceipts))selected.push(p);
 const unassignedReceipts=catalog.filter(r=>r.unassigned>0||r.advance>0||!r.tenancyId&&r.rent===0&&r.security===0);
 const totals=Object.fromEntries(['baseRent','gstReceived','gstPaid','gstLateFee','gstInterest','tdsAmount','netRent','bankReceived','excessReceipt'].map(key=>[key,money(selected.reduce((n,p)=>n+p[key],0))]));
 totals.gstLateFee=money(gstExpenses.filter(x=>x.kind==='late_fee').reduce((n,x)=>n+x.amount,0));totals.gstInterest=money(gstExpenses.filter(x=>x.kind==='interest').reduce((n,x)=>n+x.amount,0));
 const pendingReceipts=pendingRentalReceipts(store,end);
 for(const p of selected)for(const m of p.months)m.pendingReceipts=pendingReceipts.flatMap(receipt=>receipt.allocations.filter(a=>a.partyId===p.id&&a.month===m.month).map(a=>({...receipt,allocatedAmount:a.amount,floor:a.floor})));
 const result={success:true,from:start,to:end,scope,revision:Number(r.revision||0),register,unassignedReceipts,pendingReceipts,parties:selected.sort((a,b)=>a.tenant.localeCompare(b.tenant)),totals,unallocatedGst,gstPayments:taxSources,gstExpenses,gstLedger,gstCurrentLedger,attentionFixes:list(store.attentionFixNotes),attentionSourceRequests:list(store.reconciliationEntryCorrections).filter(q=>q.status==='pending'&&q.target?.nature==='SAMAST'&&/7883/.test(q.target.account||'')).map(q=>({id:q.id,status:q.status,source:q.target.source,requestedBy:q.requestedBy})),securitySetoffs:list(r.securitySetoffRequests),approvals:list(r.rentApprovals).filter(a=>a.status==='pending'||a.status==='approved'&&store.bankReconciliationDrafts?.[a.draftId]&&!list(store.receipts).some(receipt=>receipt.rentComponents?.approvalId===a.id))};result.taxView=require('./vardhan-tax-view').build(store,result);return require('./payment-source-links').enrich(store,result);
}
function register(router,{loadStore,saveStore,isOwner,audit,clock=()=>new Date()}){
 const validDate=v=>/^\d{4}-\d{2}-\d{2}$/.test(String(v||''))&&Number.isFinite(Date.parse(v+'T00:00:00Z'))&&new Date(v+'T00:00:00Z').toISOString().slice(0,10)===v;
 const access=req=>isOwner(req)||String(req.user?.username||'').toLowerCase()==='prashant',today=()=>require('./rental-register').indiaDate(clock()),reply=(res,error)=>res.status(error.status||400).json({success:false,error:error.message});
 require('./attention-fix-notes').register(router,{loadStore,saveStore,isOwner,audit,clock,access});
 require('./vardhan-profit-estimates').register(router,{loadStore,saveStore,isOwner,audit,clock,access});
 router.get('/api/expenses/rentals/tenant-report',(req,res)=>{if(!access(req))return res.status(403).json({success:false,error:'Owner or Prashant only.'});try{const from=String(req.query.from||'2026-08-01'),to=String(req.query.to||today());if(!validDate(from)||!validDate(to)||from<'2026-08-01'||from>to||to>today())throw Error('Choose valid report dates.');res.json({...build(loadStore(),{from,to,today:today(),scope:req.query.scope==='all'?'all':'selected'}),canApprove:isOwner(req)});}catch(e){reply(res,e);}});
 router.get('/api/expenses/rentals/register-report',(req,res)=>{if(!access(req))return res.status(403).json({success:false,error:'Owner or Prashant only.'});try{const s=structuredClone(loadStore()),date=today(),from=String(req.query.from||date.slice(0,7)),to=String(req.query.to||from),data=build(s,{from:'2026-08-01',to:date,today:date,scope:'all'});res.json({...require('./vardhan-register-view').project(s,data,{from,to,today:date}),canApprove:isOwner(req)});}catch(e){reply(res,e);}});
 router.get('/api/expenses/rentals/expected',(req,res)=>{if(!access(req))return res.status(403).json({success:false,error:'Owner or Prashant only.'});try{res.json({success:true,...wf.expected(loadStore().rentals||{},req.query.tenancyId,req.query.month)});}catch(e){reply(res,e);}});
 router.get('/api/expenses/rentals/security-setoff-context',(req,res)=>{if(!access(req))return res.status(403).json({success:false,error:'Owner or Prashant only.'});try{res.json({success:true,...require('./security-rent-setoff').context(loadStore(),req.query,today())});}catch(e){reply(res,e);}});
 router.post('/api/expenses/rentals/workflow',(req,res)=>{
  if(!access(req))return res.status(403).json({success:false,error:'Owner or Prashant only.'});
  try{const s=structuredClone(loadStore()),r=require('./rental-register').state(s),b=req.body||{},now=clock().toISOString(),actor=req.user.username;if(!Number.isSafeInteger(b.revision)||b.revision!==r.revision)throw Object.assign(Error('The register changed. Refresh and try again.'),{status:409});
   if(b.action==='approval'){
    if(!isOwner(req))throw Object.assign(Error('Only the Owner can approve custom rent.'),{status:403});const request=list(r.rentApprovals).find(a=>a.id===b.id&&a.status==='pending');if(!request||!['approve','reject'].includes(b.decision)||String(b.reason||'').trim().length<5)throw Error('Choose a pending request, decision and reason.');const draft=s.bankReconciliationDrafts?.[request.draftId],bank=draft?.transactions?.[Number(String(request.rowId).replace('bank-',''))];if(!draft||!bank||draft.resolutions?.[request.rowId])throw Error('This bank row is no longer available for this approval.');if(b.decision==='approve')wf.approvalCurrent(s,request);request.status=b.decision==='approve'?'approved':'rejected';request.decidedBy=actor;request.decidedAt=now;request.decisionReason=b.reason;
   }else if(b.action==='gst_opening'){
    if(!isOwner(req))throw Object.assign(Error('Only the Owner can set the GST opening balance.'),{status:403});
    const reason=String(b.reason||'').trim(),proof=String(b.proof||''),amount=wf.amount(b.amount);
    if(!['credit','payable'].includes(b.direction)||reason.length<5||proof&&!wf.proof(proof))throw Error('Choose credit or payable, enter an amount and add the opening balance reference.');
    if(today()<require('./samast-gst-ledger').firstMonth+'-01')throw Error('The GST ledger has not started yet.');
    const previous=r.gstOpeningBalance;
    if(previous){r.gstOpeningHistory=list(r.gstOpeningHistory);r.gstOpeningHistory.push({...previous,replacedAt:now,replacedBy:actor});}
    r.gstOpeningBalance={amount,direction:b.direction,reason,proof,updatedAt:now,updatedBy:actor};
   }else if(b.action==='gst_allocate'){
    const source=require('./samast-gst-payments').sources(s,today()).find(p=>p.id===b.sourceId);if(!source)throw Error('Choose an existing finalized GST payment.');
    const allocations=wf.gstAllocations(s,b.allocations,source.amount,b.proof);
    r.gstAllocations=r.gstAllocations||[];const old=r.gstAllocations.find(x=>x.sourceId===source.id);if(old){r.gstAllocationHistory=r.gstAllocationHistory||[];r.gstAllocationHistory.push({...old,replacedAt:now,replacedBy:actor});Object.assign(old,{allocations,proof:b.proof,updatedAt:now,updatedBy:actor});}else r.gstAllocations.push({sourceId:source.id,allocations,proof:b.proof,createdAt:now,createdBy:actor});
   }else if(b.action==='tds_proof'){
    require('./tds-evidence-approval').submit(r,b,{actor,now,today:today()});
   }else if(b.action==='tds_decision'){
    require('./tds-evidence-approval').decide(r,b,{actor,now,isOwner:isOwner(req)});
   }else if(b.action==='register_details'){
    const t=r.tenancies.find(t=>active(t)&&t.id===b.tenancyId)||list(r.historicalRentRegister).find(t=>t.tenancyId===b.tenancyId);if(!t)throw Error('Choose an existing tenant / floor.');
    const before=structuredClone(t.registerDetails||{}),details={...before};
    if(b.terms!==undefined||b.agreements!==undefined||b.expectedDay!==undefined){if(!isOwner(req))throw Object.assign(Error('Only the Owner can edit terms and agreements.'),{status:403});if(b.expectedDay!==undefined){const day=Number(b.expectedDay);if(!Number.isInteger(day)||day<1||day>31)throw Error('Expected receipt day must be between 1 and 31.');details.expectedDay=day;}if(b.terms!==undefined){if(typeof b.terms!=='string'||b.terms.length>10000)throw Error('Terms must be text up to 10,000 characters.');details.terms=b.terms.trim();}if(b.agreements!==undefined){if(!Array.isArray(b.agreements)||b.agreements.length>30||b.agreements.some(a=>!wf.proof(a.url)||!a.url.toLowerCase().endsWith('.pdf')||typeof a.name!=='string'||a.name.length>180))throw Error('Upload valid PDF agreements.');details.agreements=b.agreements.map(a=>({url:a.url,name:a.name}));}}
    if(b.cheque){const c=b.cheque;if(!wf.month(c.from)||!wf.month(c.to)||c.from>c.to||typeof c.reference!=='string'||!c.reference.trim()||c.reference.length>200)throw Error('Enter cheque months and cheque reference.');const amount=wf.amount(c.amount);if(amount<=0)throw Error('Enter the total cheque amount held for this period.');details.cheques=[...(before.cheques||[]),{id:randomUUID(),from:c.from,to:c.to,amount,reference:c.reference.trim(),recordedAt:now,recordedBy:actor}];}
    t.registerDetails=details;t.registerDetailsHistory=[...(t.registerDetailsHistory||[]),{at:now,by:actor,before,after:structuredClone(details)}];
   }else if(b.action==='rent_terms'){
    if(!isOwner(req))throw Object.assign(Error('Only the Owner can change registered rent terms; use reconciliation approval for an exception.'),{status:403});const t=r.tenancies.find(t=>active(t)&&t.id===b.tenancyId);if(!t||!wf.month(b.effectiveMonth)||!/^\d{4}-\d{2}-\d{2}$/.test(b.incrementDate||'')&&b.incrementDate)throw Error('Choose valid tenancy and increment dates.');const baseRent=wf.amount(b.baseRent),percent=Number(b.incrementPercent||0),every=Number(b.incrementEveryMonths||12);if(baseRent<=0||!Number.isFinite(percent)||percent<0||percent>100||!Number.isInteger(every)||every<1||every>120||!!percent!==!!b.incrementDate||String(b.reason||'').trim().length<5)throw Error('Enter agreed rent, increment date/percentage and a reason.');t.versions=t.versions||[];t.termsHistory=t.termsHistory||[];t.termsHistory.push({at:now,by:actor,reason:b.reason,before:{baseRent:t.baseRent,versions:structuredClone(t.versions)}});const previous=require('./rental-register').termsAt(t,b.effectiveMonth);t.versions=t.versions.filter(v=>v.effectiveMonth!==b.effectiveMonth);t.versions.push({...previous,effectiveMonth:b.effectiveMonth,baseRent,netRent:money(baseRent*1.08),escalationDate:b.incrementDate||'',escalationPercent:percent,escalationEveryMonths:every,incrementConfirmed:true,cgst:9,sgst:9,tds:10});
   }else if(b.action==='security_adjust'){
    require('./security-rent-setoff').request(s,b,{actor,now,today:today()});
   }else if(b.action==='security_setoff_decision'){
    require('./security-rent-setoff').decide(s,b,{actor,now,today:today(),isOwner:isOwner(req)});
   }else if(b.action==='security_deduction'){
    const t=r.tenancies.find(t=>active(t)&&t.id===b.tenancyId),amount=wf.amount(b.amount),date=String(b.date||''),reason=String(b.reason||'').trim(),proof=b.proof||'';if(!t||amount<=0||!validDate(date)||date>today()||reason.length<5||proof&&!wf.proof(proof))throw Error('Choose the tenancy, actual deduction date, amount, reason and valid proof if attached.');r.deposits.push({id:'SEC-'+randomUUID(),tenancyId:t.id,amount:-amount,date,reason,securityMovement:'deduction',proof,createdBy:actor,createdAt:now});if(!require('./rental-register').securityTimelineValid(r,t.id))throw Error('Deduction exceeds the security held on its actual date.');
   }else if(b.action==='security_refund_link'){
    const t=r.tenancies.find(t=>active(t)&&t.id===b.tenancyId),e=s.expenses?.[b.expenseId],p=list(e?.payments).find(p=>p.id===b.paymentId&&active(p)&&!s.bankReconciliationDrafts?.[p.bankReconciliationDraft]),amount=wf.amount(b.amount);if(!t||e?.securityRefund?.tenancyId!==t.id||!p||!active(e)||String(b.reason||'').trim().length<5||amount<=0)throw Error('Choose an existing finalized security-refund bank payment and a reason.');const used=list(r.deposits).filter(d=>active(d)&&d.refundPaymentId===e.id+'/'+p.id).reduce((n,d)=>n-Math.min(0,d.amount),0);if(amount>money(p.amount-used))throw Error('This payment is already linked or the amount exceeds its unused balance.');r.deposits.push({id:'SEC-'+randomUUID(),tenancyId:t.id,amount:-amount,date:p.date,reason:b.reason,refundPaymentId:e.id+'/'+p.id,account:p.account||e.account,proof:p.proof||e.billPhoto||'',createdBy:actor,createdAt:now});if(!require('./rental-register').securityTimelineValid(r,t.id))throw Error('Refund exceeds the security held on its actual payment date.');
   }else throw Error('Unknown rental workflow action.');
   r.revision++;r.activity.push({at:now,by:actor,action:b.action,tenancyId:b.tenancyId||'',detail:b.reason||b.reference||b.action});s.rentals=r;audit(s,req,'SAMAST_'+b.action.toUpperCase(),'rental',b.tenancyId||b.id||'register',{after:b});saveStore(s);res.json({success:true,revision:r.revision});
  }catch(e){reply(res,e);}
 });
 router.get('/api/expenses/rentals/security-payments',(req,res)=>{if(!access(req))return res.status(403).json({success:false,error:'Owner or Prashant only.'});const s=loadStore();res.json({success:true,payments:list(s.expenses).filter(e=>active(e)&&e.securityRefund).flatMap(e=>list(e.payments).filter(p=>active(p)&&!s.bankReconciliationDrafts?.[p.bankReconciliationDraft]).map(p=>({expenseId:e.id,paymentId:p.id,date:p.date,amount:p.amount,account:p.account||e.account,proof:p.proof||e.billPhoto||'',tenant:e.securityRefund.tenancyId}))) });});
}
module.exports={build,register,identity,canonicalTenant,pendingRentalReceipts};
