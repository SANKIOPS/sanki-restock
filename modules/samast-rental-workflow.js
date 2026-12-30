'use strict';
const {createHash,randomUUID}=require('node:crypto');
const money=n=>Math.round(Number(n)*100)/100,list=v=>Array.isArray(v)?v:Object.values(v||{}),active=r=>r&&!r.voidedAt&&!r.reversedAt&&!r.accountingExcluded&&r.active!==false;
const month=v=>/^\d{4}-(0[1-9]|1[0-2])$/.test(String(v||'')),proof=v=>/^\/api\/expenses\/photo\/[A-Za-z0-9_.-]+$/.test(String(v||''));
const fail=(message,status=400)=>{throw Object.assign(Error(message),{status});};
function amount(value){if(!['number','string'].includes(typeof value)||String(value).trim()===''||!Number.isFinite(Number(value))||Number(value)<0||Math.abs(Number(value)*100-Math.round(Number(value)*100))>.00001)fail('Enter base rent, GST and TDS as nonnegative rupees and paise.');return money(value);}
function expected(r,tenancyId,rentMonth){
 const historic=list(r.historicalRentRegister).find(t=>t.tenancyId===tenancyId&&t.month===rentMonth);const t=list(r.tenancies).find(t=>active(t)&&t.id===tenancyId)||(historic?{id:historic.tenancyId,tenant:historic.tenant,floor:historic.floor,baseRent:historic.baseRent}:null);if(!t||!month(rentMonth))fail('Choose the tenant / floor and rent month.');
 const terms=require('./rental-register').termsAt(t,rentMonth),control=list(r.leaseMonths).find(c=>active(c)&&c.tenancyId===t.id&&c.month===rentMonth),baseRent=control?Number(control.baseRent):Number(terms.baseRent||0);
 // The owner's November revision already supersedes AMTY's July 2025 increase.
 const revisedBase=t.id==='sheet-third'&&t.source?.asOf==='2026-11-24'&&t.source.increaseMonth==='Jul-25'&&t.source.increasePercent==='5%'&&terms.effectiveMonth==='2026-11'&&terms.baseRent===83790&&baseRent===terms.baseRent;
 const incrementMissing=!!(!revisedBase&&!terms.incrementConfirmed&&!terms.escalationDate&&(t.source?.increaseMonth||t.source?.increasePercent)||terms.escalationDate&&!terms.escalationPercent||terms.escalationPercent&&!terms.escalationDate),midMonth=!!(terms.escalationDate&&terms.escalationDate.slice(8)!=='01'&&terms.escalationDate.slice(0,7)<=rentMonth&&!control);
 return {tenancyId:t.id,tenant:t.tenant,floor:t.floor,month:rentMonth,baseRent:money(baseRent),gst:money(baseRent*.18),tds:money(baseRent*.10),net:money(baseRent*1.08),incrementDate:terms.escalationDate||'',incrementPercent:Number(terms.escalationPercent||0),incrementApplied:!!(terms.escalationDate&&terms.escalationDate.slice(0,7)<=rentMonth&&terms.escalationPercent),incrementMissing,midMonth,allowRoundedBank:revisedBase,unleased:control?.status==='unleased'||!historic&&(rentMonth<(t.trackingFrom||t.startMonth||'')||!!t.startDate&&rentMonth<t.startDate.slice(0,7)||!!t.endDate&&rentMonth>t.endDate.slice(0,7))};
}
function bankHash(draft,row){return createHash('sha256').update(JSON.stringify([draft.id,draft.account,row.id,row.bank])).digest('hex');}
function proposal(store,{draft,row,body,actor,now}){
 const r=require('./rental-register').state(store),e=expected(r,String(body.tenancyId||''),String(body.rentMonth||'')),baseRent=amount(body.baseRent),gst=amount(body.gstAmount),tds=amount(body.tdsAmount),net=money(baseRent+gst-tds),actual=amount(body.kind==='rent_security'?body.rentAmount:row.bank.credit);
 const receiptProof=String(body.proof||''),varianceReason=String(body.varianceReason||'').trim();
 if(!/^\/api\/expenses\/photo\/[A-Za-z0-9_.-]+\.(png|jpe?g|webp|heic)$/i.test(receiptProof))fail('Attach a screenshot of the rent payment received.');
 if(Math.abs(actual-e.net)>.005&&!varianceReason)fail('Enter the reason for rent received being less or more than expected.');
 if(varianceReason.length>2000)fail('Keep the difference reason within 2,000 characters.');
 if(baseRent<=0||net<=0)fail('Base rent and net rent must be positive.');
 // Keep the invoice at exact rates and allocate only the actual bank credit.
 const roundedBank=e.allowRoundedBank&&body.kind==='rent'&&baseRent===e.baseRent&&tds===e.tds&&actual===Math.round(e.net)&&actual!==e.net&&
   (gst===e.gst||gst===Math.round(e.gst)&&net===actual);
 const smallVariance=Math.abs(money(actual-e.net))<=5&&(roundedBank||baseRent===e.baseRent&&gst===e.gst&&tds===e.tds);
 const reasons=[];if(Math.abs(money(actual-e.net))>5)reasons.push('Rent received differs from the registered rent by more than ₹5');if(!roundedBank&&(gst!==e.gst||tds!==e.tds))reasons.push('GST / TDS differs from the registered split');if(Math.abs(baseRent-e.baseRent)>.005)reasons.push('Base rent differs from the registered rent');if(!smallVariance&&!roundedBank&&Math.abs(net-actual)>.005)reasons.push('Calculated net rent differs from the bank rent portion');if(!roundedBank&&(Math.abs(gst-money(baseRent*.18))>.01||Math.abs(tds-money(baseRent*.10))>.01))reasons.push('GST / TDS differs from 18% / 10%');if(e.incrementMissing||e.midMonth)reasons.push('Increment terms need review');if(e.unleased)reasons.push('The selected month is marked unleased');
 const data={tenancyId:e.tenancyId,rentMonth:e.month,baseRent,gst,tds,net,actual,varianceReason,receiptProof,variance:money(actual-net)},signature=createHash('sha256').update(JSON.stringify([bankHash(draft,row),body.kind,{...data,receiptProof:undefined}])).digest('hex');
 const approvals=r.rentApprovals||(r.rentApprovals=[]),approved=approvals.find(a=>a.signature===signature&&a.status==='approved');
 if(reasons.length&&!approved){
  if(body.submitForApproval!==true)return {needsApproval:true,reasons,expected:e,proposal:data};
  let request=approvals.find(a=>a.signature===signature&&a.status==='pending');
  if(!request){request={id:'RENT-APPROVAL-'+randomUUID(),signature,status:'pending',kind:body.kind,draftId:draft.id,rowId:row.id,bankSignature:bankHash(draft,row),bank:{date:row.bank.date,amount:row.bank.credit,reference:row.bank.reference||'',account:draft.account},data,reasons,expected:e,requestedBy:actor,requestedAt:now,note:String(body.note||'')};approvals.push(request);r.revision++;store.rentals=r;}
  return {approvalPending:true,request};
 }
 return {components:{...data,...(roundedBank?{enteredGst:gst,gst:e.gst,net:e.net,variance:money(actual-e.net),bankRounded:true}:{}),confirmedAt:now,confirmedBy:actor,approvalId:approved?.id||'',expectedBaseRent:e.baseRent,incrementApplied:e.incrementApplied},approval:approved};
}
function approvalCurrent(store,request){
 const draft=store.bankReconciliationDrafts?.[request.draftId],index=Number(String(request.rowId).replace('bank-','')),bank=draft?.transactions?.[index];
 if(!draft||!bank||draft.resolutions?.[request.rowId]||draft.account!==request.bank.account||bank.date!==request.bank.date||Number(bank.credit)!==Number(request.bank.amount)||(bank.reference||'')!==(request.bank.reference||''))fail('The original bank entry changed or was already recorded. Refresh the reconciliation.',409);
 const current=expected(store.rentals||{},request.data.tenancyId,request.data.rentMonth);
 for(const key of ['tenancyId','month','baseRent','gst','tds','net','unleased'])if(current[key]!==request.expected[key])fail('The registered rent changed after submission. Submit a fresh request.',409);
 return true;
}
function attach(register,receipt,components,actor,now,groupId=''){
 receipt.rentMonth=components.rentMonth;receipt.rentComponents={...components};
 let invoice=list(register.invoices).find(i=>active(i)&&!i.opening&&i.tenancyId===receipt.tenancyId&&i.month===components.rentMonth);
 if(!invoice){const e=expected(register,receipt.tenancyId,components.rentMonth);invoice={id:'RENT-'+randomUUID(),tenancyId:receipt.tenancyId,month:components.rentMonth,date:components.rentMonth+'-01',dueDate:components.rentMonth+'-01',baseRent:e.baseRent,cgst:money(e.baseRent*.09),sgst:money(e.baseRent*.09),tds:e.tds,bankDue:e.net,gross:money(e.baseRent*1.18),reason:'Rent month selected during reconciliation',createdAt:now};register.invoices.push(invoice);}
 const left=require('./rental-register').outstanding(register,invoice),applied=money(Math.min(receipt.amount,Math.max(0,left))),records=[];
 if(applied>0)records.push({collection:'allocations',value:{id:'RA-'+randomUUID(),tenancyId:receipt.tenancyId,invoiceId:invoice.id,kind:'receipt',receiptId:receipt.id,amount:applied,date:receipt.date,reason:receipt.note,createdAt:now,createdBy:actor,...(groupId?{rentalBankSplitId:groupId}:{})}});
 if(receipt.amount>applied)records.push({collection:'credits',value:{id:'CREDIT-'+randomUUID(),tenancyId:receipt.tenancyId,receiptId:receipt.id,amount:money(receipt.amount-applied),date:receipt.date,reason:receipt.note,createdAt:now,createdBy:actor,source:'confirmed_rent_components',...(groupId?{rentalBankSplitId:groupId}:{})}});
 return records;
}
function gstAllocations(store,rows,total,photo){
 if(!proof(photo)||!Array.isArray(rows)||!rows.length||rows.length>60)fail('Split the GST payment into liability, late fee or interest portions and attach its proof.');
 const mapped=rows.map(r=>{const kind=String(r.kind||'liability');if(!['liability','late_fee','interest'].includes(kind))fail('Choose GST liability, late fee or interest for every portion.');const value=amount(r.amount);if(value<=0)fail('GST allocations must be positive.');if(kind!=='liability')return {kind,amount:value};if(r.scope==='month'&&month(r.month))return {kind,scope:'month',month:r.month,amount:value};if(!list(store.rentals?.tenancies).some(t=>active(t)&&t.id===r.tenancyId)&&!list(store.rentals?.historicalRentRegister).some(t=>t.tenancyId===r.tenancyId&&t.month===r.month)||!month(r.month))fail('Choose a tenant and tax month for every GST liability portion.');return {...(r.kind!=null?{kind}:{}),tenancyId:r.tenancyId,month:r.month,amount:value};});
 if(money(mapped.reduce((n,r)=>n+r.amount,0))!==money(total))fail('GST liability, late fee and interest portions must total the original bank payment exactly.');return mapped;
}
module.exports={expected,proposal,approvalCurrent,attach,gstAllocations,amount,proof,month,active,list,money};
