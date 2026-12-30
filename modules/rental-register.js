'use strict';
const {randomUUID}=require('node:crypto');
const money=n=>Math.round(Number(n)*100)/100, positive=n=>Number.isFinite(n)&&n>0;
const validMonth=m=>/^\d{4}-(0[1-9]|1[0-2])$/.test(String(m));
const validDate=d=>/^\d{4}-\d{2}-\d{2}$/.test(String(d))&&!Number.isNaN(Date.parse(d))&&new Date(d).toISOString().slice(0,10)===d;
const indiaDate=(now=new Date())=>new Date(now.getTime()+19800000).toISOString().slice(0,10);
const daysInMonth=m=>new Date(Date.UTC(+m.slice(0,4),+m.slice(5,7),0)).getUTCDate();
const nextMonth=m=>new Date(Date.UTC(+m.slice(0,4),+m.slice(5,7),1)).toISOString().slice(0,7);
const daysBetween=(a,b)=>Math.round((Date.parse(b)-Date.parse(a))/86400000);
const active=rows=>(rows||[]).filter(x=>!x.reversedAt&&!x.voidedAt), sum=rows=>money(rows.reduce((n,x)=>n+Number(x.amount||0),0)), id=p=>p+'-'+randomUUID();
const fields=['baseRent','dueDay','cgst','sgst','tds','escalationDate','escalationPercent','escalationEveryMonths','netRent'];
const rentalSource=require('./rental-source.json');
const previousTerms={
 'sheet-top':{floor:'Top Floor',baseRent:58000,netRent:62640},
 'sheet-third':{floor:'3rd Floor',baseRent:76000,netRent:82080},
 'sheet-second':{floor:'2nd Floor',baseRent:81000,netRent:87480},
 'sheet-first':{floor:'1st Floor',baseRent:85000,netRent:91800},
 'sheet-upper-ground':{floor:'Upper Ground',baseRent:106500,netRent:115020},
 'sheet-basement':{floor:'Basement',baseRent:72975,netRent:78813}
};
const sourceVersions=x=>{
  const prior=previousTerms[x.id]||x,first={effectiveMonth:'2026-09',baseRent:prior.baseRent,netRent:prior.netRent,dueDay:null,cgst:9,sgst:9,tds:10,escalationDate:'',escalationPercent:0,escalationEveryMonths:0};
  if(prior.baseRent===x.baseRent&&prior.floor===x.floor)return [first];
  return [first,{...first,effectiveMonth:rentalSource.baseRentEffectiveMonth||'2026-11',baseRent:x.baseRent,netRent:x.netRent}];
};
const revisedDepositSource='owner_security_sheet_2026_11_24';
const sourceDeposits=()=>rentalSource.rows.flatMap(x=>(x.securityDeposits||[]).map(d=>({id:d.id,tenancyId:x.id,amount:d.amount,date:d.date,reason:'Owner revised security sheet · '+(d.payer||x.tenant),payer:d.payer||x.tenant,source:revisedDepositSource,createdAt:rentalSource.asOf+'T00:00:00.000Z'})));
function reconcileSourceDeposits(r,now){
  const revised=sourceDeposits(),sourceIds=new Set(revised.map(item=>item.id));
  for(const item of active(r.deposits))if(item.source===revisedDepositSource||sourceIds.has(item.id))Object.assign(item,{reversedAt:now,reversedBy:'owner instruction',reversalReason:'Rebalanced to the revised security sheet without duplicating same-day bank evidence.'});
  for(const deposit of revised){
    const alreadyRecorded=sum(active(r.deposits).filter(item=>item.tenancyId===deposit.tenancyId&&item.date===deposit.date)),amount=money(deposit.amount-alreadyRecorded);
    if(amount)r.deposits.push({...deposit,id:deposit.id+'-balanced',amount,reason:deposit.reason+' · revised total '+money(deposit.amount)+' less same-day evidence '+alreadyRecorded});
  }
}
// The owner explicitly made the revised six base-rent rows and nine dated
// security receipts authoritative. Tax rates stay explicit so all reporting
// starts from base rent rather than reverse-calculating a bank credit.
const seeds=()=>rentalSource.rows.map(x=>({
  id:x.id,tenant:x.tenant,floor:x.floor,property:'Kirti Nagar',baseRent:x.baseRent,netRent:x.netRent,
  startMonth:'2026-09',trackingFrom:'2026-09',startDate:x.startDate,endDate:x.endDate,
  dueDay:null,cgst:9,sgst:9,tds:10,history:[],versions:sourceVersions(x),autoEnabled:false,openingConfirmed:false,
  confirmedAt:rentalSource.asOf+'T00:00:00.000Z',status:x.startDate>rentalSource.asOf?'upcoming':'active',
  phone:x.contactPhone?'+'+(x.contactPhone.length===10?'91':'')+x.contactPhone:x.ownerPhone?'+'+(x.ownerPhone.length===10?'91':'')+x.ownerPhone:'',email:'',
  source:{...x,file:rentalSource.file,sheet:rentalSource.sheet,asOf:rentalSource.asOf},
  securityOpening:null,securityOpeningDate:'',
  note:x.id==='sheet-first'?'The Owner’s 24 Nov base-rent revision supersedes the prior conflicting end-date and increased-rent fields.':x.id==='sheet-third'?'The Owner’s 24 Nov base-rent revision supplies the current amount; no recurring escalation was assumed.':''
}));
function applySourceOverride(s,now){
  if(s.rentalSourceImport===rentalSource.id)return false;
  if(s.rentals){s.rentalArchives=s.rentalArchives||[];s.rentalArchives.push({at:now,reason:'Owner revised six base rents and supplied nine dated security receipts on 24 Nov 2026.',register:JSON.parse(JSON.stringify(s.rentals))});}
  const revision=(s.rentals&&s.rentals.revision||0)+1,previousId=rentalSource.previousSourceId,hasImportedRows=!!s.rentals&&rentalSource.rows.some(row=>(s.rentals.tenancies||[]).some(t=>t.id===row.id));
  if(!s.rentals||s.rentalSourceImport!==previousId&&!hasImportedRows){
    s.rentals={tenancies:seeds(),invoices:[],deposits:sourceDeposits(),allocations:[],credits:[],reminders:[],activity:[{at:now,by:'owner instruction',action:'source_replacement',detail:'Imported the revised six base-rent rows and nine dated security receipts. Previous register archived; bank receipts unchanged.'}],revision,automation:{}};
  }else{
    const r=state(s),seeded=new Map(seeds().map(t=>[t.id,t]));
    for(const [id,sourceTenant] of seeded){
      const t=r.tenancies.find(item=>item.id===id);
      if(!t){r.tenancies.push(sourceTenant);continue;}
      t.history=t.history||[];t.history.push({at:now,by:'owner instruction',action:'source_revision',before:{tenant:t.tenant,floor:t.floor,baseRent:t.baseRent,netRent:t.netRent,securityOpening:t.securityOpening,securityOpeningDate:t.securityOpeningDate}});
      if(!Array.isArray(t.versions)||!t.versions.length)t.versions=sourceVersions({...sourceTenant,baseRent:previousTerms[id]?.baseRent||t.baseRent,netRent:previousTerms[id]?.netRent||t.netRent,floor:previousTerms[id]?.floor||t.floor});
      const effective=rentalSource.baseRentEffectiveMonth||'2026-11',version={effectiveMonth:effective,...Object.fromEntries(fields.map(k=>[k,sourceTenant[k]]))};
      t.versions=t.versions.filter(v=>v.effectiveMonth!==effective);t.versions.push(version);
      Object.assign(t,{tenant:sourceTenant.tenant,floor:sourceTenant.floor,baseRent:sourceTenant.baseRent,netRent:sourceTenant.netRent,cgst:9,sgst:9,tds:10,startDate:sourceTenant.startDate,endDate:sourceTenant.endDate,status:sourceTenant.status,source:sourceTenant.source,securityOpening:null,securityOpeningDate:''});
    }
    reconcileSourceDeposits(r,now);
    r.activity.push({at:now,by:'owner instruction',action:'source_revision',detail:'Updated six agreed base rents from November 2026 and reconciled the nine security-sheet rows to ₹10,20,000 without duplicating same-day bank evidence. Existing invoices, allocations, receipts and manual records were preserved.'});r.revision=revision;s.rentals=r;
  }
  s.rentalSourceImport=rentalSource.id;return true;
}
function state(s){const r=s.rentals||{tenancies:seeds()};for(const k of ['invoices','deposits','allocations','credits','reminders','activity','tdsEvidence','leaseMonths','taxLedger','historicalRentRegister','liabilities','passThroughSettlements'])if(!Array.isArray(r[k]))r[k]=[];r.revision=r.revision||0;r.automation=r.automation||{};return r;}
const monthlyControlVersion='samast-monthly-floor-tax-ledger-v1';
function applyMonthlyControlMigration(s,now){
  if(s.rentalMonthlyControlVersion===monthlyControlVersion)return false;
  const r=state(s);
  if(!r.leaseMonths.some(x=>x.tenancyId==='sheet-second'&&x.month==='2026-11'))r.leaseMonths.push({
    id:'LEASE-MONTH-sheet-second-2026-11',tenancyId:'sheet-second',month:'2026-11',status:'leased',baseRent:81000,
    reason:'Owner confirmed the full agreed November base rent. The linked bank receipt is ₹87,480; automatic first-month proration is not applicable.',
    reference:'REC-00614',createdAt:now,createdBy:'owner instruction'
  });
  r.activity.push({at:now,by:'owner instruction',action:'monthly_lease_controls',tenancyId:'sheet-second',detail:'Set Only Supplements November 2026 to leased at the full ₹81,000 agreed base rent; added proof-backed GST/TDS ledgers and month-wise lease controls.'});
  r.revision++;s.rentals=r;s.rentalMonthlyControlVersion=monthlyControlVersion;return true;
}
const onlySupplementsDuplicateRepairKey='merge-duplicate-only-supplements-second-floor-v2';
const rentalIdentity=value=>String(value||'').trim().toLowerCase().replace(/[^a-z0-9]/g,'');
function applyOnlySupplementsDuplicateRepair(s,now){
  s.oneTimeMigrations=s.oneTimeMigrations||{};
  if(s.oneTimeMigrations[onlySupplementsDuplicateRepairKey])return false;
  const r=state(s),source=r.tenancies.find(t=>t.id==='sheet-second'&&rentalIdentity(t.tenant)==='onlysupplements'),duplicates=r.tenancies.filter(t=>t!==source&&!t.voidedAt&&rentalIdentity(t.tenant)==='onlysupplements'&&['2nd','2ndfloor','second','secondfloor'].includes(rentalIdentity(t.floor))&&rentalIdentity(t.property||'Kirti Nagar')===rentalIdentity(source&&source.property||'Kirti Nagar'));
  if(!source||duplicates.length!==1)return false;
  const duplicate=duplicates[0],linked=[];
  for(const field of ['invoices','deposits','allocations','credits','reminders','tdsEvidence','taxLedger','fees'])for(const record of r[field]||[])if(record&&record.tenancyId===duplicate.id&&!record.voidedAt&&!record.reversedAt)linked.push(field+':'+String(record.id||''));
  for(const receipt of s.receipts||[])if(receipt&&receipt.tenancyId===duplicate.id&&!receipt.accountingExcluded)linked.push('receipts:'+String(receipt.id||''));
  if(linked.length){s.oneTimeMigrations[onlySupplementsDuplicateRepairKey]={appliedAt:now,result:'linked_duplicate_not_changed',sourceTenancyId:source.id,duplicateTenancyId:duplicate.id,linked};return true;}
  // The legacy duplicate can contain a reviewed month status. That status is
  // evidence, not a reason to keep emitting a second tenancy. Move it to the
  // authoritative imported tenancy when that month is not already reviewed;
  // otherwise retain the authoritative status and void only the duplicate
  // control with a complete audit trail.
  for(const control of r.leaseMonths||[]){
    if(!control||control.tenancyId!==duplicate.id||control.voidedAt||control.reversedAt)continue;
    const existing=(r.leaseMonths||[]).find(x=>x!==control&&!x.voidedAt&&!x.reversedAt&&x.tenancyId===source.id&&x.month===control.month);
    if(existing)Object.assign(control,{voidedAt:now,voidedBy:'gaganlambasanki',voidReason:'Duplicate tenancy month status superseded by '+existing.id,mergedInto:existing.id});
    else Object.assign(control,{tenancyId:source.id,mergedFromTenancyId:duplicate.id,mergedAt:now,mergedBy:'gaganlambasanki'});
  }
  Object.assign(duplicate,{voidedAt:now,voidedBy:'gaganlambasanki',voidReason:'Duplicate Only Supplements 2nd Floor tenancy created alongside the authoritative imported tenancy.',mergedInto:source.id,status:'ended'});
  r.activity.push({at:now,by:'gaganlambasanki',action:'duplicate_tenancy_merged',tenancyId:duplicate.id,detail:'Retired duplicate Only Supplements 2nd Floor setup; moved its non-conflicting month status to '+source.id+' and preserved all rent evidence.'});r.revision++;
  s.rentals=r;s.oneTimeMigrations[onlySupplementsDuplicateRepairKey]={appliedAt:now,result:'duplicate_retired',sourceTenancyId:source.id,duplicateTenancyId:duplicate.id,preservedReceipts:true,preservedInvoices:true,preservedTaxEvidence:true,migratedLeaseMonths:true};return true;
}
const historicalRentRegisterMigrationKey='owner-rent-register-august-and-only-supplements-october-2026-v1';
function applyHistoricalRentRegisterMigration(s,now){
  s.oneTimeMigrations=s.oneTimeMigrations||{};
  if(s.oneTimeMigrations[historicalRentRegisterMigrationKey])return false;
  const r=state(s),rows=require('./samast-historical-rent-register').seedRows(),ids=new Set(rows.map(row=>row.id));
  r.historicalRentRegister=r.historicalRentRegister.filter(row=>!ids.has(row&&row.id)).concat(rows);
  r.activity.push({at:now,by:'gaganlambasanki',action:'historical_rent_register_imported',detail:'Added five proof-backed August 2026 rent rows and the missing Only Supplements October 2026 row. This reporting register does not create or alter bank movements.'});
  r.revision++;s.rentals=r;s.oneTimeMigrations[historicalRentRegisterMigrationKey]={appliedAt:now,result:'six_historical_rows_imported',rowIds:rows.map(row=>row.id),bankMovementsChanged:false,currentTenanciesChanged:false};return true;
}
// Owner's 18 Dec September register identifies both instalments as basement rent.
function applyLujSeptemberRepair(s,now){
  const key='owner-luj-september-basement-receipts-2026-v1';
  if(s.oneTimeMigrations?.[key]||!s.rentals)return false;
  const draft=structuredClone(s),r=state(draft),tenant=r.tenancies.find(t=>t.id==='sheet-basement'),first=r.tenancies.find(t=>t.id==='sheet-first');
  if(!tenant||!first)return false;
  const manager=require('./samast-receipt-management'),specs=[['REC-00196','2026-09-12',75060],['REC-00207','2026-09-18',3753]],reason='Owner screenshot 18 Dec 2026: both September receipts settle Luj O Fab basement rent; agreed base 72975, net 78813.';
  for(const [rid,date,amount] of specs){
    const receipt=(draft.receipts||[]).find(x=>x.id===rid);
    if(!receipt||!manager.eligible(draft,receipt)||receipt.date!==date||Number(receipt.amount)!==amount)return false;
    const parts=manager.catalog(draft).find(x=>x.id===rid).parts;
    if(parts.length&&parts.every(p=>p.kind==='rent'&&p.tenancyId===tenant.id&&p.month==='2026-09')&&sum(parts)===amount)continue;
    // Only unassigned money or an unused tenant advance may be repaired automatically.
    if(parts.some(p=>p.kind!=='advance')||active(r.allocations).some(a=>a.receiptId===rid||r.credits.some(c=>c.receiptId===rid&&c.id===a.creditId)))return false;
    let invoice=active(r.invoices).find(i=>i.tenancyId===tenant.id&&i.month==='2026-09'&&!i.opening);
    if(!invoice)invoice=makeInvoice(r,tenant,'2026-09',72975,reason,now);
    if(invoice.bankDue!==78813||outstanding(r,invoice)<amount)return false;
    for(const c of active(r.credits).filter(c=>c.receiptId===rid))Object.assign(c,{reversedAt:now,reversedBy:'owner instruction',reversalReason:reason});
    r.allocations.push({id:id('RA'),kind:'receipt',invoiceId:invoice.id,tenancyId:tenant.id,receiptId:rid,amount,date,reason,source:'samast_receipt_management',createdAt:now,createdBy:'owner instruction'});
  }
  for(const [tenancyId,baseRent,floor] of [[first.id,93712,'1st Floor'],[tenant.id,72975,'Basement']]){
    const current=r.leaseMonths.find(x=>!x.voidedAt&&x.tenancyId===tenancyId&&x.month==='2026-09');
    const value={status:'leased',baseRent,floor,reason,updatedAt:now,updatedBy:'owner instruction'};
    if(current){r.activity.push({at:now,action:'september_charge_review',tenancyId,before:structuredClone(current)});Object.assign(current,value);}
    else r.leaseMonths.push({id:id('LEASE-MONTH'),tenancyId,month:'2026-09',...value});
  }
  r.activity.push({at:now,by:'owner instruction',action:'luj_september_receipts_corrected',detail:reason,receiptIds:specs.map(x=>x[0])});r.revision++;
  s.rentals=r;s.oneTimeMigrations={...s.oneTimeMigrations,[key]:{appliedAt:now,bankRecordsChanged:false,receiptIds:specs.map(x=>x[0])}};return true;
}
const lujOFabCanonicalMigrationKey='canonical-luj-o-fab-and-kotak-alias-v1';
function applyLujOFabCanonicalMigration(s,now){
  s.oneTimeMigrations=s.oneTimeMigrations||{};if(s.oneTimeMigrations[lujOFabCanonicalMigrationKey])return false;
  const r=state(s),renamed=[];
  for(const t of r.tenancies)if(rentalIdentity(t.tenant)==='lujofab'&&t.tenant!=='Luj O Fab'){
    t.tenantNameHistory=t.tenantNameHistory||[];t.tenantNameHistory.push({name:t.tenant,changedAt:now,changedBy:'owner instruction',reason:'Canonicalized Lujo Fab and Kotak narration alias to Luj O Fab.'});renamed.push({id:t.id,from:t.tenant});t.tenant='Luj O Fab';if(t.source)t.source.tenant='Luj O Fab';
  }
  r.activity.push({at:now,by:'owner instruction',action:'canonical_tenant_name',detail:'Unified Lujo Fab and N/KKBKH2625586996 2/KKBK0000958/LUJO FAB under the final name Luj O Fab. Bank evidence and tenancy IDs were preserved.'});if(renamed.length)r.revision++;s.rentals=r;s.oneTimeMigrations[lujOFabCanonicalMigrationKey]={appliedAt:now,canonicalName:'Luj O Fab',bankAlias:'N/KKBKH2625586996 2/KKBK0000958/LUJO FAB',renamed};return true;
}
const ajaybirAgreementRepairKey='repair-ajaybir-oct-nov-agreed-rent-v1';
function applyAjaybirAgreementRepair(s,now){
  s.oneTimeMigrations=s.oneTimeMigrations||{};if(s.oneTimeMigrations[ajaybirAgreementRepairKey])return false;
  const r=state(s),tenant=r.tenancies.find(t=>t.id==='sheet-top'),repaired=[];
  if(tenant)for(const invoice of active(r.invoices).filter(i=>i.tenancyId===tenant.id&&['2026-10','2026-11'].includes(i.month))){
    const terms=termsAt(tenant,invoice.month),baseRent=money(terms.baseRent),bankDue=money(baseRent*1.08);if(Math.abs(Number(invoice.baseRent||0)-baseRent)<=.01)continue;
    const before={baseRent:invoice.baseRent,cgst:invoice.cgst,sgst:invoice.sgst,tds:invoice.tds,gross:invoice.gross,bankDue:invoice.bankDue},allocations=active(r.allocations).filter(a=>a.invoiceId===invoice.id).sort((a,b)=>String(b.date||'').localeCompare(String(a.date||''))),allocationTotal=sum(allocations),surplus=money(Math.max(0,allocationTotal-bankDue));
    let left=surplus;for(const allocation of allocations){if(left<=0)break;const reduction=money(Math.min(left,Number(allocation.amount||0)));allocation.amount=money(allocation.amount-reduction);allocation.correctionHistory=allocation.correctionHistory||[];allocation.correctionHistory.push({at:now,by:'owner instruction',reason:'Restored Ajaybir agreed rent; surplus is not base rent.',amountRemoved:reduction});if(allocation.kind==='receipt'&&allocation.receiptId&&reduction>0)r.credits.push({id:id('CREDIT'),tenancyId:tenant.id,receiptId:allocation.receiptId,amount:reduction,date:allocation.date,reason:'Excess over Ajaybir agreed rent; retained as tenant advance pending Owner treatment.',createdAt:now,createdBy:'owner instruction',source:'ajaybir_agreed_rent_repair'});left=money(left-reduction);}
    invoice.correctionHistory=invoice.correctionHistory||[];invoice.correctionHistory.push({at:now,by:'owner instruction',reason:'Corrected receipt-derived base rent to registered agreement.',before});Object.assign(invoice,{baseRent,cgst:money(baseRent*.09),sgst:money(baseRent*.09),tds:money(baseRent*.10),gross:money(baseRent*1.18),bankDue,agreementRepairAt:now});repaired.push({invoiceId:invoice.id,month:invoice.month,before,after:{baseRent,bankDue},surplusMovedToAdvance:surplus});
  }
  r.activity.push({at:now,by:'owner instruction',action:'ajaybir_agreed_rent_repair',tenancyId:'sheet-top',detail:'Kept Ajaybir base rent at the registered ₹58,000 for October/November; bank receipt surplus remains separately traceable and does not inflate rent.'});if(repaired.length)r.revision++;s.rentals=r;s.oneTimeMigrations[ajaybirAgreementRepairKey]={appliedAt:now,repaired,bankRecordsChanged:false,receiptsChanged:false};return true;
}
function depositBalance(r,tid){return money(Number((r.tenancies.find(t=>t.id===tid)||{}).securityOpening||0)+sum(active(r.deposits).filter(x=>x.tenancyId===tid))-sum(active(r.allocations).filter(x=>x.tenancyId===tid&&x.kind==='security')));}
function outstanding(r,i){const adjustment=i.opening?0:sum(active(r.rentAmountAdjustments||[]).filter(a=>a.status==='approved'&&(a.invoiceId?a.invoiceId===i.id:a.tenancyId===i.tenancyId&&a.month===i.month&&active(r.invoices).find(x=>!x.opening&&x.tenancyId===i.tenancyId&&x.month===i.month)?.id===i.id)));return i.voidedAt?0:money(i.bankDue+adjustment-sum(active(r.allocations).filter(x=>x.invoiceId===i.id)));}
function creditBalance(r,c){return c.reversedAt?0:money(c.amount-sum(active(r.allocations).filter(x=>x.creditId===c.id)));}
function receiptUsage(r,rid){return money(sum(active(r.allocations).filter(x=>x.kind==='receipt'&&x.receiptId===rid))+sum(active(r.credits).filter(x=>x.receiptId===rid))+sum(active(r.deposits).filter(x=>x.receiptId===rid)));}
function rentalReceipt(r,receipt){
  if(!receipt||receipt.accountingExcluded||receipt.receiptType==='loan_received')return false;
  // Tenant fees are separate from rent, security and advances.
  if(['rental_dealer_commission','rental_documentation_fee'].includes(receipt.receiptType)||['dealer_commission','documentation_fee'].includes(receipt.rentalKind)||receipt.rentalFeeId||(Array.isArray(r.fees)?r.fees:[]).some(f=>f.receiptId===receipt.id))return false;
  if(receipt.tenancyId&&!r.tenancies.some(t=>t.id===receipt.tenancyId))return false;
  return receipt.nature==='PERSONAL'||receipt.nature==='SAMAST'&&['rental_income','rental_security'].includes(receipt.receiptType)&&(!!receipt.tenancyId||active(r.allocations).some(a=>a.kind==='receipt'&&a.receiptId===receipt.id&&r.tenancies.some(t=>t.id===a.tenancyId)));
}
function securityTimelineValid(r,tid){
  const events=[...active(r.deposits).filter(x=>x.tenancyId===tid).map(x=>({date:x.date,amount:x.amount})),...active(r.allocations).filter(x=>x.tenancyId===tid&&x.kind==='security').map(x=>({date:x.date,amount:-x.amount}))];
  const tenant=r.tenancies.find(t=>t.id===tid);if(tenant&&tenant.securityOpening!=null)events.push({date:tenant.securityOpeningDate,amount:tenant.securityOpening});
  const daily={};for(const e of events)daily[e.date]=(daily[e.date]||0)+e.amount;
  let held=0;for(const date of Object.keys(daily).sort()){held=money(held+daily[date]);if(held<0)return false;}return true;
}
function receiptRemovalError(r,receiptId,recordIds=[]){
  const ids=new Set(recordIds),linked=x=>ids.has(x.id)||x.receiptId===receiptId,credits=new Set(active(r.credits).filter(linked).map(x=>x.id));
  if(active(r.allocations).some(x=>credits.has(x.creditId)))return 'Reverse the rental advance settlements before undoing this bank receipt.';
  const tenancies=new Set(active(r.deposits).filter(linked).map(x=>x.tenancyId));
  const after={...r,deposits:r.deposits.filter(x=>!linked(x)),allocations:r.allocations.filter(x=>!linked(x))};
  for(const tenancyId of tenancies)if(!securityTimelineValid(after,tenancyId))return 'Reverse the dependent security settlements or refunds before undoing this bank receipt.';
  return '';
}
function termsAt(t,month){
  const versions=(t.versions||[]).filter(v=>v.effectiveMonth<=month).sort((a,b)=>a.effectiveMonth.localeCompare(b.effectiveMonth)),v=versions.length?versions[versions.length-1]:t;
  let base=Number(v.baseRent),date=v.escalationDate;
  if(validDate(date)&&date.slice(8)==='01'&&date.slice(0,7)<=month&&v.escalationPercent>0){
    const diff=(+month.slice(0,4)- +date.slice(0,4))*12+ +month.slice(5)- +date.slice(5,7),count=v.escalationEveryMonths?Math.floor(diff/v.escalationEveryMonths)+1:1;
    for(let n=0;n<count;n++)base=money(base*(1+v.escalationPercent/100));
  }
  return {...v,baseRent:base,netRent:v.netRent==null?null:money(v.netRent*base/Number(v.baseRent))};
}
function manualMonth(t,m){
  if(t.startDate&&t.startDate.slice(0,7)===m&&t.startDate.slice(8)!=='01')return 'First partial month needs an agreed charge.';
  if(t.endDate&&t.endDate.slice(0,7)===m&&+t.endDate.slice(8)<daysInMonth(m))return 'Final partial month needs an agreed charge.';
  const v=termsAt(t,m);
  if(validDate(v.escalationDate)&&v.escalationDate.slice(8)!=='01'&&v.escalationDate.slice(0,7)<=m)return 'Mid-month increase needs reviewed rent terms before automation resumes.';
  return '';
}
function makeInvoice(r,t,month,base,reason,now,automatic=false){
  const v=termsAt(t,month),cgst=money(base*v.cgst/100),sgst=money(base*v.sgst/100),tds=money(base*v.tds/100);
  const hasTaxRates=Number(v.cgst||0)+Number(v.sgst||0)+Number(v.tds||0)>0,taxBreakdownUnknown=v.netRent!=null&&!hasTaxRates;
  const i={id:id('RENT'),tenancyId:t.id,month,baseRent:base,cgst,sgst,tds,taxBreakdownUnknown,gross:taxBreakdownUnknown?null:money(base+cgst+sgst),bankDue:taxBreakdownUnknown?money(v.netRent*base/v.baseRent):money(base+cgst+sgst-tds),dueDate:v.dueDay?month+'-'+String(Math.min(v.dueDay,daysInMonth(month))).padStart(2,'0'):'',reason,createdAt:now,automatic};r.invoices.push(i);return i;
}
function generate(r,today,now){
  let count=0;
  for(const t of r.tenancies){
    if(t.voidedAt||t.mergedInto)continue;
    if(!t.confirmedAt||!t.autoEnabled||!validMonth(t.autoFrom)||['paused','ended'].includes(t.status))continue;
    for(let m=t.autoFrom,guard=0;m<=today.slice(0,7)&&guard<120;m=nextMonth(m),guard++){
      if(m<t.trackingFrom||(t.startDate&&m<t.startDate.slice(0,7))||(t.endDate&&m>t.endDate.slice(0,7)))continue;
      const v=termsAt(t,m);
      if(!v.dueDay||manualMonth(t,m)||r.invoices.some(i=>i.tenancyId===t.id&&i.month===m&&!i.opening))continue;
      makeInvoice(r,t,m,v.baseRent,'Automatically generated from confirmed terms.',now,true);count++;
    }
  }return count;
}
function snapshot(s,today=indiaDate()){
  // Fee history is a read-only projection, not a migration or rent allocation.
  const stored=state({...s,rentals:s.rentals?{...s.rentals}:undefined}),r={...stored,fees:(Array.isArray(stored.fees)?stored.fees:[]).map(f=>({...f}))},month=today.slice(0,7),alerts=[],followups=[];
  const invoices=active(r.invoices).map(i=>{
    const left=outstanding(r,i),cash=sum(active(r.allocations).filter(a=>a.invoiceId===i.id&&['receipt','credit'].includes(a.kind))),security=sum(active(r.allocations).filter(a=>a.invoiceId===i.id&&a.kind==='security'));
    const status=left<=0?'Paid':!i.dueDate?'Due date not set':i.dueDate<today?(cash+security>0?'Part-paid · overdue':'Overdue'):cash+security>0?'Part-paid':'Due';
    return {...i,outstanding:left,cashReceived:cash,securityAdjusted:security,status};
  });
  for(const i of invoices){
    const t=r.tenancies.find(t=>t.id===i.tenancyId);
    if(!t||i.outstanding<=0||!i.dueDate||daysBetween(today,i.dueDate)>3||(i.pauseUntil&&i.pauseUntil>=today))continue;
    const overdue=Math.max(0,daysBetween(i.dueDate,today));
    if(overdue>0&&overdue<=Number(t.graceDays||0))continue;
    const last=r.reminders.filter(x=>x.invoiceId===i.id&&x.kind==='contact').sort((a,b)=>b.date.localeCompare(a.date))[0];
    if(last&&daysBetween(last.date,today)<3)continue;
    followups.push({invoiceId:i.id,tenancyId:t.id,tenant:t.tenant,floor:t.floor,month:i.month,dueDate:i.dueDate,amount:i.outstanding,overdue,action:overdue>=7?'Call tenant':overdue?'Follow up':'Upcoming rent',phone:t.phone||'',email:t.email||'',message:`Hello ${t.tenant}, a reminder for ${t.property||'your property'} / ${t.floor}, rent ${i.month}. The remaining bank payment is ₹${i.outstanding.toLocaleString('en-IN')} (due ${i.dueDate}). Please transfer the balance and share the payment reference. Thank you.`});
  }
  const tenancies=r.tenancies.filter(t=>!t.voidedAt&&!t.mergedInto).map(t=>{
    const issues=[];
    if(!t.confirmedAt)issues.push('Confirm tenant and terms.');if(!t.dueDay)issues.push('Rent due day missing.');if(!t.phone&&!t.email)issues.push('Tenant contact missing.');if(t.openingConfirmed!==true)issues.push('Opening balance not confirmed.');
    if(t.autoEnabled&&validMonth(t.autoFrom))for(let m=t.autoFrom,g=0;m<=month&&g++<120;m=nextMonth(m)){if((t.startDate&&m<t.startDate.slice(0,7))||(t.endDate&&m>t.endDate.slice(0,7)))continue;const note=manualMonth(t,m);if(note&&!r.invoices.some(i=>i.tenancyId===t.id&&i.month===m))issues.push(m+': '+note);}
    if(t.endDate&&daysBetween(today,t.endDate)<=Math.max(60,Number(t.noticeDays)||0)&&daysBetween(today,t.endDate)>=-30)alerts.push({tenancyId:t.id,tenant:t.tenant,kind:'Lease',date:t.endDate,text:!t.confirmedAt?'Verify the recorded lease end against the current agreement.':t.endDate<today?'Lease end date has passed. Review renewal or closure.':'Lease ends soon. Review renewal and notice deadline.'});
    if(t.endDate&&t.noticeDays){const d=new Date(Date.parse(t.endDate)-t.noticeDays*86400000).toISOString().slice(0,10);if(daysBetween(today,d)<=30&&t.endDate>=today)alerts.push({tenancyId:t.id,tenant:t.tenant,kind:'Notice',date:d,text:'Review contractual notice deadline.'});}
    const v=termsAt(t,month);let ed=v.escalationDate;
    if(validDate(ed)&&v.escalationEveryMonths){let guard=0;while(ed<today&&guard++<120){const ym=new Date(Date.UTC(+ed.slice(0,4),+ed.slice(5,7)-1+v.escalationEveryMonths,1)).toISOString().slice(0,7);ed=ym+'-'+String(Math.min(+ed.slice(8),daysInMonth(ym))).padStart(2,'0');}}
    if(validDate(ed)&&daysBetween(today,ed)<=30&&daysBetween(today,ed)>=-30)alerts.push({tenancyId:t.id,tenant:t.tenant,kind:'Increase',date:ed,text:'Scheduled rent increase: '+v.escalationPercent+'%.'});
    return {...t,currentRent:v.baseRent,currentNet:v.netRent==null?money(v.baseRent*(1+(Number(v.cgst||0)+Number(v.sgst||0)-Number(v.tds||0))/100)):v.netRent,securityRecorded:t.securityOpening!=null||r.deposits.some(d=>d.tenancyId===t.id),securityBalance:depositBalance(r,t.id),creditBalance:sum(active(r.credits).filter(c=>c.tenancyId===t.id).map(c=>({amount:creditBalance(r,c)}))),issues};
  });
  const receipts=(s.receipts||[]).filter(x=>rentalReceipt(r,x)).map(x=>({id:x.id,date:x.date,account:x.account,source:x.source,amount:x.amount,nature:x.nature,receiptType:x.receiptType,tenancyId:x.tenancyId||'',allocated:receiptUsage(r,x.id),available:money(x.amount-receiptUsage(r,x.id))})),integrity=[];
  for(const rid of new Set([...active(r.credits),...active(r.allocations).filter(a=>a.kind==='receipt')].map(x=>x.receiptId))){const rec=receipts.find(x=>x.id===rid);if(!rec||rec.available<0)integrity.push('Linked receipt '+rid+' is missing, excluded or smaller than its allocations. Review Accounts before treating balances as final.');}
  const current=invoices.filter(i=>i.month===month&&!i.opening);
  return {success:true,...r,today,tenancies,invoices,voidedInvoices:r.invoices.filter(i=>i.voidedAt),allocations:active(r.allocations),deposits:active(r.deposits),credits:active(r.credits).map(c=>({...c,available:creditBalance(r,c)})),receipts,followups,alerts,integrity,sourceInfo:{file:rentalSource.file,sheet:rentalSource.sheet,range:rentalSource.range,asOf:rentalSource.asOf},summary:{month,due:sum(current.map(i=>({amount:i.bankDue}))),received:sum(current.map(i=>({amount:i.cashReceived}))),security:sum(current.map(i=>({amount:i.securityAdjusted}))),outstanding:sum(current.map(i=>({amount:i.outstanding}))),olderArrears:sum(invoices.filter(i=>i.month<month||i.opening).map(i=>({amount:i.outstanding}))),overdue:sum(invoices.filter(i=>i.dueDate&&i.dueDate<today).map(i=>({amount:i.outstanding}))),needsReview:tenancies.filter(t=>t.issues.length).length}};
}
function register(router,{loadStore,saveStore,isOwner,audit,clock=()=>new Date()}){
  require('./samast-tenant-report').register(router,{loadStore,saveStore,isOwner,audit,clock});
  const deny=(res,error,status=400)=>res.status(status).json({success:false,error});
  const canManageRentals=req=>isOwner(req)||String(req.user&&req.user.username||'').trim().toLowerCase()==='prashant';
  function tick(){const now=clock().toISOString(),today=indiaDate(clock()),s=loadStore(),imported=applySourceOverride(s,now),migrated=applyMonthlyControlMigration(s,now),duplicateRepaired=applyOnlySupplementsDuplicateRepair(s,now),historicalImported=applyHistoricalRentRegisterMigration(s,now),canonicalized=applyLujOFabCanonicalMigration(s,now),ajaybirRepaired=applyAjaybirAgreementRepair(s,now),lujSeptemberRepaired=applyLujSeptemberRepair(s,now),lujSecurityCorrected=require('./luj-security-amount-correction').apply(s,now),lujArrearsAllocated=require('./luj-october-arrears-allocation').apply(s,now),lujAdvanceSettled=require('./luj-november-advance-settlement').apply(s,now),arshPurposeRecorded=require('./arsh-returned-payment-purpose').apply(s,now),r=state(s),count=generate(r,today,now);if(imported||migrated||duplicateRepaired||historicalImported||canonicalized||ajaybirRepaired||lujSeptemberRepaired||lujSecurityCorrected||lujArrearsAllocated||lujAdvanceSettled||arshPurposeRecorded||count||r.automation.lastCheckedDate!==today){r.automation={lastCheckedDate:today,lastSuccessAt:now,error:null};if(count)r.activity.push({at:now,by:'system',action:'automatic_dues',detail:count+' monthly charge(s) generated.'});r.revision++;s.rentals=r;saveStore(s);}return count;}
  let timer;
  function start(){if(timer)return;const run=()=>{try{tick();}catch(e){console.error('[rentals] scheduler failed:',e.message);try{const s=loadStore(),r=state(s);r.automation.error='Automatic dues could not be saved. Retry from Rental income.';s.rentals=r;saveStore(s);}catch{}}};run();timer=setInterval(run,15*60*1000);timer.unref();}
  router.get('/api/expenses/rentals',(req,res)=>{if(!canManageRentals(req))return deny(res,'Owner or Prashant only.',403);res.json(snapshot(loadStore(),indiaDate(clock())));});
  router.get('/api/expenses/rentals/summary',(req,res)=>{if(!canManageRentals(req))return deny(res,'Owner or Prashant only.',403);const d=snapshot(loadStore(),indiaDate(clock()));res.json({success:true,today:d.today,summary:d.summary,followupCount:d.followups.length,alertCount:d.alerts.length,error:d.automation.error||d.integrity[0]||null});});
  router.get('/api/expenses/rentals/receipt-management',(req,res)=>{
    if(!canManageRentals(req))return deny(res,'Owner or Prashant only.',403);
    const s=loadStore(),r=state(s);res.json({success:true,revision:r.revision,tenancies:r.tenancies,receipts:require('./samast-receipt-management').catalog(s),gstPayments:require('./samast-gst-payments').sources(s,indiaDate(clock()))});
  });
  router.post('/api/expenses/rentals',(req,res)=>{
    if(!canManageRentals(req))return deny(res,'Owner or Prashant only.',403);
    const s=loadStore(),r=state(s),b=req.body||{},now=clock().toISOString(),today=indiaDate(clock());
    if(['tds_month','tds'].includes(b.action)||b.action==='tax_record'&&String(b.tax||'').toLowerCase()==='tds'&&String(b.kind||'').toLowerCase()==='receipt')return deny(res,'Submit TDS proof for Owner approval from Vardhan → TDS. Direct verification is not allowed.',403);
    if(['manage_receipt','receipt','split_receipt','advance','credit'].includes(b.action)||b.action==='reverse'&&['allocation','credit'].includes(b.kind))return deny(res,'Assign rent receipts only during bank reconciliation, with payment screenshot and a reason for any difference.',403);
    if(b.revision!=null&&b.revision!==r.revision)return deny(res,'The register changed. Refresh and try again.',409);
    let t=r.tenancies.find(x=>x.id===b.tenancyId),openingCorrection=null;
    const amount=money(b.amount),reason=String(b.reason||'').trim(),actor=req.user.username,requireDate=()=>validDate(String(b.date||''))&&b.date<=today,receiptFor=rid=>(s.receipts||[]).find(x=>x.id===rid&&rentalReceipt(r,x)&&x.receiptType!=='rental_security'&&(!x.tenancyId||t&&x.tenancyId===t.id));
    if(b.action==='run'){generate(r,today,now);r.automation={lastCheckedDate:today,lastSuccessAt:now,error:null};}
    else if(b.action==='manage_receipt'){
      if(!Number.isSafeInteger(b.revision))return deny(res,'Refresh receipts before saving.',409);
      const manager=require('./samast-receipt-management'),receipt=(s.receipts||[]).find(x=>x.id===b.receiptId&&manager.eligible(s,x)),automatic=b.autoRent!==undefined;
      const parts=automatic?[{kind:'rent',tenancyId:b.autoRent?.tenancyId,month:b.autoRent?.month,amount:receipt?.amount}]:b.parts;
      if(!receipt||receipt.date>today||!Array.isArray(parts)||!parts.length||parts.length>60||reason.length<5)return deny(res,'Choose a finalized receipt, portions and a clear remark.');
      if(receipt.rentComponents)return deny(res,'This receipt has an approved reconciliation split. Review its original reconciliation rather than replacing its confirmed components.',409);
      const previous=manager.describeReceipt(s,receipt);
      if(automatic&&(b.parts!==undefined||!previous.canAutoAllocate))return deny(res,'Use a manual split for this receipt.',409);
      const reserved=active(r.credits).filter(c=>c.receiptId===receipt.id),deposits=active(r.deposits).filter(d=>d.receiptId===receipt.id);
      if(deposits.some(d=>d.amount<=0))return deny(res,'This receipt already has used rent/credit allocations or a security refund. Use Rental income → Corrections to reverse those dependent entries before reallocating; no duplicate link was created.',409);
      if(parts.some(p=>!p||!['number','string'].includes(typeof p.amount)||!Number.isFinite(Number(p.amount))||Math.abs(Number(p.amount)*100-Math.round(Number(p.amount)*100))>.00001||!positive(money(p.amount))||!['rent','security','advance'].includes(p.kind)||!r.tenancies.some(t=>t.id===p.tenancyId&&(!automatic||!t.voidedAt&&!t.mergedInto))||(p.kind==='rent'&&!validMonth(p.month))))return deny(res,'Each portion needs a tenant, a positive amount and a rent month where applicable.');
      if(sum(parts)>money(receipt.amount))return deny(res,'Portions exceed the original bank receipt.');
      const signature=rows=>JSON.stringify(rows.map(p=>[p.kind,p.tenancyId,p.kind==='rent'||automatic?p.month||'':'',money(p.amount)]).sort((a,b)=>JSON.stringify(a).localeCompare(JSON.stringify(b))));
      if(!automatic&&signature(parts)===signature(previous.parts))return res.json({success:true,revision:r.revision,unchanged:true});
      const oldAllocations=active(r.allocations).filter(a=>(a.kind==='receipt'&&a.receiptId===receipt.id)||(a.kind==='credit'&&reserved.some(c=>c.id===a.creditId)));
      for(const record of [...oldAllocations,...reserved,...deposits])Object.assign(record,{reversedAt:now,reversedBy:actor,reversalReason:'Reassigned existing receipt portions: '+reason});
      const planned=new Map();
      for(const p of parts.filter(p=>p.kind==='rent')){
        const tenant=r.tenancies.find(t=>t.id===p.tenancyId),control=r.leaseMonths.find(c=>!c.voidedAt&&!c.reversedAt&&c.tenancyId===tenant.id&&c.month===p.month),historical=active(r.historicalRentRegister).find(row=>row.tenancyId===tenant.id&&row.month===p.month),reviewedMonth=control&&['leased','partial'].includes(control.status)||historical;
        if(control?.status==='unleased'||(!reviewedMonth&&(p.month<(tenant.trackingFrom||tenant.startMonth)||(tenant.startDate&&p.month<tenant.startDate.slice(0,7))||(tenant.endDate&&p.month>tenant.endDate.slice(0,7)))))return deny(res,'Review the leased floor and tracking dates before assigning this rent month.');
        let invoice=active(r.invoices).find(i=>i.tenancyId===tenant.id&&i.month===p.month&&!i.opening);
        if(!invoice){if(manualMonth(tenant,p.month)&&!reviewedMonth)return deny(res,'Set the agreed partial-month rent under rented floors first.');const base=control?control.baseRent:historical?historical.baseRent:termsAt(tenant,p.month).baseRent;if(!positive(base))return deny(res,'Set agreed rent terms before assigning this receipt.');invoice=makeInvoice(r,tenant,p.month,base,reason,now);}
        const remaining=outstanding(r,invoice);
        if(automatic){
          if(!Number.isFinite(remaining))return deny(res,'Review the agreed rent due before allocating this receipt.');
          const applied=money(Math.min(p.amount,Math.max(0,remaining))),excess=money(p.amount-applied);
          p.amount=applied;
          if(excess>0)parts.push({kind:'advance',tenancyId:p.tenancyId,month:p.month,amount:excess});
        }else{
          const total=money((planned.get(invoice.id)||0)+Number(p.amount));
          if(total>remaining)return deny(res,'Rent portions exceed the remaining rent due. Classify excess as an advance.');
          planned.set(invoice.id,total);
        }
        p.invoiceId=invoice.id;
      }
      const allocated=parts.filter(p=>p.amount>0);
      if(automatic&&signature(allocated)===signature(previous.parts))return res.json({success:true,revision:r.revision,unchanged:true});
      for(const p of allocated){const common={source:'samast_receipt_management',id:id(p.kind==='rent'?'RA':p.kind==='security'?'SEC':'CREDIT'),tenancyId:p.tenancyId,receiptId:receipt.id,amount:money(p.amount),date:receipt.date,reason,createdAt:now,createdBy:actor};
        if(p.kind==='rent')r.allocations.push({...common,kind:'receipt',invoiceId:p.invoiceId});else if(p.kind==='security')r.deposits.push(common);else r.credits.push(automatic?{...common,excessRentMonth:p.month}:common);
      }
      // Check every affected tenant, including dated security already used after
      // this deposit. A failed correction never reaches saveStore.
      for(const tenantId of new Set([...deposits,...parts].map(p=>p.tenancyId)))if(!securityTimelineValid(r,tenantId))return deny(res,'Security has already been used or refunded. Keep enough security in this receipt to cover those dated movements, or correct them first.',409);
    }
    else if(b.action==='tax_payment_month'){
      if(!Number.isSafeInteger(b.revision))return deny(res,'Refresh before assigning a payment month.',409);
      const month=String(b.month||''),sourceId=String(b.sourceId||'');
      const sources=require('./samast-gst-payments').sources(s,today),source=sources.find(x=>x.id===sourceId);
      if(!source||!validMonth(month)||reason.length<5)return deny(res,'Choose an existing GST payment, tax month and remark.');
      r.gstPaymentMonths=r.gstPaymentMonths||[];const saved=r.gstPaymentMonths.find(x=>x.sourceId===sourceId),value={sourceId,month,reason,updatedAt:now,updatedBy:actor};
      if(saved){r.activity.push({at:now,by:actor,action:'gst_month_previous',detail:JSON.stringify(saved)});Object.assign(saved,value);}else r.gstPaymentMonths.push(value);
    }
    else if(b.action==='tax_record'){
      const tax=String(b.tax||'').toLowerCase(),kind=String(b.kind||'').toLowerCase(),effect=String(b.effect||'increase').toLowerCase(),date=String(b.date||''),month=String(b.month||date.slice(0,7)),reference=String(b.reference||'').trim(),proof=String(b.proof||'').trim();
      const allowed={gst:['payment','adjustment','amendment','unclear'],tds:['receipt','utilization','adjustment','amendment','unclear']};
      if(!allowed[tax]?.includes(kind)||!validMonth(month)||!validDate(date)||date>today)return deny(res,'Choose a valid tax ledger, entry type, month and actual date.');
      if(b.tenancyId&&!t)return deny(res,'Choose a valid related floor or leave the entry as general.');
      if(!['increase','decrease'].includes(effect))return deny(res,'Choose whether the adjustment increases or decreases the ledger balance.');
      if(kind==='unclear'?(amount<0||!Number.isFinite(amount)):!positive(amount))return deny(res,'Enter a valid positive amount (zero is allowed only for an unclear evidence note).');
      if(reason.length<8||!reference)return deny(res,'Add a clear remark and government / certificate / transaction reference.');
      if(!/^\/api\/expenses\/photo\/[a-zA-Z0-9_.-]+$/.test(proof))return deny(res,'Attach the supporting proof before recording this tax entry.');
      if(t&&month<(t.trackingFrom||t.startMonth))return deny(res,'The tax entry month is before this tenancy tracking period.');
      const entry={id:id(tax.toUpperCase()),tax,kind,effect,tenancyId:t?.id||'',month,date,amount,reference,reason,proof,createdAt:now,createdBy:actor};r.taxLedger.push(entry);
    }
    else if(b.action==='add_tenant'){
      if(!String(b.tenant||'').trim()||!String(b.floor||'').trim()||!String(b.property||'').trim())return deny(res,'Property, unit / floor and tenant name are required.');
      const configured=b.baseRent!==undefined&&b.baseRent!==null&&b.baseRent!=='',startMonth=String(b.startMonth||today.slice(0,7)),base=configured?money(b.baseRent):0;
      if(!validMonth(startMonth)||(configured&&!positive(base)))return deny(res,'Enter the agreed base rent and valid lease start month.');
      if(r.tenancies.some(x=>x.property===String(b.property).trim()&&x.floor===String(b.floor).trim()&&x.tenant===String(b.tenant).trim()&&x.startMonth===startMonth))return deny(res,'This floor and tenant already exist for that start month. Edit their existing terms instead.',409);
      t={id:id('TEN'),tenant:String(b.tenant).trim(),floor:String(b.floor).trim(),property:String(b.property).trim(),baseRent:base,startMonth,trackingFrom:startMonth,dueDay:null,cgst:9,sgst:9,tds:10,endDate:'',history:[]};r.tenancies.push(t);
    }else{
      if(!t)return deny(res,'Choose a tenant / floor.');
      if(b.action==='lease_month'){
        const month=String(b.month||''),status=String(b.status||''),reference=String(b.reference||'').trim(),proof=String(b.proof||'').trim(),configured=termsAt(t,month),base=b.baseRent===''||b.baseRent==null?money(configured.baseRent):money(b.baseRent);
        if(!validMonth(month)||!['leased','unleased','partial'].includes(status))return deny(res,'Choose the floor month and leased, unleased or partial status.');
        if(status!=='unleased'&&!positive(base))return deny(res,'Enter the agreed base rent for a leased or partial month.');
        if(status==='partial'&&!reason)return deny(res,'Explain the agreed partial-month charge.');
        if(status==='unleased'&&!reason)return deny(res,'Explain why the floor was unleased; GST and TDS will not be created for this month.');
        const value={status,baseRent:status==='unleased'?0:base,reason,reference,proof,updatedAt:now,updatedBy:actor},saved=r.leaseMonths.find(x=>x.tenancyId===t.id&&x.month===month);
        if(saved)Object.assign(saved,value);else r.leaseMonths.push({id:id('LEASE-MONTH'),tenancyId:t.id,month,...value,createdAt:now,createdBy:actor});
      }else if(b.action==='tds_month'){
        const month=String(b.month||''),status=String(b.status||''),reference=String(b.reference||b.reason||'').trim();
        if(!validMonth(month)||!['pending','verified'].includes(status))return deny(res,'Choose the rent month and TDS status.');
        if(status==='verified'&&!reference)return deny(res,'Enter the TDS submission / 26AS reference.');
        const evidence=r.tdsEvidence.find(x=>x.tenancyId===t.id&&x.month===month);
        const value={status,reference,updatedAt:now,updatedBy:actor};
        if(evidence)Object.assign(evidence,value);else r.tdsEvidence.push({id:id('TDS'),tenancyId:t.id,month,...value});
      }else if(b.action==='terms'){
        const net=b.netRent===undefined?t.netRent:(b.netRent===''||b.netRent===null?null:money(b.netRent));if(net!=null&&!positive(net))return deny(res,'Enter a positive net rent or leave it blank to calculate from taxes.');
        const base=money(b.baseRent),due=b.dueDay===''||b.dueDay==null?null:Number(b.dueDay),effective=String(b.startMonth||''),end=String(b.endDate||''),startDate=String(b.startDate||''),rates=['cgst','sgst','tds'].map(k=>Number(b[k]));
        if(!positive(base)||!validMonth(effective)||(due!==null&&(!Number.isInteger(due)||due<1||due>31))||(end&&!validDate(end))||(startDate&&!validDate(startDate))||(end&&startDate&&end<startDate))return deny(res,'Enter valid rent, effective month, due day and lease dates.');
        if(rates.some(n=>!Number.isFinite(n)||n<0||n>100))return deny(res,'Enter valid tax rates.');
        const ed=String(b.escalationDate||''),ep=Number(b.escalationPercent||0),em=Number(b.escalationEveryMonths||0),grace=Number(b.graceDays||0),notice=Number(b.noticeDays||0);
        if((ed&&!validDate(ed))||!Number.isFinite(ep)||ep<0||ep>100||!Number.isInteger(em)||em<0||em>120||!Number.isInteger(grace)||grace<0||grace>60||!Number.isInteger(notice)||notice<0||notice>730)return deny(res,'Check increase, grace-period and notice settings.');
        if((ed&&!ep)||(!ed&&ep))return deny(res,'Provide both the increase date and percentage.');
        if(ed&&ed.slice(0,7)<effective)return deny(res,'Increase must be on or after the effective month. Use the revised base for past increases.');
        const enabled=b.autoEnabled===true,autoFrom=String(b.autoFrom||t.autoFrom||today.slice(0,7)),confirmed=b.confirmed===true||!!t.confirmedAt;
        if(enabled&&(!confirmed||!due||!(b.openingConfirmed===true||t.openingConfirmed)))return deny(res,'Confirm tenancy, due day and opening balance before enabling automatic dues.');
        if(enabled&&(!validMonth(autoFrom)||(!t.autoFrom&&autoFrom<today.slice(0,7))||(t.autoFrom&&autoFrom!==t.autoFrom)))return deny(res,'Start new automation this month or later. Once set, the automation start month stays fixed. Enter reviewed historical dues separately.');
        const status=String(b.status||t.status||'active');if(!['active','upcoming','paused','ended'].includes(status))return deny(res,'Choose a valid tenancy status.');
        if(enabled&&end&&end<autoFrom+'-01')return deny(res,'Tenancy ends before automation starts. Leave automatic dues off.');
        if(t.autoEnabled&&effective<today.slice(0,7)&&!(effective===t.startMonth&&base===t.baseRent&&net===t.netRent&&due===t.dueDay&&rates.every((n,j)=>n===t[['cgst','sgst','tds'][j]])&&ed===(t.escalationDate||'')&&ep===(t.escalationPercent||0)&&em===(t.escalationEveryMonths||0)))return deny(res,'Change automated terms this month or later; correct historical charges individually.');
        if(b.email&&!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(b.email))return deny(res,'Enter a valid email address.');
        if(b.phone&&!/^\+?\d{8,15}$/.test(b.phone))return deny(res,'Use country code and digits for the phone number.');
        t.history=t.history||[];t.history.push({at:now,by:actor,before:{...t,history:undefined,versions:undefined},effectiveMonth:effective});
        t.versions=t.versions||[{effectiveMonth:t.startMonth,...Object.fromEntries(fields.map(k=>[k,t[k]]))}];
        Object.assign(t,{tenant:String(b.tenant||t.tenant).trim(),floor:String(b.floor||t.floor).trim(),property:String(b.property||t.property||'Kirti Nagar').trim(),phone:String(b.phone||'').trim(),email:String(b.email||'').trim(),baseRent:base,netRent:net,dueDay:due,startMonth:effective,trackingFrom:t.trackingFrom||t.startMonth,endDate:end,startDate,cgst:rates[0],sgst:rates[1],tds:rates[2],escalationDate:ed,escalationPercent:ep,escalationEveryMonths:em,graceDays:grace,noticeDays:notice,status,autoEnabled:enabled,autoFrom:enabled?autoFrom:t.autoFrom,openingConfirmed:b.openingConfirmed===true||t.openingConfirmed===true,reviewNote:String(b.reviewNote||''),confirmedAt:confirmed?(t.confirmedAt||now):null});
        t.versions=t.versions.filter(v=>v.effectiveMonth!==effective);t.versions.push({effectiveMonth:effective,...Object.fromEntries(fields.map(k=>[k,t[k]]))});
        if(enabled)generate(r,today,now);
      }else if(b.action==='invoice'){
        const month=String(b.month||'');if(!validMonth(month)||month<(t.trackingFrom||t.startMonth)||(t.startDate&&month<t.startDate.slice(0,7))||(t.endDate&&month>t.endDate.slice(0,7)))return deny(res,'Month is outside this tenancy / tracking period.');
        if(active(r.invoices).some(i=>i.tenancyId===t.id&&i.month===month&&!i.opening))return deny(res,'This month already has a rent charge.');
        const base=b.baseRent===''||b.baseRent==null?termsAt(t,month).baseRent:money(b.baseRent);if(!positive(base))return deny(res,'Enter the agreed base rent.');
        if((manualMonth(t,month)||(t.endDate&&month===t.endDate.slice(0,7)))&&!reason)return deny(res,'For a partial / final month or mid-month increase, explain the agreed rent.');
        makeInvoice(r,t,month,base,reason,now);
      }else if(b.action==='opening'){
        if(b.amount===''||b.amount==null||!Number.isFinite(amount)||amount<0||!requireDate()||!reason||b.date>=String(t.autoFrom||t.startMonth)+'-01')return deny(res,'Enter a confirmed nonnegative opening balance, date before tracking, and note.');
        if(active(r.invoices).some(i=>i.tenancyId===t.id&&i.opening)||(t.openingRecordedAt&&!r.invoices.some(i=>i.tenancyId===t.id&&i.opening&&i.voidedAt)))return deny(res,'Opening balance already recorded. Correct its charge rather than entering twice.');
        if(amount)r.invoices.push({id:id('OPEN'),tenancyId:t.id,month:b.date.slice(0,7),dueDate:b.date,bankDue:amount,opening:true,reason,createdAt:now});t.openingConfirmed=true;t.openingRecordedAt=now;t.openingNote=reason;
      }else if(b.action==='clear_security_opening'){
        if(!Number.isSafeInteger(b.revision))return deny(res,'Refresh the register and confirm its current revision before removing an opening security balance.',409);
        if(t.securityOpening==null)return deny(res,'This opening security balance is already removed or was never entered. Refresh the register.',409);
        const expected=Number(b.expectedSecurityOpening),current=Number(t.securityOpening),expectedDate=String(b.expectedSecurityOpeningDate||''),currentDate=String(t.securityOpeningDate||'');
        const precise=value=>Number.isFinite(value)&&Number.isSafeInteger(Math.round(value*100))&&Math.abs(value*100-Math.round(value*100))<.00001&&value>=0;
        if(!Object.prototype.hasOwnProperty.call(b,'expectedSecurityOpening')||!['number','string'].includes(typeof b.expectedSecurityOpening)||!['number','string'].includes(typeof t.securityOpening)||String(b.expectedSecurityOpening).trim()===''||!precise(expected)||!precise(current)||expected!==current||typeof b.expectedSecurityOpeningDate!=='string'||expectedDate!==currentDate)return deny(res,'The opening security amount or date changed. Refresh and review the current balance before removing it.',409);
        if(reason.length<10)return deny(res,'Explain why this opening security balance is duplicated or incorrect (at least 10 characters).');
        if(t.securityOpeningCorrections!=null&&!Array.isArray(t.securityOpeningCorrections))return deny(res,'The prior opening correction history needs review. Nothing was removed.',409);
        const before={securityOpening:t.securityOpening,securityOpeningDate:currentDate},after={securityOpening:null,securityOpeningDate:''};
        const preview={...r,tenancies:r.tenancies.map(item=>item===t?{...item,...after}:item)};
        if(!securityTimelineValid(preview,t.id))return deny(res,'Removing this opening would leave security negative on an earlier date. Resolve dependent security settlements or refunds first.',409);
        openingCorrection={id:id('SEC-OPEN-CORRECTION'),at:now,by:actor,reason,before,after};
        Object.assign(t,after,{securityOpeningCorrections:[...(t.securityOpeningCorrections||[]),openingCorrection]});
      }else if(['deposit','refund_deposit'].includes(b.action)){
        if(!positive(amount)||!requireDate()||!reason)return deny(res,'Enter a positive security amount, actual date and reference.');
        if(b.action==='refund_deposit'&&amount>depositBalance(r,t.id))return deny(res,'Refund exceeds security held.');
        r.deposits.push({id:id('SEC'),tenancyId:t.id,amount:b.action==='deposit'?amount:-amount,date:b.date,reason,createdAt:now});
      }else if(b.action==='advance'){
        const rec=receiptFor(b.receiptId);if(!rec||rec.date>today||!positive(amount)||amount>money(rec.amount-receiptUsage(r,rec.id))||!reason)return deny(res,'Choose an available received receipt, amount and note.');
        r.credits.push({id:id('CREDIT'),tenancyId:t.id,receiptId:rec.id,amount,date:rec.date,reason,createdAt:now});
      }else if(b.action==='security'){
        return deny(res,'Security set-offs require a submitted request and Owner approval. Open Reports > VARDHAN > Rental Register > Security > Set off against rent.',409);
      }else if(['receipt','credit','split_receipt'].includes(b.action)){
        const pieces=b.action==='split_receipt'?b.splits:[{invoiceId:b.invoiceId,amount}];
        if(!Array.isArray(pieces)||!pieces.length||pieces.length>60||!requireDate()||!reason)return deny(res,'Provide allocations, valid settlement date and remark.');
        const kind=b.action==='split_receipt'?'receipt':b.action,rec=kind==='receipt'?receiptFor(b.receiptId):null,c=kind==='credit'?active(r.credits).find(x=>x.id===b.creditId&&x.tenancyId===t.id):null,total=sum(pieces.map(x=>({amount:money(x.amount)})));
        if(!positive(total))return deny(res,'Enter positive allocation amounts.');
        if(kind==='receipt'&&(!rec||total>money(rec.amount-receiptUsage(r,rec.id))||b.date<rec.date))return deny(res,'Receipt unavailable, allocation exceeds its balance, or settlement precedes receipt.');
        if(kind==='credit'&&(!c||total>creditBalance(r,c)||b.date<c.date))return deny(res,'Insufficient advance credit on this date.');
        if(kind==='security'){const held=money((t.securityOpeningDate<=b.date?Number(t.securityOpening||0):0)+sum(active(r.deposits).filter(x=>x.tenancyId===t.id&&x.date<=b.date))-sum(active(r.allocations).filter(x=>x.tenancyId===t.id&&x.kind==='security')));if(total>held)return deny(res,'Insufficient security deposit balance on this date.');}
        const seen=new Set();for(const p of pieces){const i=active(r.invoices).find(x=>x.id===p.invoiceId&&(b.action==='split_receipt'||x.tenancyId===t.id)&&(!rec||!rec.tenancyId||x.tenancyId===rec.tenancyId)),amt=money(p.amount);if(!i||seen.has(i.id)||!positive(amt)||amt>outstanding(r,i))return deny(res,'Use distinct charges and amounts within their outstanding balances for the receipt tenant.');seen.add(i.id);}
        for(const p of pieces){const i=r.invoices.find(x=>x.id===p.invoiceId);r.allocations.push({id:id('RA'),tenancyId:i.tenancyId,invoiceId:i.id,kind,receiptId:rec?rec.id:'',creditId:c?c.id:'',amount:money(p.amount),date:b.date,reason,createdAt:now});}
      }else if(b.action==='reverse'){
        const collection={allocation:r.allocations,credit:r.credits,deposit:r.deposits}[b.kind],x=collection&&active(collection).find(x=>x.id===b.id&&x.tenancyId===t.id);
        if(!x||!reason)return deny(res,'Choose an active entry and provide a correction reason.');if(b.kind==='credit'&&active(r.allocations).some(a=>a.creditId===x.id))return deny(res,'Reverse credit settlements before releasing the advance.');
        x.reversedAt=now;x.reversedBy=actor;x.reversalReason=reason;if(depositBalance(r,t.id)<0)return deny(res,'Reverse security settlements / refunds before removing this deposit.');
      }else if(b.action==='void_invoice'){
        const i=active(r.invoices).find(x=>x.id===b.invoiceId&&x.tenancyId===t.id);if(!i||!reason)return deny(res,'Choose a charge and explain the correction.');if(active(r.allocations).some(a=>a.invoiceId===i.id))return deny(res,'Reverse settlements before voiding this charge.');i.voidedAt=now;i.voidedBy=actor;i.voidReason=reason;
      }else if(['followup','pause','tds'].includes(b.action)){
        const i=active(r.invoices).find(x=>x.id===b.invoiceId&&x.tenancyId===t.id);if(!i)return deny(res,'Choose a rent charge.');
        if(b.action==='pause'){if(b.until&&(!validDate(b.until)||b.until<today))return deny(res,'Choose a review date today or later.');if(!reason)return deny(res,'Explain the pause or resumption.');i.pauseUntil=b.until||'';i.pauseReason=reason;}
        else if(b.action==='tds'){if(!['pending','verified','not_applicable'].includes(b.status)||!reason)return deny(res,'Choose TDS evidence status and reference.');i.tdsStatus=b.status;i.tdsReference=reason;}
        else{if(b.until&&(!validDate(b.until)||b.until<today))return deny(res,'Choose a promised-payment date today or later.');if(!['called','whatsapp','email','other'].includes(b.channel)||!reason)return deny(res,'Choose contact channel and note.');if(r.reminders.some(x=>x.invoiceId===i.id&&x.date===today&&x.channel===b.channel))return deny(res,'This contact is already logged today.');if(b.until){i.pauseUntil=b.until;i.pauseReason=reason;}r.reminders.push({id:id('REM'),invoiceId:i.id,date:today,channel:b.channel,kind:'contact',reason,by:actor,at:now});}
      }else return deny(res,'Unknown rental action.');
    }
    if(t&&!securityTimelineValid(r,t.id))return deny(res,'This correction would leave security negative on an earlier date. Review dated deposits and settlements.');
    r.activity.push({at:now,by:actor,action:b.action,tenancyId:t&&t.id,detail:reason||'Updated rental register.'});r.revision++;s.rentals=r;audit(s,req,'RENTAL_'+String(b.action).toUpperCase(),'rental',t?t.id:'register',openingCorrection?{before:openingCorrection.before,after:openingCorrection.after,note:reason,correctionId:openingCorrection.id}:{after:b});saveStore(s);res.json(openingCorrection?{...snapshot(s,today),tenancyId:t.id}:{success:true,tenancyId:t&&t.id,revision:r.revision});
  });return {tick,start};
}
module.exports={applyLujSeptemberRepair,register,state,depositBalance,outstanding,creditBalance,receiptUsage,receiptRemovalError,securityTimelineValid,snapshot,generate,termsAt,indiaDate,applySourceOverride,applyMonthlyControlMigration,applyOnlySupplementsDuplicateRepair,applyHistoricalRentRegisterMigration,applyLujOFabCanonicalMigration,applyAjaybirAgreementRepair};
