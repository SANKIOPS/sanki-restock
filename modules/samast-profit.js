'use strict';
const {money}=require('./physical-bank-balance');
const {termsAt}=require('./rental-register');
const historicalRent=require('./samast-historical-rent-register');
const list=value=>Array.isArray(value)?value:Object.values(value||{});
const validMonth=value=>/^\d{4}-(?:0[1-9]|1[0-2])$/.test(String(value||''));
const daysInMonth=month=>new Date(Date.UTC(+month.slice(0,4),+month.slice(5,7),0)).getUTCDate();
const activeInvoice=invoice=>invoice&&invoice.voidedAt==null&&invoice.reversedAt==null&&!invoice.opening&&validMonth(invoice.month);
const tenantIdentity=value=>String(value||'').toLowerCase().replace(/private|limited|\bpvt\b|\bltd\b/g,'').replace(/[^a-z0-9]/g,'').replace(/global$/,'');
const floorIdentity=value=>String(value||'').trim().toLowerCase().replace(/\s+floor$/,'').replace(/[^a-z0-9]/g,'');
function monthWindow(tenancy,month){
 if(!tenancy||tenancy.status==='ended'&&!tenancy.endDate)return null;
 const start=String(tenancy.startDate||((tenancy.trackingFrom||tenancy.startMonth||'')+'-01')),end=String(tenancy.endDate||''),last=daysInMonth(month);
 if(start.slice(0,7)>month||end&&end.slice(0,7)<month)return null;
 const first=start.slice(0,7)===month?Math.max(1,Math.min(last,Number(start.slice(8))||1)):1;
 const final=end.slice(0,7)===month?Math.max(first,Math.min(last,Number(end.slice(8))||last)):last;
 return {first,final,days:final-first+1,totalDays:last,factor:(final-first+1)/last};
}
function rates(terms){
 let gst=Number(terms.cgst||0)+Number(terms.sgst||0),tds=Number(terms.tds||0);
 // The imported rent sheet supplies base and net amounts but no split rates.
 // Its 1.08 net factor is the configured 18% GST less 10% TDS arrangement.
 if(terms.netRent!=null&&!gst&&!tds){gst=18;tds=10;}
 return {gst,tds};
}
function desiredRentEntries(store,months){
 const rental=store&&store.rentals,tenancies=list(rental&&rental.tenancies).filter(tenancy=>tenancy&&!tenancy.voidedAt&&!tenancy.mergedInto),invoices=list(rental&&rental.invoices).filter(activeInvoice),evidence=list(rental&&rental.tdsEvidence),controls=list(rental&&rental.leaseMonths),entries=[],historicalRows=historicalRent.forStoreMonths(store,months);
 for(const row of historicalRows)entries.push({id:row.id,reference:row.id,date:row.chargeDate,kind:'rent_due',entity:'SAMAST',category:'Rent to collect',description:row.tenant+' · '+row.floor+' · Historical proof-backed rent register',tenant:row.tenant,floor:row.floor,gstin:row.gstin,tenancyId:row.tenancyId,payer:row.tenant,account:'',amount:row.netRent,profitKind:'rent_due',baseDue:row.baseRent,baseRent:0,gst:0,tds:0,received:0,unassignedRent:0,desiredNet:row.netRent,rentDifference:row.netRent,gstExpected:row.totalGst,gstPending:row.totalGst,tdsExpected:row.tds,tdsVerified:0,tdsPending:row.tds,tdsEvidenceStatus:'pending',tdsReference:'',expense:0,salary:0,profit:0,gstPaid:0,incomeTaxPaid:0,gstAdjustment:0,tdsRecorded:0,tdsUtilized:0,tdsAdjustment:0,leaseStatus:'historical_register',leaseReason:'Owner-provided historical rent register',leaseReference:row.id,leaseProof:'',historicalRegister:true,immutable:true});
 for(const month of months)for(const tenancy of tenancies){
  if(historicalRows.some(row=>row.month===month&&(row.tenancyId===tenancy.id||row.linkedTenancyId===tenancy.id||floorIdentity(row.floor)===floorIdentity(tenancy.floor)&&tenantIdentity(row.tenant)===tenantIdentity(tenancy.tenant))))continue;
  const window=monthWindow(tenancy,month);if(!window)continue;
  const terms=termsAt(tenancy,month),invoice=invoices.find(item=>item.tenancyId===tenancy.id&&item.month===month),control=controls.find(item=>!item.voidedAt&&item.tenancyId===tenancy.id&&item.month===month),configured=rates(terms);if(control?.status==='unleased'||(!control&&!invoice&&month<(tenancy.trackingFrom||tenancy.startMonth||'')))continue;
  let baseDue,gstExpected,tdsExpected,desiredNet,source;
  if(control){
   baseDue=money(Number(control.baseRent)||0);tdsExpected=money(baseDue*configured.tds/100);gstExpected=money(baseDue*configured.gst/100);desiredNet=money(baseDue+gstExpected-tdsExpected);
   source='Reviewed month status · '+(control.status==='partial'?'partial agreed charge':'leased full agreed charge');
  }else if(invoice){
   // October/November Ajaybir charges created by the former receipt-derived
   // rule must never override the registered ₹58,000 agreement. The one-time
   // register repair fixes persisted rows; this guard also keeps reporting
   // correct before/while that migration runs.
   const repairedAgreement=tenancy.id==='sheet-top'&&['2026-10','2026-11'].includes(month)&&Math.abs(Number(invoice.baseRent||0)-Number(terms.baseRent||0))>.01;
   baseDue=money(repairedAgreement?Number(terms.baseRent||0):Number(invoice.baseRent)||0);tdsExpected=money(baseDue*configured.tds/100);
   gstExpected=money(baseDue*configured.gst/100);desiredNet=money(baseDue+gstExpected-tdsExpected);source='Monthly base-rent charge';
  }else{
   baseDue=money(Number(terms.baseRent||0)*window.factor);tdsExpected=money(baseDue*configured.tds/100);
   gstExpected=money(baseDue*configured.gst/100);desiredNet=money(baseDue+gstExpected-tdsExpected);
   source=window.factor===1?'Tenant base-rent setup':'Tenant base-rent setup · automatic '+window.days+'/'+window.totalDays+' day proration';
  }
  const saved=evidence.find(item=>item.tenancyId===tenancy.id&&item.month===month),status=saved?.status||invoice?.tdsStatus||'pending',reference=saved?.reference||invoice?.tdsReference||'',tdsVerified=status==='verified'?tdsExpected:0;
  entries.push({id:invoice?.id||'RENT-DESIRED-'+tenancy.id+'-'+month,reference:invoice?.id||control?.reference||tenancy.id+'/'+month,date:invoice?.dueDate||month+'-01',kind:'rent_due',entity:'SAMAST',category:'Rent to collect',description:(tenancy.tenant||'Tenant')+' · '+(control?.floor||tenancy.floor||month)+' · '+source,tenant:tenancy.tenant||'',floor:control?.floor||tenancy.floor||'',tenancyId:tenancy.id,payer:tenancy.tenant||'',account:'',amount:desiredNet,profitKind:'rent_due',baseDue,baseRent:0,gst:0,tds:0,received:0,unassignedRent:0,desiredNet,rentDifference:desiredNet,gstExpected,gstPending:gstExpected,tdsExpected,tdsVerified,tdsPending:money(tdsExpected-tdsVerified),tdsEvidenceStatus:status,tdsReference:reference,expense:0,salary:0,profit:0,gstPaid:0,incomeTaxPaid:0,gstAdjustment:0,tdsRecorded:0,tdsUtilized:0,tdsAdjustment:0,leaseStatus:control?.status||'automatic',leaseReason:control?.reason||'',leaseReference:control?.reference||'',leaseProof:control?.proof||''});
 }
 return entries;
}
function receiptSplit(store,receipt,due,previousReceived=0){
 if(receipt.requiresClassification)return null;
 if(!due&&!receipt.tenancyId){const received=money(Number(receipt.amount)||0),baseRent=money(received/1.08),tds=money(baseRent*.10),gst=money(received-baseRent+tds);return {tenancy:{tenant:receipt.payer||receipt.source||'',floor:''},received,baseRent,gst,tds,covered:0,excess:received,calculationSource:'Unassigned rent estimate · tenant agreement still required'};}
 if(receipt.rentComponents&&due){const c=receipt.rentComponents,componentNet=money(Number(c.baseRent||0)+Number(c.gst||0)-Number(c.tds||0)),agrees=Math.abs(componentNet-Number(due.desiredNet||0))<=.01,month=String(receipt.rentMonth||receipt.month||receipt.date||'').slice(0,7),agreementRepair=receipt.tenancyId==='sheet-top'&&['2026-10','2026-11'].includes(month)&&!agrees;if(!agreementRepair&&(c.approvalId||agrees)){const received=money(receipt.amount),net=Number(due.desiredNet)||0,covered=money(Math.min(Math.max(0,net-previousReceived),received));return {tenancy:list(store.rentals?.tenancies).find(t=>t.id===receipt.tenancyId)||{},received,baseRent:money(c.baseRent),gst:money(c.gst),tds:money(c.tds),covered,excess:money(received-covered),calculationSource:'Confirmed reconciliation split'+(c.approvalId?' · Owner-approved exception':'')};}}
 if(!due||due.tenancyId!==receipt.tenancyId)return null;
 const tenancy=list(store?.rentals?.tenancies).find(item=>item.id===receipt.tenancyId)||{tenant:receipt.payer||receipt.source||'',floor:''};
 const received=money(Number(receipt.amount)||0),net=Number(due.desiredNet)||0;if(net<=0)return null;
 // The agreement determines base rent and tax. Bank cash only settles that
 // agreed receivable; it must never manufacture a larger base rent. Any cash
 // above the remaining contractual net is retained visibly as excess/advance.
 const before=Math.min(net,Math.max(0,Number(previousReceived)||0)),after=Math.min(net,before+received),portion=(after-before)/net;
 return {tenancy,received,baseRent:money(due.baseDue*portion),gst:money(due.gstExpected*portion),tds:money(due.tdsExpected*portion),covered:money(after-before),excess:money(received-(after-before)),calculationSource:'Agreed base rent'};
}

function historicalReceiptEntries(rows,zero,from,to){
 const entries=[];
 for(const row of rows){
  let receivedBefore=0;
  const payments=row.receiptBreakdown||[{amount:row.actualReceived,date:row.receivedDate,reference:row.id}];
  for(const [index,payment] of payments.entries()){
   const before=Math.min(row.netRent,receivedBefore),after=Math.min(row.netRent,receivedBefore+payment.amount),covered=money(after-before);
   const component=amount=>money(money(amount*after/row.netRent)-money(amount*before/row.netRent));
   const baseRent=row.netRent>0?component(row.baseRent):0,gst=row.netRent>0?component(row.totalGst):0,tds=row.netRent>0?component(row.tds):0,excess=money(payment.amount-covered),suffix=row.receiptBreakdown?'/'+index:'';
   receivedBefore+=payment.amount;
   if(payment.date>=from&&payment.date<=to)entries.push({...zero,id:row.id+'/RECEIPT'+suffix,reference:payment.reference,date:payment.date,kind:'income',entity:'SAMAST',category:'Rental income',description:row.tenant+' · '+row.floor+' · Historical rent register receipt',account:payment.account||'',amount:baseRent,profitKind:'rent',tenant:row.tenant,floor:row.floor,gstin:row.gstin,tenancyId:row.tenancyId,payer:row.tenant,received:payment.amount,baseRent,gst,tds,gstPending:-gst,profit:baseRent,excessRentReceipt:excess,calculationSource:'Historical agreed base rent',bankReference:payment.bankReference||payment.reference,bankDescription:payment.bankDescription||'Owner-provided SAMAST rent register',sourceReceiptId:payment.reference,proof:payment.proof||'',proofs:[],historicalRegister:true,immutable:true,rentMonth:row.month,agreedBaseRent:row.baseRent,agreedGst:row.totalGst,agreedTds:row.tds,agreedNetRent:row.netRent,agreedBalance:money(row.netRent-payments.filter(p=>p.date<=to).reduce((n,p)=>n+p.amount,0))});
   if(payment.date<=to)entries.push({...zero,id:row.id+'/SETTLED'+suffix,reference:payment.reference,date:row.chargeDate,kind:'rent_settlement',profitKind:'rent_settlement',receiptDate:payment.date,settled:covered,tenant:row.tenant,floor:row.floor,tenancyId:row.tenancyId,description:'Historical rent received '+payment.date+' for '+row.month,amount:covered,rentDifference:-covered,historicalRegister:true,immutable:true});
  }
 }
 return entries;
}

function payrollEarnedEntries(salary,months,from,to,zero){
 const compute=require('./salary')._computeMonth,entries=[];
 if(!salary||!salary.employees||!Object.keys(salary.employees).length)return entries;
 for(const month of months){
  const totalDays=daysInMonth(month),start=month+'-01',end=month+'-'+String(totalDays).padStart(2,'0'),lo=from>start?from:start,hi=to<end?to:end;
  if(lo>hi)continue;
  const days=Math.round((Date.parse(hi)-Date.parse(lo))/86400000)+1;
  for(const row of require('./samast-payroll-period').periodRows(salary,month,from,to)){
   const amount=money(Number(row.periodAmount||0));if(!amount)continue;
   entries.push({...zero,id:'PAYROLL-'+month+'-'+row.id,reference:month+'/'+row.id,date:hi,kind:'expense',entity:'SAMAST',category:'Live Payroll salary',description:row.name+' · '+row.periodBasis,vendor:row.name,amount,profitKind:'salary',salary:amount,profit:-amount,payrollMonth:month,paidDays:row.paidDays,monthlySalary:row.salary,salaryAdjustment:row.salaryAdjustment||0,calculationSource:row.periodBasis,salaryEstimated:row.estimated});
  }
 }
 return entries;
}
// Classify only explicit tax remittances, not professional/compliance service fees.
function taxKind(record){
 if(record.taxType==='gst')return 'gstPaid';
 const category=String(record.ledger||record.category||'').trim(),description=[record.particulars,record.description,record.reconciliationSource?.bankDescription].filter(Boolean).join(' ');
 if(/^(?:gst|goods and services tax)\s*(?:paid|payment|remittance|challan)$/i.test(category)||(/^gst fee$/i.test(category)&&/\bGST\s*\//i.test(description)))return 'gstPaid';
 if(/\b(?:self[ -]?assess(?:ed|ment)\s+i\.?\s*t\.?|income[ -]?tax|self[ -]?assess(?:ed|ment)(?: income)? tax|advance income[ -]?tax)\b/i.test(category)&&!/consult|professional|filing|preparation|service/i.test(category))return 'incomeTaxPaid';
 return '';
}
// Receipt reporting only. Calculated tax components are never written back to accounting.
function build(store,{from,to,receipts,costs,salary={},includeCarry=true,gstPaymentRows=null}){
 const salaryLinks=new Set(list(salary.salaryPayments).filter(payment=>payment.active!==false&&!payment.accountingExcluded).map(payment=>payment.linkedLedgerEntryId).filter(Boolean)),entries=[];
 const zero={baseDue:0,baseRent:0,gst:0,tds:0,received:0,unassignedRent:0,desiredNet:0,rentDifference:0,gstExpected:0,gstPending:0,tdsExpected:0,tdsVerified:0,tdsPending:0,expense:0,salary:0,profit:0,gstPaid:0,gstLateFee:0,gstInterest:0,incomeTaxPaid:0,gstAdjustment:0,tdsRecorded:0,tdsUtilized:0,tdsAdjustment:0,gstApplied:0};
 const selectedMonths=[];for(let month=from.slice(0,7);month<=to.slice(0,7);){selectedMonths.push(month);const next=new Date(month+'-01T00:00:00Z');next.setUTCMonth(next.getUTCMonth()+1);month=next.toISOString().slice(0,7);}
 const manager=require('./samast-receipt-management');
 const allReceipts=[...new Map([...list(store.receipts).filter(r=>manager.eligible(store,r)),...receipts].map(r=>[r.id,r])).values()].filter(r=>r.date<=to).flatMap(r=>manager.rentPortions(store,r,to));
 const allMonths=[...new Set([...selectedMonths,...allReceipts.map(r=>String(r.rentMonth||r.month||r.date).slice(0,7))])];
 const allDues=desiredRentEntries(store,allMonths),rentDues=allDues.filter(r=>selectedMonths.includes(r.date.slice(0,7)));entries.push(...rentDues);
 const historicalRows=historicalRent.forStoreMonths(store,allMonths),historicalKeys=new Set(historicalRows.filter(row=>!row.receiptSupersededBy).map(row=>row.tenancyId+'|'+row.month));entries.push(...historicalReceiptEntries(historicalRows,zero,from,to).filter(e=>e.kind!=='rent_settlement'||selectedMonths.includes(e.date.slice(0,7))));
 const coverage=new Map();
 for(const receipt of allReceipts.slice().sort((a,b)=>String(a.date+a.id).localeCompare(String(b.date+b.id)))){
  const received=money(Number(receipt.amount)||0),month=String(receipt.rentMonth||receipt.month||receipt.date||'').slice(0,7),key=(receipt.tenancyId||'')+'|'+month,due=allDues.find(row=>row.tenancyId===receipt.tenancyId&&row.date.startsWith(month)),before=coverage.get(key)||0,split=receiptSplit(store,receipt,due,before),common={...zero,id:receipt.id,reference:receipt.id,date:receipt.date,kind:'income',entity:'SAMAST',category:'Rental income',description:receipt.particulars||receipt.description||receipt.note||receipt.source||receipt.payer||'Rent receipt',account:receipt.account||'',received,rentDifference:0,rentMonth:month,sourceReceiptId:receipt.sourceReceiptId||receipt.id,proof:receipt.proof||receipt.paymentProof||'',proofs:receipt.proofs||receipt.paymentProofs||[],bankReference:receipt.bankReconciliationEvidence?.reference||receipt.bankReference||'',bankDescription:receipt.bankReconciliationEvidence?.description||'',payer:receipt.payer||receipt.receivedFrom||receipt.source||'',tenancyId:receipt.tenancyId||'',approvalId:receipt.rentComponents?.approvalId||''};
  if(receipt.historicalRegisterId||historicalKeys.has(key))continue;
  if(!split&&receipt.date>=from)entries.push({...common,amount:received,profitKind:'rent_unassigned',unassignedRent:received});
  else if(split){if(due)Object.assign(common,{agreedBaseRent:due.baseDue,agreedGst:due.gstExpected,agreedTds:due.tdsExpected,agreedNetRent:due.desiredNet});coverage.set(key,before+received);if(selectedMonths.includes(month))entries.push({...zero,id:receipt.id+'/SETTLED',reference:receipt.sourceReceiptId||receipt.id,date:month+'-01',kind:'rent_settlement',profitKind:'rent_settlement',receiptDate:receipt.date,settled:split.covered,proof:receipt.proof||'',tenant:split.tenancy.tenant,floor:split.tenancy.floor,tenancyId:receipt.tenancyId,description:'Rent received '+receipt.date+' for '+month,amount:split.covered,rentDifference:-split.covered});if(receipt.date>=from)entries.push({...common,amount:split.baseRent,profitKind:'rent',tenant:split.tenancy.tenant||'',floor:due?.floor||split.tenancy.floor||'',baseRent:split.baseRent,gst:split.gst,tds:split.tds,gstPending:-split.gst,profit:split.baseRent,excessRentReceipt:split.excess,calculationSource:split.calculationSource});}
 }
 for(const allocation of list(store.rentals?.allocations).filter(a=>!a.reversedAt&&!a.voidedAt&&a.kind==='security'&&a.date<=to)){
  const invoice=list(store.rentals?.invoices).find(i=>i.id===allocation.invoiceId&&!i.voidedAt);if(!invoice)continue;
  if(allocation.date>=from&&allocation.date<=to){const t=list(store.rentals.tenancies).find(t=>t.id===allocation.tenancyId)||{},base=money(allocation.amount/1.08),tds=money(base*.10),gst=money(allocation.amount-base+tds);entries.push({...zero,id:allocation.id+'/RENT',reference:allocation.id,date:allocation.date,rentMonth:invoice.month,kind:'security_adjustment',profitKind:'rent',tenant:t.tenant,floor:t.floor,tenancyId:allocation.tenancyId,description:allocation.reason,baseRent:base,gst,tds,profit:base,received:0,securityApplied:allocation.amount,approvalId:allocation.approvalId||'',netSettled:allocation.amount,calculationSource:'Security adjusted against rent; no bank receipt'});}
  if(selectedMonths.includes(invoice.month))entries.push({...zero,id:allocation.id,reference:allocation.id,date:invoice.month+'-01',receiptDate:allocation.date,kind:'security_settlement',profitKind:'rent_settlement',tenancyId:allocation.tenancyId,description:'Security applied to rent · '+allocation.reason,amount:allocation.amount,settled:allocation.amount,rentDifference:-allocation.amount});
 }
 const gstAllocationRecords=list(store.rentals?.gstAllocations);
 for(const record of costs){
  if(store.expenses?.[String(record.id).split('/')[0]]?.securityRefund)continue;
  const isSalary=record.kind==='salary'||salaryLinks.has(record.id)||[...salaryLinks].some(id=>String(record.id).startsWith(id+'/'))||/\bsalar(?:y|ies)\b/i.test(record.category||''),payroll=list(salary.salaryPayments).find(payment=>String(record.id).startsWith(payment.id+'/')),amount=money(record.expenses),tax=taxKind(record),allocation=gstAllocationRecords.find(item=>item.sourceId===record.id),allocationRows=list(allocation?.allocations||store.expenses?.[String(record.id).split('/')[0]]?.gstAllocations),lateFee=money(allocationRows.filter(item=>item.kind==='late_fee').reduce((sum,item)=>sum+Number(item.amount||0),0)),interest=money(allocationRows.filter(item=>item.kind==='interest').reduce((sum,item)=>sum+Number(item.amount||0),0)),gstPrincipal=tax==='gstPaid'&&allocationRows.length?money(amount-lateFee-interest):amount,operatingTaxCost=money(lateFee+interest),profitKind=tax?'tax':isSalary?'salary':'expense';
  if(isSalary)continue;
  entries.push({...record,...zero,proof:record.proof||payroll?.proofs?.[0]||'',proofs:payroll?.proofs||[],vendor:record.vendor||payroll?.employeeName||salary.employees?.[payroll?.empId]?.name||'',kind:'expense',entity:'SAMAST',amount,profitKind,expense:profitKind==='expense'?amount:operatingTaxCost,salary:profitKind==='salary'?amount:0,profit:tax?-operatingTaxCost:-amount,gstLateFee:lateFee,gstInterest:interest,...(tax?{[tax]:tax==='gstPaid'?gstPrincipal:amount}:{})});
 }
 for(const record of list(store&&store.rentals&&store.rentals.taxLedger).filter(item=>!item.voidedAt&&item.date>=from&&item.date<=to)){
  const signed=['adjustment','amendment'].includes(record.kind)?(record.effect==='decrease'?-1:1)*money(record.amount):0,values={};
  if(record.tax==='gst'){if(record.kind==='payment')values.gstPaid=money(record.amount);if(signed)values.gstAdjustment=signed;}
  if(record.tax==='tds'){if(record.kind==='receipt')values.tdsRecorded=money(record.amount);if(record.kind==='utilization')values.tdsUtilized=money(record.amount);if(signed)values.tdsAdjustment=signed;}
  entries.push({...zero,...values,id:record.id,reference:record.reference,date:record.date,kind:'tax_ledger',entity:'SAMAST',category:String(record.tax||'').toUpperCase()+' '+record.kind,description:record.reason,tenancyId:record.tenancyId||'',amount:money(record.amount),profitKind:'tax_ledger',proof:record.proof||'',tax:record.tax,taxEntryKind:record.kind,effect:record.effect,createdBy:record.createdBy||''});
 }
 const gstPayments=gstPaymentRows||require('./samast-gst-payments').sources(store,to);
 for(const payment of gstPayments){const saved=gstAllocationRecords.find(item=>item.sourceId===payment.id),allocations=list(saved?.allocations||store.expenses?.[payment.id.split('/')[0]]?.gstAllocations),liability=allocations.filter(item=>(item.kind||'liability')==='liability');if(allocations.length){for(const portion of liability.filter(item=>selectedMonths.includes(item.month)))entries.push({...zero,id:payment.id+'/GST-MONTH/'+portion.tenancyId+'/'+portion.month,reference:payment.id,date:portion.month+'-01',paymentDate:payment.date,kind:'gst_application',profitKind:'gst_application',amount:portion.amount,gstApplied:portion.amount,description:payment.description||'GST payment applied to tax month'});}else if(selectedMonths.includes(payment.month))entries.push({...zero,id:payment.id+'/GST-MONTH',reference:payment.id,date:payment.month+'-01',paymentDate:payment.date,kind:'gst_application',profitKind:'gst_application',amount:payment.amount,gstApplied:payment.amount,description:payment.description||'GST payment applied to tax month'});}
 entries.push(...payrollEarnedEntries(salary,selectedMonths,from,to,zero));
 const fields=['baseDue','baseRent','expense','salary','profit','gst','tds','received','unassignedRent','desiredNet','rentDifference','gstExpected','gstPending','tdsExpected','tdsVerified','tdsPending','gstPaid','gstLateFee','gstInterest','incomeTaxPaid','gstAdjustment','tdsRecorded','tdsUtilized','tdsAdjustment','gstApplied'];
 const total=rows=>Object.fromEntries(fields.map(key=>[key,money(rows.reduce((sum,row)=>sum+(row[key]||0),0))]));
 const gstEvidencePending=rows=>money(rows.filter(row=>row.gstPaid&&!row.proof&&!list(row.proofs).length&&!row.bankReference&&!row.bankReconciliationEvidence?.reference&&!row.reconciliationSource?.bankReference).reduce((sum,row)=>sum+row.gstPaid,0));
 const status=values=>values.tdsExpected<=0?'Not applicable':values.tdsVerified>=values.tdsExpected?'Submitted':values.tdsVerified>0?'Partly submitted':'Pending';
 const months=[];
 for(let month=from.slice(0,7);month<=to.slice(0,7);){
  const start=month+'-01',next=new Date(start+'T00:00:00Z');next.setUTCMonth(next.getUTCMonth()+1);const nextMonth=next.toISOString().slice(0,7),end=new Date(next.getTime()-86400000).toISOString().slice(0,10),values=total(entries.filter(row=>row.date.startsWith(month)));
  if(values.unassignedRent>0)for(const key of ['baseRent','gst','tds','profit'])values[key]=null;
  {values.gstAccrued=money(values.gstExpected+values.gstAdjustment);values.gstLiability=money(Math.max(0,values.gstAccrued-values.gstApplied));values.gstCredit=money(Math.max(0,values.gstApplied-values.gstAccrued));values.gstEvidencePending=gstEvidencePending(entries.filter(row=>row.date.startsWith(month)));}
  {values.tdsVerified=money(values.tdsVerified+values.tdsRecorded);values.tdsPending=money(Math.max(0,values.tdsExpected-values.tdsVerified));values.tdsAvailable=money(values.tdsRecorded+values.tdsAdjustment-values.tdsUtilized);}
  values.netIncomeFivePercent=values.profit==null?null:money(Math.max(0,values.profit)*.05);
  months.push({month,from:from>start?from:start,to:to<end?to:end,partial:from>start||to<end,taxSplitComplete:values.unassignedRent===0,tdsStatus:status(values),...values});month=nextMonth;
 }
 const totals=total(entries);if(totals.unassignedRent>0)for(const key of ['baseRent','gst','tds','profit'])totals[key]=null;{totals.gstAccrued=money(totals.gstExpected+totals.gstAdjustment);totals.gstLiability=money(Math.max(0,totals.gstAccrued-totals.gstApplied));totals.gstCredit=money(Math.max(0,totals.gstApplied-totals.gstAccrued));totals.gstEvidencePending=gstEvidencePending(entries);}{totals.tdsVerified=money(totals.tdsVerified+totals.tdsRecorded);totals.tdsPending=money(Math.max(0,totals.tdsExpected-totals.tdsVerified));totals.tdsAvailable=money(totals.tdsRecorded+totals.tdsAdjustment-totals.tdsUtilized);}totals.tdsStatus=status(totals);totals.netIncomeFivePercent=totals.profit==null?null:money(Math.max(0,totals.profit)*.05);
 const taxableProfit=totals.profit==null?null:money(Math.max(0,totals.profit));
 const rental=store&&store.rentals||{},security=list(rental.deposits).concat(list(rental.allocations).filter(item=>item.kind==='security')).filter(item=>!item.voidedAt&&!item.reversedAt),controls=list(rental.leaseMonths).filter(item=>!item.voidedAt),tenancies=list(rental.tenancies);
 const floorMonths=selectedMonths.flatMap(month=>tenancies.map(tenancy=>{
  if(historicalRows.some(row=>row.month===month&&(row.tenancyId===tenancy.id||row.linkedTenancyId===tenancy.id||floorIdentity(row.floor)===floorIdentity(tenancy.floor)&&tenantIdentity(row.tenant)===tenantIdentity(tenancy.tenant))))return null;
  const control=controls.find(item=>item.tenancyId===tenancy.id&&item.month===month),window=monthWindow(tenancy,month);if(!window&&!control)return null;
  const due=allDues.find(row=>row.tenancyId===tenancy.id&&row.date.startsWith(month)),terms=termsAt(tenancy,month),status=control?.status||(window?'automatic':'unleased');
  return {month,tenancyId:tenancy.id,tenant:tenancy.tenant||'',floor:tenancy.floor||'',status,baseRent:due?.baseDue??(status==='unleased'?0:money(Number(terms.baseRent||0)*Number(window?.factor||1))),gstExpected:due?.gstExpected||0,tdsExpected:due?.tdsExpected||0,reason:control?.reason||'',reference:control?.reference||'',proof:control?.proof||'',securityAdjustments:money(security.filter(item=>item.tenancyId===tenancy.id&&String(item.date||'').startsWith(month)).reduce((sum,item)=>sum+Number(item.amount||0),0))};
 }).filter(Boolean)).concat(historicalRows.map(row=>({month:row.month,tenancyId:row.tenancyId,tenant:row.tenant,floor:row.floor,status:'historical_register',baseRent:row.baseRent,gstExpected:row.totalGst,tdsExpected:row.tds,reason:'Owner-provided historical rent register',reference:row.id,proof:'',securityAdjustments:0,gstin:row.gstin,historicalRegister:true,immutable:true})));
 const lifetime=includeCarry&&from>'2026-08-01'?build(store,{from:'2026-08-01',to,receipts:list(store.receipts).filter(r=>manager.eligible(store,r)),costs:[],salary:{},includeCarry:false,gstPaymentRows:gstPayments}):null;
 const gstLedger=lifetime
  ? {...lifetime.gstLedger,months:lifetime.gstLedger.months.filter(row=>row.month>=from.slice(0,7))}
  : require('./samast-gst-ledger').build(store,{from,to,charges:rentDues,payments:gstPayments});
 const lifetimeEntries=lifetime?.entries||entries,grouped=new Map();
 for(const entry of lifetimeEntries.filter(r=>['rent_due','rent_settlement'].includes(r.profitKind))){const key=entry.tenancyId+'|'+entry.date.slice(0,7),group=grouped.get(key)||{tenancyId:entry.tenancyId,month:entry.date.slice(0,7),tenant:entry.tenant||'',floor:entry.floor||'',due:0,settled:0};group.due=money(group.due+(entry.desiredNet||0));group.settled=money(group.settled+(entry.settled||0));grouped.set(key,group);}
 const pendingRent=[...grouped.values()].map(r=>({...r,pending:money(Math.max(0,r.due-r.settled))})).filter(r=>r.pending>0);
 const gstHistory=lifetimeEntries.filter(r=>['rent','rent_unassigned'].includes(r.profitKind)),gstCollected=gstHistory.some(r=>r.profitKind==='rent_unassigned')?null:money(gstHistory.reduce((n,r)=>n+(r.gst||0),0)),actualGstPaid=money(gstPayments.reduce((n,p)=>{const saved=gstAllocationRecords.find(item=>item.sourceId===p.id),allocations=list(saved?.allocations||store.expenses?.[p.id.split('/')[0]]?.gstAllocations);return n+(allocations.length?allocations.filter(item=>(item.kind||'liability')==='liability').reduce((sum,item)=>sum+Number(item.amount||0),0):Number(p.amount||0));},0));
 const allocationPending=money(gstHistory.filter(r=>!r.tenancyId).reduce((n,r)=>n+(r.received||0),0));
 const asOf={to,allocationPending,gstCollected,gstPaid:actualGstPaid,gstStillToPay:gstCollected==null?null:money(Math.max(0,gstCollected-actualGstPaid)),rentPending:money(pendingRent.reduce((n,r)=>n+r.pending,0)),pendingRent,gstReceipts:gstHistory,gstPayments};
 return {monthlyCharges:{baseRent:totals.baseDue,gst:totals.gstExpected,tds:totals.tdsExpected,netRent:totals.desiredNet,profit:money(totals.baseDue-totals.expense-totals.salary)},gstLedger,asOf,basis:'Profit = agreed base rent earned from actual receipts − paid Samast expenses − salary for the selected dates. Contract terms determine base rent, GST and TDS; bank cash only settles that amount, and excess remains visible for review or advance treatment. Future rent and future expenses are excluded. GST principal does not reduce profit; GST late fee and interest do. Security and advances are separate.',months,totals,floorMonths,reconciliation:{gst:{accrued:totals.gstAccrued,calculatedCollected:totals.gst,adjustments:totals.gstAdjustment,paid:totals.gstPaid,lateFee:totals.gstLateFee,interest:totals.gstInterest,outstanding:totals.gstLiability,evidencePending:totals.gstEvidencePending,status:totals.gstLiability||totals.gstEvidencePending?'pending':'reconciled'},tds:{expected:totals.tdsExpected,calculatedWithheld:totals.tds,recorded:totals.tdsRecorded,verified:totals.tdsVerified,utilized:totals.tdsUtilized,available:totals.tdsAvailable,pending:totals.tdsPending,status:totals.tdsPending?'pending':'reconciled'}},incomeTax:{status:'awaiting_rules',taxableProfit,calculated:null,paid:totals.incomeTaxPaid,outstanding:null,note:'Self-assessed income-tax slabs and calculation rules are awaiting Owner/CA confirmation.'},entries:require('./report-expense-entries').enrichMany(store,entries).sort((a,b)=>b.date.localeCompare(a.date))};
}
module.exports={build,taxKind,desiredRentEntries,receiptSplit,payrollEarnedEntries};
