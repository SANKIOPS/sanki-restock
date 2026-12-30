'use strict';
const list=v=>Array.isArray(v)?v:Object.values(v||{});
const money=n=>Math.round(Number(n)*100)/100;
const active=r=>r&&!r.accountingExcluded&&!r.deletedAt&&!r.voided&&!r.voidedAt&&!r.balanceSheetOnly&&!r.reversedAt&&r.active!==false&&!['rejected','cancelled','canceled','void','voided','deleted','reversed'].includes(r.status);
function eligible(store,r){
 const draft=r?.bankReconciliationDraft||r?.reconciliationDraft||r?.bankReconciliationEvidence?.draftId;
 return active(r)&&!r.historicalOpening&&!r.provisional&&(!draft||!store.bankReconciliationDrafts?.[draft])&&['rental_income','rental_security'].includes(r.receiptType)&&['SAMAST','PERSONAL'].includes(r.reportingNature||r.nature);
}
function portions(store,receipt,asOf='9999-12-31'){
 const r=store.rentals||{},allocations=list(r.allocations).filter(a=>active(a)&&a.date<=asOf&&a.kind==='receipt'&&a.receiptId===receipt.id),deposits=list(r.deposits).filter(a=>active(a)&&a.date<=asOf&&a.receiptId===receipt.id),credits=list(r.credits).filter(a=>active(a)&&a.date<=asOf&&a.receiptId===receipt.id);
 const creditSettlements=list(r.allocations).filter(a=>active(a)&&a.date<=asOf&&a.kind==='credit'&&credits.some(c=>c.id===a.creditId));
 const rows=[...allocations,...creditSettlements].map(a=>({...a,kind:'rent',month:list(r.invoices).find(i=>i.id===a.invoiceId)?.month||a.rentMonth||'',amount:Number(a.amount)}));
 return {explicit:!!(rows.length||deposits.length||credits.length),rows,used:money([...allocations,...deposits,...credits].reduce((n,a)=>n+Number(a.amount),0)),security:money(deposits.reduce((n,a)=>n+Number(a.amount),0)),advance:money(credits.reduce((n,a)=>n+Number(a.amount),0)-creditSettlements.reduce((n,a)=>n+Number(a.amount),0))};
}
function describeReceipt(store,r){
 const p=portions(store,r);
 const deposits=list(store.rentals?.deposits).filter(d=>active(d)&&d.receiptId===r.id);
 const credits=list(store.rentals?.credits).filter(c=>active(c)&&c.receiptId===r.id);
 const settlements=list(store.rentals?.allocations).filter(a=>active(a)&&a.creditId&&credits.some(c=>c.id===a.creditId));
 const parts=[
  ...p.rows.map(a=>({kind:'rent',month:a.month,tenancyId:a.tenancyId,amount:a.amount})),
  ...deposits.map(d=>({kind:'security',tenancyId:d.tenancyId,amount:d.amount})),
  ...credits.map(c=>({
   kind:'advance',tenancyId:c.tenancyId,...(c.excessRentMonth?{month:c.excessRentMonth}:{}),
   amount:money(c.amount-settlements.filter(a=>a.creditId===c.id).reduce((n,a)=>n+Number(a.amount),0))
  })).filter(c=>c.amount>0)
 ];
 const canAssign=!r.rentComponents&&deposits.every(d=>d.amount>0);
 const canAutoAllocate=canAssign&&r.receiptType==='rental_income'&&!deposits.length&&!settlements.length
  &&new Set(parts.map(part=>part.tenancyId)).size<=1&&new Set(parts.map(part=>part.month).filter(Boolean)).size<=1;
 return {id:r.id,date:r.date,amount:r.amount,account:r.account||'',payer:r.payer||r.source||'',description:r.particulars||'',tenancyId:r.tenancyId||'',rent:p.rows.reduce((n,a)=>n+a.amount,0),security:p.security,advance:p.advance,unassigned:money(r.amount-p.used),assignments:p.rows.map(a=>({month:a.month,tenancyId:a.tenancyId,amount:a.amount})),parts,hasAssignments:p.explicit,canAssign,canAutoAllocate};
}
function catalog(store){return list(store.receipts).filter(r=>eligible(store,r)).map(r=>describeReceipt(store,r));}
function rentPortions(store,receipt,asOf){
 if(receipt.rentComponents&&receipt.receiptType==='rental_income')return [receipt];
 const p=portions(store,receipt,asOf);
 // Older bank workflows reserved rent as tenant credit before its month was chosen.
 // Preserve their existing receipt-basis figures until the Owner assigns a month.
 const legacyCredits=list(store.rentals?.credits).filter(c=>active(c)&&c.receiptId===receipt.id);
 if(!p.rows.length&&!p.security&&legacyCredits.length&&legacyCredits.every(c=>c.source!=='samast_receipt_management'))return receipt.receiptType==='rental_income'?[receipt]:[];
 if(!p.explicit)return receipt.receiptType==='rental_income'?[receipt]:[];
 const result=p.rows.map((a,i)=>({...receipt,id:receipt.id+'/RENT/'+i,sourceReceiptId:receipt.id,tenancyId:a.tenancyId,rentMonth:a.month,amount:a.amount,...(a.rentComponents?{rentComponents:a.rentComponents}:{}),...(a.historicalRegisterId?{historicalRegisterId:a.historicalRegisterId}:{})}));
 const remainder=money(receipt.amount-p.used);
 if(remainder>0)result.push({...receipt,id:receipt.id+'/UNASSIGNED',sourceReceiptId:receipt.id,tenancyId:'',amount:remainder,requiresClassification:true});
 return result;
}
module.exports={eligible,catalog,describeReceipt,portions,rentPortions};
