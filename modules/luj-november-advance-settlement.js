'use strict';
const key='owner-luj-212-advance-to-november-2026-12-30';
const money=n=>Math.round(Number(n)*100)/100,active=x=>!x.reversedAt&&!x.voidedAt&&!x.accountingExcluded;
function apply(store,now){
 if(store.oneTimeMigrations?.[key]||!store.oneTimeMigrations?.['owner-luj-october-payment-clears-aug-sep-2026-12-30'])return false;
 const r=store.rentals;if(!r)return false;
 const receipt=(store.receipts||[]).find(x=>x.id==='REC-00216'),credit=(r.credits||[]).find(x=>active(x)&&x.id==='CREDIT-84c7d4c1-169d-4296-b99b-4ec0ea8fe292'),invoice=(r.invoices||[]).find(x=>active(x)&&x.tenancyId==='sheet-first'&&x.month==='2026-11'),security=(r.allocations||[]).find(x=>active(x)&&x.id==='RA-aae0202a-6fd7-468b-bbcb-e80f461c5c50');
 if(!receipt||!credit||!invoice||!security||receipt.amount!==79272||receipt.date!=='2026-10-12'||receipt.account!=='IndusInd Bank 7883'||receipt.bankReconciliationEvidence?.reference!=='628515000691'||credit.receiptId!==receipt.id||credit.amount!==459||security.amount!==101206.84||security.kind!=='security'||security.invoiceId!==invoice.id||!security.approvalId||invoice.bankDue!==101208.96||invoice.baseRent!==93712)return false;
 const allocations=(r.allocations||[]).filter(active),available=money(credit.amount-allocations.filter(a=>a.creditId===credit.id).reduce((n,a)=>n+Number(a.amount),0)),pending=money(invoice.bankDue-allocations.filter(a=>a.invoiceId===invoice.id).reduce((n,a)=>n+Number(a.amount),0));
 if(available!==2.12||pending!==2.12)return false;
 // Preserve the approved security split. The final source-linked portion takes
 // its remaining paise so base + GST - TDS equals the actual ₹2.12 applied.
 const base=money(security.amount/1.08),tds=money(base*.1),gst=money(security.amount-base+tds),components={baseRent:money(invoice.baseRent-base),gst:money(Number(invoice.cgst)+Number(invoice.sgst)-gst),tds:money(Number(invoice.tds)-tds),approvalId:key};
 if(money(components.baseRent+components.gst-components.tds)!==2.12)return false;
 const reason='Owner instructed applying the remaining ₹2.12 October advance to November rent. Bank receipt and approved security set-off remain unchanged.';
 const allocation={id:'RA-OWNER-LUJ-OCT-ADVANCE-TO-NOV',kind:'credit',creditId:credit.id,receiptId:receipt.id,tenancyId:'sheet-first',invoiceId:invoice.id,amount:2.12,date:receipt.date,source:'owner_november_advance_settlement',rentComponents:components,reason,createdAt:now,createdBy:'owner instruction'};
 r.allocations.push(allocation);r.activity=r.activity||[];r.activity.push({at:now,by:'owner instruction',action:'luj_november_advance_settlement',detail:reason,allocationId:allocation.id,creditId:credit.id,before:{available,pending},after:{available:0,pending:0}});r.revision=Number(r.revision||0)+1;
 store.oneTimeMigrations={...store.oneTimeMigrations,[key]:{appliedAt:now,authorization:'Owner instruction in chat: apply remaining ₹2.12 advance to November rent',allocationId:allocation.id,amount:2.12,bankRecordsChanged:false,approvedSecuritySetoffChanged:false}};return true;
}
module.exports={apply,key};
