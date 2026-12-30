'use strict';
const key='owner-luj-october-payment-clears-aug-sep-2026-12-30';
const money=n=>Math.round(Number(n)*100)/100;
const active=x=>!x.reversedAt&&!x.voidedAt&&!x.accountingExcluded;
function apply(store,now){
 if(store.oneTimeMigrations?.[key])return false;
 const r=store.rentals;if(!r)return false;
 const a=(store.receipts||[]).find(x=>x.id==='REC-00587'),b=(store.receipts||[]).find(x=>x.id==='REC-00216');
 if(!a||!b)return false;
 const historical=(r.historicalRentRegister||[]).find(x=>x.id==='HIST-RENT-2026-08-LUJ-O-FAB-2');
 const invoices=(r.invoices||[]).filter(active),sep=invoices.find(x=>x.tenancyId==='sheet-first'&&x.month==='2026-09'),oct=invoices.find(x=>x.tenancyId==='sheet-first'&&x.month==='2026-10');
 const credit=(r.credits||[]).find(x=>active(x)&&x.receiptId===a.id),basementCredit=(r.credits||[]).find(x=>active(x)&&x.receiptId===b.id);
 const same=(receipt,amount,date,reference)=>money(receipt.amount)===amount&&receipt.date===date&&receipt.account==='IndusInd Bank 7883'&&!receipt.rentComponents&&receipt.bankReconciliationEvidence?.reference===reference;
 if(!same(a,16000,'2026-10-09','KKBKH26282852782')||!same(b,79272,'2026-10-12','628515000691')||!historical||historical.actualReceived!==96390||historical.netRent!==101208.96||!sep||!oct||money(sep.bankDue)!==101208.96||money(oct.bankDue)!==101208.96||!credit||credit.amount!==16000||!basementCredit||basementCredit.amount!==459)return false;
 const allocations=(r.allocations||[]).filter(active),paid=id=>money(allocations.filter(x=>x.invoiceId===id).reduce((n,x)=>n+Number(x.amount),0));
 if(paid(sep.id)!==96390||paid(oct.id)!==94390||allocations.some(x=>x.creditId===credit.id||x.creditId===basementCredit.id||x.receiptId===a.id||x.historicalRegisterId===historical.id))return false;
 const reason='Owner confirmed October excess clears August and September rent arrears of ₹4,818.96 each. Original bank receipts and dates preserved; ₹2.12 remains an advance.';
 const before={credits:[structuredClone(credit),structuredClone(basementCredit)]};
 // These are applications of existing credits, never additional receipts.
 const add=(id,source,invoice,amount,extra={})=>r.allocations.push({id,kind:'credit',creditId:source.id,receiptId:source.receiptId,tenancyId:'sheet-first',...(invoice.id?{invoiceId:invoice.id}:{rentMonth:invoice.month}),date:(source.receiptId===a.id?a:b).date,amount,source:'owner_october_arrears_allocation',reason,createdAt:now,createdBy:'owner instruction',...extra});
 const historicalInvoice={month:'2026-08'};
 if(invoices.some(x=>x.tenancyId==='sheet-first'&&x.month==='2026-08'))return false;
 add('RA-OWNER-LUJ-OCT-CURRENT',credit,oct,6818.96);
 add('RA-OWNER-LUJ-OCT-TO-AUG',credit,historicalInvoice,4818.96,{historicalRegisterId:historical.id});
 add('RA-OWNER-LUJ-OCT-TO-SEP',credit,sep,4362.08);
 add('RA-OWNER-LUJ-BASEMENT-OCT-TO-SEP',basementCredit,sep,456.88);
 // Associate the unused ₹2.12 with October without spending it again.
 basementCredit.excessRentMonth='2026-10';
 r.activity=r.activity||[];r.activity.push({at:now,by:'owner instruction',action:'luj_october_arrears_allocation',detail:reason,before,allocations:['RA-OWNER-LUJ-OCT-CURRENT','RA-OWNER-LUJ-OCT-TO-AUG','RA-OWNER-LUJ-OCT-TO-SEP','RA-OWNER-LUJ-BASEMENT-OCT-TO-SEP']});
 r.revision=Number(r.revision||0)+1;store.oneTimeMigrations={...store.oneTimeMigrations,[key]:{appliedAt:now,authorization:'Owner confirmed October payment covered August and September arrears in chat on 30 December 2026',august:4818.96,september:4818.96,remainingAdvance:2.12,bankRecordsChanged:false,approvedSecuritySetoffChanged:false}};return true;
}
module.exports={apply,key};
