'use strict';
const list=v=>Array.isArray(v)?v:Object.values(v||{});
const key='owner-arsh-sanki-payments-returned-2026-12-30',account='IndusInd Bank 7883';
const specs=[['BTX-95ce51585936cd52263d80ac','315190164765',600,0],['BTX-f56d6babbe3480fdbd1a2640','216206461324',550,0],['BTX-e286ceba0657903d26a3563c','626469260010',0,1150]];
const purpose='Owner confirmed: ₹600 and ₹550 were sent to Arshpreet Sir on 21 September 2026 and the full ₹1,150 was returned to the personal account the same day. These were SANKI expenses; Arshpreet was reimbursed by the business. This returned-payment cycle nets to ₹0. Do not post another expense, income or reimbursement.';
function apply(store,now){
 if(store.oneTimeMigrations?.[key])return false;
 const book=store.bankStatements?.[account]||store.bankStatements?.['SAMAST|'+account],rows=specs.map(([id])=>list(book?.transactions).find(t=>t.id===id));
 if(rows.some((t,i)=>!t||t.date!=='2026-09-21'||t.reference!==specs[i][1]||Number(t.debit||0)!==specs[i][2]||Number(t.credit||0)!==specs[i][3]||t.entityTag?.sourceConflict||(t.entityTag?.linkedRecordIds||[]).length))return false;
 if((store.bankPurposeReviews||[]).some(r=>r.account===account&&specs.some(([id])=>id===r.bankId))||(store.reconciliationEntryCorrections||[]).some(r=>r.status==='pending'&&r.target?.account===account&&specs.some(([id])=>id===r.target.source)))return false;
 store.bankPurposeReviews=store.bankPurposeReviews||[];
 rows.forEach(t=>store.bankPurposeReviews.push({account,bankId:t.id,status:'approved',purpose,reason:'Owner supplied the purpose and confirmed the return/reimbursement sequence in chat on 30 December 2026.',approvalId:key,approvedBy:'owner instruction',approvedAt:now,relatedBankIds:specs.map(([id])=>id),bank:{date:t.date,reference:t.reference,debit:Number(t.debit||0),credit:Number(t.credit||0)}}));
 store.oneTimeMigrations={...store.oneTimeMigrations,[key]:{appliedAt:now,authorization:'Owner explanation in chat on 30 December 2026',bankIds:specs.map(([id])=>id),netAmount:0,bankRecordsChanged:false,expenseOrReimbursementCreated:false}};return true;
}
module.exports={apply,key,specs,purpose};
