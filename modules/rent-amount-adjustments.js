'use strict';
// Owner-approved, non-cash rent adjustments. Never change a bank receipt.
const wf=require('./samast-rental-workflow'),list=wf.list;
const fail=m=>{throw Object.assign(Error(m),{status:400});};
function context(store,receipt){
 if(!receipt||receipt.receiptType!=='rental_income')return null;
 const portions=require('./samast-receipt-management').portions(store,receipt);if(portions.security>0)return null;
 const months=[...new Set(portions.rows.map(r=>r.month).filter(Boolean))];if(months.length>1||portions.rows.some(a=>a.tenancyId&&a.tenancyId!==receipt.tenancyId))return null;
 const rentMonth=receipt.rentMonth||(months.length===1?months[0]:receipt.date?.slice(0,7));let e;try{e=wf.expected(store.rentals||{},receipt.tenancyId,rentMonth);}catch{return null;}if(e.unleased)return null;
 const rows=list(store.rentals?.rentAmountAdjustments).filter(a=>wf.active(a)&&a.status==='approved'&&a.tenancyId===receipt.tenancyId&&a.month===rentMonth);if(rows.length>1)fail('Multiple approved adjustments exist for this floor/month. Review the source history first.');
 const invoiceIds=[...new Set(portions.rows.map(a=>a.invoiceId).filter(Boolean))],invoiceId=invoiceIds.length===1?invoiceIds[0]:list(store.rentals?.invoices).find(i=>wf.active(i)&&!i.opening&&i.tenancyId===receipt.tenancyId&&i.month===rentMonth)?.id||'';
 if(invoiceId){const invoice=list(store.rentals?.invoices).find(i=>i.id===invoiceId);if(!invoice||invoice.tenancyId!==receipt.tenancyId||invoice.month!==rentMonth||invoice.opening)return null;}
 const existing=rows[0],adjustmentAmount=Number(existing?.amount||0);return {tenancyId:receipt.tenancyId,rentMonth,invoiceId,tenant:e.tenant,floor:e.floor,baseRent:e.baseRent,gst:e.gst,tds:e.tds,totalExpected:e.net,actualReceived:Number(receipt.amount),adjustmentAmount,adjustedTotal:wf.money(e.net+adjustmentAmount),adjustmentReason:existing?.reason||''};
}
function propose(store,receipt,body){
 const before=context(store,receipt);if(!before)fail('Choose one rental receipt with an exact tenant and rent month.');
 if(!body||Object.keys(body).some(k=>!['amount','reason'].includes(k)))fail('Only the adjustment and its reason can be proposed here.');
 if(!/^[+-]?\d+(?:\.\d{1,2})?$/.test(String(body.amount).trim()))fail('Enter a signed amount in rupees and paise, for example -0.20 or +100.00.');
 const amount=Number(body.amount),reason=String(body.reason||'').trim();if(!Number.isFinite(amount)||!Number.isSafeInteger(Math.round(amount*100))||before.totalExpected+amount<0)fail('The adjusted total must be zero or positive.');if(reason.length<5||reason.length>2000)fail('An adjustment reason is required (5–2,000 characters).');if(amount===before.adjustmentAmount)fail('Enter a different adjustment amount.');
 return {before,after:{...before,adjustmentAmount:wf.money(amount),adjustedTotal:wf.money(before.totalExpected+amount),adjustmentReason:reason}};
}
function apply(store,receipt,p,item,actor,now){
 const r=store.rentals||(store.rentals={}),a=p.after;r.rentAmountAdjustments=list(r.rentAmountAdjustments);const old=r.rentAmountAdjustments.find(x=>wf.active(x)&&x.status==='approved'&&x.tenancyId===a.tenancyId&&x.month===a.rentMonth);
 if(old){r.rentAmountAdjustmentHistory=list(r.rentAmountAdjustmentHistory);r.rentAmountAdjustmentHistory.push({...old,replacedAt:now,replacedBy:actor});}
 const value={id:old?.id||'RENT-ADJ-'+item.id,tenancyId:a.tenancyId,month:a.rentMonth,invoiceId:a.invoiceId,amount:a.adjustmentAmount,reason:a.adjustmentReason,sourceReceiptId:receipt.id,status:'approved',approvalId:item.id,proof:item.proof,approvedBy:actor,approvedAt:now};if(old)Object.assign(old,value);else r.rentAmountAdjustments.push(value);r.revision=Number(r.revision||0)+1;
}
module.exports={context,propose,apply};
