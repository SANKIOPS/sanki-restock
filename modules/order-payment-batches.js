'use strict';
function paytmBatches(orders,accounting,payouts){
 const byId=new Map(orders.map(o=>[String(o.id),o]));
 return payouts.map(p=>({id:p.payoutId,provider:'Paytm',reference:p.utr,settlementDate:p.settledDate,status:p.reconciliationStatus?.label||'Not reconciled',statusCode:p.reconciliationStatus?.code||'',gross:p.gross,net:p.net,fees:Number(p.commission||0)+Number(p.platformFee||0)+Number(p.gst||0),otherDeductions:p.nonCustomerAmount||0,sourcePayoutIds:p.sourcePayoutIds||[],bankEvidence:p.bankMatched?(p.bankCandidates||[]).map(b=>({account:'Axis Bank 3448',date:b.date,amount:b.credit,reference:p.utr,transactionId:b.id})):[],payments:(p.transactionIds||[]).map(id=>{
  const t=(accounting.paytmReportTransactions||{})[id]||{},link=(accounting.paytmOrderLinks||{})[id],o=link&&byId.get(String(link.orderId)),manual=(accounting.paytmManualResolutions||{})[id],exclusion=(accounting.paytmExcludedTransactions||{})[id];
  const reviewedReturn=require('./paytm-refund-resolutions').resolutionForTransaction(accounting,id);
  return {linkRequired:t.isCustomerPayment!==false&&!manual&&!exclusion&&!reviewedReturn,transactionId:id,date:t.date,amount:t.amount,net:t.isCustomerPayment===false?-Number(t.amount||0):t.settledAmount,fees:Number(t.commission||0)+Number(t.platformFee||0)+Number(t.gst||0),orderId:o?String(o.id):'',orderNumber:o?.name||link?.orderNumber||'',orderTotal:o?.total??null,type:t.isCustomerPayment===false?'Adjustment':reviewedReturn?'Reviewed return':exclusion?'Excluded from order matching':manual?'Manually classified payment':'Customer payment',linkStatus:o?'Linked':t.isCustomerPayment===false?'No order required for adjustment':reviewedReturn?'Reviewed receipt / refund':exclusion?exclusion.reason||'Excluded':manual?manual.reason||'Manual classification':'Order link pending'};
 })}));
}
module.exports={paytmBatches};
