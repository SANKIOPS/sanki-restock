'use strict';

const {build:buildDays,orderMetrics,indiaDay}=require('./daily-sales-verification');

const rupees=paise=>Math.round(Number(paise||0))/100;
const paise=value=>Math.round(Number(value||0)*100);
const clean=value=>String(value==null?'':value).trim();
const isCash=leg=>/^counter cash$/i.test(clean(leg&&leg.provider));
const cashVerified=leg=>isCash(leg)&&/closing verified/i.test(clean(leg&&leg.status));
const unique=(rows,key)=>[...new Map(rows.filter(Boolean).map(row=>[key(row),row])).values()];

function evidenceRows(value){
  if(!value)return[];
  return Array.isArray(value)?value.filter(Boolean):[value];
}

function orderReview(order,options={}){
  const metrics=orderMetrics(order,options),legs=Array.isArray(order.moneyJourney)?order.moneyJourney:[];
  const concerns=[];
  if(metrics.difference>0)concerns.push({code:'customer_payment_pending',label:'Customer payment pending',amount:rupees(metrics.difference),detail:'The verified customer payment is short by ₹'+rupees(metrics.difference).toLocaleString('en-IN')+'.'});
  if(metrics.overCollected>0)concerns.push({code:'payment_difference',label:'Payment difference',amount:rupees(metrics.overCollected),detail:'Verified customer payments exceed the net sale by ₹'+rupees(metrics.overCollected).toLocaleString('en-IN')+'.'});
  if(!metrics.cancelled&&metrics.paymentVerified>metrics.refunds&&!legs.length)concerns.push({code:'payment_source_missing',label:'Payment source not linked',amount:rupees(metrics.paymentVerified-metrics.refunds),detail:clean(order.paymentEvidenceNote)||'The customer payment has no confirmed provider or Counter Cash link.'});
  for(const leg of legs){
    if(isCash(leg)){
      if(!cashVerified(leg))concerns.push({code:'cash_closing_pending',label:'Cash closing pending',amount:Number(leg.amount)||0,provider:'Counter Cash',detail:clean(leg.status)||'Counter Cash closing is not verified.'});
      continue;
    }
    if(leg.bankVerified||leg.ledgerReconciled)continue;
    const status=clean(leg.status),provider=clean(leg.provider)||'Payment provider';
    if(/conflict|review required|error/i.test(status))concerns.push({code:'provider_conflict',label:provider+' concern',amount:Number(leg.amount)||0,provider,detail:status});
    else if(/with |customer cod pending/i.test(status))concerns.push({code:'provider_payment_pending',label:'Pending with '+provider,amount:Number(leg.amount)||0,provider,detail:status||'Provider settlement is pending.'});
    else concerns.push({code:'bank_reconciliation_pending',label:provider+' bank reconciliation pending',amount:Number(leg.amount)||0,provider,detail:status||'The provider payout is not linked to a finalized bank reconciliation.'});
  }
  if(metrics.settlementPending>0&&!concerns.some(row=>['payment_source_missing','cash_closing_pending','provider_payment_pending','bank_reconciliation_pending','provider_conflict'].includes(row.code)))concerns.push({code:'settlement_coverage_pending',label:'Settlement coverage incomplete',amount:rupees(metrics.settlementPending),detail:'Part of the verified customer payment is not yet connected to a provider settlement or verified Counter Cash closing.'});
  if(metrics.bankAllocationMissing)concerns.push({code:'bank_allocation_pending',label:'Bank allocation needs review',amount:rupees(metrics.bankSettledGross),detail:'A bank receipt exists, but its exact net allocation to this order is not available.'});
  const statusText=[order.bankReceiptStatus,order.settlementStatus].filter(Boolean).join(' · ');
  if(/conflict|review required|error/i.test(statusText)&&!concerns.some(row=>row.code==='provider_conflict'))concerns.push({code:'provider_conflict',label:'Settlement evidence needs review',amount:rupees(metrics.bankSettledGross||metrics.paymentVerified),detail:statusText});
  const reconciled=!concerns.length&&metrics.status==='verified';
  return{
    orderId:String(order.id),date:indiaDay(order.createdAt),name:order.name||String(order.id),channel:order.channel||'',paymentType:order.paymentType||'',
    sale:rupees(metrics.gross),netSale:rupees(Math.max(0,metrics.gross-metrics.refunds)),refunds:rupees(metrics.refunds),paymentVerified:rupees(metrics.paymentVerified),
    providerDeductions:rupees(metrics.providerDeductions),bankReceived:rupees(metrics.bankReceived),cashVerified:rupees(metrics.cashVerified),settlementPending:rupees(metrics.settlementPending),difference:rupees(metrics.difference),
    reconciled,status:reconciled?'reconciled':metrics.difference>0?'payment_pending':concerns.some(row=>row.code==='provider_payment_pending')?'provider_pending':concerns.some(row=>row.code==='cash_closing_pending')?'cash_pending':'review_pending',
    concerns
  };
}

function batchEvidence(batch){return evidenceRows(batch.bankEvidence);}

function settlementBatches(orders,options={}){
  const batches=new Map(),paytmTransactionIds=new Set();
  const get=(provider,id,label)=>{
    const key=provider+'|'+id,row=batches.get(key)||{key,provider,id,label:label||id,amountPaise:0,bankPaise:0,deductionPaise:0,orderIds:new Set(),evidence:[],dates:new Set(),statuses:[],unlinkedCount:0,verifiedParts:0,totalParts:0};
    batches.set(key,row);return row;
  };
  for(const batch of options.paymentBatches||[]){
    const id=clean(batch.id)||'Paytm batch without reference',row=get('Paytm',id,id);
    row.amountPaise=paise(batch.gross);row.bankPaise=batch.statusCode==='posted'?paise(batch.net):0;row.deductionPaise=paise(batch.fees)+paise(batch.otherDeductions);row.evidence.push(...batchEvidence(batch));if(batch.settlementDate)row.dates.add(String(batch.settlementDate).slice(0,10));row.statuses.push(clean(batch.status));row.totalParts=Math.max(1,(batch.payments||[]).length);row.verifiedParts=batch.statusCode==='posted'?row.totalParts:0;
    for(const payment of batch.payments||[]){paytmTransactionIds.add(String(payment.transactionId||''));if(payment.orderId)row.orderIds.add(String(payment.orderId));else if(payment.linkRequired!==false)row.unlinkedCount++;}
  }
  for(const order of orders||[]){
    const day=indiaDay(order.createdAt);
    for(const leg of order.moneyJourney||[]){
      const provider=clean(leg.provider)||'Payment source not linked';
      if(provider==='Paytm'&&paytmTransactionIds.has(String(leg.paymentId||'')))continue;
      const reference=clean(leg.batchId)||clean((leg.references||[])[0])||clean(leg.paymentId)||clean(leg.awb)||day+'-'+String(order.id);
      const id=isCash(leg)?day:reference,row=get(provider,id,isCash(leg)?'Cash closing · '+day:reference);
      const sourceDates=provider==='GoKwik'?(order.onlineEvidence||[]).filter(item=>String(item.paymentId||item.referenceId||'')===String(leg.paymentId||'')).map(item=>item.date):provider==='Velocity'?(order.velocityPayouts||[]).filter(item=>String(item.batchId||'')===String(leg.batchId||'')).map(item=>item.date):[];
      row.amountPaise+=paise(leg.amount);row.orderIds.add(String(order.id));for(const date of sourceDates.length?sourceDates:[day])if(date)row.dates.add(String(date).slice(0,10));row.statuses.push(clean(leg.status));row.totalParts++;
      const verified=isCash(leg)?cashVerified(leg):!!(leg.bankVerified||leg.ledgerReconciled);if(verified)row.verifiedParts++;
      const evidence=evidenceRows(leg.bankEvidence);row.evidence.push(...evidence);evidence.forEach(item=>{if(item.date)row.dates.add(String(item.date).slice(0,10));});
    }
  }
  const result=[...batches.values()].map(row=>{
    row.evidence=unique(row.evidence,item=>[item.account,item.transactionId,item.reference,item.amount].join('|'));
    if(row.provider!=='Paytm')row.bankPaise=row.evidence.reduce((sum,item)=>sum+paise(item.amount),0);
    const reconciled=row.totalParts>0&&row.verifiedParts===row.totalParts&&row.unlinkedCount===0;
    return{key:row.key,provider:row.provider,id:row.id,label:row.label,date:[...row.dates].sort().at(-1)||'',amount:rupees(row.amountPaise),bankReceived:rupees(row.bankPaise),providerDeductions:rupees(row.deductionPaise),orderIds:[...row.orderIds],orderCount:row.orderIds.size,unlinkedCount:row.unlinkedCount,reconciled,status:reconciled?'Reconciled':row.unlinkedCount?'Payment-to-order link pending':row.verifiedParts?'Partially reconciled':row.statuses.filter(Boolean)[0]||'Pending',evidence:row.evidence};
  });
  return result.sort((a,b)=>Number(a.reconciled)-Number(b.reconciled)||b.amount-a.amount||a.provider.localeCompare(b.provider));
}

function concernGroups(reviews,batches){
  const groups=new Map(),add=(code,label,entry)=>{const row=groups.get(code)||{code,label,amount:0,entries:[]};row.amount+=Number(entry.amount)||0;row.entries.push(entry);groups.set(code,row);};
  for(const review of reviews)for(const concern of review.concerns)add(concern.code,concern.label,{kind:'order',id:review.orderId,name:review.name,date:review.date,amount:concern.amount,detail:concern.detail,provider:concern.provider||'',orderId:review.orderId});
  for(const batch of batches.filter(row=>row.unlinkedCount))add('provider_payment_unlinked','Provider payments not linked to orders',{kind:'settlement',id:batch.key,name:batch.provider+' · '+batch.label,date:batch.date,amount:batch.amount,detail:batch.unlinkedCount+' provider payment'+(batch.unlinkedCount===1?' is':'s are')+' not linked to an order.',provider:batch.provider,batchKey:batch.key});
  return[...groups.values()].map(row=>({...row,amount:Math.round(row.amount*100)/100,count:row.entries.length})).sort((a,b)=>b.amount-a.amount||a.label.localeCompare(b.label));
}

function build(orders,options={}){
  const start=options.accountingStartDate||'',current=(orders||[]).filter(order=>!start||indiaDay(order.createdAt)>=start),ids=new Set(current.map(order=>String(order.id)));
  const days=(options.dailyVerification||buildDays(current,options)).filter(day=>!start||day.date>=start),reviews=current.map(order=>orderReview(order,options)),batches=settlementBatches(orders,options).filter(batch=>!start||!batch.date||batch.date>=start).map(batch=>({...batch,carryForward:!!start&&batch.orderIds.length>0&&batch.orderIds.every(id=>!ids.has(String(id)))})),concerns=concernGroups(reviews,batches);
  for(const batch of batches.filter(row=>row.carryForward&&!row.reconciled&&!row.unlinkedCount))concerns.push({code:'opening_settlement_pending',label:'Opening balance settlement pending',amount:batch.amount,count:1,entries:[{kind:'settlement',id:batch.key,name:batch.provider+' · '+batch.label,date:batch.date,amount:batch.amount,detail:'Settlement in the current accounting period for an earlier sale. Review against opening balances.',provider:batch.provider,batchKey:batch.key}]});
  const totals=days.reduce((sum,day)=>{for(const key of ['totalSales','paymentVerified','bankReceived','cashVerified','settlementPending','difference','refunds','providerDeductions'])sum[key]+=Number(day[key])||0;return sum;},{totalSales:0,paymentVerified:0,bankReceived:0,cashVerified:0,settlementPending:0,difference:0,refunds:0,providerDeductions:0});
  totals.fullyReconciled=reviews.filter(row=>row.reconciled).reduce((sum,row)=>sum+row.netSale,0);totals.concernCount=concerns.reduce((sum,row)=>sum+row.count,0);totals.orderCount=reviews.length;
  Object.keys(totals).forEach(key=>{if(typeof totals[key]==='number')totals[key]=Math.round(totals[key]*100)/100;});
  return{accountingStartDate:start||null,overview:totals,days,reviews,batches,concerns};
}

module.exports={build,orderReview,settlementBatches,concernGroups};
