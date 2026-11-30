'use strict';

const cents=value=>Math.round(Number(value||0)*100);
const amount=value=>Math.round(value)/100;
const indiaDay=value=>{
  const time=Date.parse(value);
  if(!Number.isFinite(time))return '';
  return new Date(time+330*60*1000).toISOString().slice(0,10);
};
const isCancelled=order=>!!order.cancelledAt||/^cancelled$/i.test(String(order.orderStatus||''));
const isCashLeg=leg=>/^counter cash$/i.test(String(leg.provider||''));
const cashVerified=leg=>isCashLeg(leg)&&/closing verified/i.test(String(leg.status||''));

function preparedOptions(orders,options){
  const velocityGroups=new Map(),velocityNetByOrder=new Map();
  for(const order of orders||[])for(const batch of order.velocityPayouts||[]){
    if(!batch.bankVerified||!batch.batchId)continue;
    const key=String(batch.batchId),group=velocityGroups.get(key)||{id:key,net:cents(batch.net),gross:cents(batch.gross),orders:new Map()};
    const weight=Math.max(0,cents(batch.orderCodAmount));
    if(weight)group.orders.set(String(order.id),Math.max(weight,group.orders.get(String(order.id))||0));
    velocityGroups.set(key,group);
  }
  for(const group of velocityGroups.values()){
    const known=[...group.orders.entries()],knownGross=known.reduce((sum,[,weight])=>sum+weight,0);
    if(group.gross<=0||group.net<0||!knownGross)continue;
    const target=Math.round(group.net*knownGross/group.gross);
    const rows=known.map(([orderId,weight])=>{const exact=target*weight/knownGross,floor=Math.floor(exact);return {orderId,floor,remainder:exact-floor};});
    let left=target-rows.reduce((sum,row)=>sum+row.floor,0);
    rows.sort((a,b)=>b.remainder-a.remainder||a.orderId.localeCompare(b.orderId));
    for(const row of rows){const extra=left>0?1:0;if(extra)left--;velocityNetByOrder.set(group.id+'|'+row.orderId,row.floor+extra);}
  }
  return {...options,velocityNetByOrder,paytmNetByTransaction:paytmNetMap(options)};
}

function paytmNetMap(options){
  const map=new Map();
  for(const batch of options.paymentBatches||[])for(const payment of batch.payments||[]){
    if(payment.transactionId&&Number.isFinite(Number(payment.net)))map.set(String(payment.transactionId),cents(payment.net));
  }
  return map;
}

function actualBankAllocation(order,legs,options){
  const paytm=options.paytmNetByTransaction||paytmNetMap(options),seen=new Set();
  let total=0,missing=false;
  for(const leg of legs.filter(row=>!isCashLeg(row)&&(row.bankVerified||row.ledgerReconciled))){
    const provider=String(leg.provider||'').toLowerCase();
    if(provider==='paytm'){
      const net=paytm.get(String(leg.paymentId||''));
      if(net===undefined)missing=true;else total+=Math.max(0,net);
      continue;
    }
    if(provider==='gokwik'){
      const rows=(order.onlineEvidence||[]).filter(row=>row.type==='Payment'&&String(row.paymentId||row.referenceId||'')===String(leg.paymentId||''));
      let found=false;
      for(const row of rows){
        if(!Number.isFinite(Number(row.net)))continue;
        const key=[row.paymentId||row.referenceId,row.utr,row.date,row.net].join('|');
        if(seen.has(key))continue;
        seen.add(key);found=true;total+=Math.max(0,cents(row.net));
      }
      if(!found)missing=true;
      continue;
    }
    if(provider==='velocity'){
      const batch=(order.velocityPayouts||[]).find(row=>String(row.batchId||'')===String(leg.batchId||''));
      const prepared=options.velocityNetByOrder&&options.velocityNetByOrder.get(String(leg.batchId||'')+'|'+String(order.id));
      if(prepared!==undefined)total+=prepared;
      else if(batch&&Number(batch.gross)>0&&Number.isFinite(Number(batch.net))&&Number.isFinite(Number(batch.orderCodAmount))){
        const key='velocity|'+batch.batchId;
        if(!seen.has(key)){seen.add(key);total+=Math.max(0,Math.round(cents(batch.net)*cents(batch.orderCodAmount)/cents(batch.gross)));}
      }else missing=true;
      continue;
    }
    const evidence=(leg.bankEvidence||[]).filter(row=>Number.isFinite(Number(row.amount)));
    if(evidence.length===1&&Math.abs(cents(evidence[0].amount)-cents(leg.amount))<=1)total+=Math.max(0,cents(evidence[0].amount));
    else missing=true;
  }
  return {total,missing};
}

function orderMetrics(order,options={}){
  const cancelled=isCancelled(order);
  const gross=cancelled?0:Math.max(0,cents(order.total));
  const refunds=Math.min(gross,Math.max(0,cents(order.refunded)));
  const paymentKnown=order.received!==null&&order.received!==undefined&&Number.isFinite(Number(order.received));
  const paymentVerified=paymentKnown?Math.min(gross,Math.max(0,cents(order.received))):0;
  const legs=Array.isArray(order.moneyJourney)?order.moneyJourney:[];
  const bankSettledGross=Math.min(paymentVerified,legs.filter(leg=>!isCashLeg(leg)&&(leg.bankVerified||leg.ledgerReconciled)).reduce((sum,leg)=>sum+Math.max(0,cents(leg.amount)),0));
  const allocation=actualBankAllocation(order,legs,options);
  const bankReceived=Math.min(bankSettledGross,allocation.total);
  const verifiedCash=Math.min(paymentVerified,legs.filter(cashVerified).reduce((sum,leg)=>sum+Math.max(0,cents(leg.amount)),0));
  const settlementPending=Math.max(0,paymentVerified-bankSettledGross-verifiedCash-refunds);
  const providerDeductions=Math.max(0,bankSettledGross-bankReceived);
  const difference=Math.max(0,gross-paymentVerified-refunds);
  const overCollected=Math.max(0,paymentVerified+refunds-gross);
  const statusText=[order.bankReceiptStatus,order.settlementStatus].filter(Boolean).join(' ');
  const evidenceConflict=/conflict|review required|error/i.test(statusText);
  const needsReview=!cancelled&&((!paymentKnown&&gross>refunds)||difference>0||overCollected>0||evidenceConflict||allocation.missing);
  const status=needsReview?'needs_review':settlementPending>0?'settlement_pending':'verified';
  return {
    gross,
    refunds,
    paymentVerified,
    bankReceived,
    bankSettledGross,
    cashVerified:verifiedCash,
    settlementPending,
    providerDeductions,
    bankAllocationMissing:allocation.missing,
    difference,
    overCollected,
    status,
    cancelled,
    paymentKnown
  };
}

function aggregate(orders,options={}){
  const values={gross:0,refunds:0,paymentVerified:0,bankReceived:0,bankSettledGross:0,cashVerified:0,settlementPending:0,providerDeductions:0,difference:0,overCollected:0,cancelledCount:0,needsReviewCount:0,bankAllocationMissingCount:0};
  for(const order of orders){
    const row=orderMetrics(order,options);
    for(const key of ['gross','refunds','paymentVerified','bankReceived','bankSettledGross','cashVerified','settlementPending','providerDeductions','difference','overCollected'])values[key]+=row[key];
    if(row.cancelled)values.cancelledCount++;
    if(row.status==='needs_review')values.needsReviewCount++;
    if(row.bankAllocationMissing)values.bankAllocationMissingCount++;
  }
  const status=values.needsReviewCount?'needs_review':values.settlementPending?'settlement_pending':'verified';
  return {
    orderCount:orders.length,
    totalSales:amount(values.gross),
    refunds:amount(values.refunds),
    paymentVerified:amount(values.paymentVerified),
    bankReceived:amount(values.bankReceived),
    bankSettledGross:amount(values.bankSettledGross),
    cashVerified:amount(values.cashVerified),
    settlementPending:amount(values.settlementPending),
    providerDeductions:amount(values.providerDeductions),
    difference:amount(values.difference),
    overCollected:amount(values.overCollected),
    cancelledCount:values.cancelledCount,
    needsReviewCount:values.needsReviewCount,
    bankAllocationMissingCount:values.bankAllocationMissingCount,
    status
  };
}

function paymentSourceGroups(orders,options){
  const providers=new Map();
  const add=(key,label,order)=>{
    const group=providers.get(key)||{key:'source_'+key,label,orders:[]};
    if(!group.orders.some(row=>String(row.id)===String(order.id)))group.orders.push(order);
    providers.set(key,group);
  };
  for(const order of orders){
    const legs=Array.isArray(order.moneyJourney)?order.moneyJourney:[];
    if(!legs.length)add('unlinked','Payment source not linked',order);
    for(const leg of legs){
      const provider=String(leg.provider||'Payment source not linked').trim()||'Payment source not linked';
      const key=provider.toLowerCase().replace(/[^a-z0-9]+/g,'_');
      add(key,provider,order);
    }
  }
  return [...providers.values()].map(group=>({...group,...aggregate(group.orders,options),orderIds:group.orders.map(order=>String(order.id)),orders:undefined}));
}

function groups(orders,options){
  const definitions=[
    ['channel_pos','POS',order=>order.channel==='POS','channel'],
    ['channel_website_prepaid','Website prepaid',order=>order.channel!=='POS'&&/prepaid/i.test(String(order.paymentType||'')),'channel'],
    ['channel_website_cod','Website COD',order=>order.channel!=='POS'&&/cod/i.test(String(order.paymentType||'')),'channel'],
    ['channel_website_other','Website · payment type pending',order=>order.channel!=='POS'&&!/prepaid|cod/i.test(String(order.paymentType||'')),'channel'],
    ['adjustments','Refunded or cancelled',order=>isCancelled(order)||cents(order.refunded)>0,'adjustment']
  ];
  const result=definitions.map(([key,label,predicate,section])=>{
    const rows=orders.filter(predicate);
    return rows.length?{key,label,section,...aggregate(rows,options),orderIds:rows.map(order=>String(order.id))}:null;
  }).filter(Boolean);
  return result.concat(paymentSourceGroups(orders,options).map(group=>({...group,section:'source'})));
}

function build(orders,options={}){
  options=preparedOptions(orders,options);
  const days=new Map();
  for(const order of orders||[]){
    const day=indiaDay(order.createdAt);
    if(!day)continue;
    const list=days.get(day)||[];
    list.push(order);
    days.set(day,list);
  }
  return [...days.entries()].sort(([a],[b])=>b.localeCompare(a)).map(([date,rows])=>({
    date,
    ...aggregate(rows,options),
    orderIds:rows.map(order=>String(order.id)),
    groups:groups(rows,options)
  }));
}

module.exports={build,aggregate,orderMetrics,indiaDay};
