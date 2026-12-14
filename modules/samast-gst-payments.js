'use strict';
const list=v=>Array.isArray(v)?v:Object.values(v||{});
function sources(store,today='9999-12-31'){
 const taxKind=require('./samast-profit').taxKind,match=r=>(r.reportingNature||r.nature)==='SAMAST'&&taxKind(r)==='gstPaid';
 const virtual={...store,expenses:Object.fromEntries(Object.entries(store.expenses||{}).filter(([,r])=>match(r)).map(([id,r])=>[id,{...r,nature:'SANKI'}])),reconciliationExpenses:list(store.reconciliationExpenses).filter(match).map(r=>({...r,nature:'SANKI'})),receipts:[],salesRefunds:[],receivables:{},vendorAdvances:[],expenseRefunds:[],loanRepayments:[]};
 const report=require('./pnl-report').buildReport({expenses:virtual,orders:{orders:{},dispatch:{}},manualSales:{sales:[]},purchases:{pos:{}},salary:{},incentives:{payments:[]},lineCorrections:{},shopifyCosts:{items:[]}},{from:'2026-08-01',to:today,start:'2026-08-01',channel:'All'});
 const mapping=store.rentals?.gstPaymentMonths||[];
 return report.transactions.filter(r=>r.expenses>0).map(r=>({id:r.id,date:r.date,amount:r.expenses,description:r.description||r.particulars||r.category,month:mapping.find(x=>x.sourceId===r.id)?.month||r.date.slice(0,7)})).concat(list(store.rentals?.taxLedger).filter(r=>!r.voidedAt&&!r.reversedAt&&r.date<=today&&r.tax==='gst'&&r.kind==='payment').map(r=>({id:r.id,date:r.date,amount:r.amount,description:r.reason,month:mapping.find(x=>x.sourceId===r.id)?.month||r.month||r.date.slice(0,7)})));
}
module.exports={sources};
