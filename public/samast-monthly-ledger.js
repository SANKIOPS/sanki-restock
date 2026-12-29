/* Display projection only. Rent charges, allocations and bank receipts stay unchanged. */
(function(root){'use strict';
const cents=n=>Math.round(Number(n||0)*100),money=n=>Math.round(n)/100,valid=m=>/^\d{4}-\d{2}$/.test(m||'');
function build(p){
 const months=new Map(),warnings=[];
 const bucket=m=>{if(!valid(m))return null;if(!months.has(m))months.set(m,{month:m,expected:0,received:0,securityAdjusted:0,adjustment:0,adjustments:[],receipts:[],charges:[]});return months.get(m);};
 for(const [index,e]of (p.ledger||[]).entries()){
  const calendar=String(e.date||'').slice(0,7),debit=cents(e.debit),credit=cents(e.credit);
  if(e.type==='Rent adjustment'){const b=bucket(e.month||calendar);if(b){const amount=cents(e.adjustmentAmount);b.expected+=amount;b.adjustment+=amount;b.adjustments.push({...e,amount:money(amount)});}continue;}
  if(debit){const b=bucket(e.month||calendar);if(b){b.expected+=debit;b.charges.push({...e,amount:money(debit)});}}
  if(credit<=0)continue;
  const security=/^security adjusted$/i.test(e.type||''),parts=(e.allocations||[]).filter(a=>valid(a.month)&&cents(a.amount)>0),assigned=parts.reduce((sum,a)=>sum+cents(a.amount),0);
  const allocations=assigned>credit?[]:parts;if(assigned>credit)warnings.push((e.reference||e.id||'Receipt')+': saved rent allocations exceed this receipt; shown on its actual receipt month for review.');
  const portions=new Map();for(const a of allocations)portions.set(a.month,(portions.get(a.month)||0)+cents(a.amount));
  const remaining=credit-(assigned>credit?0:assigned);
  const receiptMonth=assigned<=credit&&valid(e.excessRentMonth)?e.excessRentMonth:calendar;
  if(remaining>0)portions.set(receiptMonth,(portions.get(receiptMonth)||0)+remaining);
  for(const [m,amount]of portions){const b=bucket(m);if(!b)continue;if(security)b.securityAdjusted+=amount;else b.received+=amount;b.receipts.push({id:(e.reference||e.id||'receipt')+'|'+index+'|'+m,month:m,date:e.date,floor:e.floor||'',reference:e.reference||e.id||'',particulars:e.particulars||'',account:e.account||'',bankReference:e.bankReference||'',proof:e.proof||'',proofs:e.proofs||[],reason:e.varianceReason||(security?e.particulars:'')||'',amount:money(amount),originalAmount:money(credit),securityAdjusted:security,assignedRentMonth:allocations.some(a=>a.month===m)});}
 }
 const rows=[...months.values()].map(b=>({...b,expected:money(b.expected),adjustment:money(b.adjustment),received:money(b.received),securityAdjusted:money(b.securityAdjusted),difference:money(b.expected-b.received-b.securityAdjusted),dates:[...new Set(b.receipts.filter(r=>!r.securityAdjusted).map(r=>r.date))].sort(),receipts:b.receipts.sort((a,b)=>String(a.date).localeCompare(String(b.date)))})).sort((a,b)=>b.month.localeCompare(a.month));
 const totals=Object.fromEntries(['expected','received','securityAdjusted','difference'].map(key=>[key,money(rows.reduce((sum,row)=>sum+cents(row[key]),0))]));
 if(p.outstandingBalance!=null&&Math.abs(totals.difference-Number(p.outstandingBalance))>.005)warnings.push('Monthly totals do not match the saved tenant balance. Review the source ledger; no adjustment has been made.');
 return{rows,totals,warnings};
}
const api={build};if(typeof module==='object'&&module.exports)module.exports=api;else root.SamastMonthlyLedger=api;
})(typeof window==='object'?window:globalThis);
