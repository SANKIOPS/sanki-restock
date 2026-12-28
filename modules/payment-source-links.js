'use strict';
const list=v=>Array.isArray(v)?v:Object.values(v||{}),safeProof=p=>/^\/api\/expenses\/photo\/[A-Za-z0-9_.-]+$/.test(p||'');
function create(store){
 const indexed=new Map(),bankIndex=new Map(),bankTransactions=new Map();
 const put=(id,r)=>{if(id)indexed.set(String(id),r);};
 for(const e of list(store.expenses)){put(e.id,e);for(const p of list(e.payments))put(e.id+'/'+p.id,{...e,...p,id:e.id+'/'+p.id,bankReconciliationEvidence:p.bankReconciliationEvidence||(list(e.payments).length===1?e.reconciliationSource:undefined),proof:p.proof||'',proofs:p.proofs||[]});}
 for(const k of ['receipts','transfers','reconciliationExpenses','bankTruthMovements','loanRepayments','vendorAdvances','expenseRefunds'])for(const r of list(store[k]))put(r.id,r);
 function add(id,v){if(!id)return;const rows=bankIndex.get(id)||[];if(!rows.some(r=>r.importId===v.importId&&r.rowId===v.rowId&&r.account===v.account))rows.push(v);bankIndex.set(id,rows);}
 for(const [key,book] of Object.entries(store.bankStatements||{})){
  const split=key.indexOf('|'),account=split>=0?key.slice(split+1):key,nature=split>=0?key.slice(0,split):/7883/.test(account)?'SAMAST':'SANKI';
  for(const imp of list(book.imports))for(const row of [...list(imp.reconciliationRows),...list(imp.carriedReconciliationRows)]){const ids=row.linkedRecordIds||(row.entityTag||{}).linkedRecordIds||[row.ledger?.id].filter(Boolean);for(const id of ids)add(id,{account,nature,importId:imp.id,draftId:imp.draftId,rowId:row.id,date:row.bank?.date,reference:row.bank?.reference});}
  for(const row of list(book.transactions)){const imp=list(book.imports).find(i=>i.draftId===row.reconciliationDraftId)||list(book.imports).find(i=>i.id===row.lastSeenImport);if(row.id)bankTransactions.set(row.id,{account,nature,importId:imp?.id||'',draftId:row.reconciliationDraftId,rowId:row.reconciliationDraftRowIndex!=null?'bank-'+row.reconciliationDraftRowIndex:'',date:row.date,reference:row.reference});for(const id of row.entityTag?.linkedRecordIds||[])add(id,{account,nature,importId:imp?.id||'',draftId:row.reconciliationDraftId,rowId:row.reconciliationDraftRowIndex!=null?'bank-'+row.reconciliationDraftRowIndex:'',date:row.date,reference:row.reference});}
 }
 function resolve(row){
  const id=String(row.sourceReceiptId||row.sourceId||row.id||row.reference||''),root=id.startsWith('EXPENSE-REFUND/')?id.split('/')[1]:id.split('/')[0],source=indexed.get(id)||indexed.get(root)||row,account=row.account||source.account||source.fromAccount||'',ev=source.bankReconciliationEvidence||source.reconciliationSource||row.bankReconciliationEvidence||{},draftId=ev.draftId||source.bankReconciliationDraft||source.reconciliationDraft||'',rowId=ev.rowId||source.bankReconciliationRow||'';
  let links=[...(bankIndex.get(id)||bankIndex.get(root)||[])];if(row.transactionId&&bankTransactions.has(row.transactionId))links.push(bankTransactions.get(row.transactionId));if(root.startsWith('RF-'))for(const c of source.components||[])links.push(...(bankIndex.get(c.receiptId)||[]));
  if(draftId&&rowId){const draft=store.bankReconciliationDrafts?.[draftId];if(draft)links.push({account:draft.account,nature:draft.nature||'SANKI',draftId,rowId,date:source.date||row.date,reference:ev.reference||ev.bankReference||''});else for(const [key,book] of Object.entries(store.bankStatements||{})){const imp=list(book.imports).find(i=>i.draftId===draftId);if(imp)links.push({account:key.includes('|')?key.split('|').slice(1).join('|'):key,nature:key.includes('|')?key.split('|')[0]:/7883/.test(key)?'SAMAST':'SANKI',importId:imp.id,draftId,rowId,date:source.date||row.date,reference:ev.reference||ev.bankReference||''});}}
  if(account&&links.some(l=>l.account===account))links=links.filter(l=>l.account===account);
  links=[...new Map(links.map(l=>[l.account+'|'+l.importId+'|'+l.draftId+'|'+l.rowId,l])).values()].map(l=>({...l,sourceId:id,href:'/reconciliation-entry.html?'+new URLSearchParams({account:l.account,nature:l.nature,source:id,import:l.importId||'',draft:l.draftId||'',row:l.rowId||'',date:l.date||row.date||'',reference:l.reference||''})}));
  const proofs=[...new Set([row.proof,...list(row.proofs),source.proof,...list(source.proofs)].map(p=>typeof p==='string'?p:p?.url).filter(safeProof))];
  return {links,proofs};
 }
 return resolve;
}
function enrich(store,value){value=structuredClone(value);const resolve=create(store),seen=new WeakSet();function walk(v){if(!v||typeof v!=='object'||seen.has(v))return;seen.add(v);if((v.id||v.sourceReceiptId||v.transactionId)&&(v.account||v.kind||v.sourceReceiptId)){const ev=resolve(v);if(ev.links.length||ev.proofs.length)v.paymentEvidence=ev;}for(const [key,child] of Object.entries(v))if(key!=='paymentEvidence')if(Array.isArray(child))child.forEach(walk);else walk(child);}walk(value);return value;}
module.exports={create,enrich,safeProof};
