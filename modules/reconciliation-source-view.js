'use strict';
const list=v=>Array.isArray(v)?v:Object.values(v||{}),fail=(text,status=404)=>{throw Object.assign(Error(text),{status});};
function build(store,{account,nature,bookKey,importId,draftId,rowId,source,reference,date}){
 const book=store.bankStatements?.[bookKey]||{},record=importId?list(book.imports).find(i=>i.id===importId):list(book.imports).find(i=>i.draftId===draftId);
 if(importId&&!record)fail('This exact finalized statement was not found.');
 const draft=!record?store.bankReconciliationDrafts?.[draftId]:null;if(!record&&(!draft||draft.account!==account))fail('This exact saved reconciliation was not found.');if(!rowId&&!source&&!reference)fail('Choose an exact source entry.',400);
 const ids=r=>r.linkedRecordIds||r.entityTag?.linkedRecordIds||[r.ledger?.id].filter(Boolean),sourceMatch=r=>ids(r).some(id=>id===source||String(id).startsWith(source+'/'));
 let rows=record?[...list(record.reconciliationRows),...list(record.carriedReconciliationRows)]:list(draft.transactions).map((bank,i)=>({id:'bank-'+i,bank,...(draft.resolutions?.['bank-'+i]?{decision:draft.resolutions['bank-'+i].reason||draft.resolutions['bank-'+i].action,linkedRecordIds:draft.resolutions['bank-'+i].appIds||[draft.resolutions['bank-'+i].appId].filter(Boolean)}:{})}));
 let selected=rows.filter(r=>r.id===rowId&&(!reference||r.bank?.reference===reference)&&(!date||r.bank?.date===date));
 if(!selected.length&&source)selected=rows.filter(r=>sourceMatch(r)&&(!reference||r.bank?.reference===reference)&&(!date||r.bank?.date===date));
 if(!selected.length&&reference)selected=rows.filter(r=>r.bank?.reference===reference&&(!date||r.bank?.date===date));
 if(!selected.length&&record){const membership=new Set(record.reconciliationBankTransactionIds||[]);selected=list(book.transactions).filter(t=>membership.has(t.id)||t.reconciliationDraftId===record.draftId||t.firstSeenImport===record.id||t.lastSeenImport===record.id).filter(t=>(!reference||t.reference===reference)&&(!date||t.date===date)&&(rowId?'bank-'+t.reconciliationDraftRowIndex===rowId:reference||sourceMatch(t))).map(bank=>({id:'bank-'+bank.reconciliationDraftRowIndex,bank,decision:'Retained finalized bank evidence. Older per-entry review details were not saved.'}));}
 if(selected.length!==1)fail(selected.length?'More than one source matches. Review the original statement; no match was guessed.':'The statement is retained, but the exact entry could not be established.',409);
 return {success:true,account,nature,status:record?'Finalized':'Saved preview · approval/finalization pending',period:{from:record?.from||draft?.summary?.from,to:record?.to||draft?.summary?.to},rows:selected,sourceId:source,statementUrl:record?.file?'/api/expenses/bank-statements/file/'+encodeURIComponent(record.id)+'?'+new URLSearchParams({account,nature}):null};
}
module.exports={build};
