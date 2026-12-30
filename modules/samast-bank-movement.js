'use strict';
// Presentation only: consume the existing physical ledger; never post a movement.
const list=v=>Array.isArray(v)?v:Object.values(v||{});
const cents=v=>Math.round(Number(v||0)*100),money=v=>Math.round(v)/100;
const entity=v=>String(v||'').toUpperCase();
const ids=r=>[r?.id,...list(r?.sourceIds),...list(r?.linkedEntryIds),...list(r?.entityTag?.linkedRecordIds),...list(r?.linkedEntries).map(x=>x.id)].filter(Boolean).map(String);
const taxes=/\bgst\b|\btds\b|income tax|tax payment|security refund|security repayment|loan principal|loan repayment|salary advance|vendor advance|credit.card repayment/i;
function build({ledger,openingLedger,store={},movements=[],reviews=[],from,to,canPrivate=true}){
 const groups={received:[],expenses:[],salaries:[],personal:[],transfers:[],other:[]},sources=new Map(),warnings=[...new Set([...(ledger.balanceWarnings||[]),...(ledger.bankMovementAuthorityConflicts||[]).map(x=>x.message)])];
 const reviewedLinks=new Map(),matchedSources=new Map(),savedReviews=new Map(),bankTags=new Map(),bankRecords=new Map();
 // Reuse the reconciliation engine's confirmed matches. Suggested candidates
 // must never become report links merely because their amounts resemble a row.
 for(const review of reviews)for(const row of review.rows||[]){
  if(!['matched','resolved'].includes(row.status)||!row.app?.id)continue;
  matchedSources.set('PREVIEW-'+review.draftId+'-'+row.id,[row.app.id]);
 }
 for(const [key,book] of Object.entries(store.bankStatements||{}))if(String(key).replace(/^(?:PERSONAL|SAMAST|SANKI)\|/,'')===ledger.account)for(const tx of list(book.transactions)){bankTags.set(tx.id,tx.entityTag);bankRecords.set(tx.id,tx);}
 for(const [key,book] of Object.entries(store.bankStatements||{}))for(const record of String(key).replace(/^(?:PERSONAL|SAMAST|SANKI)\|/,'')===ledger.account?book.imports||[]:[])for(const row of [...(record.reconciliationRows||[]),...(record.carriedReconciliationRows||[]),...(record.carriedRows||[])]){
  const transactionId=row.bank?.transactionId;if(!transactionId)continue;
  savedReviews.set(transactionId,{category:row.category||row.ledger?.category||'',reason:row.reason||row.remark||'',decision:row.decision||'',entityTag:row.entityTag||row.bank?.entityTag});
  const links=[row.ledger?.id,...list(row.linkedRecordIds)].filter(Boolean);
  if(links.length)matchedSources.set(transactionId,[...new Set([...(matchedSources.get(transactionId)||[]),...links])]);
 }
 for(const [appId,link] of Object.entries(store.bankReconciliationLinks||{})){if(!link.reconciliationDraft||!link.bankRowId)continue;const key=link.reconciliationDraft+'|'+link.bankRowId,rows=reviewedLinks.get(key)||[];rows.push(appId);reviewedLinks.set(key,rows);}
 for(const transfer of list(store.transfers)){if(![transfer.fromAccount,transfer.toAccount].includes(ledger.account)||!transfer.reconciliationDraft||!transfer.bankRowId)continue;const key=transfer.reconciliationDraft+'|'+transfer.bankRowId;reviewedLinks.set(key,[...new Set([...(reviewedLinks.get(key)||[]),transfer.id])]);}
 const savedIds=input=>{const bank={...bankRecords.get(input.id),...input};const draftId=bank.reconciliationDraftId||(bank.statementPreview?bank.reconciliation?.reconciliationId:''),rowId=Number.isInteger(bank.reconciliationDraftRowIndex)?'bank-'+bank.reconciliationDraftRowIndex:bank.statementPreview?(String(bank.id).match(/bank-\d+$/)||[])[0]:'';if(!draftId||!rowId)return[];const resolution=store.bankReconciliationDrafts?.[draftId]?.resolutions?.[rowId]||{};return[resolution.appId,...list(resolution.appIds),...(reviewedLinks.get(draftId+'|'+rowId)||[])].filter(Boolean);};
 const put=(id,row)=>{if(id)sources.set(String(id),{...row,id:String(id)});};
 for(const row of movements)put(row.id,row);
 for(const e of list(store.expenses)){
  const payments=list(e.payments),pendingPaid=payments.reduce((sum,p)=>sum+(store.bankReconciliationDrafts?.[p.bankReconciliationDraft]?cents(p.amount):0),0),pendingApprovalExplainsPaymentWarning=cents(e.paidAmount)>0&&pendingPaid===cents(e.paidAmount)&&payments.every(p=>store.bankReconciliationDrafts?.[p.bankReconciliationDraft]);
  const info={pendingApprovalExplainsPaymentWarning,entity:entity(e.reportingNature||e.nature),category:e.ledger||e.category||'',description:e.particulars||e.description||'',party:e.vendor||'',expenseId:e.id,kind:'expense',proof:e.billPhoto||e.paymentProof||'',proofs:e.billPhotos||[]};put(e.id,{...info,amount:e.amount});
  for(const p of [...list(e.payments),...list(e.reimbursementPayments)])put(e.id+'/'+p.id,{...sources.get(e.id+'/'+p.id),...info,id:e.id+'/'+p.id,amount:p.amount,proof:p.proof||info.proof});
 }
 for(const m of movements){const children=list(m.sourceIds||m.linkedEntryIds).map(id=>sources.get(id)).filter(Boolean);if(children.length&&children.length===list(m.sourceIds||m.linkedEntryIds).length&&children.every(c=>c.category)&&new Set(children.map(c=>c.entity)).size===1){const categories=[...new Set(children.map(c=>c.category))];put(m.id,{...m,kind:'reimbursement',category:categories.join(' / '),description:m.description||'Reimbursement batch',amount:money(cents(m.debit)||cents(m.credit)),entity:m.entity||children[0].entity});}}
 const classification=(bank,source,uncertain)=>{
  const purposeReview=list(store.bankPurposeReviews).find(r=>r.account===ledger.account&&r.bankId===bank.id&&r.status==='approved'&&r.bank?.date===bank.date&&r.bank?.reference===(bank.reference||'')&&r.bank?.debit===Number(bank.debit||0)&&r.bank?.credit===Number(bank.credit||0));
  const saved=savedReviews.get(bank.id)||{},tag=bank.entityTag||saved.entityTag||bankTags.get(bank.id)||{},draftId=bank.reconciliationDraftId||bank.reconciliation?.reconciliationId,rowId=Number.isInteger(bank.reconciliationDraftRowIndex)?'bank-'+bank.reconciliationDraftRowIndex:(String(bank.id).match(/bank-\d+$/)||[])[0],resolution=store.bankReconciliationDrafts?.[draftId]?.resolutions?.[rowId]||{},reason=saved.reason||resolution.reason||resolution.remark||'',category=source.category||saved.category||resolution.category||'',owned=entity(tag.nature||source.entity||bank.entity);
  if(tag.sourceConflict||bank.sourceConflict)return{status:'conflict',reason,category,entity:owned};
  if(purposeReview)return {status:'recorded',reason:purposeReview.purpose,category:source.category||'Owner-reviewed bank purpose',entity:entity(bank.entityTag?.nature||source.entity||bank.entity),approvalId:purposeReview.approvalId};
  const knownCategory=category&&!/^(unclassified|ungrouped|not provided|needs classification)$/i.test(category),personalReviewed=['PERSONAL','SANKI'].includes(owned)&&(tag.status==='manual'||tag.source==='manual'||!!source.kind&&!uncertain),purpose=reason&&!/^(checked and confirmed|reviewed|confirmed|matched|manually reviewed)[.! ]*$/i.test(reason.trim());
  const recorded=!uncertain&&(knownCategory||['transfer','receipt','reimbursement'].includes(source.kind))||uncertain&&(personalReviewed||knownCategory||saved.decision==='Reviewed'&&purpose);
  return{status:recorded?'recorded':source.expenseId?'missing_category':'missing_purpose',reason,category,entity:owned};
 };
 for(const t of list(store.transfers))put(t.id,{...sources.get(t.id),kind:'transfer',entity:entity(t.fromNature||t.nature),category:t.classification||'Transfer',description:t.particulars||t.note||'Transfer to '+(t.toAccount||'destination not recorded'),fromAccount:t.fromAccount,toAccount:t.toAccount,purpose:t.purpose||t.transferPurpose||t.classification||'Not provided',proof:t.proof||'',amount:t.amount});
 for(const r of list(store.receipts))put(r.id,{...sources.get(r.id),kind:'receipt',entity:entity(r.reportingNature||r.nature),description:r.particulars||r.description||r.source||'',party:r.payer||r.source||'',category:r.category||r.receiptType||'Receipt',proof:r.proof||'',amount:r.amount});
 const bucket=row=>{if(taxes.test(row.category||''))return'other';if(row.kind==='transfer'||row.fromAccount||row.toAccount)return'transfers';const n=entity(row.entity);if(n==='SAMAST'&&/^(salary|salary payment|payroll)$/i.test(row.category||''))return'salaries';if(row.kind==='expense'||row.expenseId||/salary payment/i.test(row.category||''))return n==='SAMAST'?'expenses':['PERSONAL','SANKI'].includes(n)?'personal':'other';return'other';};
 const evidence=row=>({bankId:row.id,bankDate:row.date,bankReference:row.reference||'',bankDescription:row.description||'',bankDebit:Number(row.debit||0),bankCredit:Number(row.credit||0),reconciliation:row.reconciliation||null,statementPreview:!!row.statementPreview});
 const output=(bank,source,amount,direction,uncertain=false)=>{
  const resolvedClassification=classification(bank,source,uncertain),privateRow=!canPrivate&&(bank.privacyRedacted||resolvedClassification.entity==='PERSONAL'),safe=privateRow?{description:'Payment details restricted',entity:'',category:'Restricted payment'}:source;
  const recorded=privateRow?null:resolvedClassification;
  const row={...(privateRow?{privacyRedacted:true}:{}),classification:recorded,id:bank.id+(source.id&&source.id!==bank.id?'/'+source.id:''),date:bank.date,account:ledger.account,entity:privateRow?'':entity(safe.entity||bank.entity),description:safe.particulars||safe.description||(direction==='in'?'Bank receipt':'Unclassified bank payment'),party:safe.party||'',category:safe.category||'',expenseId:privateRow?'':safe.expenseId||'',pendingApprovalExplainsPaymentWarning:!privateRow&&!!safe.pendingApprovalExplainsPaymentWarning,appReference:privateRow?'':source.id||'',amount:money(amount),direction,proof:privateRow?'':safe.proof||'',proofs:privateRow?[]:safe.proofs||[],purpose:safe.purpose||(recorded?.approvalId?recorded.reason:'')||'',fromAccount:safe.fromAccount||'',toAccount:safe.toAccount||'',unclassified:privateRow||recorded?.status!=='recorded',...(privateRow?{bankId:bank.id,bankDate:bank.date,bankDebit:bank.debit,bankCredit:bank.credit}:evidence(bank))};
  const key=direction==='in'?'received':privateRow?'other':bucket(source);groups[key].push(row);
 };
 const seen=new Map();
 for(const bank of ledger.entries||[]){
  if(['opening','restricted_funds'].includes(bank.kind)||bank.restricted||!bank.date||bank.date<from||bank.date>to)continue;
  const debit=cents(bank.debit),credit=cents(bank.credit);if(!debit&&!credit)continue;
  if(seen.has(bank.id)){const prior=seen.get(bank.id);if(prior!==[bank.date,debit,credit].join('|'))warnings.push('Conflicting bank movement '+bank.id+'; repeated identity was counted once.');continue;}seen.set(bank.id,[bank.date,debit,credit].join('|'));
  const direction=credit&&!debit?'in':debit&&!credit?'out':'';if(!direction){warnings.push('Bank movement '+bank.id+' has both debit and credit; review its evidence.');continue;}
  const amount=credit||debit,candidates=[...ids(bank),...savedIds(bank),...(matchedSources.get(bank.id)||[])].map(id=>sources.get(id)).filter(Boolean),unique=[...new Map(candidates.map(row=>[row.id,row])).values()];
  // Parent expense IDs are metadata, not an extra payment alongside its child.
  const linked=unique.filter(row=>!unique.some(other=>other.id!==row.id&&other.id.startsWith(row.id+'/')));
  if(linked.length===1){output(bank,linked[0],amount,direction);continue;}
  if(linked.length>1){const amounts=linked.map(row=>cents(row.amount!=null?row.amount:direction==='in'?row.credit:row.debit));if(amounts.every(v=>v>0)&&amounts.reduce((n,v)=>n+v,0)===amount){linked.forEach((row,i)=>output(bank,row,amounts[i],direction));continue;}
   if(new Set(linked.map(bucket)).size===1&&new Set(linked.map(row=>entity(row.entity))).size===1){output(bank,{...linked[0],id:linked.map(r=>r.id).join(' + '),description:linked.map(r=>r.particulars||r.description||r.id).join(' · '),expenseId:''},amount,direction);continue;}}
  const tag=bank.entityTag||bankTags.get(bank.id)||{},confirmedAccountTransfer=linked.length===0&&!tag.sourceConflict&&tag.confidence==='registry'&&['own_account_transfer','claimant_account_transfer'].includes(tag.source),source={...bank,description:bank.particulars||(['bank_transaction','bank_statement_preview'].includes(bank.kind)?'Unclassified bank '+(direction==='in'?'receipt':'payment'):bank.description),entity:bank.entity||tag.nature,...(confirmedAccountTransfer?{kind:'transfer',category:'Account transfer',description:tag.reason||'Account transfer confirmed by saved account registry',purpose:tag.reason||'Account transfer',...(direction==='out'?{fromAccount:ledger.account}:{toAccount:ledger.account})}:{})};output(linked.length>1?{...bank,sourceConflict:true}:bank,source,amount,direction,true);
 }
 const totals=Object.fromEntries(Object.entries(groups).map(([key,rows])=>[key,money(rows.reduce((n,row)=>n+cents(row.amount),0))]));
 const openingEntry=(openingLedger.entries||[]).find(row=>row.kind==='opening'),openingKnown=openingLedger.balance!=null&&(!openingEntry?.date||openingEntry.date<from),opening=openingKnown?Number(openingLedger.balance):null,closing=ledger.balance==null?null:Number(ledger.balance),outgoing=money(['expenses','salaries','personal','transfers','other'].reduce((n,key)=>n+cents(totals[key]),0)),calculatedClosing=opening==null?null:money(cents(opening)+cents(totals.received)-cents(outgoing)),difference=closing==null||calculatedClosing==null?null:money(cents(closing)-cents(calculatedClosing));
 if(!openingKnown)warnings.push('Opening bank balance is unavailable before this period. No zero balance was assumed.');
 if(difference!=null&&Math.abs(difference)>.005)warnings.push('Recorded movements differ from the bank closing by ₹'+difference.toFixed(2)+'. No adjustment was created.');
 const unclassified=Object.values(groups).flat().filter(row=>row.unclassified&&row.direction==='out'&&bucket(row)==='other').length;if(unclassified)warnings.push(unclassified+' payment(s) need classification; included once under Other payments.');
 const statementReview=reviews.map(review=>({draftId:review.draftId,from:review.statementSummary?.from||'',to:review.statementSummary?.to||'',status:review.workflowStatus||'',transactionUnresolved:Number(review.transactionUnresolved||0),ownershipUnresolved:Number(review.ownershipUnresolved||0),conflicts:Number(review.reconciliationConflictCount||0)})).sort((a,b)=>a.from.localeCompare(b.from)||a.to.localeCompare(b.to)||a.draftId.localeCompare(b.draftId));
 if(statementReview.length&&statementReview.every(p=>!p.transactionUnresolved&&!p.ownershipUnresolved&&!p.conflicts))for(let i=0;i<warnings.length;i++)if(/final reconciliation is still pending/i.test(warnings[i]))warnings[i]='Bank entries already matched through '+ledger.reconciledThrough+'. Owner approval / finalization pending; these payments do not need to be entered again.';
 return{success:true,account:ledger.account,from,to,opening,closing,totals:{...totals,samast:money(cents(totals.expenses)+cents(totals.salaries)),outgoing},groups,calculatedClosing,difference,statementReview,reconciledThrough:ledger.reconciledThrough||'',warnings:[...new Set(warnings)],openingEvidence:{through:openingLedger.reconciledThrough||'',warnings:openingLedger.balanceWarnings||[]},note:'Account movement only. Samast profit remains entity-based across accounts. Transfers are not extra expenses.'};
}
module.exports={build};
