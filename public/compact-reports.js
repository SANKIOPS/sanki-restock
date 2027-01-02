'use strict';
(()=>{
const presentation=window.ExpenseReportPresentation,search=window.CompactReportSearch,loanTrailCalculator=window.PersonalLoanTrail,tableQueries=new Map(),loanTrailCache=new Map();
const $=id=>document.getElementById(id),reportPage=document.querySelector('main'),money=n=>n==null?'Needs review':new Intl.NumberFormat('en-IN',{style:'currency',currency:'INR',maximumFractionDigits:2}).format(n);
const text=(tag,value,cls)=>{const e=document.createElement(tag);e.textContent=value;if(cls)e.className=cls;return e;};
const today=new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Kolkata',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date());
const shift=(d,n)=>new Date(Date.parse(d+'T00:00:00Z')+n*86400000).toISOString().slice(0,10);
const ALL='ALL',HOTEL='SEWAK_PARK_HOTEL',query=new URLSearchParams(location.search),queryReport=query.get('unit')===HOTEL?HOTEL:(window.SankiEntityNames?.entityCode(query.get('entity'))||query.get('entity'));
const requestedView=query.get('view');
const customEntity=/^ENTITY-\d{4,}$/.test(queryReport||'');
if(customEntity)$('entity').append(new Option('Accounting entity',queryReport));
const linkedEntity=['sales','receipts'].includes(requestedView)?'SANKI':requestedView==='samast'||query.has('samastPanel')?'SAMAST':ALL;
$('entity').value=requestedView==='transfers'?ALL:(customEntity||[ALL,'SANKI','SAMAST','PERSONAL',HOTEL].includes(queryReport))?queryReport:linkedEntity;
$('from').value=query.get('from')||today.slice(0,7)+'-01';
$('to').value=query.get('to')||today;for(const id of ['from','to'])$(id).max=today;
const reportStart=()=>['SAMAST',ALL].includes($('entity').value)?'2026-08-01':'2026-08-22';
function updateDateBounds(clamp=true){const start=reportStart();for(const id of ['from','to'])$(id).min=start;if(clamp&&$('from').value<start)$('from').value=start;$('allPeriod').textContent=start==='2026-08-01'?'Since 1 August':'Since 22 August';}
updateDateBounds();
let initialProperty=query.get('property'),initialView=query.get('view'),report=null,generation=0,expandedSamastMonth='',expandedPersonalGroup='',expandedPersonalCategory='',expandedPersonalMoneySource='',expandedPersonalLoan='',expandedPersonalLoanKind='';
const dayLabel=value=>new Intl.DateTimeFormat('en-GB',{day:'numeric',month:'short',year:'numeric',timeZone:'UTC'}).format(new Date(value+'T00:00:00Z'));
const monthLabel=value=>new Intl.DateTimeFormat('en-GB',{month:'short',year:'numeric',timeZone:'UTC'}).format(new Date(value+'-01T00:00:00Z'));
const monthEnd=value=>shift(shift(value.slice(0,7)+'-01',32).slice(0,7)+'-01',-1);
let customReportDates=![reportStart(),$('from').value.slice(0,7)+'-01'].includes($('from').value)||!([today,monthEnd($('to').value)].includes($('to').value));
for(const id of ['from','to'])$(id).addEventListener('change',event=>{if(event.isTrusted)customReportDates=true;});
$('filters').addEventListener('click',event=>{const button=event.target.closest('.sanki-date-mode button');if(button)customReportDates=button.textContent==='Date range';},true);
function selectView(key){
window.SankiViewState?.url({view:key});
 document.querySelectorAll('[data-view]').forEach(b=>{const on=b.dataset.view===key;b.setAttribute('aria-selected',String(on));b.tabIndex=on?0:-1;});
 document.querySelectorAll('[role="tabpanel"]').forEach(p=>p.hidden=p.id!=='view-'+key);
 if(key==='sales')renderSales();
 if(key==='receipts')renderReceipts();
 const more=$('reportMore');
 if(more.open){
  if(more.contains(document.activeElement))more.querySelector('summary').focus();
  more.open=false;
 }
}
const selectedView=()=>document.querySelector('[data-view][aria-selected="true"]').dataset.view;
const tabs=[...document.querySelectorAll('[data-view]')];
for(const tab of tabs){
 tab.addEventListener('click',()=>selectView(tab.dataset.view));
 tab.addEventListener('keydown',event=>{
  const visible=[...tab.closest('[role="tablist"]').querySelectorAll('[data-view]')].filter(item=>!item.hidden),index=visible.indexOf(tab);
  const destination={ArrowRight:visible[(index+1)%visible.length],ArrowLeft:visible[(index+visible.length-1)%visible.length],Home:visible[0],End:visible.at(-1)}[event.key];
  if(!destination)return;
  event.preventDefault();destination.focus();
 });
}
function drill(label,action){const b=text('button',label,'drill');b.type='button';b.addEventListener('click',action);return b;}

function searchControl(label,value,onChange){const bar=document.createElement('div');bar.className='search-toolbar';const lab=text('label',label),input=document.createElement('input');input.type='search';input.autocomplete='off';input.placeholder='Search any name, category, narration or reference…';input.value=value;input.setAttribute('aria-label',label);lab.append(input);const clear=text('button','Clear');clear.type='button';clear.addEventListener('click',()=>{input.value='';onChange('');input.focus();});input.addEventListener('input',()=>onChange(input.value));bar.append(lab,clear);return {bar,input};}
function tableSource(id){
 if(!report)return [];
 if(id==='obligations'){
  const obligations=report.obligations||{};
  return ['loans','security','tenantLiabilities','tenantPassThroughs'].flatMap(key=>obligations[key]||[]);
 }
 if(id==='otherMovements')return (report.unit===HOTEL?report.unclassified0992Movements:report.otherMovements)||[];
 return ['accounts','paidFrom','warnings'].includes(id)?report[id]||[]:[];
}
function table(target,headers,rows,options={}){target.replaceChildren();const searchable=options.search??(!!target.id&&target.id!=='cards'),key=target.id||options.label||'',empty=text('p',rows.length?'No matching entries.':'No recorded entries for this selection.','empty'),status=text('p','','muted search-count');status.setAttribute('role','status');status.setAttribute('aria-live','polite');const t=document.createElement('table'),head=document.createElement('tr');headers.forEach(h=>{const th=text('th',h);th.scope='col';head.append(th);});const th=document.createElement('thead');th.append(head);t.append(th);const b=document.createElement('tbody'),source=options.source||tableSource(target.id),indexed=[];rows.forEach((r,i)=>{const tr=document.createElement('tr');r.forEach(v=>{const td=document.createElement('td');td.append(v instanceof Node?v:document.createTextNode(v==null?'':String(v)));tr.append(td);});indexed.push({tr,source:source[i],value:search.normalize(tr.textContent+' '+search.content(source[i]))});b.append(tr);});t.append(b);
const apply=value=>{if(searchable)tableQueries.set(key,value);const needle=search.normalize(value);let count=0;indexed.forEach(({tr,value})=>{tr.hidden=!!needle&&!value.includes(needle);if(!tr.hidden)count++;});empty.hidden=count>0;empty.textContent=rows.length?'No matching entries.':'No recorded entries for this selection.';t.hidden=!rows.length;if(options.onSearch)options.onSearch(indexed.filter(({tr})=>!tr.hidden).map(({source})=>source));status.textContent=needle?count+' of '+rows.length+' rows match “'+value.trim()+'”':rows.length+(rows.length===1?' row':' rows');};
if(searchable){const control=searchControl(options.label||'Search '+({accounts:'accounts',transfers:'transfers',obligations:'liabilities',paidFrom:'paying accounts',warnings:'review items',otherMovements:'other money movements',detailRows:'details'})[target.id]||'Search entries',tableQueries.get(key)||'',apply);target.append(control.bar,status);}target.append(t,empty);apply(searchable?tableQueries.get(key)||'':'');}
let detailGeneration=0,restoreDetailList=null;
$('detail').addEventListener('close',()=>window.SankiViewState?.set('reportEntry',null));
function showDialog(){if(!$('detail').open)$('detail').showModal();}
function proofLinks(values,label='proof'){const host=document.createElement('div');host.className='proof-links';const unique=[...new Set(values.flat().filter(v=>typeof v==='string'&&v.trim()))];for(const [i,value] of unique.entries()){try{const url=new URL(value,location.origin);if(!['http:','https:'].includes(url.protocol))continue;const a=text('a','Open '+label+' '+(i+1)+' ↗','button');a.href=url.href;a.target='_blank';a.rel='noopener noreferrer';host.append(a);}catch{}}if(!host.childNodes.length)host.append(text('p','No '+label+' attached to this record.','muted'));return host;}
function section(title){const box=document.createElement('section');box.className='expense-section';box.append(text('h3',title));
$('detailRows').append(box);return box;}
async function readJSON(url,options={}){const response=await fetch(url,{cache:'no-store',...options}),data=await response.json();if(!response.ok||!data.success)throw Error(data.error||'This record could not be loaded.');return data;}
async function openExpense(id,reportedRows){
window.SankiViewState?.set('reportEntry',{type:'expense',id});const token=++detailGeneration;
$('detailTitle').textContent='Expense '+id;
$('detailRows').replaceChildren(text('p','Loading connected app expense…'));showDialog();try{const {expense:e}=await readJSON('/api/expenses/'+encodeURIComponent(id));if(token!==detailGeneration||!$('detail').open)return;
$('detailRows').replaceChildren(drill('← Back to entries',()=>{detailGeneration++;restoreDetailList?.();}));
const direct=presentation.present(e),recovered=reportedRows.find(r=>r.appExpense?.id===e.id)?.appExpense,app={...direct,...(direct.particularsMissing&&recovered&&!recovered.particularsMissing?{particulars:recovered.particulars,particularsMissing:false,descriptionSource:recovered.descriptionSource}:{}),...(recovered?{category:recovered.category||direct.category,classificationSource:recovered.classificationSource,classificationEvidence:recovered.classificationEvidence}: {})},requested=Number(e.requestedAmount??e.amount??0),paid=Number(e.paidAmount||0),fields=document.createElement('div');table(fields,['Expense information','Saved details'],[
['Reference',e.id],['Expense date',e.date||'Not stored'],['Vendor / payer',app.vendor],['App particulars / product description',app.particulars],['Description source',app.descriptionSource||'No separate app description found'],['Entity',e.nature||'SANKI'],...(e.propertyId?[['Property',(report.personalExpenseProperties||[]).find(property=>property.id===e.propertyId)?.name||'C3 House']]:[]),['Expense group',e.categoryGroup||recovered?.categoryGroup||'Not stored'],['Category',app.category],['Category basis',app.classificationSource==='finalized_bank_reconciliation'?'Finalized bank reconciliation':'Saved expense category'],['Product / expense type',app.type],['Channel',e.channel||'Not stored'],['Status',String(e.status||'').replaceAll('_',' ')],['Expense amount',money(e.amount)],['Requested payment',money(requested)],['Paid amount',money(paid)],['Outstanding amount',money(e.balanceDue??Math.max(0,requested-paid))],['Paying account on expense',e.account||'Not stored'],['Payment method on expense',e.paymentType||'Not stored'],['Funding source',String(e.fundedBy||'Not stored').replaceAll('_',' ')],['Claimant / recorded for',e.claimant||e.createdBy||'Not stored'],['Created by / time',[e.createdBy,e.createdAt].filter(Boolean).join(' · ')||'Not stored'],['Approved by / time',[e.approvedBy,e.approvedAt].filter(Boolean).join(' · ')||'Not stored'],['Paid by / time',[e.paidBy,e.paidAt].filter(Boolean).join(' · ')||'Not stored'],['Reimbursement status',String(e.reimbursementStatus||'Not applicable').replaceAll('_',' ')],['Reimbursement amount',money(e.reimbursementAmount||0)],['Included in this entry list',money(reportedRows.reduce((n,r)=>n+r.amount,0))]]);
$('detailRows').append(fields);
const bill=section('Bill / invoice and saved notes'),billDetails=document.createElement('div');table(billDetails,['Bill / invoice information','Saved value'],[['Bill type',String(e.bill||'Not stored').replaceAll('_',' ')],['Bill / invoice number',e.billNo||e.billNumber||e.invoiceNo||e.invoiceNumber||'Not stored'],['Bill note',e.billNote||'Not stored'],['Expense note / remark',e.note||e.remark||'Not stored'],['Exception reason',e.exceptionReason||'None'],['Exception evidence',e.exceptionEvidence||'None']]);bill.append(billDetails,text('h4','Bill / invoice files'),proofLinks([e.billPhoto,e.billPhotos||[],e.qrPhoto],'bill / invoice'));
const expenseProofs=section('Expense-level payment proofs');expenseProofs.append(text('p','These are the general payment proofs saved on the expense. Each individual payment and its own proof are listed below.','muted'),proofLinks([e.purchasePaymentProof,e.purchasePaymentProofs||[],e.paymentProof,e.paymentProofs||[]],'expense payment proof'));
if(e.duplicateOf)section('Duplicate resolved').append(text('p','This submission was closed as a duplicate. Its original proof and payment history are retained.'),drill('Open kept expense '+e.duplicateOf,()=>openExpense(e.duplicateOf,reportedRows)));
for(const original of e.duplicateSubmissions||[]){const block=section('Linked original bill · '+original.id);block.append(text('p',(original.vendor||'')+' · '+(original.particulars||'')+' · '+(original.date||'')),proofLinks([original.billPhoto,original.billPhotos||[]]),drill('Open original submission '+original.id,()=>openExpense(original.id,reportedRows)));}
const appPayments=[...(e.payments||[]).map(p=>({...p,recordType:'Expense payment'})),...(e.reimbursementPayments||[]).map(p=>({...p,recordType:'Reimbursement'}))],payments=section('Recorded app payments');table(payments.appendChild(document.createElement('div')),['Type','Reference','Payment date','Account','Method','Bank / payment reference','Amount','Recorded by','Status','View reco','View proof'],appPayments.map(p=>[p.recordType,e.id+'/'+p.id,p.date||'Not stored',p.account||e.account||'Not stored',p.paymentType||'Not stored',p.bankReference||p.reference||p.batchId||'Not stored',money(p.amount),[p.paidBy,p.paidAt].filter(Boolean).join(' · ')||'Not stored',p.accountingExcluded?'Excluded during reconciliation':p.provisional?'Pending approval':p.historicalSettlement?'Historical settlement':'Recorded',window.PaymentSourceLinks.cell(reportedRows.filter(r=>r.id===e.id+'/'+p.id).concat({proofs:[p.proof,...(p.proofs||[])]}),'reco'),window.PaymentSourceLinks.cell([{proofs:[p.proof,...(p.proofs||[])]}],'proof')]),{search:true,label:'Search recorded payments'});
for(const p of appPayments){payments.append(text('h4',p.recordType+' proof · '+p.id),proofLinks([p.proof,p.proofs||[]],p.recordType.toLowerCase()+' proof'));if(p.note)payments.append(text('p','Saved note: '+p.note,'muted'));}
if((e.vendorAdvanceApplications||[]).length){const advances=section('Vendor advance / credit applications');table(advances.appendChild(document.createElement('div')),['Advance reference','Date','Amount','Applied by','Reason'],e.vendorAdvanceApplications.map(a=>[a.vendorAdvanceId||a.creditReference||'Not stored',a.date||'Not stored',money(a.amount),[a.appliedBy,a.appliedAt].filter(Boolean).join(' · ')||'Not stored',a.reason||'Not stored']),{search:false});}
if((e.refundHistory||[]).length){const refunds=section('Refunds / credits linked to this expense');table(refunds.appendChild(document.createElement('div')),['Reference','Date','Status','Reason','Amount'],e.refundHistory.map(r=>[r.id,r.date||'Not stored',String(r.status||'').replaceAll('_',' '),String(r.reason||'').replaceAll('_',' '),money(r.amount)]),{search:false});}
const evidence=section('Linked bank entry · supporting evidence');evidence.append(text('p','The app expense is shown above. Bank evidence explains its payment link.','muted'));
const savedBankNarration=e.reconciliationSource?.bankDescription||[e.particulars,e.vendor].find(value=>presentation.isBankNarration(value));if(savedBankNarration){const retained=document.createElement('details');retained.className='saved-bank-narration';retained.append(text('summary','Saved bank narration on this expense'),text('p','Retained app evidence; this alone does not confirm a finalized bank link.','muted'),text('p',savedBankNarration));if(e.reconciliationSource?.bankReference)retained.append(text('p','Saved reference: '+e.reconciliationSource.bankReference));evidence.append(retained);}
const button=drill('Show linked bank evidence →',async()=>{button.disabled=true;const output=document.createElement('div');output.append(text('p','Loading linked evidence…'));evidence.append(output);try{const data=await readJSON('/api/expenses/'+encodeURIComponent(id)+'/payment-evidence');if(token!==detailGeneration)return;output.replaceChildren();for(const p of data.payments){const block=document.createElement('div');block.append(text('h4',p.paymentId+' · '+p.account));if(!p.available)block.append(text('p',p.message||'No saved bank link is available.','muted'));else{const rows=p.evidence.records.flatMap(record=>record.rows.map(row=>[row.bank?.date||'',row.bank?.description||'',row.bank?.reference||'',money(row.bank?.debit||0),money(row.bank?.credit||0),record.id]));table(block.appendChild(document.createElement('div')),['Bank date','Bank narration','Bank reference','Debit','Credit','Reconciliation'],rows,{search:true,label:'Search bank evidence'});}output.append(block);}if(!data.payments.length)output.append(text('p','No recorded payment exists on this app expense.','muted'));}catch(error){output.replaceChildren(text('p',error.message,'error'));button.disabled=false;}});evidence.append(button);
}catch(error){if(token!==detailGeneration)return;
$('detailRows').replaceChildren(drill('← Back to entries',()=>restoreDetailList?.()),text('p',error.message,'error'));}}
function entryRows(target,rows,onOpen,{showGroup=false,paymentRows=false,showEntity=false}={}){const grouped=new Map();for(const r of rows){const key=paymentRows?r.id:r.appExpense?.id||r.id;if(!grouped.has(key))grouped.set(key,[]);grouped.get(key).push(r);}const addGroup=(cells,group,row)=>{if(showGroup)cells.splice(4,0,group||'Ungrouped');if(showEntity)cells.splice(1,0,entityLabel(row.expenseEntity));const groupRows=grouped.get(paymentRows?row.id:row.appExpense?.id||row.id)||[row];cells.push(window.PaymentSourceLinks.cell(groupRows,'reco'),window.PaymentSourceLinks.cell(groupRows,'proof'));return cells;};table(target,['Date',...(showEntity?['Entity']:[]),'Payer / vendor','App particulars','Type',...(showGroup?['Group']:[]),'Category','App reference','Included amount','View reco','View proof'],[...grouped.values()].map(group=>{const r=group[0],e=r.appExpense,amount=group.some(x=>x.amount==null)?null:group.reduce((n,x)=>n+x.amount,0);if(r.appRecord){const record=r.appRecord;return addGroup([paymentRows?r.date:record.date||r.date,record.vendor,record.particulars,record.type,paymentRows?r.category:record.category,record.id,money(amount)],r.categoryGroup||record.categoryGroup,r);}if(r.appReceipt){const receipt=r.appReceipt;return addGroup([receipt.date||r.date,receipt.payer,receipt.particulars,receipt.type,receipt.category,receipt.id,money(amount)],r.categoryGroup,r);}if(!e)return addGroup([r.date,presentation.partyName(r.vendor||r.payer)||'Not provided',presentation.clean(r.particulars||r.description)||'Not provided',presentation.clean(r.type)||String(r.kind||'').replaceAll('_',' '),r.category||r.kind,r.reference||r.id,money(amount)],r.categoryGroup,r);const open=()=>onOpen(e.id,group),app=presentation.present(e);return addGroup([paymentRows?r.date:e.date||r.date,drill(app.vendor,open),drill(app.particulars,open),app.type,paymentRows?r.category:app.category,drill(e.id,open),drill(money(amount),open)],r.categoryGroup||e.categoryGroup,r);}),{search:false});target.querySelector('table')?.classList.add('app-entry-table');}
function kindRows(kind,source=report.transactions){return source.filter(r=>kind==='result'||kind==='personal_use'||(kind==='expense'?r.kind==='expense':r.kind===kind));}
function details(kind,label,category,initialQuery='',providedRows,options){window.SankiViewState?.set('reportEntry',{type:'list',kind,label,category,query:initialQuery});detailGeneration++;const source=providedRows||(kind==='personal_use'?report.personalUse||[]:report.transactions),rows=kindRows(kind,source).filter(r=>!category||String(r.category||r.sourceType||r.kind||'').replaceAll('_',' ')===category);let query=initialQuery;
const show=()=>{$('detailTitle').textContent=label;const results=document.createElement('div'),status=text('p','','muted search-count');status.setAttribute('role','status');status.setAttribute('aria-live','polite');const draw=()=>{const filtered=rows.filter(r=>search.matches(r,query));entryRows(results,filtered,(id,group)=>openExpense(id,group),options);if(!filtered.length&&search.normalize(query))results.querySelector('.empty').textContent='No matching entries. Try a shorter term or Clear.';status.textContent=filtered.length+' of '+rows.length+' entries · Included amount '+money(filtered.reduce((n,r)=>n+(r.amount||0),0))+(filtered.some(r=>r.amount==null)?' known only · Some entries unavailable':'');};const control=searchControl('Search '+label,query,value=>{query=value;draw();});
$('detailRows').replaceChildren(control.bar,status,results);draw();};restoreDetailList=show;show();showDialog();}
function breakdown(id,kind){if(id==='expenses')return renderGroupedExpenses();
const query=$(id+'Search').value,all=kindRows(kind),rows=all.filter(r=>search.matches(r,query)),groups=new Map();rows.forEach(r=>{const category=r.category.replaceAll('_',' ');groups.set(category,(groups.get(category)||0)+r.amount);});const sorted=[...groups].sort((a,b)=>b[1]-a[1]);table($(id),['Category',search.normalize(query)?'Matching amount':'Amount','Details'],sorted.map(([k,n])=>[k,drill(money(n),()=>details(kind,k,k,query)),drill('View entries →',()=>details(kind,k,k,query))]),{search:false});if(!rows.length&&search.normalize(query))$(id).querySelector('.empty').textContent='No matching entries. Try a shorter term or Clear.';
$(id+'SearchCount').textContent=rows.length+' of '+all.length+' entries · '+groups.size+' categories · '+money(rows.reduce((n,r)=>n+r.amount,0))+(search.normalize(query)?' matching · Overview totals unchanged':'');const matching=!!search.normalize(query);
$(id+'MatchSection').hidden=!matching;if(matching)entryRows($(id+'Matches'),rows,(expenseId,group)=>{details(kind,kind==='income'?'Income':'Expenses',null,query);openExpense(expenseId,group);});else $(id+'Matches').replaceChildren();if(matching&&!rows.length)$(id+'Matches').querySelector('.empty').textContent='No matching entries. Try a shorter term or Clear.';}
const sumAmount=rows=>rows.reduce((n,r)=>n+Math.round(Number(r.amount||0)*100),0)/100;
function fillFilter(id,all,options){
 const select=$(id),selected=select.value;
 select.replaceChildren(new Option(all,''),...options.map(([value,label])=>new Option(label,value)));
 select.value=options.some(([value])=>value===selected)?selected:'';
}
function groupedRows(rows,key){
 const groups=new Map();
 for(const row of rows){
  const label=row[key];
  if(!groups.has(label))groups.set(label,[]);
  groups.get(label).push(row);
 }
 return [...groups].sort(([a],[b])=>a.localeCompare(b));
}
let expenseDateSearchTimer,expenseDateSearchVersion=0;
const expenseDateSearchCache=new Map();
function checkExpenseDates(){
 clearTimeout(expenseDateSearchTimer);
 const version=++expenseDateSearchVersion,notice=$('expenseDateSearchNotice');
 notice.replaceChildren();notice.hidden=true;
 if(!report||!search.normalize($('expensesSearch').value))return;
 const snapshot=report,needle=$('expensesSearch').value,start=['ALL','SAMAST'].includes(snapshot.entity)?'2026-08-01':'2026-08-22';
 if(snapshot.from===start&&snapshot.to===today)return;
 const filters=snapshot.entity==='SAMAST'?{}:{propertyId:$('expensePropertyFilter').value,categoryGroup:$('expenseGroupFilter').value,category:$('expenseCategoryFilter').value};
 expenseDateSearchTimer=setTimeout(async()=>{
  try{
   const params=new URLSearchParams({entity:snapshot.entity,from:start,to:today});if(snapshot.unit)params.set('unit',snapshot.unit);
   const key=params.toString();
   if(!expenseDateSearchCache.has(key))expenseDateSearchCache.set(key,(async()=>{const response=await fetch('/api/expenses/compact-report?'+params,{cache:'no-store'}),data=await response.json();if(!response.ok||!data.success)throw Error('Search unavailable');return data.expenseRows||[];})().catch(error=>{expenseDateSearchCache.delete(key);throw error;}));
   const rows=await expenseDateSearchCache.get(key);
   if(version!==expenseDateSearchVersion||report!==snapshot)return;
   const outside=rows.filter(row=>(row.date<snapshot.from||row.date>snapshot.to)&&search.matches(row,needle)&&Object.entries(filters).every(([field,value])=>!value||row[field]===value));
   if(!outside.length)return;
   notice.hidden=false;
   notice.append(text('span',outside.length+' matching payment'+(outside.length===1?' is':'s are')+' outside the selected dates ('+dayLabel(snapshot.from)+' – '+dayLabel(snapshot.to)+'). '));
   notice.append(drill('Search all dates',()=>{customReportDates=true;$('from').value=start;$('to').value=today;initialView='expenses';load();}));
  }catch(error){if(version===expenseDateSearchVersion){notice.hidden=false;notice.textContent='Could not check other dates. Select Since August to search the full reporting period.';}}
 },350);
}
function renderGroupedExpenses(){
 const all=report.expenseRows||[],query=$('expensesSearch').value,combined=report.entity===ALL;
 checkExpenseDates();
 const compactVardhan=report.entity==='SAMAST';for(const id of ['expenseGroupFilter','expenseCategoryFilter'])$(id).closest('label').hidden=compactVardhan;
 if(compactVardhan){$('expenseHeading').textContent='Expenses';$('expenseBasis').textContent=dayLabel(report.from)+' to '+dayLabel(report.to);for(const id of ['expensePropertyWrap','reviewExpenseProperties','expenseEntitySummary','operatingCategorySection','expensesMatchSection','expensePayingAccounts'])$(id).hidden=true;const selected=all.filter(r=>search.matches(r,query));$('expensesSearchCount').textContent=selected.length+' payments · '+money(sumAmount(selected));window.SamastSummaryInline.expenses($('expenses'),selected,readJSON);return;}

 const labels=(rows,key)=>groupedRows(rows,key).map(([label])=>[label,label]);
 const properties=report.personalExpenseProperties||[];
 $('expensePropertyWrap').hidden=!properties.length;
 $('reviewExpenseProperties').hidden=!report.canReviewPersonalProperties;
 fillFilter('expensePropertyFilter','All properties',properties.map(property=>[property.id,property.name]));
 if(initialProperty&&properties.length){
  $('expensePropertyFilter').value=properties.some(property=>property.id===initialProperty)?initialProperty:'';
  initialProperty=null;
 }
 const property=$('expensePropertyFilter').value;
 const inProperty=property?all.filter(row=>row.propertyId===property):all;
 fillFilter('expenseGroupFilter','All groups',labels(inProperty,'categoryGroup'));
 const group=$('expenseGroupFilter').value;
 const inGroup=group?inProperty.filter(r=>r.categoryGroup===group):inProperty;
 fillFilter('expenseCategoryFilter','All categories',labels(inGroup,'category'));
 const category=$('expenseCategoryFilter').value,rows=inGroup.filter(r=>(!category||r.category===category)&&search.matches(r,query));
 const entryOptions={showGroup:true,paymentRows:true,showEntity:combined},hasFilter=!!(property||group||category||search.normalize(query));
 const entity=entityLabel(report.unit||report.entity);
 $('expenseHeading').textContent=combined?'Expenses across all entities':entity+' expenses';
 $('expenseBasis').textContent=combined&&report.expenseFrom>report.from?'Paid expense records from '+dayLabel(report.expenseFrom):'Paid expenses by payment date';
 $('expensePayingAccounts').hidden=combined||!!property;
 const count=rows.length+' payment '+(rows.length===1?'entry':'entries');
 $('expensesSearchCount').textContent=count+(combined?'':' · '+money(sumAmount(rows)));
 const summary=$('expenseEntitySummary');
 summary.hidden=!combined;
 if(combined){
  const byEntity=new Map(groupedRows(rows,'expenseEntity'));
  const totals=report.expenseScopes.map(scope=>{
   const entries=byEntity.get(scope)||[];
   return [drill(entityLabel(scope),()=>openScope(scope,'expenses')),entries.length,money(sumAmount(entries))];
  });
  table(summary,['Entity','Payments','Amount'],[...totals,['Total',rows.length,money(sumAmount(rows))]],{search:false});
 }
 table($('expenses'),['Expense group','Payments','Amount'],groupedRows(rows,'categoryGroup').map(([label,entries])=>{
  const open=()=>{$('expenseGroupFilter').value=label;renderGroupedExpenses();$('expenseGroupFilter').focus();};
  return [drill(label,open),entries.length,drill(money(sumAmount(entries)),open)];
 }),{search:false});
 $('operatingCategorySection').hidden=false;
 const categories=groupedRows(rows,'categoryGroup').flatMap(([label,entries])=>groupedRows(entries,'category').map(([name,items])=>{
  const open=()=>details('expense',label+' · '+name,null,query,items,entryOptions);
  return [label,drill(name,open),items.length,drill(money(sumAmount(items)),open)];
 }));
 table($('operatingCategories'),['Expense group','Category','Payments','Amount'],categories,{search:false});
 $('expensesMatchSection').hidden=!hasFilter;
 if(hasFilter)entryRows($('expensesMatches'),rows,(id,items)=>{details('expense','Matching expenses',null,query,rows,entryOptions);openExpense(id,items);},entryOptions);
 else $('expensesMatches').replaceChildren();
}
for(const [id,kind] of [['income','income'],['expenses','expense']]){$(id+'Search').addEventListener('input',()=>{if(report)breakdown(id,kind);});
$(id+'Clear').addEventListener('click',()=>{$(id+'Search').value='';if(report)breakdown(id,kind);
$(id+'Search').focus();});}

$('reviewExpenseProperties').addEventListener('click',()=>reviewExpenseProperties());
async function reviewExpenseProperties(saved=0){
 const token=++detailGeneration,master=$('detailRows');
 $('detailTitle').textContent='Review historical C3 expenses';
 master.replaceChildren(text('p','Finding saved Personal expenses…'));
 showDialog();
 try{
  const {rows}=await readJSON('/api/expenses/personal-properties/history');
  if(token!==detailGeneration||!$('detail').open)return;
  const verified=rows.filter(row=>row.result==='verified'),unverified=rows.filter(row=>row.result==='review'),tagged=rows.filter(row=>row.result==='tagged');
  let selected=new Map();
  const status=text('p',saved?saved+' expenses tagged C3 House.':'','muted');
  status.setAttribute('role','status');
  const draw=()=>{
   $('detailTitle').textContent='Review historical C3 expenses';
   const actions=document.createElement('div');
   actions.className='search-toolbar';
   const save=text('button','Tag selected as C3 House','button primary');
   save.type='button';save.disabled=!selected.size;
   save.addEventListener('click',async()=>{
    save.disabled=true;
    try{
     const data=await readJSON('/api/expenses/personal-properties/history',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({entries:[...selected.values()]})});
     if(!$('detail').open)return;
     await reviewExpenseProperties(data.ids.length);
     load();
    }catch(error){status.textContent=error.message;save.disabled=false;}
   });
   const all=text('button','Select verified expenses','button');
   all.type='button';all.hidden=!verified.length||verified.length>100;
   all.addEventListener('click',()=>{selected=new Map(verified.map(row=>[row.id,{id:row.id,version:row.version}]));draw();});
   actions.append(all,save);
   master.replaceChildren(text('p','Review saved records across all available dates. Open an expense to see its bill and payment evidence.','muted'),status);
   const render=(label,items,assign=false)=>{
    const block=document.createElement('section');
    block.className='expense-section';
    const host=document.createElement('div');host.className='scroll';
    block.append(text('h3',label+' ('+items.length+')'),host);
    const cells=items.map(row=>{
     const ref=row.id.startsWith('EX-')?drill(row.id,()=>openExpense(row.id,[])):row.id;
     const data=[row.date,ref,row.vendor,row.particulars||row.category,money(row.amount),row.reason+(row.evidence&&row.evidence!==row.particulars?' · '+row.evidence:'')];
     if(!assign)return data;
     const check=document.createElement('input');
     check.type='checkbox';check.checked=selected.has(row.id);check.setAttribute('aria-label','Select '+row.id);
     check.addEventListener('change',()=>{
      if(check.checked&&selected.size>=100){check.checked=false;status.textContent='Select up to 100 expenses per save.';return;}
      if(check.checked)selected.set(row.id,{id:row.id,version:row.version});else selected.delete(row.id);
      save.disabled=!selected.size;
     });
     return [check,...data];
    });
    table(host,[...(assign?['Select']:[]),'Date','Expense','Vendor','Particulars','Expense amount','Evidence'],cells,{search:!assign,label:'Search '+label.toLowerCase()});
    master.append(block);
   };
   render('Verified C3 evidence',verified,true);
   if(verified.length)master.append(actions);
   render('Needs confirmation',unverified);
   if(tagged.length)render('Tagged C3 House',tagged);
  };
  restoreDetailList=draw;
  draw();
 }catch(error){if(token===detailGeneration)master.replaceChildren(text('p',error.message,'error'));}
}

const economicsRows=[['sales','Sales'],['discountsReturns','Discounts & Returns'],['gst','GST'],['netSales','Net Sales'],['cogs','COGS'],['grossProfit','Gross Profit'],['orderCosts','Order Costs'],['marketing','Marketing'],['operatingExpenses','Operating Expenses'],['otherIncome','Other Income'],['ebitda','EBITDA'],['interestIncome','Interest Earned'],['otherDeductions','Interest, Tax & Depreciation'],['netProfit','Net Profit']];
function economicsDetails(key,label,economics=report.unitEconomics,source=economics.entries){
 const helper=window.UnitEconomicsDetails,entries=helper.relevant(source,key);
 if(!['cogs','grossProfit','gst','discountsReturns','sales','netSales'].includes(key)){const rows=entries.map(r=>({...r,amount:r.values[key]}));details('result',label,undefined,'',rows);return;}
 detailGeneration++;let query='';
 const orderButton=r=>drill(r.reference||r.id,()=>{
  $('detailTitle').textContent='Order '+(r.reference||r.id);const target=document.createElement('div');
  table(target,['Product','SKU','Quantity','Net Sales','GST','COGS'],(r.details||[]).map(d=>[d.title||'Product',d.sku||'SKU not mapped',d.qty??'Not provided',money(d.netSales),money(d.gst),money(d.cogs)]),{search:true,label:'Search order items'});
  $('detailRows').replaceChildren(drill('← Back to '+label,show),text('p',(r.kind==='return'?'Return / credit note. ':'Completed sale. ')+'Source: '+(r.source||'Sales records')+'. '+(r.costComplete===false?'Cost missing — profit unavailable.':''),'muted'),target);
 });
 const show=()=>{$('detailTitle').textContent=label;const body=document.createElement('div'),status=text('p','','muted'),note=text('p',({cogs:'COGS is the cost of items sold. Returns reduce COGS only when stock cost is reversed. Missing costs remain unavailable.',grossProfit:'Gross Profit = Net Sales excluding GST − COGS. Returns reverse the original margin. A missing cost means profit is unavailable.',gst:'GST calculated by this report on sales after discounts. Returns reverse original sales GST. This is not GST paid from the bank.',discountsReturns:'Discounts come from saved sales orders. Returns come from recorded refunds / credit notes. Both reduce sales.',sales:'Sales before discounts and returns, including GST. Open an order to see its items.',netSales:'Net Sales = Sales − Discounts − Returns − GST.'})[key],'muted');
 const draw=()=>{
  const filtered=entries.filter(r=>search.matches(r,query)||search.normalize(JSON.stringify(r.details||[])).includes(search.normalize(query)));
  const addTable=(heading,headers,rows)=>{if(heading)body.append(text('h3',heading));const host=document.createElement('div');body.append(host);table(host,headers,rows,{search:false});host.querySelector('table')?.classList.add('economics-detail-table');};body.replaceChildren();
  if(key==='cogs'){const rows=helper.costs(filtered).sort((a,b)=>Number(a.cost!=null)-Number(b.cost!=null));const missing=rows.filter(r=>r.cost==null).length;
   status.textContent='Known COGS '+money(helper.sum(rows,'cost'))+' · '+missing+' item row(s) missing cost'+(missing||economics.values.cogs==null?' · Full total unavailable':'');
   addTable('', ['Date','Order','Product / SKU','Quantity','Cost / item','Total cost','Status'],rows.map(r=>[r.date,orderButton(r.entry),r.product+' · '+r.sku,r.qty??'—',r.unitCost==null?'Cost missing':money(r.unitCost),r.cost==null?'Cost missing':money(r.cost),r.status]));
  }else if(key==='discountsReturns'){
   const discounts=filtered.filter(r=>r.discounts),returns=filtered.filter(r=>r.returns);status.textContent='Discounts '+money(helper.sum(discounts,'discounts'))+' · Returns '+money(helper.sum(returns,'returns'));
   addTable('Discounts',['Date','Order','Discount'],discounts.map(r=>[r.date,orderButton(r),money(r.discounts)]));addTable('Returns / Credit Notes',['Return date','Original order','Amount returned'],returns.map(r=>[r.date,orderButton(r),money(r.returns)]));
  }else{
   const unavailable=filtered.filter(r=>r.values[key]==null).length;status.textContent=filtered.length+' orders / returns'+(unavailable?' · '+unavailable+' unavailable · Full total needs review':' · Total '+money(filtered.reduce((n,r)=>n+r.values[key],0)));
   if(key==='grossProfit')addTable('', ['Date','Order','Event','Net Sales','COGS','Gross Profit'],filtered.map(r=>[r.date,orderButton(r),r.kind==='return'?'Return / margin reversed':'Sale',money(r.values.netSales),r.values.cogs==null?'Cost missing':money(r.values.cogs),r.values.grossProfit==null?'Profit unavailable':money(r.values.grossProfit)]));
   else if(key==='gst')addTable('', ['Date','Order','Event','Taxable sales','GST rate','GST charged','GST reversed'],filtered.map(r=>{const rates=[...new Set((r.details||[]).map(d=>d.gstRate).filter(n=>n!=null))];return [r.date,orderButton(r),r.kind==='return'?'Return':'Sale',money(r.values.netSales),rates.length?rates.map(n=>Number((n*100).toFixed(2))+'%').join(' / '):'See order items',r.kind==='return'?'—':money(r.values.gst),r.kind==='return'?money(r.values.gst==null?null:Math.abs(r.values.gst)):'—'];}));
   else addTable('', ['Date','Order','Event',label],filtered.map(r=>[r.date,orderButton(r),r.kind==='return'?'Return':'Sale',money(r.values[key])]));
  }
 };
 const control=searchControl('Search '+label,query,value=>{query=value;draw();});
$('detailRows').replaceChildren(note,control.bar,status,body);draw();};
 restoreDetailList=show;show();showDialog();
}
const entityLabel=entity=>report?.entityNames?.[entity]||({[ALL]:'All entities',[HOTEL]:'Sewak Park Hotel',PERSONAL:'Personal'})[entity]||window.SankiEntityNames?.displayName(entity)||entity;
function salesTotals(rows){
 const total=key=>sumAmount(rows.map(row=>({amount:row[key]})));
 return {
  count:rows.filter(row=>row.kind==='sale').length,
  gross:total('grossSales'),discounts:total('discounts'),returns:total('returns'),
  net:rows.some(row=>row.values.netSales==null)?null:total('netSales')
 };
}
function drawSales(economics){
 const channel=$('salesChannel').value,query=$('salesSearch').value,needle=search.normalize(query);
 const rows=economics.entries.filter(row=>['sale','return'].includes(row.kind)&&(!channel||row.channel===channel)&&
  (search.matches(row,query)||search.normalize((row.details||[]).map(line=>[line.title,line.sku].join(' ')).join(' ')).includes(needle)));
 const total=salesTotals(rows);
 $('salesStatus').textContent=total.count+' completed sales'+(total.net==null?' · Some sales need GST review.':'');
 table($('salesTotals'),['Gross sales incl. GST','Discounts','Returns','Net sales excl. GST'],[[money(total.gross),money(total.discounts),money(total.returns),money(total.net)]],{search:false});
 table($('salesDays'),['Date','Completed sales','Gross sales incl. GST','Discounts','Returns','Net sales excl. GST'],groupedRows(rows,'date').reverse().map(([date,entries])=>{
  const day=salesTotals(entries),label=dayLabel(date);
  return [drill(label,()=>economicsDetails('netSales','Sales · '+label,economics,entries)),day.count,money(day.gross),money(day.discounts),money(day.returns),money(day.net)];
 }),{search:false});
}
function renderSales(){
 if(report?.unitEconomics&&!$('view-sales').hidden&&!reportPage.classList.contains('report-pending'))drawSales(report.unitEconomics);
}
for(const id of ['salesChannel','salesSearch'])$(id).addEventListener('input',renderSales);
for(const id of ['expensePropertyFilter','expenseGroupFilter','expenseCategoryFilter'])$(id).addEventListener('change',()=>{
 if(!report)return;
 if(id==='expensePropertyFilter'){
  $('expenseGroupFilter').value='';
  $('expenseCategoryFilter').value='';
  const url=new URL(location.href);
  if($(id).value)url.searchParams.set('property',$(id).value);else url.searchParams.delete('property');
  history.replaceState(null,'',url);
 }
 renderGroupedExpenses();
});

let receiptView='daily',receiptSource=null;
async function renderReceipts(refresh=false){
 if(!report||$('view-receipts').hidden||reportPage.classList.contains('report-pending'))return;
 const snapshot=report,host=$('receiptsLedger'),status=$('receiptsStatus'),button=$('refreshReceipts');
 $('receiptsDateBasis').textContent=receiptView==='daily'?'Customer payments by order date':'Provider payouts and cash closings by batch date';
 document.querySelectorAll('[data-receipt-view]').forEach(tab=>tab.setAttribute('aria-pressed',String(tab.dataset.receiptView===receiptView)));
 if(!receiptSource||refresh&&!button.disabled){
  host.replaceChildren();
  status.textContent='Loading customer payments and settlements…';
  receiptSource=readJSON('/api/orders-ledger/integrated');
 }
 const request=receiptSource;
 button.disabled=true;
 try{
  const data=await request;
  if(snapshot!==report||request!==receiptSource||$('view-receipts').hidden)return;
  const start=data.salesLedger?.accountingStartDate;
  status.textContent=start&&snapshot.from<start?'Sales reconciliation records start '+dayLabel(start)+'.':'';
  window.SalesLedger.renderData(host,data,receiptView,{from:snapshot.from,to:snapshot.to,bySettlementDate:true});
 }catch(error){
  if(request===receiptSource)receiptSource=null;
  if(snapshot===report&&!$('view-receipts').hidden)status.textContent=error.message;
 }finally{button.disabled=false;}
}
for(const tab of document.querySelectorAll('[data-receipt-view]'))tab.addEventListener('click',()=>{receiptView=tab.dataset.receiptView;renderReceipts();});
$('refreshReceipts').addEventListener('click',()=>renderReceipts(true));

function renderTransfers(){
 const register=report.transferRegister;
 if(!register)return;
 const options=register.accounts.map(a=>[a.key,(a.entity==='SHARED'?'Shared bank':entityLabel(a.entity))+' · '+a.account]);
 fillFilter('transferFrom','Any account',options);
 fillFilter('transferTo','Any account',options);
 const from=$('transferFrom').value,to=$('transferTo').value;
 const rows=register.rows.filter(row=>(!from||from===row.fromKey)&&(!to||to===row.toKey));
 const fromLabel=r=>entityLabel(r.fromEntity)+' · '+r.from,toLabel=r=>entityLabel(r.toEntity)+' · '+r.to;
 const show=r=>{
  detailGeneration++;
  $('detailTitle').textContent='Transfer '+r.id;
  table($('detailRows'),['Field','Details'],[['Date',r.date],['From account',fromLabel(r)],['To account',toLabel(r)],['Amount',money(r.amount)],['Treatment',r.classification.replaceAll('_',' ')],['Reason',r.note||'—']],{search:false});
  showDialog();
 };
 function updateTotal(visible){
  $('transferFilterStatus').textContent=visible.length+' transfers · '+money(sumAmount(visible));
 }
 table($('transfers'),['Date','Reference','From account','To account','Reason','Amount'],rows.map(r=>[r.date,drill(r.id,()=>show(r)),fromLabel(r),toLabel(r),r.note||'—',money(r.amount)]),{
  source:rows, onSearch:updateTotal, label:'Search transfers'
 });
}
for(const id of ['transferFrom','transferTo'])$(id).addEventListener('change',()=>{if(report)renderTransfers();});
$('swapTransferAccounts').addEventListener('click',()=>{[$('transferFrom').value,$('transferTo').value]=[$('transferTo').value,$('transferFrom').value];if(report)renderTransfers();});
$('clearTransferAccounts').addEventListener('click',()=>{$('transferFrom').value=$('transferTo').value='';if(report)renderTransfers();});
const samastLabels={baseDue:'Agreed base rent',desiredNet:'Rent to collect',received:'Bank rent received',rentDifference:'Rent pending',baseRent:'Rent income received',expense:'VARDHAN expenses paid',salary:'Salaries',profit:'Profit before income tax',netIncomeFivePercent:'5% of net income',gstExpected:'GST on agreed base rent',gst:'Calculated GST in actual receipts',gstPending:'GST payable',tdsExpected:'TDS on agreed base rent',tds:'Calculated TDS withheld',tdsVerified:'TDS submitted / verified',tdsPending:'TDS pending verification',gstPaid:'GST paid to government',incomeTaxPaid:'Actual income tax paid'};
function samastDetails(month,key){
 if(key==='monthlyProfit')key='profit';
 detailGeneration++;const source=(['profit','salary','baseRent'].includes(key)?report.samastProfit.realizedProfit?.entries:null)||report.samastProfit.entries;const all=source.filter(r=>(!month||r.date.startsWith(month))&&(key==='profit'?r.profitKind!=='tax'&&(r.profit!==0||r.profitKind==='rent_unassigned'):r[key]||(['baseRent','gst','tds'].includes(key)&&r.profitKind==='rent_unassigned')));let query='';
 const show=()=>{detailGeneration++;
$('detailTitle').textContent=(month?monthLabel(month):'Selected period')+' · '+samastLabels[key];const body=document.createElement('div'),status=text('p','','muted');
 const open=r=>{if(r.appExpense){openExpense(r.appExpense.id,[{...r,amount:r[key]}]);return;}detailGeneration++;
$('detailRows').replaceChildren(drill('← Back to entries',show));const fields=document.createElement('div'),rent=r.profitKind==='rent',unassigned=r.profitKind==='rent_unassigned',due=r.profitKind==='rent_due';table(fields,['Field','Saved / report details'],[['Reference',r.reference||r.id],['Date',r.date],['Tenant / payer / vendor',r.appReceipt?.payer||r.payer||r.vendor||r.tenant||r.details?.[0]?.vendor||'Not provided'],['Details',r.appReceipt?.particulars||r.particulars||r.description||'Not provided'],['Account',r.account||'—'],['Bank reference',r.bankReference||'—'],['Supporting bank narration',r.bankDescription||'—'],['Agreed base rent',due?money(r.baseDue):'—'],['GST on agreed base rent',due?money(r.gstExpected):'—'],['TDS on agreed base rent',due?money(r.tdsExpected):'—'],['Rent to collect',due?money(r.desiredNet):'—'],['Actual rent received',rent||unassigned?money(r.received):'—'],['Base rent earned from this receipt',rent?money(r.baseRent):unassigned?'Select tenant':'—'],['Calculated GST represented by this receipt',rent?money(r.gst):unassigned?'Select tenant':'—'],['Calculated TDS withheld for this receipt',rent?money(r.tds):unassigned?'Select tenant':'—'],['Calculation source',r.calculationSource||'—'],['Salary estimate',r.salaryEstimated?'Yes · daily payroll attendance unavailable':'No'],['TDS submission status',due?String(r.tdsEvidenceStatus||'pending').replaceAll('_',' '):'—'],['TDS reference',due?r.tdsReference||'Not provided':'—'],['GST paid to government',money(r.gstPaid||0)],['Actual income tax paid',money(r.incomeTaxPaid||0)],[samastLabels[key],r[key]==null?'Select tenant':money(r[key])]],{search:false});
$('detailRows').append(fields,proofLinks([r.proof,r.proofs||[]]));};
 const draw=()=>{const rows=all.filter(r=>search.matches(r,query));status.textContent=rows.length+' entries · '+(rows.some(r=>r[key]==null)?'Select tenant':money(rows.reduce((n,r)=>n+r[key],0)));table(body,['Date','Payer / vendor / employee','App particulars','Category','Reference',samastLabels[key]],rows.map(r=>[r.date,drill(r.appExpense?.vendor||r.appReceipt?.payer||r.payer||r.vendor||r.details?.[0]?.vendor||'Not provided',()=>open(r)),drill(r.appExpense?.particulars||r.appReceipt?.particulars||r.particulars||r.description||'Not provided',()=>open(r)),r.appExpense?.category||r.category||'—',drill(r.reference||r.id,()=>open(r)),drill(r[key]==null||(['baseRent','gst','tds','profit'].includes(key)&&r.profitKind==='rent_unassigned')?'Classify portion':money(r[key]),()=>open(r))]),{search:false});};
 const control=searchControl('Search '+samastLabels[key],query,value=>{query=value;draw();}),review=report.samastProfit.months.find(item=>item.month===month);
$('detailRows').replaceChildren();if(month&&review?.unassignedRent>0&&['baseRent','gst','tds','profit'].includes(key))$('detailRows').append(text('p','Classify the remaining receipt portions as rent, security or advance in Manage entries to finalize this figure.','error'));
$('detailRows').append(control.bar,status,body);restoreDetailList=show;draw();};show();showDialog();
}
function tdsMonth(month){
 detailGeneration++;
$('detailTitle').textContent=(month?monthLabel(month):'Selected period')+' · TDS submission';const rows=report.samastProfit.entries.filter(r=>r.profitKind==='rent_due'&&(!month||r.date.startsWith(month)));
$('detailRows').replaceChildren(text('p','Mark Submitted only after the tenant’s TDS deposit / 26AS evidence is available.','muted'));
 for(const row of rows){if(row.historicalRegister){$('detailRows').append(text('h3',(row.tenant||'Tenant')+(row.floor?' · '+row.floor:'')+' · '+row.date.slice(0,7)),text('p','Expected TDS '+money(row.tdsExpected)+' · Historical register evidence is locked. Record the certificate or utilization in the live TDS ledger.','muted'));continue;}const form=document.createElement('form'),heading=text('h3',(row.tenant||'Tenant')+(row.floor?' · '+row.floor:'')+' · '+row.date.slice(0,7)),summary=text('p','Expected TDS '+money(row.tdsExpected)+' · '+String(row.tdsEvidenceStatus||'pending').replaceAll('_',' '),'muted'),select=document.createElement('select'),reference=document.createElement('input'),button=text('button','Save TDS status'),message=text('p','','muted');for(const [value,label]of[['pending','Pending'],['verified','Submitted / verified']]){const option=text('option',label);option.value=value;option.selected=value===(row.tdsEvidenceStatus||'pending');select.append(option);}select.setAttribute('aria-label','TDS status for '+(row.tenant||'tenant'));reference.type='text';reference.placeholder='26AS / certificate / submission reference';reference.value=row.tdsReference||'';reference.setAttribute('aria-label','TDS reference for '+(row.tenant||'tenant'));button.type='submit';form.className='panel tds-status-form';form.append(heading,summary,select,reference,button,message);form.addEventListener('submit',async event=>{event.preventDefault();button.disabled=true;message.textContent='Saving…';try{await readJSON('/api/expenses/rentals',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({action:'tds_month',tenancyId:row.tenancyId,month:row.date.slice(0,7),status:select.value,reference:reference.value})});
$('detail').close();await load();tdsMonth(month);}catch(error){message.textContent=error.message;message.className='error';button.disabled=false;}});
$('detailRows').append(form);}
 if(!rows.length)$('detailRows').append(text('p','No active tenant setup was found for this month.','error'));showDialog();
}
function rentDifference(value){return value>0?money(value)+' pending':value<0?money(Math.abs(value))+' advance / excess':money(0)+' clear';}
function rentReceiptList(rows){
 const host=document.createElement('div');host.className='rent-receipt-list';
 if(!rows.length){host.append(text('span','No rent received','muted'));return host;}
 for(const row of rows.sort((a,b)=>a.date.localeCompare(b.date))){const item=document.createElement('details'),summary=text('summary',row.date+' · '+money(row.received)),description=row.appReceipt?.particulars||row.description||row.bankDescription||'Rent bank receipt';item.className='rent-receipt-evidence';item.append(summary,text('p','Account: '+(row.account||'Not provided')),text('p','Reference: '+(row.bankReference||row.reference||row.id)),text('p',description));if(row.profitKind==='rent')item.append(text('p','Agreed-charge allocation: base '+money(row.baseRent)+' · GST '+money(row.gst)+' · TDS '+money(row.tds),'muted'));const proofs=[row.proof,row.proofs||[]].flat().filter(Boolean);if(proofs.length)item.append(proofLinks(proofs));host.append(item);}
 return host;
}
function actualRentCell(values,action){
 const button=document.createElement('button');button.type='button';button.className='drill actual-rent-summary';button.addEventListener('click',action);button.append(text('strong',money(values.received)),text('small',values.baseRent==null?'Select tenant for tax split':'Base '+money(values.baseRent)+' · GST '+money(values.gst)+' · TDS '+money(values.tds)));return button;
}
function samastMonthBreakdown(month){
 const host=document.createElement('div'),entries=report.samastProfit.entries.filter(row=>row.date.startsWith(month)),dues=entries.filter(row=>row.profitKind==='rent_due').sort((a,b)=>String(a.floor||a.tenant||'').localeCompare(String(b.floor||b.tenant||''))),receipts=entries.filter(row=>['rent','rent_unassigned'].includes(row.profitKind)),covered=new Set(),rows=[];
 for(const due of dues){const linked=receipts.filter(row=>row.tenancyId&&row.tenancyId===due.tenancyId),actual=linked.reduce((sum,row)=>sum+row.received,0),actualValues={received:actual,baseRent:linked.reduce((sum,row)=>sum+row.baseRent,0),gst:linked.reduce((sum,row)=>sum+row.gst,0),tds:linked.reduce((sum,row)=>sum+row.tds,0)},difference=due.desiredNet-entries.filter(row=>row.profitKind==='rent_settlement'&&row.tenancyId===due.tenancyId).reduce((sum,row)=>sum+Number(row.settled||0),0);covered.add(due.tenancyId);rows.push([(due.floor||'Floor not set')+' · '+(due.tenant||'Tenant'),money(due.baseDue),money(due.gstExpected),money(due.tdsExpected),money(due.desiredNet),actualRentCell(actualValues,()=>samastDetails(month,'received')),rentDifference(difference),drill(due.tdsEvidenceStatus==='verified'?'Submitted':'Pending',()=>tdsMonth(month)),rentReceiptList(linked)]);}
 const unmatched=receipts.filter(row=>!row.tenancyId||!covered.has(row.tenancyId)),groups=new Map();for(const row of unmatched){const key=row.tenancyId||'__unassigned';if(!groups.has(key))groups.set(key,[]);groups.get(key).push(row);}for(const group of groups.values()){const first=group[0],actual=group.reduce((sum,row)=>sum+row.received,0);rows.push([first.tenancyId?((first.floor||'Floor not active')+' · '+(first.tenant||'Tenant')):'Tenant / floor not selected','—','—','—','—',money(actual),'Select tenant / floor','—',rentReceiptList(group)]);}
 table(host,['Floor / tenant','Base rent','GST','TDS','Rent to collect','Actual rent received','Difference','TDS submitted?','Bank receipts'],rows,{search:false});host.className='samast-inline-detail';return host;
}
function samastReconciliation(kind){
 detailGeneration++;const isGst=kind==='gst',data=report.samastProfit,rows=data.entries.filter(row=>isGst?(row.gst||row.gstPaid):(row.profitKind==='rent_due'||row.tds));
$('detailTitle').textContent=isGst?'GST liability and payments':'TDS reconciliation';const body=document.createElement('div'),summary=isGst?['Calculated GST collected',money(data.totals.gst),'GST paid to government',money(data.totals.gstPaid),'Outstanding GST liability',money(data.totals.gstLiability),'Payment evidence pending',money(data.totals.gstEvidencePending)]:['Calculated TDS withheld',money(data.totals.tds),'TDS submitted / verified',money(data.totals.tdsVerified),'Pending verification',money(data.totals.tdsPending),'Status',data.totals.tdsStatus];table(body,['Measure','Amount'],[[summary[0],summary[1]],[summary[2],summary[3]],[summary[4],summary[5]],[summary[6],summary[7]]],{search:false});const entries=document.createElement('div');table(entries,['Date','Tenant / payee','Evidence / details',isGst?'GST collected / paid':'TDS withheld / verified'],rows.map(row=>[row.date,row.tenant||row.payer||row.vendor||'Not provided',row.tdsReference||row.bankReference||row.description||row.reference||row.id,isGst?(row.gstPaid?'Paid '+money(row.gstPaid):'Collected '+money(row.gst)):(row.profitKind==='rent_due'?'Verified '+money(row.tdsVerified)+' · '+String(row.tdsEvidenceStatus||'pending').replaceAll('_',' '):'Withheld '+money(row.tds))]));
$('detailRows').replaceChildren(text('p',isGst?'Calculated GST is allocated from the agreed base-rent charge covered by each bank receipt. Only recorded GST government payments reduce the liability; payments without supporting evidence remain flagged.':'Calculated TDS withheld is kept separate from TDS actually submitted and verified by evidence.','muted'),body,entries);showDialog();
}
function incomeTaxDetails(){
const p=report.samastProfit.realizedProfit,d=p?.distribution,body=document.createElement('div');
const annual=(p?.estimateContext.years||[]).map(({year,amount})=>['Annual income tax · '+window.VardhanProfitCalculator.yearLabel(year),amount==null?'Enter annual amount in Summary':money(amount)]);
$('detailTitle').textContent='Income tax and net profit';
table(body,['Field','Amount'],[['Profit before income tax',money(p?.totals.profit)],...annual,['Income tax for selected period',d?.incomeTax==null?'Pending':money(d.incomeTax)],['Net profit after income tax',d?.netProfit==null?'Pending':money(d.netProfit)],['Income tax payments recorded separately',money(report.samastProfit.incomeTax.paid)]],{search:false});
$('detailRows').replaceChildren(body);showDialog();
}

function monthToggle(label,month){const button=drill(label,()=>{expandedSamastMonth=expandedSamastMonth===month?'':month;renderSamast();});button.setAttribute('aria-expanded',String(expandedSamastMonth===month));button.setAttribute('aria-controls','samast-month-'+month);return button;}
function optionSelect(values,current,label){const select=document.createElement('select');select.setAttribute('aria-label',label);for(const [value,textValue] of values){const option=text('option',textValue);option.value=value;option.selected=value===current;select.append(option);}return select;}
async function uploadSamastProof(file){if(!file)throw Error('Attach the supporting proof.');const form=new FormData();form.append('photo',file);form.append('nature','SAMAST');form.append('purpose','samast_tax_ledger');return (await readJSON('/api/expenses/upload',{method:'POST',body:form})).url;}
async function saveSamast(payload,button){button.disabled=true;try{await readJSON('/api/expenses/rentals',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});await load();}catch(error){button.disabled=false;throw error;}}
function renderSamastFloorMonths(data){
 const rows=(data.floorMonths||[]).map(row=>{if(row.historicalRegister)return[monthLabel(row.month),row.floor+' · '+row.tenant+(row.gstin?' · '+row.gstin:''),'Historical proof-backed register',money(row.baseRent),money(row.gstExpected),money(row.tdsExpected),money(row.securityAdjustments),text('span','Locked historical evidence','muted')];const form=document.createElement('form'),status=optionSelect([['leased','Leased · full month'],['partial','Partial / agreed charge'],['unleased','Unleased · no rent/tax']],row.status==='automatic'?'leased':row.status,'Lease status'),base=document.createElement('input'),reference=document.createElement('input'),reason=document.createElement('input'),proof=document.createElement('input'),button=text('button','Save');base.type='number';base.min='0';base.step='.01';base.value=row.baseRent;base.setAttribute('aria-label','Agreed base rent');reference.placeholder='Agreement / decision reference';reference.value=row.reference||'';reference.setAttribute('aria-label','Lease reference');reason.placeholder='Required for partial or unleased';reason.value=row.reason||'';reason.setAttribute('aria-label','Lease remark');proof.type='file';proof.accept='image/*,.pdf';proof.setAttribute('aria-label','Lease proof');button.type='submit';form.className='samast-floor-form';form.append(status,base,reference,reason,proof,button);status.addEventListener('change',()=>{base.disabled=status.value==='unleased';if(status.value==='unleased')base.value='0';});form.addEventListener('submit',async event=>{event.preventDefault();const message=form.querySelector('.inline-message')||text('span','','inline-message');form.append(message);message.textContent='Saving…';try{let proofUrl=row.proof||'';if(proof.files[0])proofUrl=await uploadSamastProof(proof.files[0]);await saveSamast({action:'lease_month',tenancyId:row.tenancyId,month:row.month,status:status.value,baseRent:base.value,reference:reference.value,reason:reason.value,proof:proofUrl},button);}catch(error){message.textContent=error.message;message.className='inline-message error';}});return[monthLabel(row.month),row.floor+' · '+row.tenant,row.status==='automatic'?'Automatic from tenancy dates':row.status.replaceAll('_',' '),money(row.baseRent),money(row.gstExpected),money(row.tdsExpected),money(row.securityAdjustments),form];});
 table($('samastFloorMonths'),['Month','Floor / tenant','Status','Base rent','GST liability','TDS expected','Security adjustments','Review month'],rows,{search:true,label:'Search rented floors by month'});
}
function renderSamastTaxLedger(tax,data){
 const isGst=tax==='gst',host=$(isGst?'samastGstLedger':'samastTdsLedger'),summary=document.createElement('div'),entries=document.createElement('div'),form=document.createElement('form'),kind=optionSelect((isGst?[['payment','Government payment already made'],['adjustment','Adjustment'],['amendment','Amendment'],['unclear','Unclear transaction']]:[['receipt','TDS receipt / certificate'],['utilization','TDS utilization'],['adjustment','Adjustment'],['amendment','Amendment'],['unclear','Unclear transaction']]),isGst?'payment':'receipt','Entry type'),effect=optionSelect([['increase','Increase balance'],['decrease','Decrease balance']],'increase','Adjustment effect'),tenancy=optionSelect([['','All floors / general'],...[...new Map((data.floorMonths||[]).filter(row=>!row.historicalRegister).map(row=>[row.tenancyId,[row.tenancyId,row.floor+' · '+row.tenant]])).values()]],'','Related floor'),month=document.createElement('input'),date=document.createElement('input'),amount=document.createElement('input'),reference=document.createElement('input'),reason=document.createElement('input'),proof=document.createElement('input'),button=text('button','Record with proof'),message=text('span','','inline-message');month.type='month';month.value=$('to').value.slice(0,7);date.type='date';date.max=today;date.value=$('to').value;amount.type='number';amount.min='0';amount.step='.01';amount.placeholder='Amount ₹';reference.placeholder=isGst?'Challan / payment reference':'26AS / certificate / utilization reference';reason.placeholder='Remark / amendment explanation';proof.type='file';proof.accept='image/*,.pdf';button.type='submit';for(const [node,label] of [[month,'Tax month'],[date,'Actual date'],[amount,'Amount'],[reference,'Reference'],[reason,'Remark'],[proof,'Supporting proof']])node.setAttribute('aria-label',label);form.className='samast-tax-form';form.append(kind,effect,tenancy,month,date,amount,reference,reason,proof,button,message);const adjust=()=>effect.hidden=!['adjustment','amendment'].includes(kind.value);kind.addEventListener('change',adjust);adjust();form.addEventListener('submit',async event=>{event.preventDefault();message.textContent='Uploading proof…';try{const proofUrl=await uploadSamastProof(proof.files[0]);message.textContent='Saving ledger entry…';await saveSamast({action:'tax_record',tax,kind:kind.value,effect:effect.value,tenancyId:tenancy.value,month:month.value,date:date.value,amount:amount.value,reference:reference.value,reason:reason.value,proof:proofUrl},button);}catch(error){message.textContent=error.message;message.className='inline-message error';button.disabled=false;}});
 const measures=isGst?[['Accrued liability from leased floors',data.totals.gstAccrued],['Manual adjustments / amendments',data.totals.gstAdjustment],['Paid to government',data.totals.gstPaid],['Outstanding liability',data.totals.gstLiability]]:[['Expected from leased floors',data.totals.tdsExpected],['Receipts / certificates recorded',data.totals.tdsRecorded],['Utilized',data.totals.tdsUtilized],['Available TDS balance',data.totals.tdsAvailable],['Pending receipt evidence',data.totals.tdsPending]];table(summary,['Measure','Amount'],measures.map(([label,value])=>[label,money(value)]),{search:false});
 const ledger=data.entries.filter(row=>row.profitKind==='tax_ledger'&&row.tax===tax),derived=data.entries.filter(row=>row.profitKind==='rent_due').flatMap(row=>{const expected={date:row.date,tenant:row.floor+' · '+row.tenant,kind:isGst?'Calculated liability':'Expected receipt',amount:isGst?row.gstExpected:row.tdsExpected,reference:row.leaseReference||row.reference,proof:row.leaseProof||'',description:row.leaseReason||row.description,historicalRegister:row.historicalRegister};return !isGst&&row.tdsVerified?[expected,{date:row.date,tenant:row.floor+' · '+row.tenant,kind:'Submitted / verified (saved evidence)',amount:row.tdsVerified,reference:row.tdsReference,proof:'',description:'Existing tenant-month TDS verification'}]:[expected];}),expensePayments=isGst?data.entries.filter(row=>row.profitKind==='tax'&&row.gstPaid).map(row=>({date:row.date,tenant:row.vendor||'Government payment',kind:'Government payment · expense ledger',amount:row.gstPaid,reference:row.reference||row.id,proof:row.proof||row.proofs?.[0]||'',description:row.description||row.particulars||''})):[];table(entries,['Date','Floor / scope','Type','Amount','Reference / remark','Proof'],derived.concat(expensePayments,ledger.map(row=>({date:row.date,tenant:row.tenancyId||'All floors / general',kind:row.taxEntryKind+(row.effect?' · '+row.effect:''),amount:row.amount,reference:row.reference,proof:row.proof,description:row.description}))).map(row=>[row.date,row.tenant,row.kind,money(row.amount),[row.reference,row.description].filter(Boolean).join(' · '),row.proof?proofLinks([row.proof]):row.historicalRegister?'Owner register evidence':'No proof']),{search:true,label:'Search '+tax.toUpperCase()+' ledger'});host.replaceChildren(summary,form,entries);
}
function setSamastPanel(key){window.SamastTenantLedgers?.panel(key);}
function samastMoneyDetails(kind){
 const data=report.samastProfit,asOf=data.asOf||{},body=document.createElement('div');detailGeneration++;
 const openRow=(label,rows)=>{detailGeneration++;$('detailTitle').textContent=label;table(body,['Date','Category','Details','Amount'],rows.map(row=>[row.date||row.month||'',reportCategory(row),row.description||row.label||row.tenant||row.id||'',drill(money(row.amount||0),()=>{const detail=document.createElement('div');table(detail,['Field','Details'],Object.entries(row).filter(([,value])=>value!=null&&typeof value!=='object').map(([key,value])=>[key,String(value)]),{search:false});$('detailRows').replaceChildren(drill('← Back',()=>openRow(label,rows)),detail,proofLinks([row.proof,row.proofs||[]]));})]),{search:true,label:'Search '+label});$('detailRows').replaceChildren(body);showDialog();};
 if(kind==='pending'){openRow('Rent pending as of '+report.to,(asOf.pendingRent||[]).map(row=>({...row,date:row.month,description:row.tenant+' · '+row.floor,amount:row.pending})));return;}
 if(kind==='gst'){openRow('GST collected and payments through '+report.to,[...(asOf.gstReceipts||[]).map(row=>({...row,description:row.tenant||row.payer||row.description,amount:row.gst||0})),...(asOf.gstPayments||[]).map(row=>({...row,description:'GST paid · '+(row.description||row.id),amount:-row.amount}))]);return;}
 if(kind==='security'){openRow('Security held as of '+report.to,report.obligations.security.map(row=>({...row,description:row.description,amount:row.amount,date:report.to})));return;}
 if(kind==='bank'){
  $('detailTitle').textContent='Actual bank balances as of '+report.to;
  table(body,['Account','Actual balance','Bank verification'],report.accounts.map(account=>[account.name,drill(money(account.balance),()=>{const fields=document.createElement('div');table(fields,['Field','Details'],[['Account',account.name],['Balance',money(account.balance)],['As of',report.to],['Bank verified through',account.reconciledThrough||'Not available'],['Notes',(account.warnings||[]).join(' · ')||'—']],{search:false});$('detailRows').replaceChildren(fields);}),account.reconciledThrough||'Not available']),{search:true,label:'Search accounts'});$('detailRows').replaceChildren(text('p','These are actual account balances. Shared accounts include personal money, GST, security and other funds.','muted'),body);showDialog();
 }
}
function reportCategory(row){const value=[row.category,row.ledger,row.appRecord?.category,row.appReceipt?.category,row.appExpense?.ledger,row.appExpense?.category].find(value=>typeof value==='string'&&value.trim());return value?value.trim().replaceAll('_',' '):'Unclassified';}
function openSamastBankMovement(key,data,labels,restoreRecord){window.SankiViewState?.set('reportEntry',{type:'bank',key,account:data.account,recordId:restoreRecord||''});
 detailGeneration++;const body=$('detailRows');body.replaceChildren();$('detailTitle').textContent=(labels[key]||({'opening':'Opening bank balance',closing:'Closing bank balance'})[key]||'Bank movement')+' · '+data.account;showDialog();
 const back=()=>{if(key==='attention-entry'){$('detail').close();window.SamastTenantLedgers.panel('attention');return;}openSamastBankMovement(key,data,labels);};
 if(key==='opening'||key==='closing'){
  const value=key==='opening'?data.opening:data.closing;
  table(body,['Field','Details'],[['Account',data.account],['Period',data.from+' to '+data.to],['Balance',value==null?'Not available':money(value)],['Bank evidence through',key==='opening'?data.openingEvidence.through||'Not available':data.reconciledThrough||'Not available'],['Calculated closing from movements',data.calculatedClosing==null?'Not available':money(data.calculatedClosing)],['Difference from bank closing',data.difference==null?'Not available':money(data.difference)],['Notes',(data.warnings||[]).join(' · ')||'Balances follow the existing account ledger.']],{search:false});return;
 }
 if(key==='samast'){
  table(body,['Particulars','Paid from this account'],[['Expenses',drill(money(data.totals.expenses),()=>openSamastBankMovement('expenses',data,labels))],['Salaries',drill(money(data.totals.salaries),()=>openSamastBankMovement('salaries',data,labels))]],{search:false});return;
 }
 const rows=data.groups[key]||[],showRecord=row=>{window.SankiViewState?.set('reportEntry',{type:'bank',key,account:data.account,recordId:row.id||row.bankId});
  const fields=document.createElement('div');table(fields,['Field','Details'],[['Date paid / received',row.date],['Account',row.account],['Entity',row.entity||'Unclassified'],['Payer / vendor',row.party||'Not provided'],['App particulars',row.description||'Not provided'],['Category',reportCategory(row)],['App reference',row.appReference||'Not provided'],['Included amount',money(row.amount)],['Purpose',row.purpose||'Not provided'],['From account',row.fromAccount||'—'],['To account',row.toAccount||'—']],{search:false});
  body.replaceChildren(drill(key==='attention-entry'?'← Back to Needs attention':'← Back to bank entries',back),fields,window.PaymentSourceLinks.cell([row],'reco'),window.PaymentSourceLinks.cell([row],'proof'),proofLinks([row.proof,row.proofs||[]]));
  if(row.expenseId){restoreDetailList=back;body.append(drill('Open connected app expense →',()=>openExpense(row.expenseId,[row])));}
  const evidence=document.createElement('details'),details=document.createElement('div');evidence.append(text('summary','Supporting bank evidence'));table(details,['Bank field','Saved evidence'],[['Bank entry',row.bankId||'Not provided'],['Bank date',row.bankDate||row.date],['Bank reference',row.bankReference||'Not provided'],['Bank narration',row.bankDescription||'Not provided'],['Debit',money(row.bankDebit||0)],['Credit',money(row.bankCredit||0)],['Statement status',row.statementPreview?'Validated statement; finalization pending':'Existing account ledger evidence']],{search:false});evidence.append(details);body.append(evidence);
 };
 if(restoreRecord){const selected=rows.find(r=>(r.id||r.bankId)===restoreRecord);if(selected){showRecord(selected);return;}}if(key==='attention-entry'&&rows.length===1){showRecord(rows[0]);return;}
 table(body,['Date','Entity','Category','App particulars','Reference','Amount','View reco','View proof'],rows.map(row=>[row.date,row.entity||'Unclassified',drill(reportCategory(row),()=>showRecord(row)),drill(row.description||'Not provided',()=>showRecord(row)),drill(row.appReference||row.bankId||row.id,()=>showRecord(row)),drill(money(row.amount),()=>showRecord(row)),window.PaymentSourceLinks.cell([row],'reco'),window.PaymentSourceLinks.cell([row],'proof')]),{search:true,label:'Search bank entries'});
 body.append(text('p','Total: '+money(rows.reduce((sum,row)=>sum+Number(row.amount||0),0)),'muted'));
}
async function reviewSamastIssue(issue,bank){
 try{
  if(issue.kind==='note'&&/^EX-[A-Za-z0-9_-]+$/.test(issue.sourceId||'')){restoreDetailList=()=>{detailGeneration++;$('detail').close();window.SamastTenantLedgers.panel('attention');};await openExpense(issue.sourceId,[]);if($('detail').open&&$('detailTitle').textContent==='Expense '+issue.sourceId){$('detailRows').prepend(text('p',issue.details||issue.issue,'muted'));const edit=text('a','Open expense correction workspace →','drill');edit.href='/expenses.html?focus='+encodeURIComponent(issue.sourceId);edit.target='_blank';edit.rel='noopener';$('detailRows').append(edit);}return;}
  if(issue.kind==='gst_liability'||issue.kind==='gst_difference'){window.SamastTenantLedgers.panel('gst');window.VardhanTaxTabs.focus?.('gst',issue);return;}
  if(['receipt','gst','tds','rent','approval'].includes(issue.kind)){window.SamastTenantLedgers.reviewIssue(issue);return;}
  if(issue.kind==='category'&&bank&&issue.bankRow){openSamastBankMovement('attention-entry',{...bank,groups:{'attention-entry':[issue.bankRow]}},{'attention-entry':issue.issue});}
  else if(bank&&issue.kind!=='bank_conflict'){openSamastBankMovement(issue.category==='Opening evidence'?'opening':'closing',bank,{});}
  else{detailGeneration++;$('detailTitle').textContent=issue.category+' · '+issue.status;table($('detailRows'),['Field','Details'],[['Issue',issue.issue],['Period',report.from+' to '+report.to],['Status',issue.status],['Details',issue.details||issue.issue]],{search:false});showDialog();}
  const body=$('detailRows'),url=new URL('/expenses.html',location.origin);
  if(issue.sourceId&&/^EX-[A-Za-z0-9_-]+$/.test(issue.sourceId)){url.searchParams.set('focus',issue.sourceId);}
  else{url.searchParams.set('tab','cash');url.searchParams.set('nature','SAMAST');if(issue.account)url.searchParams.set('account',issue.account);if(issue.draftId)url.searchParams.set('draft',issue.draftId);const row=issue.bankRow;if(row?.statementPreview&&/^BRD-[A-Za-z0-9_-]+$/.test(row.reconciliation?.reconciliationId||''))url.searchParams.set('draft',row.reconciliation.reconciliationId);}
  const link=text('a',issue.kind==='payroll'?'Open Payroll →':issue.sourceId?'Open original expense to correct labels →':issue.status==='Approval pending'?'Open statement approval / finalization →':'Open bank reconciliation →','drill');link.href=issue.kind==='payroll'?'/salary.html?entity=SAMAST':url.pathname+url.search;link.target='_blank';link.rel='noopener';body.append(text('p','Review the original source. Existing permissions and approvals apply; no bank amount is changed by opening this item.','muted'),link);
 }catch(error){$('detailTitle').textContent='Needs attention';$('detailRows').replaceChildren(text('p',error.message,'error'),drill('Refresh checks',load));showDialog();}
}
function renderSamast(){
 const data=report.samastProfit;
 if(!data){window.SamastBankMovement?.cancel();window.SamastAttention?.cancel();return;}
 $('samastPeriod').textContent=customReportDates?report.from+' to '+report.to:report.from.slice(0,7)===report.to.slice(0,7)?monthLabel(report.from.slice(0,7))+' · up to '+dayLabel(report.to):monthLabel(report.from.slice(0,7))+' to '+monthLabel(report.to.slice(0,7));
 window.SamastSummaryInline.render($('samastSummary'),report,readJSON);
 $('samastBasis').textContent=data.realizedProfit?.basis||data.basis;
 $('samastSalaryNote').textContent='Salaries use actual finalized payments, not estimated payroll earnings. Approved security set-offs count in the rent month settled, with their original recording dates retained.';
 window.SamastAttention.mount(report,{text,drill,money,table,read:readJSON,refresh:load,open:reviewSamastIssue});
 window.SamastTenantLedgers.mount(report,{refresh:load,attentionData:window.SamastAttention.tenants,attentionError:window.SamastAttention.tenantError});
 window.SamastBankMovement.mount(report,{text,drill,money,table,open:openSamastBankMovement,readBank:window.SamastAttention.bank,openAttention:()=>window.SamastTenantLedgers.panel('attention')});
}

const mainViews={
 [ALL]:['expenses','transfers'],
 SANKI:['sales','receipts','expenses'],
 SAMAST:['samast','expenses'],
 PERSONAL:['overview','expenses'],
 [HOTEL]:['overview','expenses']
};
const moreViews={
 SANKI:['overview','income','accounts','liabilities','review'],
 PERSONAL:['personal-spending','personal-money','personal-settle','personal-loans','personal-accounts'],
 [HOTEL]:['income','accounts','liabilities','review']
};
function setReportTabs(entity){
 const primary=mainViews[entity]||['overview','expenses'],extra=moreViews[entity]||[],available=[...primary,...extra];
 for(const tab of tabs)tab.hidden=!available.includes(tab.dataset.view);
 $('mainReportTabs').append(...primary.map(view=>$('tab-'+view)));
 $('moreReportTabs').append(...extra.map(view=>$('tab-'+view)));
 $('reportMore').hidden=!extra.length;
 $('reportMore').open=false;
 const label=entity==='PERSONAL'?'Personal Overview':entity===HOTEL?'Hotel Overview':'Overview';
 $('tab-overview').textContent=label;
 document.querySelector('#view-overview h2').textContent=label;
 if(!available.includes(selectedView()))selectView(primary[0]);
}
function openScope(entity,view){
 $('entity').value=entity;
 initialView=view;
 applyEntity();
}
async function personalPost(url,payload,button){
 if(button)button.disabled=true;
 try{await readJSON(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});await load();}
 catch(error){if(button)button.disabled=false;alert(error.message);}
}
function personalDetails(title,rows){
 detailGeneration++;
$('detailTitle').textContent=title;const host=document.createElement('div');
 table(host,['Date','Category','Reference / details','Account','Treatment','Amount'],rows.map(row=>[row.date||'',reportCategory(row),row.id+' · '+(row.description||row.lender||row.category||row.reason||''),row.account||row.entity||'',row.use||row.treatment||row.label||'',money(row.amount)]),{search:true,label:'Search '+title});
 $('detailRows').replaceChildren(host);showDialog();
}
function renderLoanAccountTrail(host,row){
 const start=(row.events||[]).filter(event=>event.kind==='loan_received'&&event.date).map(event=>event.date).sort()[0],key=[row.id,start,report.to].join('\u0000');
 if(!start){host.replaceChildren(text('p','The loan receipt date is missing, so the account trail cannot be calculated.','error'));return;}
 let request=loanTrailCache.get(key);if(!request){const params=new URLSearchParams({nature:'PERSONAL',account:row.account,from:start,to:report.to});request=readJSON('/api/expenses/account-ledger?'+params).then(data=>loanTrailCalculator.build({...data,asOf:report.to},row));loanTrailCache.set(key,request);}
 request.then(trail=>{if(!host.isConnected||expandedPersonalLoan!==row.id||expandedPersonalLoanKind!=='trail')return;host.replaceChildren();
  const selectionHost=document.createElement('div'),selectionControls=[];selectionHost.id='loan-trail-selection';selectionHost.className='loan-trail-selection';selectionHost.hidden=true;let selectedKey='';
  const rowsFor=filter=>filter==='loan_credit'?trail.movements.filter(item=>item.group==='loan_credit'):filter==='other_credit'?trail.movements.filter(item=>item.credit>0&&item.group!=='loan_credit'):filter==='all_debits'?trail.movements.filter(item=>item.debit>0):filter==='loan_funded'?trail.movements.filter(item=>item.loanFunded>0):filter==='all'?trail.movements:trail.movements.filter(item=>item.group===filter);
  const expand=(filter,label)=>{if(selectedKey===filter){selectedKey='';selectionHost.hidden=true;selectionHost.replaceChildren();}else{selectedKey=filter;const selected=rowsFor(filter);selectionHost.hidden=false;selectionHost.replaceChildren(text('h5',label+' · '+selected.length+(selected.length===1?' entry':' entries')));const detail=document.createElement('div');table(detail,['Date','Recorded purpose and details','Reference','In','Out','From loan · balance method','Running balance'],selected.map(movement=>[movement.date,movement.purpose+' · '+movement.description,movement.reference,movement.credit?money(movement.credit):'—',movement.debit?money(movement.debit):'—',movement.loanFunded?money(movement.loanFunded):'—',movement.balance==null?'—':money(movement.balance)]),{search:false});detail.querySelector('table')?.classList.add('loan-trail-table');selectionHost.append(detail);selectionHost.scrollIntoView({block:'nearest'});}for(const control of selectionControls){const on=selectedKey===control.key;control.element.setAttribute('aria-expanded',String(on));control.element.classList.toggle('selected',on);}};
  const summary=document.createElement('div');summary.className='loan-trail-summary';
  const items=[['Before first loan',trail.opening,''],['Loan credits',trail.loanCredits,'loan_credit'],['Other credits',trail.otherCredits,'other_credit'],['All debits',trail.totalDebits,'all_debits'],['Closing at '+trail.to,trail.closing,''],['Bridge difference',trail.difference,''],['Loan-funded outflow · balance method',trail.loanUsed,'loan_funded'],['Loan remaining · balance method',trail.loanRemaining,'']];
  for(const [label,value,filter] of items){const card=document.createElement(filter?'button':'div');if(filter){card.type='button';card.setAttribute('aria-expanded','false');card.setAttribute('aria-controls',selectionHost.id);card.addEventListener('click',()=>expand(filter,label));selectionControls.push({element:card,key:filter});}card.append(text('span',label),text('strong',money(value)));if(label==='Bridge difference')card.classList.add(Math.abs(value)<.005?'matched':'mismatch');summary.append(card);}host.append(summary);
  host.append(text('p',money(trail.opening)+' + '+money(trail.loanCredits)+' loan credits + '+money(trail.otherCredits)+' other credits − '+money(trail.totalDebits)+' debits = '+money(trail.derivedClosing)+'. Compared with the recorded closing '+money(trail.closing)+', the difference is '+money(trail.difference)+'.','loan-trail-equation'));
  host.append(text('p','Balance method: available non-loan money is used first in date order, then loan money. This gives a transparent loan-funded amount for each real debit below; it does not rename a debit as personal or business without its saved ledger purpose.','muted'));
  host.append(text('h4','Where the 0993 debits went'));
  const groupHost=document.createElement('div');table(groupHost,['Recorded purpose','Entries','Total out','From loan · balance method'],trail.debitGroups.map(group=>[group.label,group.count,money(group.debit),money(group.loanFunded)]),{search:false});groupHost.querySelector('table')?.classList.add('loan-trail-groups');groupHost.querySelectorAll('tbody tr').forEach((groupRow,index)=>{const group=trail.debitGroups[index],open=()=>expand(group.key,group.label);groupRow.tabIndex=0;groupRow.setAttribute('role','button');groupRow.setAttribute('aria-expanded','false');groupRow.setAttribute('aria-controls',selectionHost.id);groupRow.setAttribute('aria-label','Expand '+group.label+' entries');groupRow.addEventListener('click',open);groupRow.addEventListener('keydown',event=>{if(event.key==='Enter'||event.key===' '){event.preventDefault();open();}});selectionControls.push({element:groupRow,key:group.key});});const showAll=drill('Show all recorded movements ↓',()=>expand('all','All recorded movements'));showAll.setAttribute('aria-expanded','false');showAll.setAttribute('aria-controls',selectionHost.id);selectionControls.push({element:showAll,key:'all'});host.append(groupHost,selectionHost,showAll);
  if(Math.abs(trail.difference)>=.005)host.append(text('p','The account bridge does not close to zero. Review the account ledger before using this source allocation.','error'));
 }).catch(error=>{loanTrailCache.delete(key);if(host.isConnected)host.replaceChildren(text('p',error.message,'error'));});
}
function renderPersonalLoans(p){
 const loanRows=p.loanPools?.length?p.loanPools:p.loanUsage,toggle=(row,kind)=>{const key=row.id+'\u0000'+kind;if(expandedPersonalLoan+'\u0000'+expandedPersonalLoanKind===key){expandedPersonalLoan='';expandedPersonalLoanKind='';}else{expandedPersonalLoan=row.id;expandedPersonalLoanKind=kind;}renderPersonalLoans(p);},amountButton=(row,kind,value)=>{const button=drill(money(value),()=>toggle(row,kind));button.setAttribute('aria-expanded',String(expandedPersonalLoan===row.id&&expandedPersonalLoanKind===kind));button.setAttribute('aria-controls','personal-loan-evidence');return button;};
 table($('personalLoans'),['Loan pool / owner','Received in','Loan received','Principal repaid (who paid)','Sent to business','Verified personal use','Unallocated / still to trace','Lender balance','Account check','Details'],loanRows.map(row=>{const repayment=['Personal '+money(row.personalPrincipalRepaid||0),'Business '+money(row.businessPrincipalRepaid||0),row.unresolvedPrincipalRepaid?'Needs account review '+money(row.unresolvedPrincipalRepaid):''].filter(Boolean).join(' · '),details=drill(expandedPersonalLoan===row.id&&expandedPersonalLoanKind==='all'?'Hide evidence ↑':'View saved links ↓',()=>toggle(row,'all'));details.setAttribute('aria-expanded',String(expandedPersonalLoan===row.id));details.setAttribute('aria-controls','personal-loan-evidence');return[row.lender+' · '+(row.reference||row.id)+' · '+row.owner,row.account,amountButton(row,'received',row.borrowed),drill(repayment,()=>toggle(row,'repaid')),amountButton(row,'business',row.businessUse),amountButton(row,'personal',row.verifiedPersonalUse||0),amountButton(row,'trail',row.unallocatedPrincipal||0),money(row.outstanding),(row.accountCheck?(row.accountCheck.matched?'Matched through '+row.accountCheck.reconciledThrough:'Check pending'+(row.accountCheck.reconciledThrough?' · verified through '+row.accountCheck.reconciledThrough:'')):'Check pending')+' · '+(row.allocationStatus||''),details];}),{search:true,label:'Search loans'});
 const index=loanRows.findIndex(row=>row.id===expandedPersonalLoan),summaryRow=$('personalLoans').querySelector('tbody')?.rows[index],row=loanRows[index];if(!summaryRow||!row)return;
 const kinds={received:['Loan received',['loan_received']],repaid:['Principal repayments',['principal_repaid','personal_paid_for_business']],business:['Verified business transfers',['business_transfer']],personal:['Verified personal use',['personal_use']],all:['All saved loan links',null]},selection=expandedPersonalLoanKind==='trail'?['Account funds trail',null]:(kinds[expandedPersonalLoanKind]||kinds.all),events=selection[1]?row.events.filter(event=>selection[1].includes(event.kind)):row.events,detailRow=document.createElement('tr'),cell=document.createElement('td'),host=document.createElement('div');detailRow.id='personal-loan-evidence';detailRow.className='personal-loan-detail-row';cell.colSpan=10;cell.append(text('h3',selection[0]+' · '+(row.reference||row.id)),text('p',expandedPersonalLoanKind==='personal'&&!events.length?'No transaction has been verified as personal use. Nothing is assumed.':expandedPersonalLoanKind==='trail'?'This uses the recorded '+row.account+' ledger from the first loan receipt through the selected cutoff. It shows every credit and debit and closes the account bridge to zero. The earlier unallocated figure is not assumed to be cash still lying in the bank.':row.allocationReason||'Exact saved entries supporting this amount.','muted'));if(expandedPersonalLoanKind==='trail'){host.append(text('p','Loading the recorded account trail…','muted'));cell.append(host);detailRow.append(cell);summaryRow.after(detailRow);renderLoanAccountTrail(host,row);return;}table(host,['Date','Reference / details','Account','Evidence treatment','Amount'],events.map(event=>[event.date||'',event.id+' · '+(event.description||''),event.account||'',event.use||'',money(event.amount)]),{search:false});cell.append(host);detailRow.append(cell);summaryRow.after(detailRow);
}
function budgetEditor(row,month){
 const form=document.createElement('div');form.className='personal-inline-edit';const input=document.createElement('input');input.type='number';input.min='0';input.step='1';input.value=row.budget==null?'':row.budget;input.placeholder='Set ₹';input.setAttribute('aria-label','Monthly budget for '+row.category);const save=text('button',row.budget==null?'Set':'Save');save.type='button';save.addEventListener('click',()=>personalPost('/api/expenses/personal-report/budget',{month,category:row.category,amount:input.value||0},save));form.append(input,save);return form;
}
function renderPersonalBudgetGroups(p){
 const groups=new Map();for(const row of p.spending.budgets){const group=groups.get(row.group)||{name:row.group,rows:[],periodActual:0,actual:0,budget:0,budgetCount:0,remaining:0};group.rows.push(row);group.periodActual+=Number(row.periodActual||0);group.actual+=Number(row.actual||0);if(row.budget!=null){group.budget+=Number(row.budget||0);group.budgetCount++;group.remaining+=Number(row.remaining||0);}groups.set(row.group,group);}
 const ordered=[...groups.values()].sort((a,b)=>b.periodActual-a.periodActual||a.name.localeCompare(b.name)),toggle=group=>{expandedPersonalGroup=expandedPersonalGroup===group.name?'':group.name;expandedPersonalCategory='';renderPersonalBudgetGroups(p);},toggleCategory=row=>{const key=row.group+'\u0000'+row.category;expandedPersonalCategory=expandedPersonalCategory===key?'':key;renderPersonalBudgetGroups(p);};
 const rows=ordered.map(group=>{const status=!group.budgetCount?'Set category budgets':money(group.remaining)+' · '+(group.remaining<0?'Over budget':'Within budget')+(group.budgetCount<group.rows.length?' · some categories not set':'');const buttons=[drill(group.name,()=>toggle(group)),drill(money(group.periodActual),()=>toggle(group)),money(group.actual),group.budgetCount?money(group.budget):'Not set',status,drill(expandedPersonalGroup===group.name?'Hide categories ↑':'View categories ↓',()=>toggle(group))];for(const button of buttons.filter(value=>value instanceof HTMLButtonElement)){button.setAttribute('aria-expanded',String(expandedPersonalGroup===group.name));button.setAttribute('aria-controls','personal-group-categories');}return buttons;});
 table($('personalBudgets'),['Expense group','Selected-period spending','This month','Monthly category budgets','Remaining / status','Details'],rows,{search:false});
 const tableNode=$('personalBudgets').querySelector('table');ordered.forEach((group,index)=>{const row=tableNode?.tBodies[0]?.rows[index];if(!row)return;row.classList.add('clickable-summary-row');row.addEventListener('click',event=>{if(event.target.closest('button,input,select,a'))return;toggle(group);});});
 const index=ordered.findIndex(group=>group.name===expandedPersonalGroup),summaryRow=tableNode?.tBodies[0]?.rows[index],group=ordered[index];if(!summaryRow||!group){if(expandedPersonalGroup&&!groups.has(expandedPersonalGroup))expandedPersonalGroup='';return;}
 const detailRow=document.createElement('tr'),cell=document.createElement('td'),host=document.createElement('div'),categoryRows=group.rows.sort((a,b)=>b.periodActual-a.periodActual||a.category.localeCompare(b.category));detailRow.id='personal-group-categories';detailRow.className='personal-group-detail-row';cell.colSpan=6;cell.append(text('h3',group.name+' categories'));table(host,['Category','Selected-period spending','This month','Monthly budget','Remaining / status','Edit budget','Details'],categoryRows.map(row=>{const key=row.group+'\u0000'+row.category,open=expandedPersonalCategory===key,categoryButton=drill(row.category,()=>toggleCategory(row)),amountButton=drill(money(row.periodActual),()=>toggleCategory(row)),detailsButton=drill(open?'Hide expenses ↑':'View expenses ↓',()=>toggleCategory(row));for(const button of [categoryButton,amountButton,detailsButton]){button.setAttribute('aria-expanded',String(open));button.setAttribute('aria-controls','personal-category-expenses');}return[categoryButton,amountButton,money(row.actual),row.budget==null?'Not set':money(row.budget),row.remaining==null?'Set budget':money(row.remaining)+' · '+row.status,budgetEditor(row,p.spending.budgetMonth),detailsButton];}),{search:false});cell.append(host);detailRow.append(cell);summaryRow.after(detailRow);const categoryTable=host.querySelector('table');categoryRows.forEach((row,index)=>{const tr=categoryTable?.tBodies[0]?.rows[index];if(!tr)return;tr.classList.add('clickable-summary-row');tr.addEventListener('click',event=>{if(event.target.closest('button,input,select,a'))return;toggleCategory(row);});});
 const categoryIndex=categoryRows.findIndex(row=>row.group+'\u0000'+row.category===expandedPersonalCategory),categoryRow=host.querySelector('tbody')?.rows[categoryIndex],category=categoryRows[categoryIndex];if(!categoryRow||!category){if(expandedPersonalCategory&&!expandedPersonalCategory.startsWith(group.name+'\u0000'))expandedPersonalCategory='';return;}const entries=p.spending.entries.filter(entry=>entry.categoryGroup===category.group&&entry.category===category.category).sort((a,b)=>String(b.appExpense?.date||b.appRecord?.date||b.date||'').localeCompare(String(a.appExpense?.date||a.appRecord?.date||a.date||''))||Number(b.amount||0)-Number(a.amount||0)),entryRow=document.createElement('tr'),entryCell=document.createElement('td'),entryHost=document.createElement('div');entryRow.id='personal-category-expenses';entryRow.className='personal-category-detail-row';entryCell.colSpan=7;entryCell.append(text('h4',category.category+' expenses'),text('p',entries.length+' individual entr'+(entries.length===1?'y':'ies')+' · newest date first · '+money(entries.reduce((sum,entry)=>sum+Number(entry.amount||0),0)),'muted'));entryRows(entryHost,entries,(id,rows)=>openExpense(id,rows));entryCell.append(entryHost);entryRow.append(entryCell);categoryRow.after(entryRow);
}
function transferTreatmentEditor(row){
 const form=document.createElement('div');form.className='personal-source-edit';const select=document.createElement('select'),placeholder=text('option','Choose purpose');placeholder.value='';select.append(placeholder,...row.options.map(item=>{const option=text('option',item.label);option.value=item.value;return option;}));select.setAttribute('aria-label','Purpose for '+row.id);const reason=document.createElement('input');reason.placeholder='Reason / evidence';reason.setAttribute('aria-label','Reason for '+row.id);const save=text('button','Confirm','primary');save.type='button';save.addEventListener('click',()=>{if(!select.value||reason.value.trim().length<3){reason.setCustomValidity('Choose a purpose and enter a short reason.');reason.reportValidity();return;}reason.setCustomValidity('');personalPost('/api/expenses/personal-report/transfer-treatment',{transferId:row.id,treatment:select.value,reason:reason.value.trim()},save);});form.append(select,reason,save);return form;
}
function renderPersonalMoneyTaken(p){
 const names={SANKI:'SANKI',SAMAST:'VARDHAN',[HOTEL]:'Sewak Park'},sources=['SANKI','SAMAST',HOTEL],receipts=p.moneyTaken.sourceReceiptRows||[],received=p.moneyTaken.receivedRows||[],used=p.moneyTaken.personalUseRows||[],unlinked=p.moneyTaken.unlinkedRows||[],positions=p.moneyTaken.accountPositions||[],toggle=(source,kind)=>{const key=source+'\u0000'+kind;expandedPersonalMoneySource=expandedPersonalMoneySource===key?'':key;renderPersonalMoneyTaken(p);};
 const ordered=sources.map(source=>{const receiptRows=receipts.filter(row=>row.source===source),receivedRows=received.filter(row=>row.source===source),usedRows=used.filter(row=>row.source===source),unlinkedRows=unlinked.filter(row=>row.source===source),positionRows=source==='SAMAST'?positions:[],sum=rows=>rows.reduce((total,row)=>total+Number(row.amount||0),0),provenPositionTotal=positionRows.filter(row=>row.proven).reduce((total,row)=>total+Number(row.periodIncrease||0),0),pendingPosition=positionRows.some(row=>!row.proven),usedTotal=sum(usedRows);return{source,label:names[source],receiptRows,receivedRows,usedRows,unlinkedRows,positionRows,receiptTotal:sum(receiptRows),receivedTotal:sum(receivedRows),usedTotal,combinedUsedTotal:usedTotal+provenPositionTotal,unlinkedTotal:sum(unlinkedRows),provenPositionTotal,pendingPosition};});
 table($('personalMoneyTaken'),['Source','Actual source receipts','Moved to Personal','Used personally in selected period','Needs account evidence','Details'],ordered.map(group=>{const defaultKind=group.positionRows.length||group.usedRows.length?'used':group.unlinkedRows.length?'unlinked':group.receivedRows.length?'received':'receipts',usedLabel=money(group.combinedUsedTotal)+(group.pendingPosition?' · shared account needs review':'');return[group.label,group.source==='SANKI'?'See SANKI report':drill(money(group.receiptTotal),()=>toggle(group.source,'receipts')),drill(money(group.receivedTotal),()=>toggle(group.source,'received')),drill(usedLabel,()=>toggle(group.source,'used')),drill(money(group.unlinkedTotal),()=>toggle(group.source,'unlinked')),drill(expandedPersonalMoneySource.startsWith(group.source+'\u0000')?'Hide entries ↑':'View entries ↓',()=>toggle(group.source,defaultKind))];}),{search:false});
 const tableNode=$('personalMoneyTaken').querySelector('table');ordered.forEach((group,index)=>{const tr=tableNode?.tBodies[0]?.rows[index];if(!tr)return;tr.classList.add('clickable-summary-row');tr.addEventListener('click',event=>{if(event.target.closest('button,input,select,a'))return;toggle(group.source,'used');});});
 const [expandedSource,kind]=expandedPersonalMoneySource.split('\u0000'),index=ordered.findIndex(group=>group.source===expandedSource),summaryRow=tableNode?.tBodies[0]?.rows[index],group=ordered[index];if(!summaryRow||!group)return;
 const rows=kind==='receipts'?group.receiptRows:kind==='received'?group.receivedRows:kind==='unlinked'?group.unlinkedRows:group.usedRows,labels={receipts:'actual source receipts',received:'money moved to Personal',used:'proven personal use in the selected period',unlinked:'payments needing transaction evidence'},detailRow=document.createElement('tr'),cell=document.createElement('td'),host=document.createElement('div'),total=kind==='used'?group.combinedUsedTotal:rows.reduce((sum,row)=>sum+Number(row.amount||0),0);detailRow.className='personal-money-source-detail-row';cell.colSpan=6;cell.append(text('h4',group.label+' · '+labels[kind]),text('p',(kind==='used'?rows.length+group.positionRows.length:rows.length)+' entr'+((kind==='used'?rows.length+group.positionRows.length:rows.length)===1?'y':'ies')+' · '+money(total),'muted'));
 if(kind==='receipts'||kind==='received')table(host,['Date','Category','Reference','Account / movement','Description / treatment','Amount'],rows.slice().sort((a,b)=>String(b.date||'').localeCompare(String(a.date||''))||Number(b.amount||0)-Number(a.amount||0)).map(row=>[row.date||'Not stored',reportCategory(row),row.id,row.account||'Not stored',[row.description,row.treatment].filter(Boolean).join(' · '),money(row.amount)]),{search:false});
 else if(kind==='used'){
   if(rows.length){host.append(text('h5','Direct personal expenses paid from an exclusive business account'));const direct=document.createElement('div');entryRows(direct,rows,(id,entries)=>openExpense(id,entries),{showGroup:true});host.append(direct);}
   if(group.positionRows.length){host.append(text('h5','Shared-account equation'));const positionsHost=document.createElement('div');table(positionsHost,['Account','Status','Personal position before period','Personal position at period end','Business money outstanding','Used in period','Restored in period','Check'],group.positionRows.map(row=>[row.account,row.proven?'Proven':'Needs review',money(row.openingPosition?.PERSONAL),money(row.closingPosition?.PERSONAL),row.proven?money(row.personalDeficitClosing):'Not assumed',row.proven?money(row.periodIncrease):'Not assumed',row.proven?money(row.periodRestored):'Not assumed',(row.blockers||[]).join(' ')||row.basis]),{search:false});host.append(positionsHost);}
   if(!rows.length&&!group.positionRows.length)host.append(text('p','No proven personal use for this source in the selected period.','muted'));
 }else entryRows(host,rows,(id,entries)=>openExpense(id,entries),{showGroup:true});
 cell.append(host);detailRow.append(cell);summaryRow.after(detailRow);
}
function renderPersonal(){
 const p=report.personal;if(!p)return;
 $('personalBudgetPeriod').textContent=monthLabel(p.spending.budgetMonth)+' · actual spending from '+p.spending.budgetFrom+' to '+p.spending.budgetTo;
 renderPersonalBudgetGroups(p);
 entryRows($('personalSpendingEntries'),p.spending.entries,(id,group)=>openExpense(id,group),{showGroup:true});
 renderPersonalMoneyTaken(p);
 table($('personalBusinessOwes'),['Entity','Reason / reference','Amount'],p.settlements.businessOwesYou.map(row=>[row.entity,row.id+' · '+(row.description||row.category),drill(money(row.amount),()=>personalDetails('Business has to return to you',[row]))]),{search:false});
 table($('personalYouOwe'),['Entity','Why','Amount'],p.settlements.youOweBusiness.map(row=>[row.entity,row.reason,money(row.amount)]),{search:false});
 table($('personalSettlements'),['Date','Entity','Repayment direction','Paid','Applied to earlier balance','Unmatched','Note / reason'],p.settlements.recordedSettlements.map(row=>[row.date,row.entity,row.direction,money(row.amount),money(row.applied),row.unapplied?money(row.unapplied):'—',row.note||row.reason||'No note']),{search:true,label:'Search repayments'});
 renderPersonalLoans(p);
 table($('personalAccounts'),['Account','Verification','Actual balance'],p.accounts.map(row=>[row.name+(row.shared?' · shared':''),(row.reconciledThrough?'Verified through '+row.reconciledThrough:'Not bank-verified')+(row.warnings?.length?' · '+row.warnings.join(' '):''),money(row.balance)]),{search:false});
 table($('personalTransfers'),['Date','From → To','Purpose','Amount'],p.transfers.map(row=>[row.date,row.from+' → '+row.to,row.classification.replaceAll('_',' '),money(row.amount)]),{search:true,label:'Search personal transfers'});
 const reviewCount=p.review.transferRows.length+p.review.loanRows.length;
 $('personalReviewSummary').textContent=p.review.transferRows.length+' transfers need a purpose · '+p.review.loanRows.length+' loan account checks remain pending';
 table($('personalTransferReview'),['Date / reference','Direction','From → To','Saved note','Amount','Choose purpose'],p.review.transferRows.map(row=>[row.date+' · '+row.id,row.direction,row.from+' → '+row.to,row.note||'No saved note',money(row.amount),transferTreatmentEditor(row)]),{search:true,label:'Search transfers needing a purpose'});
 table($('personalLoanReview'),['Loan review'],[],{search:false});
 table($('personalWarnings'),['No.','Accounting check'],report.warnings.map((warning,index)=>[index+1,warning]),{search:true,label:'Search accounting checks'});
 $('personalReviewHeading').textContent='Review Decisions'+(reviewCount?' ('+reviewCount+')':'');
}
function render(){
 const r=report,t=r.totals,isHotel=r.unit===HOTEL,samast=r.entity==='SAMAST'?r.samastProfit:null,personal=r.entity==='PERSONAL'&&!isHotel?r.personal:null;
 setReportTabs(isHotel?HOTEL:r.entity);
 renderSamast();
 if(r.entity===ALL){
  document.body.classList.remove('samast-simple');
  $('note').hidden=true;
  document.querySelector('a[href="/pnl.html"]').hidden=true;
  renderGroupedExpenses();renderTransfers();return;
 }
$('overviewEntity').textContent=r.displayName||r.entity;document.body.classList.toggle('samast-simple',!!samast);$('note').hidden=!!samast;document.querySelector('a[href="/pnl.html"]').hidden=!!samast;
const prev=r.previous?.totals,commonOverview=[['Actual bank & cash money','By account','—',drill('View accounts →',()=>selectView('accounts'))],['Transfers','All entities','—',drill('Open transfer register →',()=>openScope(ALL,'transfers'))],['Loans outstanding',money(r.obligations.loanTotal),'—',drill('View liabilities →',()=>selectView('liabilities'))],['Refundable security',r.obligations.securityKnown?money(r.obligations.securityTotal):'Needs review','—',drill('View deposits →',()=>selectView('liabilities'))],['Needs attention',r.warnings.length+' checks','—',drill('Review entries →',()=>selectView('review'))]],samastRow=(label,key,detailLabel)=>[label,money(samast.totals[key]),'—',drill(detailLabel,()=>samastDetails('',key))];
const taxSummary=(pairs,cls='tax-summary')=>{const host=document.createElement('div');host.className=cls;for(const pair of pairs)host.append(text('small',pair));return host;};
 const effectivePersonalUseBySource={};if(personal){for(const sourceMap of [personal.moneyTaken.personalUseBySource||{},personal.moneyTaken.accountProvenUseBySource||{}])for(const [source,amount] of Object.entries(sourceMap))effectivePersonalUseBySource[source]=Number(effectivePersonalUseBySource[source]||0)+Number(amount||0);}const effectivePersonalUseTotal=Object.values(effectivePersonalUseBySource).reduce((sum,amount)=>sum+Number(amount||0),0),pendingAccountPositions=personal?.moneyTaken.pendingAccountPositions||[];
const personalUseSources=personal?Object.entries(effectivePersonalUseBySource).map(([source,amount])=>(source===HOTEL?'Sewak Park':source)+' '+money(amount)):[];
const personalReceivedSources=personal?Object.entries(personal.moneyTaken.receivedBySource||personal.moneyTaken.bySource||{}).map(([source,amount])=>(source===HOTEL?'Sewak Park':source)+' '+money(amount)):[];
const personalSourceReceiptSources=personal?Object.entries(personal.moneyTaken.sourceReceiptsBySource||{}).map(([source,amount])=>(source===HOTEL?'Sewak Park':source)+' '+money(amount)):[];
const openSamastSection=id=>{selectView('samast');setSamastPanel(/Gst/.test(id)?'gst':/Tds/.test(id)?'tds':'summary');requestAnimationFrame(()=>$('view-samast').scrollIntoView({behavior:'smooth',block:'start'}));};
const overview=personal?[
 ['Personal spending',money(personal.spending.total),'—',drill('View spending →',()=>selectView('personal-spending'))],
 ['Business money used personally · selected period',taxSummary([pendingAccountPositions.length?'Shared-account equation needs review':money(effectivePersonalUseTotal),...(personalUseSources.length?personalUseSources:['No proven business-funded personal expenses'])]),'—',drill('View source calculation →',()=>selectView('personal-money'))],
 ['Actual VARDHAN and Sewak receipts',taxSummary([money(personal.moneyTaken.sourceReceiptTotal||0),...(personalSourceReceiptSources.length?personalSourceReceiptSources:['No finalized source receipts'])]),'—',drill('View source receipts →',()=>selectView('personal-money'))],
 ['Moved from entities into Personal',taxSummary([money(personal.moneyTaken.receivedTotal||0),...(personalReceivedSources.length?personalReceivedSources:['No recorded inward movements'])]),'—',drill('View movements →',()=>selectView('personal-money'))],
 ['Business has to return to you',money(personal.settlements.businessOwesYouTotal),'—',drill('View money to settle →',()=>selectView('personal-settle'))],
 ['You have to return to business',money(personal.settlements.youOweBusinessTotal),'—',drill('View breakdown →',()=>selectView('personal-settle'))],
 ['Budget over limit',money(personal.spending.overBudget),'—',drill('View budget →',()=>selectView('personal-spending'))],
 ['Accounting status',personal.integrity.status==='ready'?'Ready':personal.integrity.blockers.length+' checks need review','—',drill('Review checks →',()=>selectView('personal-accounts'))],
 ['Actual bank & cash money','By account','—',drill('View accounts →',()=>selectView('personal-accounts'))]
]:samast?[
 samastRow('Agreed base rent','baseDue','View floor charges →'),
 ['Rent to collect',taxSummary([money(samast.totals.desiredNet),'GST '+money(samast.totals.gstExpected)+' − TDS '+money(samast.totals.tdsExpected)],'overview-summary'),'—',drill('View floor charges →',()=>samastDetails('','desiredNet'))],
 ['Actual rent received',actualRentCell(samast.totals,()=>samastDetails('','received')),'—',drill('View bank receipts →',()=>samastDetails('','received'))],
 ['Difference',rentDifference(samast.totals.rentDifference),'—',drill('View rent difference →',()=>samastDetails('','rentDifference'))],
 samastRow('VARDHAN expenses','expense','View expenses →'),
 ['Salaries paid',money(samast.realizedProfit?.totals.salary??samast.totals.salary),'—',drill('View paid salaries →',()=>samastDetails('','salary'))],
 ['Profit before income tax',money(samast.realizedProfit?.totals.profit??samast.totals.profit),'—',drill('View profit →',()=>samastDetails('','profit'))],
 ['Income tax for selected period',samast.realizedProfit?.distribution?.incomeTax==null?'Enter annual amount in Summary':money(samast.realizedProfit.distribution.incomeTax),'—',drill('View tax calculation →',incomeTaxDetails)],
 ['Net profit after income tax',samast.realizedProfit?.distribution?.netProfit==null?'Pending':money(samast.realizedProfit.distribution.netProfit),'—',drill('View net profit →',incomeTaxDetails)],
 ['GST ledger',taxSummary(['GST charged '+money(samast.totals.gstExpected),samast.gstLedger.closing===0?'Settled':money(Math.abs(samast.gstLedger.closing))+(samast.gstLedger.closing>0?' due':' advance')]),'—',drill('Open live GST ledger →',()=>openSamastSection('samastGstHeading'))],
 ['TDS reconciliation',taxSummary(['Expected from leased floors '+money(samast.totals.tdsExpected),'Receipts / certificates '+money(samast.totals.tdsRecorded),'Utilized '+money(samast.totals.tdsUtilized),'Pending evidence '+money(samast.totals.tdsPending)]),'—',drill('Open live TDS ledger →',()=>openSamastSection('samastTdsHeading'))],
 ...commonOverview
]:[['Income',money(t.income),prev?money(prev.income):'—',drill('View income →',()=>details('income','Income'))],[r.entity==='SANKI'?'Costs & expenses':'Expenses',money(t.expenses+t.costOfSales),prev?money(prev.expenses+prev.costOfSales):'—',drill('View expenses →',()=>details('expense','Expenses'))],[r.resultLabel,money(t.result),prev?money(prev.result):'—',drill('View entries →',()=>details('result',r.resultLabel))],...commonOverview];
if(r.entity==='SANKI'&&r.unitEconomics){
 const u=r.unitEconomics,p=r.previous?.unitEconomics;
 overview.splice(0,3,...economicsRows.filter(([key])=>!['otherIncome','interestIncome','otherDeductions'].includes(key)||u.values[key]||p?.values[key]).map(([key,label])=>[label,money(u.values[key]),p?money(p.values[key]):'—',drill('View entries →',()=>economicsDetails(key,label))]));
 const missing=u.entries.flatMap(r=>(r.details||[]).filter(d=>r.costComplete===false&&d.cogs==null&&!['shipping','rounding'].includes(d.itemKind)).map(d=>(r.reference||r.id)+' · '+(d.sku||d.title)));const notice=$('costReviewNotice');notice.hidden=!missing.length;notice.replaceChildren();if(missing.length)notice.append(text('span','COGS and Gross Profit are waiting for purchase costs: '+[...new Set(missing)].join('; ')+'. '),drill('View missing-cost items →',()=>economicsDetails('cogs','COGS')));
 const stats=u.stats,summary=$('unitSummary');summary.hidden=false;summary.replaceChildren();
 for(const [label,value]of [['Orders',stats.orders],['Items sold (after returns)',stats.units??'Needs review'],['Average sale / order',money(stats.averageOrder)],['Profit / item',money(stats.profitPerItem)]])summary.append(drill(label+': '+value,()=>details('result',label,undefined,'',u.entries.filter(e=>label==='Profit / item'||['sale','return'].includes(e.kind)).map(e=>({...e,amount:label==='Profit / item'?e.values.netProfit:e.netSales||0})))));
 $('unitBasis').hidden=false;
$('unitBasis').textContent=u.basis+' COGS source: '+u.costSource+'.';
}else{$('costReviewNotice').hidden=true;
$('unitSummary').hidden=true;
$('unitBasis').hidden=true;}
if(isHotel)overview.splice(3,0,['Personal use / withdrawals',money(t.personalUse),'—',drill('View personal use →',()=>details('personal_use','Personal use / withdrawals'))],['Funds introduced',money(t.fundsIntroduced),'—',drill('Open transfer register →',()=>openScope(ALL,'transfers'))]);
if(isHotel)overview.splice(4,0,['VARDHAN expenses using hotel money',money(t.vardhanExpenses||0),'—',drill('View VARDHAN expenses →',()=>details('expense','VARDHAN expenses using hotel money',null,'',report.vardhanExpenses||[]))]);
overview.forEach(row=>{const target=row[3];if(!(row[1] instanceof Node))row[1]=drill(row[1],()=>target.click());});
table($('cards'),['Particulars','Selected period','Previous period','Details'],overview);
$('cards').querySelectorAll('tbody tr').forEach(row=>{if(['Net Sales','Gross Profit','EBITDA','Net Profit','Profit before income tax'].includes(row.cells[0].textContent))row.classList.add('profit-total');});
$('basis').textContent=r.basis;
$('comparison').textContent=personal?'A personal expense appears once in spending. Its source explains where the money came from without adding another expense.':samast?'Agreed base rent creates the GST, TDS and rent-to-collect figures. The bank credit remains the actual receipt; its base/GST/TDS breakdown is allocated from that agreed charge. GST is payable until a government payment is recorded, and TDS remains pending until supporting evidence is verified.':r.previous?'Previous '+(r.previous.partial?'partial ':'')+'period ('+r.previous.from+' to '+r.previous.to+'): income '+money(r.previous.totals.income)+' · expenses '+money(r.previous.totals.expenses+r.previous.totals.costOfSales)+' · result '+money(r.previous.totals.result):'Previous period is outside the recorded accounting dates.';
$('tab-income').textContent=samast?'Rent receipts':'Income';document.querySelector('#view-income h2').textContent=samast?'Rent receipts':'Income by category';breakdown('income','income');breakdown('expenses','expense');table($('accounts'),['Account','Verification / notes','Actual balance'],r.accounts.map(a=>[a.name+(a.shared?' · shared account':''),(a.reconciledThrough?'Verified through '+a.reconciledThrough:'No bank verification date')+(a.warnings.length?' · '+a.warnings.join(' '):''),money(a.balance)]));
const other=isHotel?r.unclassified0992Movements:r.otherMovements;
$('otherSummary').textContent=isHotel?'Unclassified 0992 movements · '+other.length:'Other money movements / review · '+other.length;table($('otherMovements'),['Date','Category / particulars','Account','Amount'],other.map(x=>[x.date,((x.direction?x.direction+' · ':'')+(x.treatment||x.category||'Needs classification'))+' · '+(presentation.clean(x.description)||'Not provided')+(x.statementId?' · '+x.statementId:''),x.account,money(x.amount)]));
renderTransfers();
$('obligationSummary').textContent='Loans '+money(r.obligations.loanTotal)+' · Security '+(r.obligations.securityKnown?money(r.obligations.securityTotal):'Needs review')+(r.entity==='SAMAST'?' · Other refundable tenant money '+money(r.obligations.tenantLiabilityTotal||0)+' · Tenant pass-through pending '+money(r.obligations.tenantPassThroughTotal||0):'');table($('obligations'),['Obligation','Source evidence','Outstanding'],r.obligations.loans.map(x=>[x.description+' · '+x.account,'Borrowing less recorded principal repayments',money(x.outstanding)]).concat(r.obligations.security.map(x=>['Tenant security · '+x.description,(x.evidence||[]).map(item=>item.date+' · '+money(item.amount)+' · '+item.reference).join(' | ')||'No dated source',money(x.amount)]),(r.obligations.tenantLiabilities||[]).map(x=>['Refundable tenant money · '+x.description,'Received '+money(x.received)+' · returned '+money(x.returned)+' · '+(x.evidenceStatus==='owner_confirmed_source_pending'?'Original receipt source still needs linking; no receipt was invented.':x.evidenceNote||'Liability register'),money(x.outstanding)]),(r.obligations.tenantPassThroughs||[]).map(x=>['Tenant pass-through · '+x.description,'Collected '+money(x.collected)+' via '+(x.collection.reference||x.collection.receiptId||'linked receipt')+' · paid '+money(x.paid)+' via '+(x.payment.reference||x.payment.expenseId||'linked payment'),money(x.outstanding)])));table($('paidFrom'),['Paying account','Recorded payments'],r.paidFrom.map(x=>[x.account,money(x.amount)]));
$('attentionSummary').textContent='Needs attention · '+r.warnings.length;table($('warnings'),['No.','Item to review'],r.warnings.map((w,i)=>[i+1,w]));
$('tab-review').textContent='Review'+(r.warnings.length?' ('+r.warnings.length+')':'');
$('note').textContent=r.note;
if(personal)renderPersonal();else{for(const id of ['personalBudgets','personalSpendingEntries','personalMoneyTaken','personalBusinessOwes','personalYouOwe','personalSettlements','personalLoans','personalAccounts','personalTransfers','personalTransferReview','personalLoanReview','personalWarnings'])$(id).replaceChildren();$('personalReviewHeading').textContent='Review Decisions';}
for(const id of ['accounts','otherMovements','obligations','paidFrom','warnings']){const host=$(id),headers=[...host.querySelectorAll('th')].map(x=>x.textContent);host.querySelectorAll('tbody tr').forEach(row=>{row.tabIndex=0;row.classList.add('clickable-row');row.setAttribute('role','button');row.setAttribute('aria-label','View details: '+row.cells[0].textContent);const open=()=>{table($('detailRows'),['Field','Details'],[...row.cells].map((c,i)=>[headers[i],c.textContent]));
$('detailTitle').textContent=row.cells[0].textContent;
$('detail').showModal();};row.addEventListener('click',open);row.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();open();}});});}

}
async function load(){const current=++generation;
$('entity').value=$('entity').value||ALL;updateDateBounds();
$('status').textContent='Loading report…';
reportPage.classList.add('report-pending');
const selectedReport=$('entity').value,isHotel=selectedReport===HOTEL;
setReportTabs(selectedReport);
const p=new URLSearchParams({entity:isHotel?'PERSONAL':selectedReport,from:$('from').value,to:$('to').value});if(isHotel)p.set('unit',HOTEL);try{const response=await fetch('/api/expenses/compact-report?'+p,{cache:'no-store'}),data=await response.json();if(current!==generation)return;if(!response.ok||!data.success)throw Error(data.error||'Could not load report.');report=data;expenseDateSearchCache.clear();loanTrailCache.clear();const selected=data.unit===HOTEL?HOTEL:data.entity,options=[ALL,...data.allowedEntities].map(n=>new Option(entityLabel(n),n));if(data.allowedEntities.includes('PERSONAL'))options.push(new Option('Sewak Park Hotel (0992)',HOTEL));$('entity').replaceChildren(...options);
$('entity').value=selected;render();
reportPage.classList.remove('report-pending');
if(initialView&&[...tabs].some(tab=>tab.dataset.view===initialView&&!tab.hidden))selectView(initialView);
else if(selectedView()==='sales')renderSales();
else if(selectedView()==='receipts')renderReceipts();
initialView=null;
if(selectedView()!=='overview')p.set('view',selectedView());
const livePanel=new URLSearchParams(location.search).get('samastPanel');if(livePanel)p.set('samastPanel',livePanel);
if($('expensePropertyFilter').value)p.set('property',$('expensePropertyFilter').value);
history.replaceState(null,'','?'+p);
$('status').textContent=entityLabel(selected)+' · '+data.from+' to '+data.to;if(!window._reportViewRestored){window._reportViewRestored=true;const saved=window.SankiViewState?.get('reportEntry',null);if(saved?.type==='expense'&&!(report.entity==='SAMAST'&&['expenses','samast'].includes(selectedView()))&&/^EX-[A-Za-z0-9_-]+$/.test(saved.id))openExpense(saved.id,report.transactions.filter(r=>r.appExpense?.id===saved.id));else if(saved?.type==='list'&&!(report.entity==='SAMAST'&&['expenses','samast'].includes(selectedView()))&&['income','expense','result','personal_use'].includes(saved.kind))details(saved.kind,saved.label,saved.category,saved.query);else if(saved?.type==='bank'&&selectedView()==='samast'&&!['summary','register'].includes(livePanel)&&report.entity==='SAMAST'&&report.accounts.some(a=>a.name===saved.account))window.SamastAttention.bank(saved.account,report.from,report.to).then(d=>openSamastBankMovement(saved.key,d,{received:'Money received',expenses:'Expenses paid',salaries:'Salaries paid',personal:'Personal / other entities',transfers:'Transfers out',other:'Other payments'},saved.recordId)).catch(()=>{});}}catch(error){
 if(current!==generation)return;
 report=null;
 $('status').textContent=error.message;
}}
const reportBasis=text('p','');reportBasis.id='basis';reportBasis.className='muted';
$('comparison').before(reportBasis);
$('samastAugust')?.addEventListener('click',()=>{customReportDates=false;$('from').value='2026-08-01';$('to').value='2026-08-31';load();});
$('refreshSamast').addEventListener('click',()=>load());
function applyEntity(){
 updateDateBounds();
 if($('filters').reportValidity()){load();return;}
 generation++;
 reportPage.classList.add('report-pending');
 setReportTabs($('entity').value);
 $('status').textContent='Choose a date range for the selected entity.';
}
$('entity').addEventListener('change',applyEntity);
$('filters').addEventListener('submit',e=>{e.preventDefault();load();});
$('close').addEventListener('click',()=>$('detail').close());
$('detail').addEventListener('close',()=>{detailGeneration++;});document.querySelectorAll('[data-period]').forEach(b=>b.addEventListener('click',()=>{let from=today,to=today;const period=b.dataset.period,start=reportStart();customReportDates=false;if(period==='yesterday')from=to=shift(today,-1);if(period==='month')from=today.slice(0,7)+'-01';if(period==='last'){to=shift(today.slice(0,7)+'-01',-1);from=to.slice(0,7)+'-01';}if(period==='all')from=start;
$('from').value=from<start?start:from;
$('to').value=to;load();}));load();
})();
