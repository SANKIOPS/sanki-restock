(function(){
'use strict';
const $=id=>document.getElementById(id),node=(tag,text)=>{const e=document.createElement(tag);if(text!=null)e.textContent=text;return e;},money=v=>Number(v||0).toLocaleString('en-IN',{style:'currency',currency:'INR'});
const drafts=new Map(),messages=new Map(),allocationNames={rental_income:'Rent',rental_security:'Security',other_income:'Other income',bank_interest:'Bank interest',other:'Other'};
let data,type='received',generation=0,saving=false;
async function api(path,body){const response=await fetch('/api/expenses/bank-statements/7883-review'+path,{credentials:'same-origin',cache:'no-store',...(body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{})}),d=await response.json();if(!response.ok||!d.success)throw Error(d.error||'Could not load this transaction.');return d;}
function message(text,error=false){$('reviewMessage').textContent=text;$('reviewMessage').classList.toggle('error',error);}
function field(ctx,key,label,kind='text',choices){
 const input=node(choices?'select':kind==='textarea'?'textarea':'input');if(!choices&&kind!=='textarea')input.type=kind;
 input.setAttribute('aria-label',label+' · '+(ctx.value.sourceId||ctx.bank.id));if(kind==='number'){input.step='.01';input.min='.01';}if(kind==='textarea'){input.rows=2;input.maxLength=2000;}
 const value=ctx.draft.values[key]??ctx.value[key]??'';
 if(choices){const options=[...choices];if(value&&!options.some(([v])=>v===value))options.push([value,value]);for(const [v,text]of options){const option=node('option',text);option.value=v;input.append(option);}}
 input.value=value;if(data.canEdit===false&&key!=='reviewStatus')input.disabled=true;ctx.fields[key]=input;
 input.addEventListener('input',()=>remember(ctx));input.addEventListener('change',()=>remember(ctx));return input;
}
function remember(ctx){ctx.draft.values=Object.fromEntries(Object.entries(ctx.fields).map(([k,e])=>[k,e.value]));ctx.draft.reason=ctx.reason.value;drafts.set(ctx.key,ctx.draft);ctx.save.disabled=saving;ctx.row.classList.add('unsaved');}
function cell(row,...children){const td=node('td');td.append(...children);row.append(td);return td;}
function caption(text){const e=node('span',text);e.className='secondary';return e;}
function labeled(input,label){const wrap=node('label',label);wrap.className='cell-label';wrap.append(input);return wrap;}
function editableRow(bank,value,split){
 const row=node('tr'),key=bank.id+'|'+value.sourceId,prior=drafts.get(key),ctx={row,bank,value,key,fields:{},draft:prior||{values:{},reason:'',fingerprint:value.fingerprint||bank.fingerprint}};
 const accounts=[...new Set([...(data.accounts||[]),value.account,value.fromAccount,value.toAccount].filter(Boolean))].map(a=>[a,a]),transfer=value.kind==='transfer';
 const date=field(ctx,'date','Date','date');cell(row,date,caption(bank.bankDate!==value.date?'Statement date: '+bank.bankDate:bank.bankReference||''));
 if(transfer){cell(row,field(ctx,'fromAccount','From account','text',accounts));cell(row,field(ctx,'toAccount','To account','text',accounts));}
 else cell(row,field(ctx,'account',type==='received'?'Received in':'Paid from','text',accounts));
 const amountCell=cell(row,field(ctx,'amount','Amount (₹)','number'),caption(split?'Allocated part of '+money(bank.bankAmount):money(bank.bankAmount)+' on statement'));amountCell.className='amount-cell';
 if(!transfer){cell(row,field(ctx,'entity','Entity','text',[['SAMAST','VARDHAN'],['SANKI','SANKI'],['PERSONAL','Personal']]));const group=field(ctx,'group','Group'),category=field(ctx,'category','Category');category.setAttribute('list','reviewCategoryChoices');category.addEventListener('change',()=>{const c=(data.categories||[]).find(c=>c.name===category.value);if(c){group.value=c.group;remember(ctx);}});cell(row,labeled(group,'Group'),labeled(category,'Category'));}
 const purpose=cell(row);purpose.className='purpose-cell';purpose.append(node('strong',value.party||bank.bankDescription||''),caption(value.sourceId||bank.bankReference||bank.id),field(ctx,transfer?'transferReason':'purpose',transfer?'Transfer purpose':'Purpose','textarea'));
 if(value.kind==='receipt'){
  const choices=Object.entries(allocationNames);if(value.allocation&&!allocationNames[value.allocation])choices.push([value.allocation,value.allocation]);purpose.append(labeled(field(ctx,'allocation','Received for','text',choices),'Received for'));
  if(value.allocation==='rental_income'){
   const tenants=(data.tenancies||[]).map(t=>[t.id,t.tenant+' · '+t.floor]);if(value.tenancyId&&!tenants.some(([id])=>id===value.tenancyId))tenants.push([value.tenancyId,value.party||value.tenancyId]);
   purpose.append(labeled(field(ctx,'tenancyId','Tenant / floor','text',tenants),'Tenant / floor'));const month=field(ctx,'rentMonth','Rent month','month');month.disabled=data.canEdit===false||!!value.multipleRentMonths;purpose.append(labeled(month,'Rent month'));if(value.multipleRentMonths)purpose.append(caption('Multiple months: use exact reconciliation for the full split.'));
  }
 }
 if(bank.issues.length)purpose.append(caption(bank.issues.join(' · ')));
 cell(row,field(ctx,'reviewStatus','Review status','text',[['needs_review','To review'],['reviewed','Reviewed']]));
 ctx.reason=node('textarea');ctx.reason.rows=2;ctx.reason.maxLength=2000;ctx.reason.minLength=10;ctx.reason.placeholder='Reason for correction';ctx.reason.value=ctx.draft.reason;ctx.reason.setAttribute('aria-label','Reason for correction · '+(value.sourceId||bank.id));ctx.reason.addEventListener('input',()=>remember(ctx));cell(row,ctx.reason).className='reason-cell';
 if(value.pendingRequestId)purpose.append(caption('Awaiting Owner approval'));
 const actions=cell(row);actions.className='row-actions';ctx.save=node('button',data.requiresApproval?'Submit for approval':'Save');ctx.save.type='button';ctx.save.className='primary';ctx.save.disabled=saving||!prior;ctx.save.onclick=()=>save(ctx);const reset=node('button','Reset');reset.type='button';reset.onclick=()=>{if(saving)return;drafts.delete(key);messages.delete(key);load();};const reco=node('a','View reco'),recoQuery=new URLSearchParams(bank.recoHref.split('?')[1]);if(value.sourceId)recoQuery.set('source',value.sourceId);reco.href='/reconciliation-entry.html?'+recoQuery;reco.target='_blank';reco.rel='noopener';ctx.feedback=node('p',messages.get(key)||'');ctx.feedback.setAttribute('role','status');actions.append(ctx.save,reset,reco,ctx.feedback);if(prior)row.classList.add('unsaved');return row;
}
function show(){
 if(!data)return;const query=$('reviewSearch').value.trim().toLowerCase(),rows=data.rows.filter(r=>r.type===type&&(!$('onlyUnreviewed').checked||r.reviewStatus!=='reviewed')&&(!query||JSON.stringify([r.party,r.sourceId,r.purpose,r.transferReason,r.category,r.group,r.bankReference,r.bankDescription,r.entity,r.fromAccount,r.toAccount,r.sources]).toLowerCase().includes(query)));
 document.querySelectorAll('[data-type]').forEach(b=>{b.setAttribute('aria-pressed',String(b.dataset.type===type));b.textContent=({received:'Received',paid:'Paid',transfers:'Transfers'})[b.dataset.type]+' ('+data.totals[b.dataset.type].count+')';});
 message((data.requiresApproval?'Edit details here and submit them for Owner approval. ':'')+rows.length+' statement transactions · '+money(rows.reduce((sum,r)=>sum+r.bankAmount,0))+' · account 7883'+(drafts.size?' · '+drafts.size+' unsaved rows':''));const host=$('reviewRows');host.replaceChildren();if(!rows.length){const empty=node('p','No transactions match this selection.');empty.className='empty';host.append(empty);return;}
 const table=node('table'),head=node('thead'),header=node('tr'),body=node('tbody');table.className='inline-review';const columns=type==='transfers'?['Date','From account','To account','Amount','Purpose / source','Review','Correction reason','']:['Date',type==='received'?'Received in':'Paid from','Amount','Entity','Group / category','Purpose / allocation','Review','Correction reason',''];for(const c of columns)header.append(node('th',c));head.append(header);
 for(const bank of rows){if(bank.sourceCount>1){const split=node('tr');split.className='split-heading';const td=cell(split,node('strong',bank.bankDate+' · '+money(bank.bankAmount)+' · '+bank.sourceCount+' linked records'),caption(bank.bankReference||bank.bankDescription));td.colSpan=columns.length;body.append(split);for(const v of bank.sources)if(!$('onlyUnreviewed').checked||v.reviewStatus!=='reviewed')body.append(editableRow(bank,v,true));}else body.append(editableRow(bank,bank,false));}
 table.append(head,body);host.append(table);
}
async function load(){const token=++generation;message('Loading transactions…');try{const d=await api('?'+new URLSearchParams({from:$('reviewFrom').value,to:$('reviewTo').value}));if(token!==generation)return;data=d;const list=$('reviewCategoryChoices');list.replaceChildren();for(const c of d.categories||[]){const option=node('option');option.value=c.name;list.append(option);}show();}catch(e){if(token!==generation)return;$('reviewRows').replaceChildren();message(e.message,true);}}
async function save(ctx){
 if(saving)return;remember(ctx);if(ctx.reason.value.trim().length<10){ctx.feedback.textContent='Enter a reason of at least 10 characters.';return;}
 saving=true;ctx.save.disabled=true;ctx.feedback.textContent='Saving…';try{const result=await api('/save',{bankId:ctx.bank.id,sourceId:ctx.value.sourceId||'',fingerprint:ctx.draft.fingerprint,values:ctx.draft.values,reason:ctx.reason.value});drafts.delete(ctx.key);messages.set(ctx.key,result.pendingApproval?'Awaiting Owner approval':'Saved');await load();message(result.message);}catch(e){ctx.feedback.textContent=e.message;messages.set(ctx.key,e.message);}finally{saving=false;show();}
}
$('reviewFilters').onsubmit=e=>{e.preventDefault();if(!saving)load();};$('reviewSearch').addEventListener('input',show);$('onlyUnreviewed').addEventListener('change',show);document.querySelectorAll('[data-type]').forEach(b=>b.onclick=()=>{type=b.dataset.type;show();});
const q=new URLSearchParams(location.search),today=new Date().toLocaleDateString('en-CA',{timeZone:'Asia/Kolkata'});$('reviewFrom').value=q.get('from')||'2026-08-01';$('reviewTo').value=q.get('to')||today;load();
})();
