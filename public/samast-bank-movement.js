'use strict';
(()=>{
 let account='',generation=0,current=null;
 const labels={received:'Money received',samast:'Samast expenses & salaries paid',expenses:'Samast expenses paid',salaries:'Samast salaries paid',personal:'Personal & other entities’ payments',transfers:'Transfers out',other:'Other payments including taxes'};
 async function mount(report,ui){
  const host=document.getElementById('samastBankMovement');if(!host)return;host.classList.add('vr-register');const token=++generation;current=null;host.replaceChildren();
  const banks=(report.accounts||[]).filter(row=>/bank/i.test(row.name));if(!banks.length){host.append(ui.text('p','No bank account is available for this report.','muted'));return;}
  if(!banks.some(row=>row.name===account))account=banks.find(row=>/7883/.test(row.name))?.name||banks[0].name;
  const heading=ui.text('h3','Bank movement'),toolbar=document.createElement('div'),label=ui.text('label','Bank account '),select=document.createElement('select'),body=document.createElement('div'),note=ui.text('p','This account only · '+report.from+' to '+report.to+'. Each bank movement is included once.','muted');select.setAttribute('aria-label','Samast bank movement account');
  banks.forEach(row=>{const option=ui.text('option',row.name);option.value=row.name;option.selected=row.name===account;select.append(option);});label.append(select);toolbar.append(label);host.append(heading,toolbar,note,body);body.append(ui.text('p','Loading bank movement…','muted'));select.onchange=()=>{account=select.value;mount(report,ui);};
  try{
   const data=ui.readBank?await ui.readBank(account,report.from,report.to):await (async()=>{const query=new URLSearchParams({account,from:report.from,to:report.to}),response=await fetch('/api/expenses/samast-bank-movement?'+query,{cache:'no-store'}),data=await response.json();if(!response.ok||!data.success)throw Error(data.error||'Bank movement could not be loaded.');return data;})();if(token!==generation)return;current=data;
   const amount=(key,value)=>{const b=ui.drill(value==null?'Not available':ui.money(value),()=>{const wasOpen=!!b.closest('tr')._detail;window.SamastSummaryInline.expand(b,h=>window.SamastSummaryInline.bank(h,key,data));window.SankiViewState?.set('bankMoneyEntry',wasOpen?null:{account,key});});b.dataset.bankSection=key;return b;};
   ui.table(body,['Particulars','Amount'],[['Opening bank balance',amount('opening',data.opening)],[labels.received,amount('received',data.totals.received)],[labels.samast,amount('samast',data.totals.samast)],[labels.personal,amount('personal',data.totals.personal)],[labels.transfers,amount('transfers',data.totals.transfers)],[labels.other,amount('other',data.totals.other)],['Closing bank balance',amount('closing',data.closing)]],{search:false});
   body.querySelector('table')?.classList.add('vr-table');for(const tr of body.querySelectorAll('tbody>tr'))tr.addEventListener('inlinecollapsed',()=>window.SankiViewState?.set('bankMoneyEntry',null));const saved=window.SankiViewState?.get('bankMoneyEntry',null);if(saved?.account===account){const b=[...body.querySelectorAll('[data-bank-section]')].find(b=>b.dataset.bankSection===saved.key);if(b)window.SamastSummaryInline.expand(b,h=>window.SamastSummaryInline.bank(h,saved.key,data));}
   body.querySelector('tbody tr:last-child')?.classList.add('profit-total');
   for(const warning of data.warnings||[])body.append(ui.text('p',warning,'muted'));
   if(data.warnings?.length&&ui.openAttention)body.append(ui.drill('Review all flagged items →',ui.openAttention));
   body.append(ui.text('p','Opening + money received − all payments = '+(data.calculatedClosing==null?'not available':ui.money(data.calculatedClosing))+'. Bank evidence through '+(data.reconciledThrough||'not available')+'.','muted'));
  }catch(error){if(token!==generation)return;body.replaceChildren(ui.text('p',error.message,'error'),ui.drill('Retry',()=>mount(report,ui)));}
 }
 window.SamastBankMovement={mount,cancel(){generation++;current=null;}};
})();
