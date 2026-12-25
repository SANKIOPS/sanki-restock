/* Existing bank receipts are linked here; this screen never creates payments. */
(()=>{
 const el=(tag,value)=>{const n=document.createElement(tag);if(value!=null)n.textContent=value;return n;};
 const input=(type,label,value='')=>{const n=el('input');n.type=type;n.setAttribute('aria-label',label);n.title=label;n.value=value;n.required=true;return n;};
 const select=(options,label)=>{const n=el('select');n.setAttribute('aria-label',label);for(const [value,label]of options){const o=el('option',label);o.value=value;n.append(o);}return n;};
 const cash=n=>Number(n||0).toLocaleString('en-IN',{style:'currency',currency:'INR'});
 async function json(url,options){const response=await fetch(url,options),data=await response.json();if(!response.ok||!data.success)throw Error(data.error||'Could not save.');return data;}
 let generation=0,lastSaved='';
 async function render(reportData,options={}){
  const host=document.getElementById('samastReceiptManagement');if(!host)return;const current=++generation;host.replaceChildren(el('p','Loading existing receipts…'));
  try{
   const data=await json('/api/expenses/rentals/receipt-management');if(current!==generation)return;
   host.replaceChildren();if(lastSaved){const notice=el('p',lastSaved);notice.setAttribute('role','status');host.append(notice);}const tenants=data.tenancies.filter(t=>!t.voidedAt&&!t.mergedInto).map(t=>[t.id,t.floor+' · '+t.tenant]);
   async function save(form,payload){const message=el('p','Saving…');message.setAttribute('role','status');form.append(message);const button=form.querySelector('button[type=submit]');button.disabled=true;
    try{await json('/api/expenses/rentals',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({...payload,revision:data.revision})});lastSaved=payload.action==='add_tenant'?'Added '+payload.floor+' · '+payload.tenant+'. It is available in the tenant/floor lists. Enter agreed rent when known.':payload.action==='tax_payment_month'?'GST payment month saved. The bank payment is unchanged.':'Receipt portions saved. The bank receipt is unchanged.';if(options.onSaved)await options.onSaved();else document.getElementById('refreshSamast').click();}
    catch(error){message.textContent=error.message;button.disabled=false;}
   }
   if(!options.receiptsOnly){const add=el('details'),title=el('summary','Add leased floor / tenant');add.append(title);const form=el('form');form.className='samast-management-form';const property=input('text','Property','Kirti Nagar'),floor=input('text','Floor'),tenant=input('text','Tenant name'),base=input('number','Agreed monthly base rent'),start=input('month','Lease start month',reportData?.months?.[0]?.month||new Date().toLocaleDateString('en-CA',{timeZone:'Asia/Kolkata'}).slice(0,7)),button=el('button','Add floor');button.type='submit';property.placeholder='Property';floor.placeholder='Floor';tenant.placeholder='Tenant name';base.placeholder='Base rent (optional if unknown)';base.required=false;base.min='.01';base.step='.01';form.append(property,floor,tenant,base,start,button);form.addEventListener('submit',event=>{event.preventDefault();save(form,{action:'add_tenant',property:property.value,floor:floor.value,tenant:tenant.value,baseRent:base.value,startMonth:start.value});});add.append(form,el('p','Choose the first leased month, including a past month. Base rent can be entered now or later. GST is 18% and TDS 10%. Use month-wise rented floors below for partial or unleased months; Rental income → Setup has lease dates and other terms.'));host.append(add);
   const link=el('a','Rent dues, security deductions and allocation corrections →');link.href='/rentals.html';host.append(link);}
   const search=input('search','Search receipts');search.required=false;search.placeholder='Search payer, particulars, receipt or account';host.append(search);
   const table=el('table'),head=el('tr');for(const label of ['Receipt / actual date','Payer / account','Bank received','Assigned rent','Security','Advance','Unassigned','Manage'])head.append(el('th',label));const thead=el('thead');thead.append(head);const body=el('tbody');table.append(thead,body);host.append(table);
   function draw(){body.replaceChildren();for(const receipt of data.receipts.filter(r=>(!options.focusReceipt||r.id===options.focusReceipt)&&JSON.stringify(r).toLowerCase().includes(search.value.toLowerCase()))){const tr=el('tr');for(const value of [receipt.id+' · '+receipt.date,[receipt.payer,receipt.account,receipt.description].filter(Boolean).join(' · '),cash(receipt.amount),cash(receipt.rent),cash(receipt.security),cash(receipt.advance),cash(receipt.unassigned)])tr.append(el('td',value));const cell=el('td'),open=el('button',receipt.canAssign?(receipt.hasAssignments?'Edit portions':'Assign portions'):'View allocations');open.type='button';cell.append(open);tr.append(cell);body.append(tr);for(const td of [...tr.children].slice(2,7)){const amount=el('button',td.textContent);amount.type='button';amount.className='drill';amount.addEventListener('click',()=>open.click());td.replaceChildren(amount);}
    open.addEventListener('click',()=>{
     const previous=tr.nextElementSibling;if(previous?.classList.contains('samast-receipt-editor')){previous.remove();return;}
     const row=el('tr'),td=el('td');row.className='samast-receipt-editor';td.colSpan=8;row.append(td);tr.after(row);
     if(!receipt.canAssign){td.append(el('p',receipt.assignments.map(a=>(tenants.find(t=>t[0]===a.tenancyId)?.[1]||a.tenancyId)+' · '+a.month+' · '+cash(a.amount)).join('; ')||'Security / advance allocation recorded.'));const a=el('a','Correct allocations in Rental income → Corrections');a.href='/rentals.html';td.append(a);return;}
     const editor=el('form'),pieces=el('div'),note=input('text','Allocation remark'),submit=el('button','Save links'),more=el('button','Add portion');editor.className='samast-management-form';note.placeholder='Allocation remark';submit.type='submit';more.type='button';
     function addPiece(part={}){const group=el('div');group.className='samast-portion';const who=select([['','Choose tenant / floor'],...tenants],'Tenant / floor'),kind=select([['rent','Rent · specific month'],['security','Security deposit'],['advance','Tenant ledger payment / advance']],'Portion type'),month=input('month','Rent month',part.month||receipt.date.slice(0,7)),amount=input('number','Portion amount',part.amount??''),remove=el('button','Remove');who.required=true;who.value=part.tenancyId||receipt.tenancyId||'';kind.value=part.kind||(options.ledgerMode?'advance':'rent');month.disabled=month.hidden=kind.value!=='rent';month.style.display=kind.value==='rent'?'':'none';amount.min='.01';amount.step='.01';amount.placeholder='Amount';remove.type='button';remove.addEventListener('click',()=>group.remove());kind.addEventListener('change',()=>{month.disabled=month.hidden=kind.value!=='rent';month.style.display=kind.value==='rent'?'':'none';});group.append(who,kind,month,amount,remove);group.read=()=>({tenancyId:who.value,kind:kind.value,month:month.value,amount:Number(amount.value)});pieces.append(group);}
     if(receipt.parts.length)receipt.parts.forEach(addPiece);else addPiece({amount:receipt.unassigned||receipt.amount});
     more.addEventListener('click',()=>addPiece());
     const manual=el('fieldset');manual.className='samast-allocation-fields';
     manual.append(el('p','Split the receipt across rent months, security or tenant advance. Existing portions are prefilled. Any amount you leave out stays unassigned.'),pieces,more);
     const mode=select([['automatic','Automatic rent allocation'],['manual','Split manually']],'Allocation method');
     const savedMonth=receipt.parts.find(part=>part.month);
     mode.value=receipt.canAutoAllocate&&(!receipt.hasAssignments||savedMonth)?'automatic':'manual';
     const auto=el('fieldset');auto.className='samast-allocation-fields';
     const tenant=select([['','Choose tenant / floor'],...tenants],'Tenant / floor'),month=input('month','Rent month',savedMonth?.month||receipt.date.slice(0,7));
     tenant.required=true;tenant.value=savedMonth?.tenancyId||receipt.parts[0]?.tenancyId||receipt.tenancyId||'';
     const fields=el('div');fields.className='samast-portion';
     const tenantLabel=el('label','Tenant / floor '),monthLabel=el('label','Rent month ');tenantLabel.append(tenant);monthLabel.append(month);fields.append(tenantLabel,monthLabel);
     auto.append(el('p','Bank received '+cash(receipt.amount)+'. Apply it to the rent due for the selected month and hold any excess as tenant advance.'),fields);
     if(receipt.canAutoAllocate){const label=el('label','Allocation method ');label.append(mode);editor.append(label);}
     const automatic=()=>mode.value==='automatic';
     function syncMode(){auto.hidden=auto.disabled=!automatic();manual.hidden=manual.disabled=automatic();submit.textContent=automatic()?'Allocate rent receipt':'Save links';}
     mode.addEventListener('change',syncMode);syncMode();
     editor.append(auto,manual,note,submit);
     editor.addEventListener('submit',event=>{
      event.preventDefault();
      const allocation=automatic()?{autoRent:{tenancyId:tenant.value,month:month.value}}:{parts:[...pieces.children].map(n=>n.read())};
      save(editor,{action:'manage_receipt',receiptId:receipt.id,...allocation,reason:note.value});
     });
     td.append(editor);
    });
    if(options.focusReceipt===receipt.id)open.click();
   }}search.addEventListener('input',draw);draw();
   if(options.receiptsOnly)return;
   const taxSummary=el('table'),taxHead=el('tr');for(const label of ['Tax month','GST liability','GST applied to month','Still payable'])taxHead.append(el('th',label));taxSummary.append(taxHead);for(const month of reportData?.months||[]){const row=el('tr');for(const value of [new Date(month.month+'-01T00:00:00Z').toLocaleDateString('en-GB',{month:'short',year:'numeric',timeZone:'UTC'}),cash(month.gstAccrued),cash(month.gstApplied),cash(month.gstLiability)])row.append(el('td',value));for(const td of [...row.children].slice(1)){const amount=el('button',td.textContent);amount.type='button';amount.className='drill';amount.addEventListener('click',()=>{gst.open=true;gst.scrollIntoView({block:'center'});});td.replaceChildren(amount);}taxSummary.append(row);}
   const gst=el('section');gst.id='samastExistingGstAllocations';gst.append(el('h4','Existing GST payments — assign month'),taxSummary);const gt=el('table'),gb=el('tbody');gt.append(gb);
   for(const p of data.gstPayments){const row=el('tr');row.append(el('td',p.id+' · paid '+p.date),el('td',cash(p.amount)));const cell=el('td'),form=el('form'),month=input('month','GST tax month',p.month),reason=input('text','GST allocation remark'),button=el('button','Assign month');form.className='samast-management-form';reason.placeholder='Challan / allocation remark';button.type='submit';form.append(month,reason,button);form.addEventListener('submit',event=>{event.preventDefault();save(form,{action:'tax_payment_month',sourceId:p.id,month:month.value,reason:reason.value});});cell.append(form);row.append(cell);gb.append(row);}gst.append(el('p','Payment date and GST paid remain unchanged. The selected tax month determines which month’s liability this payment settles.'),gt);const gstHost=document.getElementById('samastGstLedger');gstHost?.querySelector('#samastExistingGstAllocations')?.remove();(gstHost||host).prepend(gst);
  }catch(error){host.replaceChildren(el('p',error.message));}
 }
 window.SamastReceiptManagement={render};
})();
