(function(root,factory){
  'use strict';
  var api=factory();
  if(typeof module==='object'&&module.exports)module.exports=api;
  else root.SankiManageAccountLedgers=api;
})(typeof window!=='undefined'?window:this,function(){
  'use strict';
  function esc(value){return String(value==null?'':value).replace(/[&<>"']/g,function(c){return{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
  function formatWhen(value){
    var raw=String(value||'').trim(),date=raw&&new Date(raw);
    if(!raw||!date||Number.isNaN(date.getTime()))return 'Date not recorded';
    try{return new Intl.DateTimeFormat('en-IN',{day:'numeric',month:'short',year:'numeric',hour:'numeric',minute:'2-digit',hour12:true,timeZone:'Asia/Kolkata'}).format(date);}
    catch(error){return raw;}
  }
  function create(doc,win,config,request,onBusy){
    var state={rows:[],types:[],editing:'',busy:false,bound:false};
    function el(id){return doc.getElementById(id);}
    function message(text,bad){el('accountLedgerMessage').textContent=text||'';el('accountLedgerMessage').className='message '+(bad?'error':'success');}
    function setBusy(value){state.busy=value;onBusy(value);['showAccountLedgerAdd','refreshAccountLedgers','saveAccountLedger','cancelAccountLedger'].forEach(function(id){el(id).disabled=value;});}
    function call(url,body){return request(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body||{})});}
    function option(value,label,selected){return'<option value="'+esc(value)+'"'+(value===selected?' selected':'')+'>'+esc(label)+'</option>';}
    function render(){
      el('accountLedgerTable').innerHTML=state.rows.map(function(row){
        var status=row.active?'Active':'Archived',history=row.usageCount?row.usageCount+' linked record'+(row.usageCount===1?'':'s'):'No linked records';
        var action=row.managed?'<button type="button" class="compact" data-edit-ledger="'+esc(row.id)+'">Edit</button> <button type="button" class="compact" data-toggle-ledger="'+esc(row.id)+'"'+(!row.active||row.canArchive?'':' disabled')+'>'+(row.active?'Archive':'Restore')+'</button>':'<span class="tag">Built-in · protected</span>';
        var origin=row.managed?'<b>Created '+esc(formatWhen(row.createdAt))+'</b><div class="hint">By '+esc(row.createdBy||'Unknown user')+'</div>':'<b>System ledger added '+esc(formatWhen(row.createdAt))+'</b><div class="hint">Setup record: '+esc(row.createdBy||'System')+'</div>';
        return'<tr><td><b>'+esc(row.name)+'</b>'+(row.note?'<div class="hint">'+esc(row.note)+'</div>':'')+'</td><td>'+esc(config.entityNames?.[row.nature]||(row.nature==='PERSONAL'?'Gagan Sir Personal':row.nature))+'</td><td>'+esc(row.typeLabel||row.type)+'</td><td>'+origin+'</td><td>'+esc(row.teamAccess?'Accounting team':'Owner only')+'</td><td><b>'+esc(status)+'</b><div class="hint">'+esc(history)+(row.unfinishedReconciliation?' · reconciliation pending':'')+'</div></td><td>'+action+'</td></tr>';
      }).join('')||'<tr><td colspan="7">No account ledgers are available.</td></tr>';
    }
    function form(row){
      state.editing=row&&row.id||'';el('accountLedgerForm').hidden=false;el('accountLedgerFormTitle').textContent=row?'Edit '+row.name:'Create account ledger';
      el('accountLedgerNature').innerHTML=(config.approvalNatures||config.natures||[]).map(function(nature){return option(nature,config.entityNames?.[nature]||(nature==='PERSONAL'?'Gagan Sir Personal':nature),row&&row.nature);}).join('');
      el('accountLedgerType').innerHTML=state.types.map(function(type){return option(type.value,type.label,row&&row.type);}).join('');
      el('accountLedgerName').value=row&&row.name||'';el('accountLedgerNote').value=row&&row.note||'';el('accountLedgerTeamAccess').value=row&&row.teamAccess===false?'owner':'team';
      var protectedIdentity=!!(row&&row.usageCount);['accountLedgerName','accountLedgerNature','accountLedgerType'].forEach(function(id){el(id).disabled=protectedIdentity;});
      el('accountLedgerProtectionNote').textContent=protectedIdentity?'This ledger has linked accounting history. Its name, entity and type are protected; its note, access and active status remain editable.':'Choose the entity and type carefully. They become protected after the first linked accounting entry.';
      el('accountLedgerName').focus();
    }
    function close(force){if(state.busy&&!force)return;state.editing='';el('accountLedgerForm').hidden=true;['accountLedgerName','accountLedgerNature','accountLedgerType'].forEach(function(id){el(id).disabled=false;});}
    function accept(data){state.rows=Array.isArray(data.ledgers)?data.ledgers:state.rows;state.types=Array.isArray(data.types)?data.types:state.types;render();}
    function load(){
      if(state.busy)return Promise.resolve(false);setBusy(true);message('Loading ledgers…');
      return request('/api/expenses/account-ledgers').then(function(data){accept(data);message('');return true;}).catch(function(error){message(error.message,true);return false;}).finally(function(){setBusy(false);});
    }
    function save(){
      if(state.busy)return Promise.resolve(false);var name=el('accountLedgerName').value.trim(),nature=el('accountLedgerNature').value,type=el('accountLedgerType').value;
      if(!name||!nature||!type){message('Enter a ledger name, entity and type.',true);return Promise.resolve(false);}
      var editing=!!state.editing,body={name:name,nature:nature,type:type,teamAccess:el('accountLedgerTeamAccess').value==='team',note:el('accountLedgerNote').value.trim()},url=editing?'/api/expenses/account-ledgers/'+encodeURIComponent(state.editing)+'/update':'/api/expenses/account-ledgers';
      setBusy(true);message('Saving ledger…');return call(url,body).then(function(data){accept(data);close(true);message(editing?'Ledger updated.':'Ledger created. It is now available in the selected entity.');return true;}).catch(function(error){message(error.message,true);return false;}).finally(function(){setBusy(false);});
    }
    function toggle(id){
      var row=state.rows.find(function(item){return item.id===id;});if(!row||state.busy)return Promise.resolve(false);var restore=!row.active;
      if(!restore&&win.confirm&&!win.confirm('Archive '+row.name+'? It will disappear from new transaction selections, but all history will remain.'))return Promise.resolve(false);
      setBusy(true);message(restore?'Restoring ledger…':'Archiving ledger…');return call('/api/expenses/account-ledgers/'+encodeURIComponent(id)+'/archive',{active:restore}).then(function(data){accept(data);message(restore?'Ledger restored.':'Ledger archived. Historical entries remain unchanged.');return true;}).catch(function(error){message(error.message,true);return false;}).finally(function(){setBusy(false);});
    }
    function bind(){if(state.bound)return;state.bound=true;el('showAccountLedgerAdd').onclick=function(){if(!state.busy)form(null);};el('refreshAccountLedgers').onclick=load;el('saveAccountLedger').onclick=save;el('cancelAccountLedger').onclick=close;el('accountLedgerTable').addEventListener('click',function(event){var edit=event.target.closest('[data-edit-ledger]'),toggleButton=event.target.closest('[data-toggle-ledger]');if(edit){var row=state.rows.find(function(item){return item.id===edit.dataset.editLedger;});if(row)form(row);}else if(toggleButton&&!toggleButton.disabled)toggle(toggleButton.dataset.toggleLedger);});}
    function init(){bind();return load();}
    return{init:init,load:load,save:save,toggle:toggle,form:form,close:close,state:state};
  }
  return{create:create,esc:esc,formatWhen:formatWhen};
});
