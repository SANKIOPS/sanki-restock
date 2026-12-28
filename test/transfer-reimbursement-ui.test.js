'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
const html=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');
const code=html.slice(html.indexOf('    var transferReimburseRevision'),html.indexOf('    var replaceReimburseSourceExpense'));
const drain=()=>new Promise(resolve=>setImmediate(resolve));
const claims=[
  {expenseId:'EX-A',pending:100,recipient:'Arshpreet 1919',transfers:[
    {transferId:'TR-1',date:'2026-09-11',account:'Axis 3448',recipient:'Arshpreet 1919',amount:1000,available:70},
    {transferId:'TR-2',date:'2026-09-12',account:'Axis 3448',recipient:'Arshpreet 1919',amount:500,available:500}
  ]},
  {expenseId:'EX-B',pending:60,recipient:'Arshpreet 1919',transfers:[
    {transferId:'TR-2',date:'2026-09-12',account:'Axis 3448',recipient:'Arshpreet 1919',amount:500,available:500}
  ]}
];
function harness({delay=false,postResult={success:true,total:100}}={}){
  const nodes={},calls=[],pending=[];let refreshed=0,message='';
  const el=id=>nodes[id]||(nodes[id]={value:'',disabled:false,textContent:'',innerHTML:'',open:false,listeners:{},showModal(){this.open=true;},close(){this.open=false;},addEventListener(name,fn){this.listeners[name]=fn;}});
  const state={window:{},el,expensesById:{'EX-A':{vendor:'Test vendor'},'EX-B':{vendor:'Other vendor'}},
    esc:v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])),
    fmt:v=>'₹'+v,api(url,options){
      calls.push({url,options});
      if(options?.method==='POST')return Promise.resolve(postResult);
      if(delay)return new Promise(resolve=>pending.push(resolve));
      return Promise.resolve({success:true,expenses:url.includes('expenseIds=')?claims:[claims[0]]});
    },loadReimbursements(){refreshed++;},setMsg(value){message=value;}};
  vm.runInNewContext(code,state);
  return {...state,nodes,calls,pending,refreshed:()=>refreshed,message:()=>message};
}
function selectPayment(h,id){h.nodes.transferReimburseSelect.value=id;h.nodes.transferReimburseSelect.onchange();}
test('individual and batch link actions are present alongside ordinary reimbursement',()=>{
  assert.match(html,/openTransferReimburse\(.*Link existing payments/);
  assert.match(html,/id="linkReimburseSelected"/);
  assert.match(html,/id="transferReimburseAmount"/);
});
test('opening only reads candidates and shows remaining principal without selecting a payment',async()=>{
  const h=harness();
  h.window.openTransferReimburse('EX-A');
  await drain();
  assert.equal(h.calls.length,1);
  assert.match(h.calls[0].url,/EX-A\/reimbursement-transfers$/);
  assert.equal(h.calls[0].options,undefined);
  assert.equal(h.nodes.transferReimburseSelect.value,'');
  assert.match(h.nodes.transferReimburseSelect.innerHTML,/TR-1.*₹70 available/);
  assert.equal(h.nodes.transferReimburseSave.disabled,true);
});
test('a selection and a meaningful allocation reason are required before submitting',async()=>{
  const h=harness();
  h.window.openTransferReimburse('EX-A');
  await drain();
  h.nodes.transferReimburseSave.onclick();
  selectPayment(h,'TR-1');
  assert.equal(h.nodes.transferReimburseAmount.value,'70');
  h.nodes.transferReimburseReason.value='short';
  h.nodes.transferReimburseSave.onclick();
  assert.equal(h.calls.length,1);
  h.nodes.transferReimburseReason.value='Verified portion for this expense';
  h.nodes.transferReimburseAmount.value='71';
  h.nodes.transferReimburseSave.onclick();
  assert.equal(h.calls.length,1);
});
test('partial and full payments across selected claims are saved in one request',async()=>{
  const h=harness({postResult:{success:true,total:160}});
  h.window.openTransferReimburse(['EX-A','EX-B']);
  await drain();
  assert.match(h.calls[0].url,/transfer-options\?expenseIds=EX-A%2CEX-B/);
  selectPayment(h,'TR-1');
  h.nodes.transferReimburseAmount.value='50';
  h.nodes.transferReimburseAdd.onclick();
  selectPayment(h,'TR-2');
  assert.equal(h.nodes.transferReimburseAmount.value,'50');
  h.nodes.transferReimburseAdd.onclick();
  assert.equal(h.nodes.transferReimburseClaim.value,'EX-B');
  selectPayment(h,'TR-2');
  assert.equal(h.nodes.transferReimburseAmount.value,'60');
  h.nodes.transferReimburseReason.value='Confirmed the actual transfer allocations';
  h.nodes.transferReimburseSave.onclick();
  h.nodes.transferReimburseSave.onclick();
  await drain();
  assert.equal(h.calls.filter(x=>x.options?.method==='POST').length,1);
  const saved=h.calls.at(-1);
  assert.match(saved.url,/reimbursements\/link-existing-payments$/);
  const body=JSON.parse(saved.options.body);
  assert.deepEqual(body.allocations,[
    {expenseId:'EX-A',transferId:'TR-1',amount:50},
    {expenseId:'EX-A',transferId:'TR-2',amount:50},
    {expenseId:'EX-B',transferId:'TR-2',amount:60}
  ]);
  assert.match(body.requestId,/^RLA-/);
  assert.equal(h.refreshed(),1);
  assert.equal(h.nodes.transferReimburseDlg.open,false);
  assert.match(h.message(),/₹160 applied/);
});
test('stale candidate results cannot replace a newer expense form',async()=>{
  const h=harness({delay:true});
  h.window.openTransferReimburse('EX-A');
  h.window.openTransferReimburse('EX-B');
  h.pending[0]({success:true,expenses:[claims[0]]});
  await drain();
  assert.doesNotMatch(h.nodes.transferReimburseSelect.innerHTML,/TR-1/);
  h.pending[1]({success:true,expenses:[{...claims[1],transfers:[]}]});
  await drain();
  assert.equal(h.nodes.transferReimburseSave.disabled,true);
  assert.match(h.nodes.transferReimburseMsg.textContent,/No unused verified transfer to Arshpreet 1919/);
});
test('rejected allocation stays open for correction',async()=>{
  const h=harness({postResult:{success:false,error:'Transfer has already been allocated.'}});
  h.window.openTransferReimburse('EX-A');
  await drain();
  selectPayment(h,'TR-1');
  h.nodes.transferReimburseReason.value='Confirmed against actual transfer';
  h.nodes.transferReimburseSave.onclick();
  await drain();
  assert.equal(h.refreshed(),0);
  assert.equal(h.nodes.transferReimburseDlg.open,true);
  assert.match(h.nodes.transferReimburseMsg.textContent,/already been allocated/);
  assert.equal(h.nodes.transferReimburseSave.disabled,false);
});
