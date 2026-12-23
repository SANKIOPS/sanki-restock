'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm'),path=require('node:path');
const html=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');
const code=html.slice(html.indexOf("var replaceReimburseSourceExpense=''"),html.indexOf('window.openHistoricalReimbursement='));
const drain=()=>new Promise(resolve=>setImmediate(resolve));
function harness(){
  const nodes={},calls=[],uploads=[];let refreshes=0,message='';
  const el=id=>nodes[id]||(nodes[id]={value:'',files:[],disabled:false,textContent:'',innerHTML:'',open:false,listeners:{},showModal(){this.open=true;},close(){this.open=false;},addEventListener(name,callback){this.listeners[name]=callback;}});
  const options={success:true,payment:{id:'REIM-001',amount:1000,date:'2026-08-10',account:'ICICI Bank 0992'},claimant:{nature:'SANKI',cashAccount:'Arshpreet Cash',bankAccount:'Arshpreet 1919'},cashSources:['Gagan Personal Cash'],returnNatures:['PERSONAL'],remaining:1000,replaced:0};
  const state={window:{},el,cfg:{isOwner:true},today:()=> '2026-08-13',opts:(items)=>items.map(item=>'<option value="'+item+'">'+item+'</option>').join(''),esc:value=>String(value??''),fmt:value=>'₹'+value,api(url,request){calls.push({url,request});return Promise.resolve(request&&request.method==='POST'?{success:true,replacement:{id:'RSR-00001'}}:options);},uploadFiles(files,nature){uploads.push({files,nature});return Promise.resolve(['/proof/'+nature+'.jpg']);},loadReimbursements(){refreshes++;},setMsg(value){message=value;}};
  vm.runInNewContext(code,state);return{state,nodes,calls,uploads,refreshes:()=>refreshes,message:()=>message};
}

test('the reimbursements page exposes an Owner source-replacement action and complete audit form',()=>{
  assert.match(html,/Replace payment source/);assert.match(html,/id="replaceReimburseSourceDlg"/);assert.match(html,/replacement cash handed to the claimant, cash deposited into the claimant bank, then the earlier bank reimbursement returned/i);assert.match(html,/Cash handover proof — required/);assert.match(html,/Cash deposit proof — required/);assert.match(html,/Bank return proof — required/);
});

test('opening reads the exact reimbursement path without saving any movement',async()=>{
  const h=harness();h.state.window.openReimbursementSourceReplacement('EX-1','REIM-001');await drain();assert.equal(h.calls.length,1);assert.match(h.calls[0].url,/EX-1\/reimbursements\/REIM-001\/source-replacement-options$/);assert.equal(h.calls[0].request,undefined);assert.equal(h.nodes.replaceReimburseSourceAmount.value,1000);assert.match(h.nodes.replaceReimburseSourceSummary.innerHTML,/Arshpreet Cash/);assert.equal(h.nodes.replaceReimburseSourceSave.disabled,false);
});

test('three proofs and a meaningful reason are required before posting',async()=>{
  const h=harness();h.state.window.openReimbursementSourceReplacement('EX-1','REIM-001');await drain();h.nodes.replaceReimburseSourceReason.value='short';h.nodes.replaceReimburseSourceSave.onclick();assert.equal(h.calls.length,1);assert.equal(h.uploads.length,0);h.nodes.replaceReimburseSourceReason.value='Replace reimbursement with owner cash';h.nodes.replaceReimburseSourceSave.onclick();assert.equal(h.calls.length,1);assert.match(h.nodes.replaceReimburseSourceMsg.textContent,/Attach proof/);
});

test('confirmation uploads each stage and creates one idempotent linked request',async()=>{
  const h=harness();h.state.window.openReimbursementSourceReplacement('EX-1','REIM-001');await drain();h.nodes.replaceReimburseSourceReason.value='Replace reimbursement with owner cash';h.nodes.replaceReimburseSourceHandoverProof.files=[{name:'handover'}];h.nodes.replaceReimburseSourceDepositProof.files=[{name:'deposit'}];h.nodes.replaceReimburseSourceReturnProof.files=[{name:'return'}];h.nodes.replaceReimburseSourceSave.onclick();await drain();await drain();assert.deepEqual(h.uploads.map(item=>item.nature),['PERSONAL','SANKI','PERSONAL']);const posts=h.calls.filter(item=>item.request&&item.request.method==='POST');assert.equal(posts.length,1);assert.match(posts[0].url,/EX-1\/reimbursements\/REIM-001\/replace-source$/);const body=JSON.parse(posts[0].request.body);assert.match(body.requestId,/^RSR-REQ-/);assert.equal(body.cashSource,'Gagan Personal Cash');assert.equal(body.returnNature,'PERSONAL');assert.deepEqual(body.handoverProofs,['/proof/PERSONAL.jpg']);assert.deepEqual(body.depositProofs,['/proof/SANKI.jpg']);assert.deepEqual(body.returnProofs,['/proof/PERSONAL.jpg']);assert.equal(h.refreshes(),1);assert.match(h.message(),/P&L unchanged/);
});
