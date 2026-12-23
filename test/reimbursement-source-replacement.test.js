'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const temp=fs.mkdtempSync(path.join(os.tmpdir(),'sanki-reimbursement-source-'));
process.env.DATA_PATH=path.join(temp,'data.json');
const file=path.join(temp,'expenses.json');
fs.writeFileSync(file,JSON.stringify({expenses:{}}));
const {router,appBankMovements}=require('../modules/expenses');
test.after(()=>fs.rmSync(temp,{recursive:true,force:true}));

const expenseId='EX-SOURCE',paymentId='REIM-001',originalAccount='ICICI Bank 0992',claimantBank='Arshpreet 1919',claimantCash='Arshpreet Cash',cashSource='Gagan Personal Cash';
const route='/api/expenses/:id/reimbursements/:paymentId/replace-source';
function fixture(){
  const expense={id:expenseId,nature:'SANKI',date:'2026-08-09',amount:1000,particulars:'Business purchase paid by Arshpreet',vendor:'Test vendor',status:'paid',approvedAt:'2026-08-09T10:00:00Z',paidAlready:true,paidAmount:1000,personalPaidAmount:1000,claimant:'arshpreet',reimbursementStatus:'reimbursed',reimbursementAmount:1000,payments:[{id:'PAY-001',amount:1000,date:'2026-08-09',account:claimantBank,personalFunds:true,proof:'/proof/expense.jpg'}],reimbursementPayments:[{id:paymentId,amount:1000,date:'2026-08-10',account:originalAccount,accountNatures:['PERSONAL'],paymentType:'UPI',proof:'/proof/reimbursement.jpg',proofs:['/proof/reimbursement.jpg'],paidBy:'owner',paidAt:'2026-08-10T12:00:00Z'}]};
  return{expenses:{[expenseId]:expense},transfers:[],transferSeq:0,reimbursementSourceReplacements:[],reimbursementSourceReplacementSeq:0,openingBalances:{[originalAccount]:5000,[claimantBank]:2000,[claimantCash]:0,[cashSource]:10000},adjustments:[],receipts:[],receivables:{},vendorAdvances:[],bankStatements:{},bankReconciliationDrafts:{},bankDateOverrides:{},oneTimeMigrations:{},auditLog:[]};
}
function reset(data=fixture()){fs.writeFileSync(file,JSON.stringify(data));}
function read(){return JSON.parse(fs.readFileSync(file,'utf8'));}
function invoke(url,{method='GET',role='owner',body={},params={},query={}}={}){
  const layer=router.stack.find(item=>item.route&&item.route.path===url&&item.route.methods[method.toLowerCase()]);assert.ok(layer,url);let status=200,result;
  layer.route.stack[0].handle({method,body,params:{id:expenseId,paymentId,...params},query,headers:{},get(){return'';},user:{username:role==='owner'?'gaganlambasanki':'prashant',role,roles:[role]}},{status(code){status=code;return this;},json(value){result=value;return this;}},()=>{throw Error('Unexpected next');});
  return{status,body:result};
}
function body(overrides={}){return{requestId:'RSR-REQUEST-1',amount:1000,cashSource,returnNature:'PERSONAL',handoverDate:'2026-08-11',depositDate:'2026-08-12',returnDate:'2026-08-13',handoverProofs:['/proof/handover.jpg'],depositProofs:['/proof/deposit.jpg'],returnProofs:['/proof/return.jpg'],reason:'Replace the earlier bank reimbursement with owner cash',...overrides};}
function movementNet(store,account,nature){return appBankMovements(store,account,nature).reduce((sum,row)=>sum+Number(row.credit||0)-Number(row.debit||0),0);}

test('options disclose the exact replacement path and remaining amount',()=>{
  reset();const result=invoke('/api/expenses/:id/reimbursements/:paymentId/source-replacement-options');assert.equal(result.status,200,JSON.stringify(result.body));assert.equal(result.body.remaining,1000);assert.equal(result.body.claimant.cashAccount,claimantCash);assert.equal(result.body.claimant.bankAccount,claimantBank);assert.ok(result.body.cashSources.includes(cashSource));assert.deepEqual(result.body.returnNatures,['PERSONAL']);
});

test('one audited action creates the three balance transfers without changing the expense or P&L fields',()=>{
  reset();const dashboardBefore=invoke('/api/expenses/spending-dashboard',{query:{nature:'SANKI',from:'2026-08-01',to:'2026-08-31'}}).body,before=read().expenses[expenseId],result=invoke(route,{method:'POST',body:body()});assert.equal(result.status,200,JSON.stringify(result.body));assert.equal(result.body.expenseUnchanged,true);assert.equal(result.body.profitAndLossUnchanged,true);
  const store=read(),expense=store.expenses[expenseId],record=store.reimbursementSourceReplacements[0];assert.equal(store.transfers.length,3);assert.deepEqual(store.transfers.map(item=>item.reimbursementSourceReplacementStage),['cash_handover','cash_deposit','bank_return']);assert.equal(record.status,'complete');assert.deepEqual(Object.values(record.transferIds),store.transfers.map(item=>item.id));
  for(const key of ['amount','paidAmount','personalPaidAmount','reimbursementAmount','reimbursementStatus','status','particulars','vendor'])assert.deepEqual(expense[key],before[key],key);
  assert.equal(expense.payments.length,1);assert.equal(expense.payments[0].id,before.payments[0].id);assert.equal(expense.payments[0].amount,before.payments[0].amount);assert.equal(expense.payments[0].account,before.payments[0].account);assert.equal(expense.reimbursementPayments.length,1);assert.equal(expense.reimbursementPayments[0].amount,1000);assert.equal(expense.reimbursementPayments[0].account,originalAccount);assert.deepEqual(expense.reimbursementPayments[0].sourceReplacementIds,[record.id]);
  assert.equal(movementNet(store,cashSource,'PERSONAL'),-1000);assert.equal(movementNet(store,claimantCash,'SANKI'),0);assert.equal(movementNet(store,originalAccount,'PERSONAL'),0);assert.equal(movementNet(store,claimantBank,'SANKI'),0);
  const dashboardAfter=invoke('/api/expenses/spending-dashboard',{query:{nature:'SANKI',from:'2026-08-01',to:'2026-08-31'}}).body;assert.equal(dashboardAfter.totalPaid,dashboardBefore.totalPaid);assert.equal(dashboardAfter.count,dashboardBefore.count);assert.deepEqual(dashboardAfter.payments.map(item=>item.reference),dashboardBefore.payments.map(item=>item.reference));
  assert.equal(store.auditLog.filter(item=>item.action==='REIMBURSEMENT_PAYMENT_SOURCE_REPLACED').length,1);
});

test('the request reference makes retries idempotent and partial replacements cannot exceed the remainder',()=>{
  reset();assert.equal(invoke(route,{method:'POST',body:body({amount:400})}).status,200);const retry=invoke(route,{method:'POST',body:body({amount:400})});assert.equal(retry.status,200);assert.equal(retry.body.already,true);assert.equal(read().transfers.length,3);
  assert.equal(invoke(route,{method:'POST',body:body({amount:401})}).status,409);assert.equal(read().transfers.length,3);
  const options=invoke('/api/expenses/:id/reimbursements/:paymentId/source-replacement-options');assert.equal(options.body.remaining,600);assert.equal(invoke(route,{method:'POST',body:body({requestId:'RSR-REQUEST-2',amount:601})}).status,400);assert.equal(invoke(route,{method:'POST',body:body({requestId:'RSR-REQUEST-2',amount:600})}).status,200);assert.equal(read().transfers.length,6);
});

test('proofs, ordered completed dates, reason, active payment and Owner authority are mandatory',()=>{
  reset();assert.equal(invoke(route,{method:'POST',role:'admin',body:body()}).status,403);assert.equal(invoke(route,{method:'POST',body:body({handoverProofs:[]})}).status,400);assert.equal(invoke(route,{method:'POST',body:body({depositDate:'2026-08-10'})}).status,400);assert.equal(invoke(route,{method:'POST',body:body({reason:'short'})}).status,400);assert.equal(read().transfers.length,0);
  const data=fixture();data.expenses[expenseId].reimbursementPayments[0].settledByTransferId='TR-OLD';reset(data);assert.equal(invoke(route,{method:'POST',body:body()}).status,409);assert.equal(read().transfers.length,0);
});

test('linked movements and the original reimbursement cannot be edited, deleted or undone independently',()=>{
  reset();invoke(route,{method:'POST',body:body()});const transferId=read().transfers[0].id;
  assert.equal(invoke('/api/expenses/ledger-entry',{method:'PATCH',body:{id:transferId,kind:'transfer',amount:900,date:'2026-08-11',reason:'Independent edit attempt',note:'Edited transfer',nature:'PERSONAL',account:cashSource}}).status,409);
  assert.equal(invoke('/api/expenses/transfers/:id/delete',{method:'POST',params:{id:transferId},body:{reason:'Independent deletion attempt'}}).status,409);
  assert.equal(invoke('/api/expenses/:id/reimbursements/:paymentId/undo',{method:'POST',body:{reason:'Independent reimbursement undo'}}).status,409);
  const store=read();assert.equal(store.transfers.length,3);assert.equal(store.expenses[expenseId].reimbursementPayments.length,1);
});
