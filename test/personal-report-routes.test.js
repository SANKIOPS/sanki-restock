'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),os=require('node:os'),path=require('node:path');
const dir=fs.mkdtempSync(path.join(os.tmpdir(),'personal-report-routes-'));process.env.DATA_PATH=path.join(dir,'data.json');
const file=path.join(dir,'expenses.json');fs.writeFileSync(file,'{}');
const {router}=require('../modules/expenses');
const owner={role:'owner',roles:['owner'],username:'owner',permissions:{}},admin={role:'admin',roles:['admin'],username:'admin',permissions:{personalAccounting:true}};
function invoke(method,route,{query={},body={},user=owner}={}){return new Promise((resolve,reject)=>{let status=200;const req={method,path:route,url:route,originalUrl:route,baseUrl:'',query,body,headers:{'content-type':'application/json'},get:()=>'',user,params:{}};const res={statusCode:200,headersSent:false,status(n){status=n;return this;},set(){return this;},setHeader(){},getHeader(){},removeHeader(){},json(value){resolve({status,body:value});return this;},end(){resolve({status});}};router.handle(req,res,error=>error?reject(error):resolve({status:404}));});}
test.before(async()=>{await invoke('GET','/api/expenses/config');for(const [name,value] of Object.entries({'orders.json':{orders:{}},'procurement.json':{pos:{}},'salary.json':{employees:{},salaryPayments:[]},'salary-samast.json':{employees:{},salaryPayments:[]}}))fs.writeFileSync(path.join(dir,name),JSON.stringify(value));const s=JSON.parse(fs.readFileSync(file));s.expenses={'EX-PERSONAL':{id:'EX-PERSONAL',date:'2026-10-17',nature:'PERSONAL',status:'paid',approvedAt:'2026-10-17',amount:50000,ledger:'Food',particulars:'Personal meal',payments:[{id:'PAY-001',date:'2026-10-17',amount:50000,account:'ICICI Bank 0993'}]}};s.receipts=[{id:'REC-LOAN',date:'2026-10-15',nature:'PERSONAL',account:'ICICI Bank 0993',amount:100000,source:'Synthetic lender',receiptType:'loan_received',loanTerms:{borrowerNature:'SANKI'}}];s.loanRepayments=[];s.transfers=[{id:'TR-BUSINESS',date:'2026-10-15',fromNature:'PERSONAL',toNature:'SANKI',fromAccount:'ICICI Bank 0993',toAccount:'Axis Bank 3448',classification:'owner_contribution',amount:40000,note:'Loan funds sent to SANKI'},{id:'TR-IN',date:'2026-10-16',fromNature:'SANKI',toNature:'PERSONAL',fromAccount:'Axis Bank 3448',toAccount:'ICICI Bank 0993',classification:'owner_withdrawal',amount:10000,note:'Synthetic transfer'}];fs.writeFileSync(file,JSON.stringify(s));});
test.after(()=>fs.rmSync(dir,{recursive:true,force:true}));

test('personal report settings are owner-only and never edit financial movements',async()=>{
 const original=JSON.parse(fs.readFileSync(file)),financial={expense:{amount:original.expenses['EX-PERSONAL'].amount,date:original.expenses['EX-PERSONAL'].date,paymentAmount:original.expenses['EX-PERSONAL'].payments[0].amount,paymentDate:original.expenses['EX-PERSONAL'].payments[0].date,account:original.expenses['EX-PERSONAL'].payments[0].account},loan:{amount:original.receipts[0].amount,date:original.receipts[0].date,account:original.receipts[0].account,nature:original.receipts[0].nature},transfers:original.transfers};
 assert.equal((await invoke('POST','/api/expenses/personal-report/budget',{body:{month:'2026-10',category:'Food',amount:25000},user:admin})).status,403);
 assert.equal((await invoke('POST','/api/expenses/personal-report/budget',{body:{month:'2026-10',category:'Food',amount:25000}})).status,200);
 assert.equal((await invoke('POST','/api/expenses/personal-report/source',{body:{movementId:'EX-PERSONAL/PAY-001',source:'SANKI',reason:'Owner confirmed'}})).status,404,'a verbal source choice cannot change accounting totals');
 assert.equal((await invoke('POST','/api/expenses/personal-report/loan-owner',{body:{loanId:'REC-LOAN',owner:'SANKI',reason:'Business loan'}})).status,404,'a Personal-report override cannot replace the borrower stored on the loan');
 assert.equal((await invoke('POST','/api/expenses/personal-report/loan-allocation',{body:{loanId:'REC-LOAN',businessUse:40000,personalUse:60000,reason:'Owner confirmed split'}})).status,404,'manual loan split route was removed');
 assert.equal((await invoke('POST','/api/expenses/personal-report/transfer-treatment',{body:{transferId:'TR-IN',treatment:'temporary_due_to_business',reason:'Temporary business money'}})).status,200);
 const saved=JSON.parse(fs.readFileSync(file));assert.equal(saved.personalReporting.budgets['2026-10'].Food,25000);assert.equal(saved.personalReporting.movementSources?.['EX-PERSONAL/PAY-001'],undefined);assert.equal(saved.personalReporting.loanOwners?.['REC-LOAN'],undefined);assert.equal(saved.personalReporting.loanAllocations?.['REC-LOAN'],undefined);assert.equal(saved.personalReporting.transferTreatments['TR-IN'].treatment,'temporary_due_to_business');
 assert.deepEqual({expense:{amount:saved.expenses['EX-PERSONAL'].amount,date:saved.expenses['EX-PERSONAL'].date,paymentAmount:saved.expenses['EX-PERSONAL'].payments[0].amount,paymentDate:saved.expenses['EX-PERSONAL'].payments[0].date,account:saved.expenses['EX-PERSONAL'].payments[0].account},loan:{amount:saved.receipts[0].amount,date:saved.receipts[0].date,account:saved.receipts[0].account,nature:saved.receipts[0].nature},transfers:saved.transfers},financial);
});

test('compact PERSONAL response exposes the simple personal workbook',async()=>{
 const response=await invoke('GET','/api/expenses/compact-report',{query:{entity:'PERSONAL',from:'2026-10-01',to:'2026-10-31'}});assert.equal(response.status,200,JSON.stringify(response.body));
 assert.equal(response.body.personal.spending.total,50000);assert.equal(response.body.personal.moneyTaken.receivedTotal,10000);assert.equal(response.body.personal.moneyTaken.permanentTotal,0);assert.equal(response.body.personal.moneyTaken.personalUseBySource.SANKI,undefined,'a Personal-bank expense is not relabelled as SANKI from an old verbal setting');assert.equal(response.body.personal.spending.budgets[0].budget,25000);assert.equal(response.body.personal.review.rows.length,0);
 assert.equal(response.body.personal.loanUsage[0].businessUse,40000);assert.equal(response.body.personal.loanUsage[0].verifiedPersonalUse,0);assert.equal(response.body.personal.loanUsage[0].unallocatedPrincipal,60000);assert.equal(response.body.personal.loanPools[0].calculationProven,false);assert.equal(response.body.personal.settlements.youOweBusinessTotal,10000);assert.equal(response.body.personal.review.loanRows.length,1);
 assert.match(response.body.personal.basis,/counted once/i);
});

test('compact PERSONAL mid-month view retains full month-to-date budget use',async()=>{
 const response=await invoke('GET','/api/expenses/compact-report',{query:{entity:'PERSONAL',from:'2026-10-18',to:'2026-10-31'}});assert.equal(response.status,200,JSON.stringify(response.body));
 assert.equal(response.body.personal.spending.total,0,'selected-period spending stays selected-period only');
 const food=response.body.personal.spending.budgets.find(row=>row.category==='Food');assert.equal(food.actual,50000,'monthly budget use includes the earlier October expense');assert.equal(food.periodActual,0);assert.equal(response.body.personal.spending.budgetFrom,'2026-10-01');
});

test('Reports transfer register spans allowed books and checks both account permissions', async t => {
 const original=fs.readFileSync(file,'utf8');
 t.after(()=>fs.writeFileSync(file,original));
 const store=JSON.parse(original);
 store.accountLedgers={
  private:{id:'private',nature:'SANKI',type:'cash',name:'Restricted Test Cash',active:true,teamAccess:false}
 };
 store.bankReconciliationDrafts={DRAFT:{id:'DRAFT'}};
 const movement=(id,fromNature,fromAccount,toNature,toAccount,extra={})=>({
  id,date:'2026-10-15',amount:100,fromNature,fromAccount,toNature,toAccount,classification:'internal_transfer',note:id,...extra
 });
 store.transfers=[
  movement('TR-BUSINESS','SAMAST','IndusInd Bank 7883','SANKI','Axis Bank 3448',{balanceSheetOnly:true}),
  movement('TR-PERSONAL','PERSONAL','IndusInd Bank 7883','SANKI','Axis Bank 3448'),
  movement('TR-PRIVATE','SANKI','Axis Bank 3448','SANKI','Restricted Test Cash'),
  movement('TR-NAMITA','SANKI','Axis Bank 3448','PERSONAL','Namita 5464'),
  movement('TR-PENDING','SANKI','Axis Bank 3448','SAMAST','IndusInd Bank 7883',{bankReconciliationDraft:'DRAFT'}),
  movement('TR-FUTURE','SANKI','Axis Bank 3448','SAMAST','IndusInd Bank 7883',{date:'2026-11-01'})
 ];
 const before=JSON.stringify(store);
 fs.writeFileSync(file,before);
 const query={entity:'SANKI',from:'2026-10-01',to:'2026-10-31'},route='/api/expenses/compact-report';
 const all=await invoke('GET',route,{query});
 assert.equal(all.status,200,JSON.stringify(all.body));
 const register=all.body.transferRegister;
 assert.deepEqual(register.rows.map(row=>row.id),['TR-BUSINESS','TR-PERSONAL','TR-PRIVATE','TR-NAMITA']);
 assert.equal(register.rows[0].fromKey,register.rows[1].fromKey);
 assert.equal(register.accounts.filter(account=>account.account==='IndusInd Bank 7883').length,1);
 assert.equal(register.rows[0].toKey,register.rows[1].toKey);
 const business=await invoke('GET',route,{query,user:{...admin,permissions:{}}});
 assert.equal(business.status,200,JSON.stringify(business.body));
 assert.deepEqual(business.body.transferRegister.rows.map(row=>row.id),['TR-BUSINESS']);
 assert.equal(business.body.transferRegister.accounts.some(a=>['Restricted Test Cash','Namita 5464'].includes(a.account)),false);
 const prashant=await invoke('GET',route,{query,user:{...admin,username:'prashant'}});
 assert.equal(prashant.status,200);
 assert.deepEqual(prashant.body.transferRegister.rows.map(row=>row.id),['TR-BUSINESS','TR-PERSONAL','TR-NAMITA']);
 assert.equal(fs.readFileSync(file,'utf8'),before);
});

test('All entities sums the same paid expense rows and keeps a single accessible transfer register', async t=>{
 const original=fs.readFileSync(file,'utf8');
 t.after(()=>fs.writeFileSync(file,original));
 const store=JSON.parse(original);
 const day='2026-10-15';
 const expense=(id,nature,amount,account,extra={})=>({
  id,nature,amount,account,status:'paid',date:day,ledger:'Food',categoryGroup:'Food & Refreshments',
  payments:[{id:'PAY-1',date:day,amount,account}],...extra
 });
 store.expenses={
  'EX-SANKI':expense('EX-SANKI','SANKI',100,'Axis Bank 3448'),
  'EX-VARDHAN':expense('EX-VARDHAN','SAMAST',200,'ICICI Bank 0992',{sourceReportingUnit:'SEWAK_PARK_HOTEL',reportingTreatment:'vardhan_expense_using_hotel_money'}),
  'EX-PERSONAL':expense('EX-PERSONAL','PERSONAL',300,'ICICI Bank 0993'),
  'EX-HOTEL':expense('EX-HOTEL','PERSONAL',400,'ICICI Bank 0992',{reportingUnit:'SEWAK_PARK_HOTEL'}),
  'EX-OTHER-DATE':expense('EX-OTHER-DATE','SANKI',500,'Axis Bank 3448',{date:'2026-11-01',payments:[{id:'PAY-1',date:'2026-11-01',amount:500,account:'Axis Bank 3448'}]}),
  'EX-UNPAID':expense('EX-UNPAID','SANKI',600,'Axis Bank 3448',{status:'approved',payments:[]}),
  'EX-GST':expense('EX-GST','SAMAST',700,'IndusInd Bank 7883',{ledger:'GST Payment',gstAllocations:[{kind:'liability',amount:675,month:'2026-10'},{kind:'late_fee',amount:15},{kind:'interest',amount:10}]})
 };
 store.transfers=[{id:'TR-ALL',date:day,fromNature:'SANKI',toNature:'SAMAST',fromAccount:'Axis Bank 3448',toAccount:'IndusInd Bank 7883',amount:900}];
 store.bankReconciliationDrafts={};
 const before=JSON.stringify(store);
 fs.writeFileSync(file,before);
 const route='/api/expenses/compact-report',period={from:day,to:day};
 const read=(query,user)=>invoke('GET',route,{query:{...period,...query},user});
 const all=await read({entity:'ALL'});
 assert.equal(all.status,200,JSON.stringify(all.body));
 assert.deepEqual(all.body.expenseScopes,['SANKI','SAMAST','PERSONAL','SEWAK_PARK_HOTEL']);
 const amount=rows=>rows.reduce((sum,row)=>sum+row.amount,0);
 assert.equal(amount(all.body.expenseRows),1025);
 assert.deepEqual(all.body.transferRegister.rows.map(row=>row.id),['TR-ALL']);
 const scopes=[['SANKI',{},100],['SAMAST',{},225],['PERSONAL',{},300],['SEWAK_PARK_HOTEL',{unit:'SEWAK_PARK_HOTEL'},400]];
 for(const [scope,unit,expected] of scopes){
  const entity=scope==='SEWAK_PARK_HOTEL'?'PERSONAL':scope;
  const result=await read({entity,...unit});
  assert.equal(result.status,200,JSON.stringify(result.body));
  const combinedRows=all.body.expenseRows.filter(row=>row.expenseEntity===scope);
  assert.deepEqual(combinedRows.map(row=>row.id).sort(),result.body.expenseRows.map(row=>row.id).sort());
  assert.equal(amount(combinedRows),expected);
 }
 const business=await read({entity:'ALL'},{...admin,permissions:{}});
 assert.equal(business.status,200);
 assert.deepEqual(business.body.expenseScopes,['SANKI','SAMAST']);
 assert.ok(business.body.expenseRows.every(row=>['SANKI','SAMAST'].includes(row.expenseEntity)));
 assert.equal((await read({entity:'ALL'},{role:'claimant',username:'staff',permissions:{}})).status,403);
 assert.equal(fs.readFileSync(file,'utf8'),before);
});

test('C3 historical tags require clear evidence and only change reporting metadata', async t=>{
 const original=fs.readFileSync(file,'utf8');
 t.after(()=>fs.writeFileSync(file,original));
 const store=JSON.parse(original);
 const date='2026-10-15',account='ICICI Bank 0993';
 const expense=(id,particulars,extra={})=>({
  id,nature:'PERSONAL',date,particulars,amount:450,account,status:'paid',ledger:'Fittings Repairs & Maintenance',
  payments:[{id:'PAY-001',date,amount:450,account}],...extra
 });
 store.expenses={
  'EX-C3':expense('EX-C3','Kitchen fitting at C-3 house'),
  'EX-OLDER':expense('EX-OLDER','', {ledger:'C3 Expenses',date:'2026-08-01',payments:[{id:'PAY-001',date:'2026-08-01',amount:450,account}]}),
  'EX-AMBIGUOUS':expense('EX-AMBIGUOUS','Replacement fitting'),
  'EX-PLUMBING':expense('EX-PLUMBING','C3 plumber'),
  'EX-BLOCK':expense('EX-BLOCK','UPI/C 3 BLOCK/REFERENCE'),
  'EX-VEHICLE':expense('EX-VEHICLE','Tyre alignment',{ledger:'Vehicle Repair & Maintenance Expense'}),
  'EX-SHARED':expense('EX-SHARED','Fittings at C3 and at the store'),
  'EX-BUSINESS':expense('EX-BUSINESS','Fittings for C3 House',{nature:'SANKI'}),
  'EX-HOTEL':expense('EX-HOTEL','Fittings for C3 House',{reportingUnit:'SEWAK_PARK_HOTEL'})
 };
 fs.writeFileSync(file,JSON.stringify(store));
 const history='/api/expenses/personal-properties/history';
 const report='/api/expenses/compact-report',query={entity:'PERSONAL',from:date,to:date};
 const result=await invoke('GET',history);
 assert.equal(result.status,200);
 assert.equal((await invoke('GET',history,{user:{...admin,permissions:{}}})).status,403);
 assert.deepEqual(result.body.rows.map(row=>[row.id,row.result]),[
  ['EX-AMBIGUOUS','review'],['EX-BLOCK','review'],['EX-C3','verified'],['EX-PLUMBING','verified'],['EX-SHARED','review'],['EX-OLDER','verified']
 ]);
 const entry=id=>{const {version}=result.body.rows.find(row=>row.id===id);return {id,version};};
 const before=fs.readFileSync(file,'utf8');
 assert.equal((await invoke('POST',history,{body:{entries:[entry('EX-C3'),entry('EX-AMBIGUOUS')]}})).status,409);
 assert.equal((await invoke('POST',history,{body:{entries:[{id:'EX-C3',version:'stale'}]}})).status,409);
 assert.equal(fs.readFileSync(file,'utf8'),before);
 const tagged=await invoke('POST',history,{body:{entries:[entry('EX-C3'),entry('EX-OLDER')]}});
 assert.deepEqual(tagged.body.ids,['EX-C3','EX-OLDER']);
 const saved=JSON.parse(fs.readFileSync(file,'utf8'));
 assert.equal(saved.auditLog.at(-1).action,'EXPENSE_PROPERTY_ASSIGNED');
 for(const id of tagged.body.ids){
  const {propertyId,auditHistory,...expense}=saved.expenses[id];
  assert.equal(propertyId,'C3_HOUSE');assert.equal(auditHistory[0].changes[0].field,'propertyId');
  assert.deepEqual(expense,store.expenses[id]);
 }
 const personal=await invoke('GET',report,{query});
 assert.equal(personal.body.canReviewPersonalProperties,true);
 assert.deepEqual(personal.body.expenseRows.filter(row=>row.propertyId==='C3_HOUSE').map(row=>[row.appExpense.id,row.amount,row.category]),[['EX-C3',450,'Fittings Repairs & Maintenance']]);
 const combined=await invoke('GET',report,{query:{...query,entity:'ALL'}});
 assert.equal(combined.body.expenseRows.filter(row=>row.propertyId==='C3_HOUSE').length,1);
 assert.equal((await invoke('POST','/api/expenses/EX-BUSINESS',{body:{propertyId:'C3_HOUSE',editReason:'Fixture'}})).status,400);
 assert.equal((await invoke('POST','/api/expenses/EX-AMBIGUOUS',{body:{propertyId:'C3_HOUSE',editReason:'Checked invoice address'}})).status,200);
});
