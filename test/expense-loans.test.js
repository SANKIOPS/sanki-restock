'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path'),vm=require('node:vm');
const loans=require('../modules/expense-loans'),ui=require('../public/expense-loans');
const temp=fs.mkdtempSync(path.join(__dirname,'.tmp-loans-'));
process.env.DATA_PATH=path.join(temp,'data.json');
fs.writeFileSync(path.join(temp,'expenses.json'),JSON.stringify({expenses:{},receivables:{},receipts:[],openingBalances:{},oneTimeMigrations:{}}));
const {router,summaryForPL}=require('../modules/expenses');
const {buildReport}=require('../modules/pnl-report');
test.after(()=>fs.rmSync(temp,{recursive:true,force:true}));
const file=path.join(temp,'expenses.json'),account='IndusInd Bank 8181',day='2098-10-10';
const baseline=JSON.parse(fs.readFileSync(file,'utf8'));
function invoke(method,route,{body={},query={},params={},role='admin',username='prashant'}={}){
  const layer=router.stack.find(l=>l.route&&l.route.path===route&&l.route.methods[method.toLowerCase()]);assert.ok(layer,route);
  let status=200,result;const req={body,query,params,headers:{},get(){return '';},user:{username,role,roles:[role]}};
  layer.route.stack[0].handle(req,{status(c){status=c;return this;},json(r){result=r;return this;}},()=>{throw Error('Unexpected next');});
  return{status,body:result};
}
function reset(extra={}){const s=JSON.parse(JSON.stringify(baseline));Object.assign(s,{expenses:{},receivables:{},receipts:[],receiptSeq:0,loanRepayments:[],loanRepaymentSeq:0,transfers:[],adjustments:[],vendorAdvances:[],bankStatements:{},bankDateOverrides:{},bankReconciliationDrafts:{},reconciliationExpenses:[],salesRefunds:[],openingBalances:{[account]:0},restrictedFunds:[],auditLog:[]},extra);fs.writeFileSync(file,JSON.stringify(s));return s;}
function store(){return JSON.parse(fs.readFileSync(file,'utf8'));}
function borrow(changes={},role='admin',username='prashant'){return invoke('POST','/api/expenses/receipts',{role,username,body:{nature:'SANKI',account,receiptType:loans.TYPE,amount:500000,source:'Example Company',date:day,reference:'RTGS-DEMO-500K',note:'Temporary loan to be returned',proof:'/api/expenses/proof/loan.jpg',requestId:'loan-test-request-1',loanTerms:{lenderKind:'company',dueDate:'2098-11-10',lenderReference:'DEMO-AGREEMENT'},...changes}});}
function repay(id,changes={},role='admin',username='prashant'){return invoke('POST','/api/expenses/loans/:id/repay',{params:{id},role,username,body:{amount:100000,account,date:'2098-10-11',reference:'PAY-DEMO-100K',note:'First principal instalment',proof:'/api/expenses/proof/payment.jpg',requestId:'repay-test-request-1',...changes}});}
function position(asOf='2098-12-31',nature='SANKI',role='owner'){return invoke('GET','/api/expenses/balance-sheet',{role,query:{nature,asOf}}).body;}
function throughRouter(method,url,body,role='owner'){
  return new Promise((resolve,reject)=>{const req={method,path:url,url,originalUrl:url,baseUrl:'',body,query:{},headers:{},get(){return '';},user:{username:role==='admin'?'prashant':'loan-test-owner',role,roles:[role]}};let status=200,done=false;const headers={},finish=value=>{if(!done){done=true;resolve({status,body:value});}},res={headersSent:false,statusCode:200,status(n){status=n;this.statusCode=n;return this;},setHeader(k,v){headers[k]=v;},getHeader(k){return headers[k];},removeHeader(k){delete headers[k];},json(v){this.headersSent=true;finish(v);return this;},send(v){this.headersSent=true;finish(v);return this;},end(v){this.headersSent=true;finish(v);return this;}};router.handle(req,res,e=>e?reject(e):finish(undefined));});
}
function draft(id,transactions,opening){const s=store(),totalDebits=transactions.reduce((n,t)=>n+Number(t.debit||0),0),totalCredits=transactions.reduce((n,t)=>n+Number(t.credit||0),0);s.bankReconciliationDrafts[id]={id,account,nature:'SANKI',transactions,summary:{from:transactions[0].date,to:transactions.at(-1).date,openingBalance:opening,closingBalance:opening+totalCredits-totalDebits,totalDebits,totalCredits,validated:true},resolutions:{},matchingPolicy:'balanced_date_amount_v5',createdBy:'prashant',createdAt:new Date().toISOString()};fs.writeFileSync(file,JSON.stringify(s));}

test('strict principal, lender and real calendar validation',()=>{
  for(const amount of [0,-1,'abc','Infinity',Infinity,1.001,null,'',900719925474099])assert.throws(()=>loans.amount(amount));
  assert.equal(loans.amount('500000.01'),500000.01);
  assert.equal(loans.validDate('2026-02-29'),false);assert.equal(loans.validDate('2028-02-29'),true);
  reset();for(const changes of [{source:''},{note:''},{loanTerms:{}},{loanTerms:{lenderKind:'person',dueDate:'2098-10-09'}},{date:'2098-02-30'},{amount:'200junk'},{reference:''}]){const r=borrow(changes);assert.equal(r.status,400,JSON.stringify(r));assert.equal(store().receipts.length,0);}
});
test('normal loan receipt credits bank once and creates an equal liability without profit',()=>{
  reset();const before=position(),r=borrow();assert.equal(r.status,200,JSON.stringify(r));const l=r.body.receipt;assert.equal(l.receiptType,'loan_received');assert.equal(l.category,loans.CATEGORY);assert.equal(l.source,'Example Company');assert.equal(l.loanTerms.lenderKind,'company');assert.equal(l.loanTerms.borrowerNature,'SANKI');
  const after=position();assert.equal(after.liabilities.loans,500000);assert.equal(after.liabilities.loanDetails[0].lender,l.source);assert.equal(after.assets.bankAndCash-before.assets.bankAndCash,500000);assert.equal(after.equity.recordedNetPosition,before.equity.recordedNetPosition);
  const ledger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account,from:day,to:'2098-12-31'}}).body;assert.equal(ledger.entries.filter(e=>e.id===l.id).length,1);assert.equal(ledger.entries.find(e=>e.id===l.id).editable,false);assert.equal(ledger.balance,500000);
  const legacy=summaryForPL(day,'2098-12-31');assert.equal(legacy.Shared.variable,0);
  const report=buildReport({expenses:store(),orders:{orders:{}},purchases:{},opening:{lots:[]},salary:{},manualSales:{},feeds:[]},{from:day,to:'2098-12-31'});assert.equal(report.totals.otherIncome,0);assert.equal(report.totals.expenses,0);
});
test('historical opening loan creates only a liability and never invents a bank receipt',()=>{
  reset();const before=position(),r=borrow({historicalOpening:true,reference:'',proof:'',date:'2026-08-06',source:'Madhukan',amount:200000,note:'Opening loan liability received before accounting began'},'owner','loan-test-owner');
  assert.equal(r.status,200,JSON.stringify(r));assert.equal(r.body.receipt.historicalOpening,true);assert.equal(r.body.receipt.bankReference,'');
  const after=position();assert.equal(after.liabilities.loans-before.liabilities.loans,200000);assert.equal(after.assets.bankAndCash,before.assets.bankAndCash);
  const ledger=invoke('GET','/api/expenses/account-ledger',{role:'owner',username:'loan-test-owner',query:{nature:'SANKI',account,from:'2026-08-06',to:'2098-12-31'}}).body;
  assert.equal(ledger.entries.some(entry=>entry.id===r.body.receipt.id),false);assert.equal(ledger.balance,0);
  assert.equal(borrow({historicalOpening:true,reference:'',proof:'',requestId:'opening-admin-denied'},'admin').status,403);
});
test('repayments reduce bank and outstanding principal, not P&L, with as-of history',()=>{
  reset();const l=borrow({amount:500000.25}).body.receipt;const r=repay(l.id);assert.equal(r.status,200,JSON.stringify(r));assert.equal(r.body.position.outstanding,400000.25);assert.equal(position('2098-10-10').liabilities.loans,500000.25);assert.equal(position('2098-10-11').liabilities.loans,400000.25);
  const full=repay(l.id,{amount:400000.25,date:'2098-10-12',reference:'PAY-FULL',requestId:'repay-test-request-2'});assert.equal(full.status,200);assert.equal(full.body.position.status,'repaid');assert.equal(position().liabilities.loans,0);assert.equal(position().assets.accounts.find(a=>a.name===account),undefined);
  const ledger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account,from:day,to:'2098-12-31'}}).body;assert.equal(ledger.entries.filter(e=>e.kind==='loan_repayment').length,2);assert.equal(ledger.balance,0);
  const report=buildReport({expenses:store(),orders:{orders:{}},purchases:{},opening:{lots:[]},salary:{},manualSales:{},feeds:[]},{from:day,to:'2098-12-31'});assert.equal(report.totals.otherIncome,0);assert.equal(report.totals.expenses,0);
});
test('principal and interest are recorded explicitly without a fixed instalment assumption',()=>{
  reset();const opening=position().assets.bankAndCash,loan=borrow().body.receipt;
  const interest=repay(loan.id,{amount:1500,principalAmount:0,interestAmount:1500,reference:'INTEREST-ONLY-1',note:'OD interest debit only',requestId:'interest-only-payment-1'});
  assert.equal(interest.status,200,JSON.stringify(interest));assert.equal(interest.body.repayment.paymentKind,'interest');assert.equal(interest.body.position.outstanding,500000);assert.equal(interest.body.position.interestPaid,1500);
  assert.equal(position().liabilities.loans,500000);assert.equal(position().assets.bankAndCash-opening,498500);assert.equal(summaryForPL(day,'2098-12-31').Shared.running,1500);
  const principal=repay(loan.id,{amount:100000,principalAmount:100000,interestAmount:0,reference:'PRINCIPAL-ONLY-1',note:'Principal reduction only',requestId:'principal-only-payment-1'});
  assert.equal(principal.status,200,JSON.stringify(principal));assert.equal(principal.body.repayment.paymentKind,'principal');assert.equal(principal.body.position.outstanding,400000);
  const mixed=repay(loan.id,{amount:1200,principalAmount:1000,interestAmount:200,reference:'MIXED-PAYMENT-1',note:'Explicit principal and interest split',requestId:'mixed-payment-1'});
  assert.equal(mixed.status,200,JSON.stringify(mixed));assert.equal(mixed.body.repayment.paymentKind,'principal_and_interest');assert.equal(mixed.body.position.outstanding,399000);assert.equal(mixed.body.position.interestPaid,1700);
  const count=store().loanRepayments.length,bad=repay(loan.id,{amount:1000,principalAmount:600,interestAmount:300,reference:'BAD-SPLIT',note:'Amounts do not reconcile',requestId:'bad-split-payment'});
  assert.equal(bad.status,400,JSON.stringify(bad));assert.equal(store().loanRepayments.length,count);
  const report=buildReport({expenses:store(),orders:{orders:{}},purchases:{},opening:{lots:[]},salary:{},manualSales:{},feeds:[]},{from:day,to:'2098-12-31'});assert.equal(report.totals.expenses,1700,'only explicit interest enters Results');
});
test('PERSONAL loan interest may use ICICI 0993 or Axis 3448 while each debit stays in its actual account book',()=>{
  reset({openingBalances:{[account]:0,'Axis Bank 3448':50000},openingBalancesByNature:{PERSONAL:{'ICICI Bank 0993':0}}});
  const received=borrow({nature:'PERSONAL',account:'ICICI Bank 0993',source:'Amit BUCH',reference:'PERSONAL-LOAN-0993',requestId:'personal-loan-0993'},'owner','loan-test-owner');
  assert.equal(received.status,200,JSON.stringify(received));const loan=received.body.receipt;
  const icici=repay(loan.id,{amount:12329,principalAmount:0,interestAmount:12329,account:'ICICI Bank 0993',payingNature:'PERSONAL',reference:'ICICI-0993-INTEREST-12329',note:'Interest paid from ICICI 0993',requestId:'personal-interest-icici-0993'},'owner','loan-test-owner');
  assert.equal(icici.status,200,JSON.stringify(icici));assert.equal(icici.body.repayment.nature,'PERSONAL');assert.equal(icici.body.repayment.payingNature,'PERSONAL');assert.equal(icici.body.repayment.account,'ICICI Bank 0993');assert.equal(icici.body.position.outstanding,500000);
  const axisBefore=invoke('GET','/api/expenses/account-ledger',{role:'owner',username:'loan-test-owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:day,to:'2098-12-31'}}).body.balance;
  const axis=repay(loan.id,{amount:2500,principalAmount:0,interestAmount:2500,account:'Axis Bank 3448',payingNature:'SANKI',reference:'AXIS-3448-INTEREST-2500',note:'Interest paid from Axis 3448',requestId:'personal-interest-axis-3448'},'owner','loan-test-owner');
  assert.equal(axis.status,200,JSON.stringify(axis));assert.equal(axis.body.repayment.nature,'PERSONAL');assert.equal(axis.body.repayment.payingNature,'SANKI');assert.equal(axis.body.repayment.account,'Axis Bank 3448');assert.equal(axis.body.position.outstanding,500000,'interest never reduces personal-loan principal');
  const personalLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',username:'loan-test-owner',query:{nature:'PERSONAL',account:'ICICI Bank 0993',from:day,to:'2098-12-31'}}).body;
  assert.equal(personalLedger.entries.filter(row=>row.id===icici.body.repayment.id).length,1);assert.equal(personalLedger.balance,487671);
  const axisLedger=invoke('GET','/api/expenses/account-ledger',{role:'owner',username:'loan-test-owner',query:{nature:'SANKI',account:'Axis Bank 3448',from:day,to:'2098-12-31'}}).body;
  assert.equal(axisLedger.entries.filter(row=>row.id===axis.body.repayment.id).length,1);assert.equal(axisLedger.balance,axisBefore-2500);assert.match(axisLedger.entries.find(row=>row.id===axis.body.repayment.id).description,/PERSONAL loan/);
  const forged=repay(loan.id,{amount:100,principalAmount:0,interestAmount:100,account:'Axis Bank 3448',payingNature:'PERSONAL',reference:'FORGED-ACCOUNT-ENTITY',note:'Wrong account entity',requestId:'forged-axis-personal'},'owner','loan-test-owner');
  assert.equal(forged.status,400);assert.equal(store().loanRepayments.length,2,'an account/entity mismatch cannot mutate the loan');
  const report=buildReport({expenses:store(),orders:{orders:{}},purchases:{},opening:{lots:[]},salary:{},manualSales:{},feeds:[]},{from:day,to:'2098-12-31'});assert.equal(report.totals.expenses,0,'PERSONAL loan interest cannot enter SANKI Results');
});
test('a paid expense can be linked as loan interest without duplicating cash or Results',()=>{
  reset();const loan=borrow().body.receipt,s=store();s.expenses['EX-INTEREST']={id:'EX-INTEREST',nature:'SANKI',date:'2098-10-11',vendor:'OD Lender',particulars:'Monthly OD interest',ledger:'Loan Interest',type:'running',channel:'Shared',status:'paid',approvedAt:'2098-10-11T00:00:00.000Z',approvedBy:'prashant',amount:500,paidAmount:500,payments:[{id:'PAY-001',date:'2098-10-11',amount:500,account,bankReference:'OD-INTEREST-500',proof:'/api/expenses/proof/od-interest.jpg'}]};fs.writeFileSync(file,JSON.stringify(s));
  const before=position(),beforeLegacy=summaryForPL(day,'2098-12-31').Shared.running,beforeReport=buildReport({expenses:store(),orders:{orders:{}},purchases:{},opening:{lots:[]},salary:{},manualSales:{},feeds:[]},{from:day,to:'2098-12-31'}).totals.expenses;
  const available=invoke('GET','/api/expenses/loans',{query:{nature:'SANKI',asOf:'2098-12-31'}}).body;assert.equal(available.interestExpenseCandidates.some(row=>row.movementId==='EX-INTEREST/PAY-001'),true);
  const linked=invoke('POST','/api/expenses/loans/:id/link-interest-expense',{params:{id:loan.id},body:{movementId:'EX-INTEREST/PAY-001',note:'This paid expense is the monthly OD interest'}});
  assert.equal(linked.status,200,JSON.stringify(linked));assert.equal(linked.body.repayment.principalAmount,0);assert.equal(linked.body.repayment.interestAmount,500);assert.equal(linked.body.repayment.linkedExpenseMovementId,'EX-INTEREST/PAY-001');assert.equal(linked.body.position.outstanding,500000);
  const after=position();assert.deepEqual(after.assets,before.assets,'linking classification cannot post the bank debit again');assert.equal(after.liabilities.loans,before.liabilities.loans);
  assert.equal(summaryForPL(day,'2098-12-31').Shared.running,beforeLegacy);assert.equal(buildReport({expenses:store(),orders:{orders:{}},purchases:{},opening:{lots:[]},salary:{},manualSales:{},feeds:[]},{from:day,to:'2098-12-31'}).totals.expenses,beforeReport,'the existing expense remains the one Results cost');
  const ledger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account,from:day,to:'2098-12-31'}}).body;assert.equal(ledger.entries.some(row=>row.id===linked.body.repayment.id),false,'metadata link is not another account debit');
  assert.equal(invoke('POST','/api/expenses/loans/:id/link-interest-expense',{params:{id:loan.id},body:{movementId:'EX-INTEREST/PAY-001',note:'Safe retry of same interest link'}}).body.duplicate,true);
  const second=borrow({source:'Second lender',amount:1000,reference:'SECOND-LOAN-FOR-LINK',requestId:'second-loan-for-link'}).body.receipt;
  assert.equal(invoke('POST','/api/expenses/loans/:id/link-interest-expense',{params:{id:second.id},body:{movementId:'EX-INTEREST/PAY-001',note:'Wrong second loan link'}}).status,409);
  assert.equal(invoke('GET','/api/expenses/loans',{query:{nature:'SANKI',asOf:'2098-12-31'}}).body.interestExpenseCandidates.some(row=>row.movementId==='EX-INTEREST/PAY-001'),false);
});
test('flat and reducing terms create automatic schedules and split one instalment safely',()=>{
  const base={amount:120000,date:'2098-01-01'};
  const flat=loans.terms({loanTerms:{lenderKind:'person',interestMethod:'flat',annualRate:12,frequency:'monthly',installmentCount:12,firstPaymentDate:'2098-02-01'}},base.date);
  const flatRows=loans.schedule({...base,loanTerms:flat});assert.equal(flatRows.length,12);assert.equal(flatRows[0].principal,10000);assert.equal(flatRows[0].interest,1200);assert.equal(flatRows.reduce((n,row)=>n+row.interest,0),14400);assert.equal(flatRows.at(-1).balance,0);
  const reducing=loans.terms({loanTerms:{lenderKind:'person',interestMethod:'reducing',annualRate:12,frequency:'monthly',installmentCount:12,firstPaymentDate:'2098-02-01'}},base.date);
  const reducingRows=loans.schedule({...base,loanTerms:reducing});assert.equal(reducingRows.length,12);assert.equal(reducingRows[0].interest,1200);assert.ok(reducingRows[0].principal>9400&&reducingRows[0].principal<9500);assert.ok(reducingRows[1].interest<reducingRows[0].interest);assert.equal(reducingRows.at(-1).balance,0);

  reset();const receipt=borrow({amount:120000,loanTerms:{lenderKind:'company',interestMethod:'reducing',annualRate:12,frequency:'monthly',installmentCount:12,firstPaymentDate:'2098-11-10'}}).body.receipt;
  const first=loans.schedule(receipt)[0],paid=repay(receipt.id,{amount:first.amount,reference:'AUTO-EMI-1'});assert.equal(paid.status,200,JSON.stringify(paid));
  assert.equal(paid.body.repayment.principalAmount,first.principal);assert.equal(paid.body.repayment.interestAmount,first.interest);assert.equal(paid.body.position.totalPaid,first.amount);assert.equal(paid.body.position.principalRepaid,first.principal);assert.equal(paid.body.position.interestPaid,first.interest);assert.equal(paid.body.position.outstanding,120000-first.principal);
  const ledger=invoke('GET','/api/expenses/account-ledger',{query:{nature:'SANKI',account,from:day,to:'2098-12-31'}}).body;assert.equal(ledger.entries.find(row=>row.id===paid.body.repayment.id).debit,first.amount,'bank is reduced once by the total instalment');
  assert.equal(summaryForPL(day,'2098-12-31').Shared.running,first.interest);
  const report=buildReport({expenses:store(),orders:{orders:{}},purchases:{},opening:{lots:[]},salary:{},manualSales:{},feeds:[]},{from:day,to:'2098-12-31'});assert.equal(report.totals.expenses,first.interest,'only loan interest enters Results');
});
test('interest-only terms keep principal outstanding until the final bullet payment',()=>{
  const base={id:'BULLET',date:'2098-01-01',amount:120000},terms=loans.terms({loanTerms:{lenderKind:'company',interestMethod:'interest_only',annualRate:12,frequency:'monthly',installmentCount:12,firstPaymentDate:'2098-02-01'}},base.date),rows=loans.schedule({...base,loanTerms:terms});
  assert.equal(rows.length,12);
  assert.deepEqual({principal:rows[0].principal,interest:rows[0].interest,amount:rows[0].amount,balance:rows[0].balance,kind:rows[0].paymentKind},{principal:0,interest:1200,amount:1200,balance:120000,kind:'interest_only'});
  assert.deepEqual({principal:rows.at(-1).principal,interest:rows.at(-1).interest,amount:rows.at(-1).amount,balance:rows.at(-1).balance,kind:rows.at(-1).paymentKind},{principal:120000,interest:1200,amount:121200,balance:0,kind:'final_principal_and_interest'});
  const store={receipts:[{...base,nature:'SANKI',source:'Bullet lender',receiptType:loans.TYPE,loanTerms:terms}],loanRepayments:[]},loan=store.receipts[0];
  const first=loans.prepareRepayment(store,loan,{},{account:'Axis Bank 3448',amount:1200,date:'2098-02-01',note:'Interest-only instalment',bankReference:'INT-1'},[]).candidate;
  assert.deepEqual([first.principalAmount,first.interestAmount],[0,1200]);loans.addRepayment(store,first);
  assert.equal(loans.position(store,loan).outstanding,120000,'interest never reduces principal');
});
test('existing loans can receive audited terms without changing principal or bank balances',()=>{
  reset();const receipt=borrow().body.receipt,before=position();const response=invoke('POST','/api/expenses/loans/:id/terms',{params:{id:receipt.id},body:{reason:'Confirmed signed repayment agreement',loanTerms:{lenderKind:'company',interestMethod:'flat',annualRate:15,frequency:'monthly',installmentCount:10,firstPaymentDate:'2098-11-10'}}});
  assert.equal(response.status,200,JSON.stringify(response));assert.equal(response.body.schedule.length,10);assert.equal(response.body.loan.loanTerms.interestMethod,'flat');const after=position();assert.deepEqual(after.assets,before.assets);assert.equal(after.liabilities.loans,before.liabilities.loans);assert.equal(after.liabilities.total,before.liabilities.total);assert.equal(store().auditLog.at(-1).action,'LOAN_TERMS_UPDATED');
});
test('request retries are idempotent and reference reuse cannot double-post',()=>{
  reset();const l=borrow().body.receipt;assert.equal(borrow().body.duplicate,true);assert.equal(store().receipts.length,1);
  assert.equal(borrow({amount:500001}).status,409);assert.equal(borrow({requestId:'loan-other-request'}).status,409);
  const p=repay(l.id);assert.equal(p.status,200);assert.equal(repay(l.id).body.duplicate,true);assert.equal(store().loanRepayments.length,1);assert.equal(repay(l.id,{requestId:'repay-other-request'}).status,409);assert.equal(repay(l.id,{amount:50}).status,409);
});
test('cash loans preserve existing proof rules and never silently round fractional principal',()=>{
  reset();const before=position();assert.equal(borrow({account:'Counter Cash',amount:300.25},'owner').status,400);
  assert.equal(borrow({account:'Counter Cash',amount:300,proof:''},'admin').status,400);
  const r=borrow({account:'Counter Cash',amount:300,proof:''},'owner');assert.equal(r.status,200,JSON.stringify(r));assert.equal(position().liabilities.loans,300);assert.equal(position().assets.bankAndCash-before.assets.bankAndCash,300);
  assert.equal(repay(r.body.receipt.id,{account:'Counter Cash',amount:100.25}).status,400);
  assert.equal(repay(r.body.receipt.id,{account:'Counter Cash',amount:100}).status,200);assert.equal(position().liabilities.loans,200);
  reset();assert.equal(borrow({account:'Counter Cash',date:'2026-08-21',amount:300},'owner').status,409);assert.equal(store().receipts.length,0);
});
test('overpayment, backdating, missing proof and invalid currency never mutate loans',()=>{
  reset();const l=borrow().body.receipt;for(const changes of [{amount:500001},{date:'2098-10-09'},{date:'2098-02-30'},{proof:''},{amount:1.001},{note:''},{reference:''},{account:'Fake Bank'}]){const r=repay(l.id,changes);assert.equal(r.status,400,JSON.stringify(r));assert.equal(store().loanRepayments.length,0);}
  assert.equal(repay(l.id).status,200);assert.equal(repay(l.id,{amount:450000,date:day,requestId:'repay-backdated-request',reference:'PAY-BACKDATED'}).status,400,'later payments remain counted when validating a backdated repayment');
});
test('permissions keep private entities/accounts and unrelated receipt privileges unchanged',()=>{
  reset();assert.equal(borrow({},'claimant').status,403);assert.equal(borrow({receiptType:'other_income'},'admin').status,403);assert.equal(borrow({nature:'PERSONAL'},'admin').status,403);assert.equal(borrow({account:'Services'},'admin','another-admin').status,403);const l=borrow().body.receipt;
  assert.equal(repay(l.id,{},'claimant').status,403);assert.equal(invoke('GET','/api/expenses/loans',{role:'claimant'}).status,403);assert.equal(invoke('GET','/api/expenses/loans',{query:{nature:'PERSONAL'}}).status,403);assert.equal(repay(l.id,{account:'Services'},'admin','another-admin').status,403);
  const privateLoan=borrow({nature:'PERSONAL',account:'ICICI Bank 0992',reference:'PRIVATE-LOAN',requestId:'private-loan-request'},'owner');assert.equal(privateLoan.status,200,JSON.stringify(privateLoan));const listed=invoke('GET','/api/expenses/loans',{query:{asOf:'2098-12-31'}}).body;assert.equal(listed.loans.length,1);assert.equal(position('2098-12-31','','admin').liabilities.loanDetails.length,1);
});

test('Prashant can record and review Services loan evidence without gaining PERSONAL access',()=>{
  reset();const before=position();
  const received=borrow({account:'Services',reference:'SERVICES-LOAN-RECEIPT',note:'Services borrowed principal',proof:'/services-loan-proof.jpg'},'admin','prashant');
  assert.equal(received.status,200,JSON.stringify(received));const loan=received.body.receipt;
  assert.equal(loan.account,'Services');assert.equal(loan.bankReference,'SERVICES-LOAN-RECEIPT');assert.equal(loan.proof,'/services-loan-proof.jpg');
  const paid=repay(loan.id,{account:'Services',reference:'SERVICES-LOAN-REPAYMENT',note:'Services principal instalment',proof:'/services-repayment-proof.jpg'},'admin','prashant');
  assert.equal(paid.status,200,JSON.stringify(paid));assert.equal(paid.body.position.outstanding,400000);
  assert.equal(paid.body.repayment.account,'Services');assert.equal(paid.body.repayment.loanId,loan.id);
  assert.equal(position().liabilities.loans,400000);assert.equal(position().assets.bankAndCash-before.assets.bankAndCash,400000);assert.equal(position().equity.recordedNetPosition,before.equity.recordedNetPosition);
  const ledger=invoke('GET','/api/expenses/account-ledger',{username:'prashant',query:{nature:'SANKI',account:'Services',from:day,to:'2098-12-31'}});
  assert.equal(ledger.status,200);assert.equal(ledger.body.balance,400000);assert.equal(ledger.body.entries.filter(row=>row.id===loan.id).length,1);assert.equal(ledger.body.entries.filter(row=>row.id===paid.body.repayment.id).length,1);
  const privateLoan=borrow({nature:'PERSONAL',account:'ICICI Bank 0992',source:'Owner private lender',reference:'PRIVATE-OWNER-LOAN',requestId:'private-owner-loan-request'},'owner','loan-test-owner');
  assert.equal(privateLoan.status,200,JSON.stringify(privateLoan));
  for(const route of ['/api/expenses/loans','/api/expenses/vendors','/api/expenses/pending-payments']){
    const query={source:'loan',to:'2098-12-31',asOf:'2098-12-31'},visible=invoke('GET',route,{username:'prashant',query});
    assert.equal(visible.status,200,JSON.stringify(visible));assert.equal(visible.body.loans.length,1);
    const shown=visible.body.loans[0],payment=shown.payments[0];
    assert.equal(shown.id,loan.id);assert.equal(shown.account,'Services');assert.equal(shown.bankReference,'SERVICES-LOAN-RECEIPT');assert.equal(shown.proof,'/services-loan-proof.jpg');
    assert.equal(payment.account,'Services');assert.equal(payment.amount,100000);assert.equal(payment.bankReference,'SERVICES-LOAN-REPAYMENT');assert.equal(payment.note,'Services principal instalment');assert.equal(payment.proof,'/services-repayment-proof.jpg');
    assert.equal(JSON.stringify(visible.body).includes('Owner private lender'),false);
    assert.equal(invoke('GET',route,{username:'prashant',query:{...query,nature:'PERSONAL'}}).status,403);
    const restricted=invoke('GET',route,{username:'another-admin',query});assert.equal(restricted.status,200);assert.equal(restricted.body.loans.length,0,'Services loan remains hidden from unrelated Admins');
  }
  const snapshot=store();
  assert.equal(borrow({nature:'PERSONAL',account:'ICICI Bank 0992',reference:'PRASHANT-PRIVATE-DENIED',requestId:'prashant-private-denied'},'admin','prashant').status,403);
  assert.equal(repay(privateLoan.body.receipt.id,{account:'Services',reference:'PRIVATE-REPAY-DENIED',requestId:'private-repay-denied'},'admin','prashant').status,403);
  assert.equal(invoke('GET','/api/expenses/account-ledger',{username:'another-admin',query:{nature:'SANKI',account:'Services',from:day,to:'2098-12-31'}}).status,403);
  assert.deepEqual(store(),snapshot,'denied operations cannot mutate private principal or bank evidence');
  const report=buildReport({expenses:store(),orders:{orders:{}},purchases:{},opening:{lots:[]},salary:{},manualSales:{},feeds:[]},{from:day,to:'2098-12-31'});assert.equal(report.totals.otherIncome,0);assert.equal(report.totals.expenses,0);
});
test('loan receipt from reconciliation uses authoritative evidence and consumes one ledger credit',()=>{
  reset();draft('BRD-LOAN',[{date:day,description:'RTGS Example Company repayable funds',reference:'RTGS-STATEMENT',debit:0,credit:500000,balance:500000}],0);
  const r=invoke('POST','/api/expenses/bank-statements/create-incoming',{body:{draftId:'BRD-LOAN',rowId:'bank-0',sourceKind:'external',receiptType:loans.TYPE,source:'Example Company',amount:1,account:'Axis Bank 3448',date:'2098-01-01',category:'Other Income',note:'Loan principal received; will repay',loanTerms:{lenderKind:'company'}}});
  assert.equal(r.status,200,JSON.stringify(r));const l=r.body.receipt;assert.equal(l.amount,500000);assert.equal(l.date,day);assert.equal(l.account,account);assert.equal(l.category,loans.CATEGORY);assert.equal(l.bankReconciliationEvidence.rowId,'bank-0');assert.equal(r.body.balanceDifference,0);assert.equal(r.body.unresolved,0);assert.equal(r.body.rows.length,1);assert.equal(r.body.rows[0].app.id,l.id);assert.equal(r.body.canFinalize,true);
  assert.equal(invoke('POST','/api/expenses/bank-statements/create-incoming',{body:{draftId:'BRD-LOAN',rowId:'bank-0',sourceKind:'external',receiptType:loans.TYPE,source:'Example',note:'Again',loanTerms:{lenderKind:'company'}}}).status,400);assert.equal(store().receipts.length,1);
  assert.equal(position().liabilities.loans,500000);
});
test('reconciliation repayment consumes the statement debit exactly once and keeps finalization controls',()=>{
  reset();const l=borrow().body.receipt;draft('BRD-LOAN-REPAY',[{date:day,description:'Example Company',reference:'RTGS-DEMO-500K',debit:0,credit:500000,balance:500000},{date:'2098-10-11',description:'Loan returned to Example Company',reference:'BANK-REPAYMENT',debit:100000,credit:0,balance:400000}],0);
  const r=invoke('POST','/api/expenses/bank-statements/create-loan-repayment',{body:{draftId:'BRD-LOAN-REPAY',rowId:'bank-1',loanId:l.id,amount:1,date:'2098-01-01',account:'Fake',note:'First repayment of loan principal'}});assert.equal(r.status,200,JSON.stringify(r));assert.equal(r.body.repayment.amount,100000);assert.equal(r.body.repayment.date,'2098-10-11');assert.equal(r.body.balanceDifference,0);assert.equal(r.body.unresolved,0);assert.equal(r.body.rows.length,2);assert.equal(r.body.rows.find(x=>x.id==='bank-1').app.id,r.body.repayment.id);assert.equal(r.body.rows.find(x=>x.id==='bank-1').resolution.action,'create_loan_repayment');assert.equal(position().liabilities.loans,400000);
  assert.equal(invoke('POST','/api/expenses/bank-statements/create-loan-repayment',{body:{draftId:'BRD-LOAN-REPAY',rowId:'bank-1',loanId:l.id,note:'Retry'}}).status,400);assert.equal(store().loanRepayments.length,1);
  assert.equal(invoke('POST','/api/expenses/loans/:id/void',{role:'owner',params:{id:r.body.repayment.id},body:{reason:'Try to void linked repayment'}}).status,409);
});
test('bank reconciliation accepts an interest-only loan debit and leaves principal unchanged',()=>{
  reset();const opening=position().assets.bankAndCash,loan=borrow().body.receipt;draft('BRD-LOAN-INTEREST',[{date:day,description:'Example Company loan receipt',reference:'RTGS-DEMO-500K',debit:0,credit:500000,balance:500000},{date:'2098-10-11',description:'OD interest debit',reference:'OD-INTEREST-BANK',debit:1200,credit:0,balance:498800}],0);
  const response=invoke('POST','/api/expenses/bank-statements/create-loan-repayment',{body:{draftId:'BRD-LOAN-INTEREST',rowId:'bank-1',loanId:loan.id,principalAmount:0,interestAmount:1200,note:'Verified statement debit is interest only'}});
  assert.equal(response.status,200,JSON.stringify(response));assert.equal(response.body.repayment.amount,1200);assert.equal(response.body.repayment.principalAmount,0);assert.equal(response.body.repayment.interestAmount,1200);assert.equal(response.body.repayment.paymentKind,'interest');assert.equal(response.body.balanceDifference,0);assert.equal(response.body.canFinalize,true);
  assert.equal(position().liabilities.loans,500000);assert.equal(position().assets.bankAndCash-opening,498800);assert.equal(summaryForPL(day,'2098-12-31').Shared.running,1200);
});
test('existing manual receipts and repayments are linked instead of re-created',()=>{
  reset();const l=borrow().body.receipt;draft('BRD-EXISTING',[{date:day,description:'Example Company',reference:'RTGS-DEMO-500K',debit:0,credit:500000,balance:500000}],0);
  const view=invoke('POST','/api/expenses/bank-statements/reconcile',{body:{draftId:'BRD-EXISTING',account}}).body;assert.equal(view.rows[0].app.id,l.id);assert.equal(view.rows[0].status,'matched');
  assert.equal(invoke('POST','/api/expenses/bank-statements/create-incoming',{body:{draftId:'BRD-EXISTING',rowId:'bank-0',sourceKind:'external',receiptType:loans.TYPE,source:'Example',note:'Must link',loanTerms:{lenderKind:'company'}}}).status,400);
  assert.equal(invoke('POST','/api/expenses/bank-statements/resolve',{body:{draftId:'BRD-EXISTING',rowId:'bank-0',action:'unmatch_suggestion',reason:'Review wrong bank match'}}).status,200);assert.equal(position().liabilities.loans,500000,'unmatching never deletes a real loan');
  const duplicate=invoke('POST','/api/expenses/bank-statements/create-incoming',{body:{draftId:'BRD-EXISTING',rowId:'bank-0',sourceKind:'external',receiptType:loans.TYPE,source:'Example',note:'Do not duplicate',loanTerms:{lenderKind:'company'}}});assert.equal(duplicate.status,409,JSON.stringify(duplicate));assert.equal(store().receipts.length,1);
});
test('generic ledger corrections cannot change principal independently; Owner void is audited',()=>{
  reset();const l=borrow().body.receipt;const r=invoke('PATCH','/api/expenses/ledger-entry',{role:'owner',body:{id:l.id,kind:'receipt',amount:1,date:day,source:'Wrong',reason:'Trying generic edit',nature:'SANKI',account}});assert.equal(r.status,409,JSON.stringify(r));assert.equal(store().receipts[0].amount,500000);
  const p=repay(l.id).body.repayment;assert.equal(invoke('POST','/api/expenses/loans/:id/void',{role:'owner',params:{id:l.id},body:{reason:'Incorrect loan'}}).status,409);assert.equal(invoke('POST','/api/expenses/loans/:id/void',{params:{id:p.id},body:{reason:'Wrong'}}).status,403);
  assert.equal(invoke('POST','/api/expenses/loans/:id/void',{role:'owner',params:{id:p.id},body:{reason:'Wrong repayment record'}}).status,200);assert.equal(position().liabilities.loans,500000);assert.equal(invoke('POST','/api/expenses/loans/:id/void',{role:'owner',params:{id:l.id},body:{reason:'Incorrect lender receipt'}}).status,200);assert.equal(position().liabilities.loans,0);assert.equal(store().auditLog.filter(a=>a.action==='LOAN_RECORD_VOIDED').length,2);
});
test('loan register groups neither unrelated receipts nor payments to the wrong lender',()=>{
  reset();const a=borrow().body.receipt,b=borrow({source:'Another Person',reference:'SECOND-LOAN',requestId:'loan-test-request-2',amount:500,loanTerms:{lenderKind:'person'}}).body.receipt;repay(b.id,{amount:200});assert.equal(loans.position(store(),a).outstanding,500000);assert.equal(loans.position(store(),b).outstanding,300);
  const r=invoke('GET','/api/expenses/loans',{query:{nature:'SANKI',asOf:'2098-12-31'}});assert.equal(r.body.totals.outstanding,500300);assert.equal(r.body.loans.length,2);
});

test('vendor groups and payable source filters keep loan principal separate from vendor bills',()=>{
  reset({expenses:{'EX-LENDER-BILL':{id:'EX-LENDER-BILL',nature:'SANKI',vendor:'Example Company',date:day,approvedAt:day,status:'approved',amount:200,paidAmount:0,paymentType:'UPI',ledger:'Flowers'}}});
  const loan=borrow().body.receipt;repay(loan.id);
  const query={nature:'SANKI',from:day,to:'2098-10-12'};
  const normal=invoke('GET','/api/expenses/vendors',{query:{...query,source:'expense'}}).body;
  assert.equal(normal.vendors.find(v=>v.name==='Example Company').ledgerClosingBalance,200);
  const lenders=invoke('GET','/api/expenses/vendors',{query:{...query,source:'loan'}}).body;
  assert.equal(lenders.vendors.length,0);assert.equal(lenders.lenders.length,1);assert.equal(lenders.totalDue,400000);assert.equal(lenders.totalAdvance,0);assert.equal(lenders.lenders[0].loans[0].id,loan.id);
  const vendorPayables=invoke('GET','/api/expenses/pending-payments',{query:{...query,source:'expense'}}).body;
  assert.equal(vendorPayables.expenses.length,1);assert.equal(vendorPayables.loans.length,0);assert.equal(vendorPayables.purchases.length,0);assert.equal(vendorPayables.totalOutstanding,200);
  const loanPayables=invoke('GET','/api/expenses/pending-payments',{query:{...query,source:'loan'}}).body;
  assert.equal(loanPayables.expenses.length,0);assert.equal(loanPayables.purchases.length,0);assert.equal(loanPayables.loanOutstanding,400000);assert.equal(loanPayables.totalOutstanding,400000);
  const all=invoke('GET','/api/expenses/pending-payments',{query}).body;assert.equal(all.totalOutstanding,400200);assert.equal(all.loans.length,1);
  assert.equal(position().liabilities.loans,400000,'classification changes no posted principal');
});

test('older unpaid loans carry forward while future, repaid and voided loans do not become payable',()=>{
  reset();const old=borrow({amount:500000.25}).body.receipt;
  const future=borrow({date:'2098-11-01',reference:'FUTURE',requestId:'future-loan-request',loanTerms:{lenderKind:'person'}});assert.equal(future.status,200);
  const paid=borrow({amount:500,source:'Paid Lender',reference:'SETTLED',requestId:'settled-loan-request'}).body.receipt;assert.equal(repay(paid.id,{amount:500,reference:'REPAID',requestId:'settled-pay-request'}).status,200);
  const voided=borrow({amount:100,source:'Voided Lender',reference:'VOIDED',requestId:'voided-loan-request'}).body.receipt;assert.equal(invoke('POST','/api/expenses/loans/:id/void',{role:'owner',params:{id:voided.id},body:{reason:'Synthetic incorrect lender'}}).status,200);
  const q={source:'loan',from:'2098-10-12',to:'2098-10-12'};
  const payable=invoke('GET','/api/expenses/pending-payments',{query:q}).body;assert.deepEqual(payable.loans.map(l=>l.id),[old.id]);assert.equal(payable.totalOutstanding,500000.25);
  const view=invoke('GET','/api/expenses/vendors',{query:q}).body,group=view.lenders.find(l=>l.name==='Example Company');
  assert.equal(group.openingPrincipal,500000.25);assert.equal(group.ledgerRows.length,0);assert.equal(group.outstanding,500000.25);assert.equal(view.loans.some(l=>l.id===future.body.receipt.id||l.id===voided.id),false);
});

test('lenders support partial repayment filters, search, empty results and real as-of positions',()=>{
  reset();const a=borrow().body.receipt,b=borrow({source:'Other Lender',amount:200.25,reference:'SECOND',requestId:'second-loan-request'}).body.receipt;repay(b.id,{amount:100.10});
  const q={source:'loan',to:'2098-10-12'};
  assert.deepEqual(invoke('GET','/api/expenses/pending-payments',{query:{...q,bucket:'partial'}}).body.loans.map(l=>l.id),[b.id]);
  assert.deepEqual(invoke('GET','/api/expenses/pending-payments',{query:{...q,bucket:'approved'}}).body.loans.map(l=>l.id),[a.id]);
  assert.equal(invoke('GET','/api/expenses/pending-payments',{query:{...q,bucket:'credit'}}).body.loans.length,0);
  assert.equal(invoke('GET','/api/expenses/pending-payments',{query:{...q,vendor:'other lender'}}).body.totalOutstanding,100.15);
  assert.equal(invoke('GET','/api/expenses/vendors',{query:{...q,search:'DEMO-AGREEMENT'}}).body.lenders.length,2);
  assert.equal(invoke('GET','/api/expenses/vendors',{query:{...q,search:'nothing matching'}}).body.lenders.length,0);
  assert.equal(invoke('GET','/api/expenses/pending-payments',{query:{...q,to:day,vendor:'Other Lender'}}).body.loanOutstanding,200.25);
  assert.equal(invoke('GET','/api/expenses/vendors',{query:{source:'loan',to:'2098-02-30'}}).status,400);
  assert.equal(invoke('GET','/api/expenses/pending-payments',{query:{source:'loan',to:'2098-02-30'}}).status,400);
  for(const route of ['/api/expenses/vendors','/api/expenses/pending-payments'])assert.equal(invoke('GET',route,{query:{source:'invalid'}}).status,400);
});

test('lender classification respects private entities and redacts restricted repayment evidence',()=>{
  reset();const loan=borrow().body.receipt;
  assert.equal(repay(loan.id,{account:'Services',reference:'PRIVATE-PAYMENT',note:'Private account note',proof:'/private-proof.jpg'},'owner').status,200);
  assert.equal(borrow({nature:'PERSONAL',account:'ICICI Bank 0992',source:'Private Lender',reference:'PRIVATE-LOAN',requestId:'private-request'},'owner').status,200);
  for(const route of ['/api/expenses/loans','/api/expenses/vendors','/api/expenses/pending-payments']){
    const q={source:'loan',to:'2098-12-31',asOf:'2098-12-31'},r=invoke('GET',route,{query:q,username:'another-admin'});assert.equal(r.status,200);assert.equal(r.body.loans.length,1);
    const payment=r.body.loans[0].payments[0];assert.equal(payment.account,'Owner-restricted account');assert.equal(payment.amount,100000);
    const json=JSON.stringify(r.body);for(const secret of ['PRIVATE-PAYMENT','Private account note','private-proof','Private Lender'])assert.equal(json.includes(secret),false,secret);
    assert.equal(invoke('GET',route,{query:{...q,nature:'PERSONAL'},username:'another-admin'}).status,403);assert.equal(invoke('GET',route,{query:q,role:'claimant'}).status,403);
    const owner=invoke('GET',route,{query:q,role:'owner'}).body;assert.equal(owner.loans.length,2);
  }
});

test('sourcing view never falls back to ordinary expenses in another entity',()=>{
  reset({expenses:{SAM:{id:'SAM',nature:'SAMAST',vendor:'Samast vendor',date:day,status:'approved',amount:100,paidAmount:0}}});
  const q={source:'sourcing',nature:'SAMAST',to:'2098-12-31'};
  assert.equal(invoke('GET','/api/expenses/vendors',{query:q,role:'owner'}).body.vendors.length,0);
  const pending=invoke('GET','/api/expenses/pending-payments',{query:q,role:'owner'}).body;
  assert.equal(pending.expenses.length,0);assert.equal(pending.purchases.length,0);assert.equal(pending.loans.length,0);assert.equal(pending.totalOutstanding,0);
});

test('multiple lender agreements combine only within the same entity and preserve period history',()=>{
  const receipt=(id,source,nature,amount,date)=>({id,source,nature,date,receiptType:loans.TYPE,amount});
  const s={receipts:[receipt('A','Example Company','SANKI',1000,'2026-09-01'),receipt('B',' EXAMPLE   COMPANY ','SANKI',500,'2026-10-02'),receipt('C','Example Company','SAMAST',700,'2026-09-01'),receipt('D','Example Companx','SANKI',20,'2026-09-01')],loanRepayments:[{id:'P1',loanId:'A',amount:100,date:'2026-09-10'},{id:'P2',loanId:'A',amount:200,date:'2026-10-03'}]};
  const groups=loans.lenderBooks(loans.catalog(s,'2026-10-31'),{from:'2026-10-01'});assert.equal(groups.length,3);
  const g=groups.find(g=>g.nature==='SANKI'&&g.loans.length===2);assert.equal(g.borrowed,1500);assert.equal(g.outstanding,1200);assert.equal(g.openingPrincipal,900);assert.equal(g.periodReceived,500);assert.equal(g.periodRepaid,200);assert.equal(g.ledgerRows.at(-1).balance,1200);
  assert.equal(groups.find(g=>g.nature==='SAMAST').outstanding,700);assert.equal(groups.find(g=>g.name==='Example Companx').loans.length,1,'no fuzzy merge of legally different parties');
});

test('lender UI uses the protected loan repayment action and escapes party metadata',()=>{
  const l={id:'REC-UI',source:'<Lender>',nature:'SANKI',date:day,borrowed:500,repaid:200,outstanding:300,status:'partially_repaid',loanTerms:{lenderKind:'company',dueDate:'2098-11-10',lenderReference:'<Agreement>'},payments:[]};
  const data={from:day,lenders:[{name:l.source,nature:l.nature,borrowed:500,repaid:200,outstanding:300,openingPrincipal:200,periodReceived:100,periodRepaid:0,loans:[l]}],loans:[l]};
  const rendered=ui.renderParties(data);assert.match(rendered,/&lt;Lender&gt;/);assert.match(rendered,/&lt;Agreement&gt;/);assert.match(rendered,/Opening principal/);assert.match(rendered,/Record principal \/ interest payment/);assert.match(rendered,/Every payment is classified explicitly as principal, interest, or both/);assert.match(rendered,/Link paid expense as interest/);assert.doesNotMatch(rendered,/openPay|Vendor advances|Void incorrect record/);
  assert.doesNotMatch(rendered,/payable-ledger-select/,'ordinary lender-ledger views stay non-selectable');
  const selectable=ui.renderParties(data,undefined,{selectable:true});
  assert.match(selectable,/class="payable-ledger-select"/);assert.match(selectable,/data-key="loan\|SANKI\|&lt;Lender&gt;"/);assert.match(selectable,/data-due="300"/);assert.match(selectable,/aria-label="Select &lt;Lender&gt; lender ledger"/);
  assert.equal((selectable.match(/payable-ledger-select/g)||[]).length,1);assert.ok(selectable.indexOf('payable-ledger-select')<selectable.indexOf('<summary>'),'selection control stays outside the expandable summary');
  const page=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');assert.match(page,/id="pf_source".*value="expense".*value="sourcing".*value="loan"/);assert.match(page,/data-vsource="loan"/);assert.match(page,/ExpenseLoans\.bindParties/);
});

test('same-day loan receipt precedes its repayment in the displayed running balance',()=>{
  const l={id:'REC-1',source:'Lender',nature:'SANKI',date:day,borrowed:500,repaid:200,outstanding:300,status:'partially_repaid',payments:[{id:'LOANPAY-1',date:day,amount:200}]};
  const html=ui.render({totals:l,loans:[l],canVoid:false});assert.ok(html.indexOf('>REC-1<')<html.indexOf('>LOANPAY-1<'));assert.doesNotMatch(html,/₹-200/);
});
test('personal borrowed principal cannot be allocated as rental income',()=>{
  const s={rentalSourceImport:require('../modules/rental-source.json').id,rentals:{tenancies:require('./fixtures/legacy-rentals')()},receipts:[{id:'BORROW',nature:'PERSONAL',receiptType:loans.TYPE,amount:500000,date:'2026-10-01',account:'ICICI Bank 0992'},{id:'RENT',nature:'PERSONAL',receiptType:'other_income',amount:10000,date:'2026-10-01',account:'IndusInd Bank 7883'}]};
  const view=require('../modules/rental-register').snapshot(s,'2026-10-12');assert.equal(view.receipts.some(r=>r.id==='BORROW'),false);assert.equal(view.receipts.some(r=>r.id==='RENT'),true);
});
test('UI escapes lender/notes, shows evidence and shares loan options between both entry points',()=>{
  const l={id:'REC-1',source:'<script>bad</script>',nature:'SANKI',date:day,borrowed:500,amount:500,repaid:200,outstanding:300,status:'partially_repaid',loanTerms:{lenderKind:'company',dueDate:'2098-11-10'},note:'<img src=x>',account,proof:'/api/expenses/proof/one.jpg',payments:[{id:'LOANPAY-1',date:'2098-10-11',amount:200,account,note:'Payment',bankReference:'PAY-1'}]};const html=ui.render({totals:{borrowed:500,repaid:200,outstanding:300},loans:[l],canVoid:true});assert.ok(html.includes('&lt;script&gt;'));assert.ok(!html.includes('<script>'));assert.match(html,/Record principal \/ interest payment/);assert.match(html,/Link paid expense as interest/);assert.match(html,/300\.00/);assert.match(html,/Void incorrect record/);assert.match(html,/Proof 1/);
  const page=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');assert.match(page,/ExpenseLoans\.mount/);assert.match(page,/id="biReceiptType".*value="loan_received"/);assert.match(page,/Record loan repayment/);assert.match(page,/ExpenseLoans\.receiptFields\('rc'\)/);assert.match(page,/ExpenseLoans\.receiptFields\('bi'\)/);
  const receiptStart=page.indexOf('function recordReceipt(){'),receiptEnd=page.indexOf('function recordTransfer',receiptStart),receiptHandler=page.slice(receiptStart,receiptEnd);assert.ok(receiptStart>=0&&receiptEnd>receiptStart);assert.match(receiptHandler,/var amount=.*source=.*hasProof=.*btn=/);assert.match(receiptHandler,/historicalOpening:historicalOpening/);assert.match(receiptHandler,/catch\(function\(error\)\{btn\.disabled=false/);
  for(const file of ['expenses.html','balance-sheet.html']){const source=fs.readFileSync(path.join(__dirname,'../public',file),'utf8');for(const [i,m]of [...source.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/gi)].entries())if(m[1].trim())assert.doesNotThrow(()=>new vm.Script(m[1]),file+' inline script '+i);}
  assert.match(ui.liabilityRows([{lender:'<bad>',id:'REC-1',nature:'SANKI',borrowed:500,repaid:200,outstanding:300}]),/&lt;bad&gt;/);
});
test('Owner finalization persists linked loan evidence and later repayments without a new opening adjustment',async()=>{
  reset();draft('BRD-LOAN-FINAL',[{date:day,description:'Example Company',reference:'LOAN-FINAL',credit:500000,debit:0,balance:500000}],0);
  const l=invoke('POST','/api/expenses/bank-statements/create-incoming',{body:{draftId:'BRD-LOAN-FINAL',rowId:'bank-0',sourceKind:'external',receiptType:loans.TYPE,source:'Example Company',note:'Verified borrowed principal',loanTerms:{lenderKind:'company'}}}).body.receipt;
  const finalized=await throughRouter('POST','/api/expenses/bank-statements/finalize',{draftId:'BRD-LOAN-FINAL'});assert.equal(finalized.status,200,JSON.stringify(finalized.body));let s=store();assert.equal(s.receipts.filter(r=>r.id===l.id).length,1);assert.equal(s.bankStatements[account].imports.at(-1).reconciliationRows[0].linkedRecordIds[0],l.id);
  draft('BRD-PAY-FINAL',[{date:'2098-10-11',description:'Example Company repayment',reference:'PAY-FINAL',credit:0,debit:100000,balance:400000}],500000);
  const r=invoke('POST','/api/expenses/bank-statements/create-loan-repayment',{body:{draftId:'BRD-PAY-FINAL',rowId:'bank-0',loanId:l.id,note:'Verified principal returned'}});assert.equal(r.body.balanceDifference,0);assert.equal(r.body.canFinalize,true);
  const paidFinal=await throughRouter('POST','/api/expenses/bank-statements/finalize',{draftId:'BRD-PAY-FINAL'});assert.equal(paidFinal.status,200,JSON.stringify(paidFinal.body));s=store();assert.equal(s.loanRepayments.length,1);assert.equal(s.bankStatements[account].imports.at(-1).reconciliationRows[0].linkedRecordIds[0],r.body.repayment.id);assert.equal(position().liabilities.loans,400000);assert.equal(s.adjustments.length,0);
  assert.equal(invoke('POST','/api/expenses/loans/:id/void',{role:'owner',params:{id:r.body.repayment.id},body:{reason:'Cannot edit finalized principal'}}).status,409);
  assert.equal(repay(l.id,{date:'2098-10-11',reference:'LATE-PAST',requestId:'late-past-request'}).status,409);
  assert.equal(borrow({date:day,reference:'LATE-PAST-IN',requestId:'late-past-receipt'}).status,409);
  draft('BRD-NEXT-DAY',[{date:'2098-10-12',description:'Example Company repayment again',reference:'PAY-NEXT',credit:0,debit:100000,balance:300000}],400000);
  const next=invoke('POST','/api/expenses/bank-statements/create-loan-repayment',{body:{draftId:'BRD-NEXT-DAY',rowId:'bank-0',loanId:l.id,note:'Second principal instalment'}});assert.equal(next.body.currentOpening,400000);assert.equal(next.body.balanceDifference,0);assert.equal(next.body.canFinalize,true);
});
test('admin loan reconciliation still requires Owner approval before period finalization',async()=>{
  reset();draft('BRD-LOAN-ADMIN',[{date:day,description:'Example Company',reference:'LOAN-ADMIN',credit:500000,debit:0,balance:500000}],0);
  assert.equal(invoke('POST','/api/expenses/bank-statements/create-incoming',{body:{draftId:'BRD-LOAN-ADMIN',rowId:'bank-0',sourceKind:'external',receiptType:loans.TYPE,source:'Example Company',note:'Loan classified by admin',loanTerms:{lenderKind:'company'}}}).status,200);
  const requested=await throughRouter('POST','/api/expenses/bank-statements/finalize',{draftId:'BRD-LOAN-ADMIN'},'admin');assert.equal(requested.status,202,JSON.stringify(requested));assert.equal(requested.body.approvalPending,true);assert.equal(Object.keys(store().bankStatements).length,0);
});

test('SANKI loan deposits in shared 7883 create one bank movement and one SANKI loan', async ()=>{
  const shared='IndusInd Bank 7883',date='2098-10-10',draftId='BRD-SHARED-LOAN';
  reset({openingBalancesByNature:{SAMAST:{[shared]:0},PERSONAL:{[shared]:0}},physicalBankOpeningBalances:{[shared]:0}});
  const config=invoke('GET','/api/expenses/config').body;
  assert.equal(config.sharedSankiLoanReceiptAccount,shared);
  assert.ok(!config.accountsByNature.SANKI.includes(shared),'ordinary SANKI receiving accounts stay scoped');
  assert.equal(invoke('GET','/api/expenses/config',{username:'other-admin'}).body.sharedSankiLoanReceiptAccount,'');
  assert.equal(borrow({account:shared},'admin','other-admin').status,403);
  assert.equal(borrow({account:shared,receiptType:'other_income'},'owner').status,400);
  const result=borrow({account:shared});
  assert.equal(result.status,200,JSON.stringify(result));
  const loan=result.body.receipt;
  assert.equal(loan.nature,'SANKI');
  assert.equal(loan.loanTerms.borrowerNature,'SANKI');
  assert.equal(loan.account,shared);
  assert.equal(borrow({account:shared}).body.duplicate,true);
  assert.equal(borrow({account:shared,nature:'SAMAST',requestId:'other-entity-loan-test'}).status,409);
  assert.equal(store().receipts.length,1);
  assert.equal(position('2098-12-31','SANKI').liabilities.loans,500000);
  assert.equal(position('2098-12-31','SAMAST').liabilities.loans,0);
  assert.equal(position('2098-12-31','PERSONAL').liabilities.loans,0);
  const all=invoke('GET','/api/expenses/balance-sheet',{role:'owner',query:{asOf:'2098-12-31'}}).body;
  assert.equal(all.assets.accounts.filter(row=>row.name===shared).length,1);
  const bank=invoke('GET','/api/expenses/account-ledger',{role:'owner',query:{nature:'SAMAST',account:shared,from:date,to:date}}).body;
  assert.deepEqual(bank.entries.filter(row=>row.id===loan.id).map(row=>[row.credit,row.entity]),[[500000,'SANKI']]);
  const s=store();
  s.bankReconciliationDrafts[draftId]={id:draftId,account:shared,nature:'SAMAST',createdBy:'prashant',createdAt:new Date().toISOString(),matchingPolicy:'balanced_date_amount_v5',
    transactions:[{date,description:'RTGS Example Company',reference:loan.bankReference,debit:0,credit:500000,balance:500000}],
    summary:{from:date,to:date,openingBalance:0,closingBalance:500000,totalCredits:500000,totalDebits:0,validated:true},resolutions:{}};
  fs.writeFileSync(file,JSON.stringify(s));
  const compared=invoke('POST','/api/expenses/bank-statements/reconcile',{body:{draftId,account:shared}});
  assert.equal(compared.status,200,JSON.stringify(compared));
  assert.equal(compared.body.rows[0].status,'matched');
  assert.equal(compared.body.rows[0].app.id,loan.id);
  assert.equal(compared.body.rows[0].entityTag.nature,'SANKI');
  assert.equal(compared.body.balanceDifference,0);
  const finalized=await throughRouter('POST','/api/expenses/bank-statements/finalize',{draftId});
  assert.equal(finalized.status,200,JSON.stringify(finalized.body));
  assert.equal(store().receipts.length,1);
  assert.equal(store().bankStatements[shared].imports.at(-1).reconciliationRows[0].linkedRecordIds[0],loan.id);
  assert.equal(borrow({account:shared,reference:'NEW-LOAN-CLOSED-DATE',requestId:'new-loan-closed-date'}).status,409);
});

test('shared 7883 is listed on the SANKI form only for authorized loan receipts',()=>{
  const page=fs.readFileSync(path.join(__dirname,'../public/expenses.html'),'utf8');
  const start=page.indexOf('function syncReceiptAccounts()'),end=page.indexOf('    function syncReceiptType()',start);
  const context={cfg:{sharedSankiLoanReceiptAccount:'IndusInd Bank 7883'}},nodes={rc_nature:{value:'SANKI'},rc_account:{value:'Counter Cash'},rc_type:{value:'loan_received'}};
  context.el=id=>nodes[id];
  context.accountsForNature=nature=>nature==='SANKI'?['Axis Bank 3448','Counter Cash']:['IndusInd Bank 7883'];
  context.opts=(accounts,selected)=>({accounts,selected});
  vm.createContext(context);vm.runInContext(page.slice(start,end),context);
  context.syncReceiptAccounts();
  assert.deepEqual(Array.from(nodes.rc_account.innerHTML.accounts),['Axis Bank 3448','Counter Cash','IndusInd Bank 7883']);
  assert.equal(nodes.rc_account.innerHTML.selected,'Counter Cash');
  nodes.rc_type.value='other_income';context.syncReceiptAccounts();
  assert.deepEqual(Array.from(nodes.rc_account.innerHTML.accounts),['Axis Bank 3448','Counter Cash']);
  nodes.rc_type.value='loan_received';context.cfg.sharedSankiLoanReceiptAccount='';context.syncReceiptAccounts();
  assert.deepEqual(Array.from(nodes.rc_account.innerHTML.accounts),['Axis Bank 3448','Counter Cash']);
});
