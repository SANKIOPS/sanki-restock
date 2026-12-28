const {test}=require('node:test'),assert=require('node:assert/strict');
const {buildIssues}=require('../public/samast-attention');
const report={from:'2026-12-01',to:'2026-12-21',warnings:[]};
function tenant(month={}){return{unassignedReceipts:[],gstPayments:[],gstExpenses:[],approvals:[],parties:[{id:'tenant1',tenant:'Tenant 1',months:[{month:'2026-12',ledgerDue:0,tdsAmount:0,tdsVerified:0,gstPayments:[],...month}]}]};}
test('assigned advances and fully settled rent never become false errors',()=>{const t=tenant({rentDifference:5000,ledgerDue:0,tdsDifference:1000,expectedTds:1000});t.unassignedReceipts=[{id:'REC1',date:'2026-12-10',advance:5000,unassigned:0,tenancyId:'',parts:[{kind:'advance',tenancyId:'floor1',amount:5000}]}];assert.deepEqual(buildIssues({report,tenants:t}),[]);});
test('short rent is payment pending, while TDS checks only actual withheld amounts',()=>{let issues=buildIssues({report,tenants:tenant({ledgerDue:2000,ledgerStatus:'Partial',tdsAmount:1000,tdsVerified:400})});assert.equal(issues.length,2);assert.equal(issues.find(i=>i.kind==='rent').status,'Payment pending');assert.equal(issues.find(i=>i.kind==='tds').amount,600);assert.equal(buildIssues({report,tenants:tenant({expectedTds:1000,tdsAmount:0,tdsVerified:0})}).length,0);});
test('receipts are listed individually only while tenant or amount allocation is unresolved, within the selected dates',()=>{const t=tenant();t.unassignedReceipts=[{id:'REC1',date:'2026-12-10',payer:'Payer',amount:1000,unassigned:250,tenancyId:'floor1'},{id:'REC2',date:'2026-11-01',amount:1000,unassigned:1000}];const before=structuredClone(t),issues=buildIssues({report,tenants:t});assert.equal(issues.length,1);assert.equal(issues[0].amount,250);assert.equal(issues[0].sourceId,'REC1');assert.deepEqual(t,before);});
test('GST attention accounts for whole-payment fees and month-only payments',()=>{
 const t=tenant();
 const allocations=[{kind:'liability',scope:'month',amount:800},{kind:'late_fee',amount:100},{kind:'interest',amount:50}];
 t.gstPayments=[{id:'GST1',date:'2026-12-10',amount:1000,allocations},{id:'GST2',date:'2026-12-11',amount:1000,monthAssigned:true}];
 let issues=buildIssues({report,tenants:t});
 assert.equal(issues.length,1);
 assert.equal(issues[0].amount,50);
 allocations[2].amount=100;
 assert.equal(buildIssues({report,tenants:t}).length,0);
 allocations[2].amount=150;
 issues=buildIssues({report,tenants:t});
 assert.equal(issues[0].status,'Accounting review');
 assert.equal(issues[0].amount,50);
});
test('bank gaps, missing categories and conflicts are central; repeated appearances of one movement do not duplicate the flag',()=>{const row={id:'BANK1/EX1',bankId:'BANK1',date:'2026-12-10',category:'',amount:100,entity:'SAMAST'},b={account:'Bank 7883',opening:1000,difference:50,groups:{expenses:[row],other:[row]},warnings:['Conflicting payment link']};const issues=buildIssues({report,tenants:tenant(),banks:[b]});assert.equal(issues.filter(i=>i.kind==='category').length,1);assert.equal(issues.find(i=>i.kind==='bank_balance').amount,50);assert.equal(issues.find(i=>i.kind==='bank_conflict').status,'Accounting review');});
test('resolved records disappear on refresh; every issue carries an explicit source action',()=>{const t=tenant({ledgerDue:100,tdsAmount:100,tdsVerified:0}),b={account:'Bank 7883',opening:100,difference:0,groups:{},warnings:[]};let issues=buildIssues({report,tenants:t,banks:[b]});assert.equal(issues.length,2);assert.ok(issues.every(i=>i.action&&i.id));t.parties[0].months[0].ledgerDue=0;t.parties[0].months[0].tdsVerified=100;assert.deepEqual(buildIssues({report,tenants:t,banks:[b]}),[]);});

test('warnings about the same expense become one source-linked review and GST payable opens the GST workflow',()=>{const issues=buildIssues({report:{...report,warnings:['EX-02027: Paid amount has no eligible payment record.','EX-02027: Paid total exceeds available evidence.','GST reconciliation: recorded payment and supporting document are needed.']},tenants:tenant()});assert.equal(issues.length,2);const expense=issues.find(i=>i.sourceId==='EX-02027');assert.equal(expense.issue,'Payment evidence needs review');assert.match(expense.details,/no eligible.*exceeds/);assert.equal(expense.action,'Review original expense');const gst=issues.find(i=>i.kind==='gst_liability');assert.equal(gst.status,'Payment pending');assert.equal(gst.action,'Review GST');});

test('already linked pending payments need approval once, not duplicate payment evidence or receipt entry',()=>{
 const b={account:'Bank 7883',opening:100,difference:0,statementReview:[{draftId:'DRAFT',status:'waiting_approval',transactionUnresolved:0,ownershipUnresolved:0,conflicts:0}],warnings:['Bank entries already matched. Owner approval / finalization pending.'],groups:{other:[{expenseId:'EX-02027',appReference:'EX-02027/PAY-001',pendingApprovalExplainsPaymentWarning:true,statementPreview:true,category:'GST Payment'}],received:[{appReference:'REC-00806',statementPreview:true,category:'Rental Income'}]}};
 const issues=buildIssues({report:{...report,warnings:['EX-02027: Paid amount has no eligible payment record.','EX-02027: Paid total exceeds available payment evidence.','REC-00806: Pending reconciliation receipt excluded.']},banks:[b]});
 assert.equal(issues.length,1);assert.equal(issues[0].status,'Approval pending');assert.equal(issues[0].draftId,'DRAFT');assert.equal(issues[0].action,'Open approval / finalization');
 b.statementReview[0].transactionUnresolved=1;const next=buildIssues({report,banks:[b]});assert.equal(next[0].status,'Information needed');
});
test('an already recorded GST payment awaiting finalization is not presented as a missing payment',()=>{const banks=[{account:'Bank 7883',opening:100,difference:0,groups:{other:[{category:'GST Payment',statementPreview:true,appReference:'EX-02027/PAY-001',pendingApprovalExplainsPaymentWarning:true}]}}];const issues=buildIssues({report:{...report,warnings:['GST reconciliation: 72407.7 remains payable until a recorded government payment and supporting document are matched.']},banks});assert.equal(issues.length,1);assert.equal(issues[0].status,'Approval pending');assert.match(issues[0].issue,/Existing GST payment/);assert.equal(issues[0].action,'Review GST');});

test('recorded reconciliation classifications never ask again, but genuine missing fields and conflicts state the fix',()=>{
 const rows=[{id:'DONE',date:'2026-12-10',amount:76732,entity:'PERSONAL',category:'',classification:{status:'recorded',reason:'Transfer for household expenses'}},{id:'EXP',date:'2026-12-10',amount:100,entity:'SAMAST',category:'',expenseId:'EX1',bankDescription:'Repair',classification:{status:'missing_category'}},{id:'CONFLICT',date:'2026-12-10',amount:100,entity:'PERSONAL',classification:{status:'conflict',reason:'Conflicting ownership'}}],before=structuredClone(rows);
 const issues=buildIssues({report,banks:[{account:'Bank 7883',opening:100,difference:0,groups:{other:rows}}]});assert.equal(issues.length,2);assert.match(issues.find(i=>i.sourceId==='EX1').details,/Correct only the category/);assert.equal(issues.find(i=>i.amount===76732),undefined);assert.equal(issues.find(i=>i.status==='Accounting review').issue,'Saved ownership / source links disagree');assert.deepEqual(rows,before);
});
test('other bank accounts contribute only Vardhan rows, not unrelated flags or their whole-account balances',()=>{
 const mk=(id,entity)=>({id,date:'2026-12-10',amount:100,entity,category:'',classification:{status:'missing_purpose'}});
 const issues=buildIssues({report,banks:[{account:'Bank 0992',opening:null,difference:500,warnings:['Conflicting payment link'],groups:{other:[mk('PERSONAL','PERSONAL'),mk('SANKI','SANKI'),mk('VARDHAN','SAMAST'),mk('UNKNOWN','')]}}]});assert.equal(issues.length,1);assert.equal(issues[0].bankRow.id,'VARDHAN');assert.match(issues[0].details,/Do not enter the money again/);
});
test('20-paise rent discrepancy is described as rounding without altering or forgiving it',()=>{const t=tenant({ledgerDue:.2,expectedNet:90493.2,allReceived:90493,ledgerStatus:'Partial'}),before=structuredClone(t),issue=buildIssues({report,tenants:t})[0];assert.equal(issue.amount,.2);assert.match(issue.issue,/rounding/);assert.match(issue.details,/90493.20.*90493.00/);assert.deepEqual(t,before);});
